/*
 * Copyright (c) Facebook, Inc. and its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "velox/exec/sort/RowSorter.h"

#include <algorithm>

#include "velox/common/base/RuntimeMetrics.h"
#include "velox/exec/sort/EntryQuickSort.h"
#include "velox/exec/sort/KeyNormalizer.h"
#include "velox/exec/sort/NormalizedKeyBuffer.h"
#include "velox/exec/sort/NormalizedKeyLayout.h"
#include "velox/external/timsort/TimSort.hpp"

namespace facebook::velox::exec {

RowSorter::RowSorter(
    const RowContainer* rowContainer,
    Options options,
    memory::MemoryPool* pool)
    : rowContainer_(rowContainer), options_(std::move(options)), pool_(pool) {
  VELOX_CHECK_EQ(
      rowContainer_->keyTypes().size(), options_.compareFlags.size());
}

namespace {
// Throws once a sort is cancelled. A sort calls tick() on every comparison,
// and tick() checks the token once every kCheckInterval calls.
class CancellationChecker {
 public:
  static constexpr uint32_t kCheckInterval{1 << 16};

  explicit CancellationChecker(const folly::CancellationToken& token)
      : token_{token} {}

  FOLLY_ALWAYS_INLINE void tick() {
    if (FOLLY_UNLIKELY(--countdown_ == 0)) {
      countdown_ = kCheckInterval;
      if (FOLLY_UNLIKELY(token_.isCancellationRequested())) {
        VELOX_USER_FAIL("Task cancelled");
      }
    }
  }

 private:
  const folly::CancellationToken& token_;
  uint32_t countdown_{kCheckInterval};
};

// Returns true if 'rows' are in the order of 'compareFlags'. Ties may be in any
// order.
bool isSorted(
    const RowContainer& data,
    const std::vector<CompareFlags>& compareFlags,
    std::span<char* const> rows) {
  // Compares rows spread across 'rows' before comparing every neighbor, so
  // that most input that is not in order is rejected after a few comparisons.
  // Any small number works. 10 costs 9 comparisons, which is little next to a
  // sort or a full scan.
  constexpr size_t kNumSamples{10};
  if (rows.size() > kNumSamples) {
    for (size_t i = 1; i < kNumSamples; ++i) {
      if (data.compareRows(
              rows[rows.size() * (i - 1) / kNumSamples],
              rows[rows.size() * i / kNumSamples],
              compareFlags) > 0) {
        return false;
      }
    }
  }

  // Compare every row with the next.
  for (size_t i = 1; i < rows.size(); ++i) {
    if (data.compareRows(rows[i - 1], rows[i], compareFlags) > 0) {
      return false;
    }
  }
  return true;
}

// Returns the layout that normalizes the keys of 'data' within the limits of
// 'config'.
NormalizedKeyLayout makeLayout(
    const RowContainer& data,
    const std::vector<CompareFlags>& compareFlags,
    const common::PrefixSortConfig& config) {
  // Strings are normalized up to their longest value in the container.
  const auto& keyTypes = data.keyTypes();
  std::vector<std::optional<uint32_t>> maxStringLengths;
  maxStringLengths.reserve(keyTypes.size());
  std::vector<bool> columnHasNulls;
  columnHasNulls.reserve(keyTypes.size());
  for (auto i = 0; i < keyTypes.size(); ++i) {
    std::optional<uint32_t> maxStringLength;
    if (keyTypes[i]->kind() == TypeKind::VARBINARY ||
        keyTypes[i]->kind() == TypeKind::VARCHAR) {
      maxStringLength = data.columnStats(i).maxBytes();
    }
    maxStringLengths.emplace_back(maxStringLength);
    columnHasNulls.emplace_back(data.columnHasNulls(i));
  }

  return NormalizedKeyLayout::generate(
      keyTypes,
      columnHasNulls,
      compareFlags,
      config.maxNormalizedKeyBytes,
      config.maxStringPrefixLength,
      maxStringLengths,
      config.packedPrefixEnabled);
}

// Compares the keys of two rows that the normalized keys of 'layout' do not
// decide, starting at 'firstKey'.
FOLLY_ALWAYS_INLINE int compareTieBreakKeys(
    const RowContainer& data,
    const NormalizedKeyLayout& layout,
    uint32_t firstKey,
    const char* leftRow,
    const char* rightRow) {
  int result = 0;
  for (auto i = firstKey; i < layout.numKeys; ++i) {
    result = data.compare(leftRow, rightRow, i, layout.compareFlags[i]);
    if (result != 0) {
      return result;
    }
  }
  return result;
}

} // namespace

RowSorter::Plan RowSorter::makePlan() const {
  // Normalized keys, when the config allows them for the container and the
  // first key normalizes.
  if (options_.prefixSortConfig.has_value() &&
      rowContainer_->numRows() >= options_.prefixSortConfig->minNumRows) {
    auto layout = makeLayout(
        *rowContainer_, options_.compareFlags, *options_.prefixSortConfig);
    if (layout.hasNormalizedKeys) {
      return {
          .method = RowSortMethod::kNormalizedKeysQuickSort,
          .layout = std::move(layout),
      };
    }
  }

  // Otherwise compare rows directly, key by key.
  switch (options_.compareAlgorithm) {
    case RowCompareAlgorithm::kStdSort:
      return {.method = RowSortMethod::kCompareRowsStdSort};
    case RowCompareAlgorithm::kTimSort:
      return {.method = RowSortMethod::kCompareRowsTimSort};
  }
  VELOX_UNREACHABLE();
}

void RowSorter::sort(
    std::span<char*> rows,
    const folly::CancellationToken& cancellationToken) const {
  // Rows already in order stay as they are.
  if (options_.checkPresorted &&
      isSorted(*rowContainer_, options_.compareFlags, rows)) {
    addThreadLocalRuntimeStat(
        kNumPresortedRows,
        RuntimeCounter(
            static_cast<int64_t>(rows.size()), RuntimeCounter::Unit::kNone));
    return;
  }

  // Fewer than two rows are already in order.
  if (rows.size() < 2) {
    return;
  }

  // Normalized keys, when planned.
  const auto plan = makePlan();
  if (plan.method == RowSortMethod::kNormalizedKeysQuickSort) {
    sortNormalizedKeys(*plan.layout, rows, cancellationToken);
    return;
  }

  // Otherwise compare rows directly, key by key, with the planned algorithm.
  const auto lessThan = [&](const char* left, const char* right) {
    for (auto i = 0; i < options_.compareFlags.size(); ++i) {
      if (const auto result = rowContainer_->compare(
              left, right, i, options_.compareFlags[i])) {
        return result < 0;
      }
    }
    return false;
  };
  const auto sortRows = [&](const auto& compare) {
    switch (plan.method) {
      case RowSortMethod::kCompareRowsStdSort:
        std::sort(rows.begin(), rows.end(), compare);
        return;
      case RowSortMethod::kCompareRowsTimSort:
        gfx::timsort(rows.begin(), rows.end(), compare);
        return;
      case RowSortMethod::kNormalizedKeysQuickSort:
        break;
    }
    VELOX_UNREACHABLE();
  };
  if (!cancellationToken.canBeCancelled()) {
    sortRows(lessThan);
    return;
  }

  // A sort that can be cancelled checks the token as it compares.
  CancellationChecker cancellationChecker{cancellationToken};
  sortRows([&](const char* left, const char* right) {
    cancellationChecker.tick();
    return lessThan(left, right);
  });
}

uint64_t RowSorter::maxRequiredBytes() const {
  // Only normalized keys need a buffer.
  const auto plan = makePlan();
  switch (plan.method) {
    case RowSortMethod::kNormalizedKeysQuickSort:
      return maxNormalizedKeysBytes(*plan.layout);
    case RowSortMethod::kCompareRowsStdSort:
    case RowSortMethod::kCompareRowsTimSort:
      return 0;
  }
  VELOX_UNREACHABLE();
}

void RowSorter::sortNormalizedKeys(
    const NormalizedKeyLayout& layout,
    std::span<char*> rows,
    const folly::CancellationToken& cancellationToken) const {
  const auto numRows = rows.size();
  const auto checkCancellation = [&](size_t row) {
    if (cancellationToken.canBeCancelled() &&
        row % CancellationChecker::kCheckInterval == 0 &&
        FOLLY_UNLIKELY(cancellationToken.isCancellationRequested())) {
      VELOX_USER_FAIL("Task cancelled");
    }
  };

  // Write the normalized keys and the row pointer of each row into its entry,
  // checking for cancellation between chunks of rows.
  NormalizedKeyBuffer buffer(layout, numRows, pool_);
  const KeyNormalizer normalizer(layout);
  for (size_t start = 0; start < numRows;
       start += CancellationChecker::kCheckInterval) {
    checkCancellation(start);
    const auto numChunkRows =
        std::min<size_t>(CancellationChecker::kCheckInterval, numRows - start);
    normalizer.normalizeRows(
        *rowContainer_,
        rows.subspan(start, numChunkRows),
        buffer.entryAt(start));
  }

  // Sort the entries, with the entry size known at compile time when there is
  // an instance for it. Unless the normalized keys hold all keys in full,
  // entries that tie on them compare the remaining keys in the container. A
  // sort that can be cancelled checks the token as it compares.
  addThreadLocalRuntimeStat(
      kNumPrefixSortKeys,
      RuntimeCounter(layout.numNormalizedKeys, RuntimeCounter::Unit::kNone));
  const bool mayTie = layout.hasNonNormalizedKey ||
      layout.firstTieBreakKey < layout.numNormalizedKeys;
  withEntrySize(layout.entrySize, [&](auto fixedSize) {
    constexpr uint32_t kEntrySize = decltype(fixedSize)::value;

    // Only the run-time size swaps entries through a buffer.
    BufferPtr swapBuffer;
    if constexpr (kEntrySize == 0) {
      swapBuffer = AlignedBuffer::allocate<char>(layout.entrySize, pool_);
    }
    BasicEntryQuickSort<kEntrySize> quickSort(
        layout.entrySize,
        swapBuffer != nullptr ? swapBuffer->asMutable<char>() : nullptr);
    const auto sortEntries = [&](const auto& compare) {
      if (!cancellationToken.canBeCancelled()) {
        quickSort.quickSort(buffer.begin(), buffer.end(), compare);
        return;
      }
      CancellationChecker cancellationChecker{cancellationToken};
      quickSort.quickSort(
          buffer.begin(), buffer.end(), [&](char* left, char* right) {
            cancellationChecker.tick();
            return compare(left, right);
          });
    };
    if (layout.hasCompleteKeysFooter) {
      sortEntries([&](char* left, char* right) {
        // Every key encoding is self-delimiting, so entries that differ in
        // payload bytes are already ordered before the trailing footer byte,
        // and tied payloads have identical complete-keys counts. Thus the
        // footer byte never changes the order of unmasked compareKeys().
        if (const auto result = buffer.compareKeys<kEntrySize>(left, right)) {
          return result;
        }
        const auto completeKeys = layout.completeKeysAt(left);
        VELOX_DCHECK_LE(completeKeys, layout.numNormalizedKeys);
        return compareTieBreakKeys(
            *rowContainer_,
            layout,
            completeKeys,
            buffer.rowAt(left),
            buffer.rowAt(right));
      });
    } else if (mayTie) {
      sortEntries([&](char* left, char* right) {
        if (const auto result = buffer.compareKeys<kEntrySize>(left, right)) {
          return result;
        }
        return compareTieBreakKeys(
            *rowContainer_,
            layout,
            layout.firstTieBreakKey,
            buffer.rowAt(left),
            buffer.rowAt(right));
      });
    } else {
      sortEntries([&](char* left, char* right) {
        return buffer.compareKeys<kEntrySize>(left, right);
      });
    }
  });

  // Write the row pointers back in entry order.
  for (size_t i = 0; i < numRows; ++i) {
    checkCancellation(i);
    rows[i] = buffer.rowAt(buffer.entryAt(i));
  }
}

uint64_t RowSorter::maxNormalizedKeysBytes(
    const NormalizedKeyLayout& layout) const {
  // The entries, and the swap buffer of the run-time entry size.
  const auto entriesBytes =
      NormalizedKeyBuffer::requiredBytes(layout, rowContainer_->numRows());
  if (hasCompileTimeEntrySize(layout.entrySize)) {
    return entriesBytes;
  }
  return entriesBytes +
      pool_->preferredSize(
          checkedPlus<size_t>(layout.entrySize, AlignedBuffer::kPaddedSize)) +
      2 * pool_->alignment();
}

} // namespace facebook::velox::exec
