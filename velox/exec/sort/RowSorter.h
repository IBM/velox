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

#pragma once

#include <optional>
#include <span>

#include <folly/CancellationToken.h>

#include "velox/common/base/CompareFlags.h"
#include "velox/common/base/PrefixSortConfig.h"
#include "velox/exec/RowContainer.h"
#include "velox/exec/sort/NormalizedKeyLayout.h"

namespace facebook::velox::exec {

/// How RowSorter sorts when it compares rows directly instead of normalizing
/// their keys.
enum class RowCompareAlgorithm {
  kStdSort,
  kTimSort,
};

/// The ways RowSorter sorts rows.
enum class RowSortMethod {
  /// Normalizes the keys into a buffer of entries and sorts the entries with
  /// EntryQuickSort.
  kNormalizedKeysQuickSort,
  /// Compares rows key by key with std::sort.
  kCompareRowsStdSort,
  /// Compares rows key by key with timsort.
  kCompareRowsTimSort,
};

/// Sorts pointers to rows of a RowContainer by the container's key columns.
///
/// Internal to the sorting code in velox/exec: the interface may change as
/// the sorting code is reorganized.
class RowSorter {
 public:
  struct Options {
    /// The order of each key column.
    std::vector<CompareFlags> compareFlags;

    /// Normalizes the keys into a buffer that is sorted with fast word
    /// comparisons, when the config allows it for the container: the
    /// container has at least 'minNumRows' rows and the first key normalizes.
    /// Otherwise compares rows directly.
    std::optional<common::PrefixSortConfig> prefixSortConfig;

    /// The algorithm when comparing rows directly.
    RowCompareAlgorithm compareAlgorithm{RowCompareAlgorithm::kStdSort};

    /// Skips sorting when the rows are already in order, so that rows that tie
    /// on the keys stay in their order.
    bool checkPresorted{false};
  };

  /// How sort() sorts the rows of the container.
  struct Plan {
    RowSortMethod method{RowSortMethod::kCompareRowsStdSort};

    /// The layout of the normalized keys. Set only for the methods that
    /// normalize keys.
    std::optional<NormalizedKeyLayout> layout{std::nullopt};
  };

  /// Sorts rows of 'rowContainer'. Allocates sort buffers from 'pool'.
  RowSorter(
      const RowContainer* rowContainer,
      Options options,
      memory::MemoryPool* pool);

  /// The runtime stat with the number of rows that sort() found already in
  /// order, and so left as they were.
  static constexpr std::string_view kNumPresortedRows{"numPresortedRows"};

  /// The runtime stat with the number of keys that sort() normalized.
  static constexpr std::string_view kNumPrefixSortKeys{"numPrefixSortKeys"};

  /// Returns how sort() sorts the rows of the container, given the options and
  /// what the container knows about its rows: their number, and for each key
  /// whether it has nulls and its longest string. Does not look at the order
  /// of the rows.
  Plan makePlan() const;

  /// Sorts 'rows', pointers to rows of the container. Skips sorting when
  /// 'checkPresorted' is set and the rows are already in order. Otherwise
  /// sorts as makePlan() says. Checks 'cancellationToken' periodically and
  /// throws if it observes cancellation.
  void sort(
      std::span<char*> rows,
      const folly::CancellationToken& cancellationToken = {}) const;

  /// Returns the most bytes sort() may allocate to sort all rows of the
  /// container. Does not count the merge buffer of timsort.
  uint64_t maxRequiredBytes() const;

 private:
  // Sorts 'rows' by their keys normalized with 'layout':
  // 1. Writes the normalized keys and the row pointer of each row into one
  //    entry of a buffer.
  // 2. Sorts the entries, comparing the normalized keys word by word and the
  //    remaining keys in the container on ties.
  // 3. Writes the row pointers back to 'rows' in entry order.
  // Throws if 'cancellationToken' is cancelled during the sort.
  void sortNormalizedKeys(
      const NormalizedKeyLayout& layout,
      std::span<char*> rows,
      const folly::CancellationToken& cancellationToken) const;

  // Returns the most bytes sortNormalizedKeys() allocates to sort all rows of
  // the container: the entry buffer and the swap buffer of the quicksort.
  uint64_t maxNormalizedKeysBytes(const NormalizedKeyLayout& layout) const;

  const RowContainer* const rowContainer_;
  const Options options_;
  memory::MemoryPool* const pool_;
};

} // namespace facebook::velox::exec
