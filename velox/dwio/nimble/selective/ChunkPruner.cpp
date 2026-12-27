/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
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

#include "velox/dwio/nimble/selective/ChunkPruner.h"

#include <algorithm>
#include <cmath>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "velox/dwio/common/ScanSpec.h"
#include "velox/dwio/common/Statistics.h"
#include "velox/dwio/nimble/common/Exceptions.h"
#include "velox/dwio/nimble/index/IndexFilter.h"

namespace facebook::nimble {

using namespace facebook::velox;

namespace {

// Converts exact-width bounds to Velox's integer statistics representation.
template <typename T>
std::unique_ptr<dwio::common::IntegerColumnStatistics>
makeIntegerColumnStatistics(
    const std::optional<std::pair<ChunkStatValue, ChunkStatValue>>& bounds,
    const std::optional<uint64_t>& numValues,
    const std::optional<bool>& hasNull) {
  std::optional<int64_t> min;
  std::optional<int64_t> max;
  if (bounds.has_value()) {
    const auto* typedMin = std::get_if<T>(&bounds->first);
    const auto* typedMax = std::get_if<T>(&bounds->second);
    if (typedMin == nullptr || typedMax == nullptr) {
      return nullptr;
    }
    min = static_cast<int64_t>(*typedMin);
    max = static_cast<int64_t>(*typedMax);
  }
  return std::make_unique<dwio::common::IntegerColumnStatistics>(
      numValues, hasNull, std::nullopt, std::nullopt, min, max, std::nullopt);
}

// Adapts V2's typed bounds to the statistics objects used by Velox filters.
std::unique_ptr<dwio::common::ColumnStatistics> toColumnStatistics(
    const std::optional<std::pair<ChunkStatValue, ChunkStatValue>>& bounds,
    std::optional<uint32_t> nullCount,
    uint32_t numChunkRows,
    TypeKind typeKind) {
  if (nullCount.has_value()) {
    NIMBLE_CHECK_FILE_LE(
        *nullCount, numChunkRows, "Chunk null count exceeds its row count.");
  }
  const std::optional<uint64_t> numValues = nullCount.has_value()
      ? std::make_optional<uint64_t>(numChunkRows - *nullCount)
      : std::nullopt;
  const std::optional<bool> hasNull =
      nullCount.has_value() ? std::make_optional(*nullCount > 0) : std::nullopt;

  switch (typeKind) {
    case TypeKind::TINYINT:
      return makeIntegerColumnStatistics<int8_t>(bounds, numValues, hasNull);
    case TypeKind::SMALLINT:
      return makeIntegerColumnStatistics<int16_t>(bounds, numValues, hasNull);
    case TypeKind::INTEGER:
      return makeIntegerColumnStatistics<int32_t>(bounds, numValues, hasNull);
    case TypeKind::BIGINT:
      return makeIntegerColumnStatistics<int64_t>(bounds, numValues, hasNull);
    case TypeKind::REAL: {
      std::optional<double> min;
      std::optional<double> max;
      if (bounds.has_value()) {
        const auto* typedMin = std::get_if<float>(&bounds->first);
        const auto* typedMax = std::get_if<float>(&bounds->second);
        if (typedMin == nullptr || typedMax == nullptr) {
          return nullptr;
        }
        NIMBLE_CHECK_FILE(
            !std::isnan(*typedMin) && !std::isnan(*typedMax),
            "Chunk bounds must not be NaN.");
        NIMBLE_CHECK_FILE_LE(
            *typedMin, *typedMax, "Chunk minimum must not exceed maximum.");
        min = *typedMin;
        max = *typedMax;
      }
      return std::make_unique<dwio::common::DoubleColumnStatistics>(
          numValues,
          hasNull,
          std::nullopt,
          std::nullopt,
          min,
          max,
          std::nullopt);
    }
    case TypeKind::DOUBLE: {
      std::optional<double> min;
      std::optional<double> max;
      if (bounds.has_value()) {
        const auto* typedMin = std::get_if<double>(&bounds->first);
        const auto* typedMax = std::get_if<double>(&bounds->second);
        if (typedMin == nullptr || typedMax == nullptr) {
          return nullptr;
        }
        NIMBLE_CHECK_FILE(
            !std::isnan(*typedMin) && !std::isnan(*typedMax),
            "Chunk bounds must not be NaN.");
        NIMBLE_CHECK_FILE_LE(
            *typedMin, *typedMax, "Chunk minimum must not exceed maximum.");
        min = *typedMin;
        max = *typedMax;
      }
      return std::make_unique<dwio::common::DoubleColumnStatistics>(
          numValues,
          hasNull,
          std::nullopt,
          std::nullopt,
          min,
          max,
          std::nullopt);
    }
    case TypeKind::BOOLEAN: {
      std::optional<uint64_t> trueCount;
      if (bounds.has_value()) {
        const auto* min = std::get_if<bool>(&bounds->first);
        const auto* max = std::get_if<bool>(&bounds->second);
        if (min == nullptr || max == nullptr) {
          return nullptr;
        }
        if (!*max) {
          trueCount = 0;
        } else if (*min && numValues.has_value()) {
          trueCount = *numValues;
        }
      }
      return std::make_unique<dwio::common::BooleanColumnStatistics>(
          numValues, hasNull, std::nullopt, std::nullopt, trueCount);
    }
    case TypeKind::VARCHAR: {
      std::optional<std::string> min;
      std::optional<std::string> max;
      if (bounds.has_value()) {
        const auto* typedMin = std::get_if<std::string>(&bounds->first);
        const auto* typedMax = std::get_if<std::string>(&bounds->second);
        if (typedMin == nullptr || typedMax == nullptr) {
          return nullptr;
        }
        NIMBLE_CHECK_FILE_LE(
            *typedMin, *typedMax, "Chunk minimum must not exceed maximum.");
        min = *typedMin;
        max = *typedMax;
      }
      return std::make_unique<dwio::common::StringColumnStatistics>(
          numValues,
          hasNull,
          std::nullopt,
          std::nullopt,
          std::move(min),
          std::move(max),
          std::nullopt);
    }
    case TypeKind::VARBINARY:
    case TypeKind::TIMESTAMP:
    case TypeKind::HUGEINT:
    case TypeKind::ARRAY:
    case TypeKind::MAP:
    case TypeKind::ROW:
    case TypeKind::UNKNOWN:
    case TypeKind::FUNCTION:
    case TypeKind::OPAQUE:
    case TypeKind::INVALID:
      return std::make_unique<dwio::common::ColumnStatistics>(
          numValues, hasNull, std::nullopt, std::nullopt);
  }
  NIMBLE_UNREACHABLE("Unhandled TypeKind in toColumnStatistics.");
}

// Returns true for types whose chunk bounds toColumnStatistics() populates and
// testFilter() evaluates as a [min, max] range. Short decimals share
// TypeKind::BIGINT, but testFilter() skips decimal pruning.
bool hasRangeBounds(const velox::Type& type) {
  const auto kind = type.kind();
  return !type.isDecimal() &&
      (kind == TypeKind::TINYINT || kind == TypeKind::SMALLINT ||
       kind == TypeKind::INTEGER || kind == TypeKind::BIGINT ||
       kind == TypeKind::REAL || kind == TypeKind::DOUBLE ||
       kind == TypeKind::VARCHAR);
}

using ChunkBounds = std::pair<ChunkStatValue, ChunkStatValue>;

// Locates a chunk that has values and stored bounds.
struct BoundedChunk {
  uint32_t chunkIndex;
  RowRange rows;
};

// Tests a filter on runs of a stream's chunks with bounds, which the writer
// recorded as sorted, rising or falling. A run's values then lie between the
// smaller of its end chunks' mins and the larger of their maxes, so a test
// reads the bounds of the run's first and last chunks only.
class SortedChunkFilter {
 public:
  // Reads the bounds of the first and last of 'chunks', which every search
  // test uses. 'chunks' must not be empty. Counts the chunks whose bounds it
  // reads in 'numChunkBoundReads'.
  SortedChunkFilter(
      const index::StreamIndex& streamIndex,
      const common::Filter& filter,
      const TypePtr& columnType,
      const std::vector<BoundedChunk>& chunks,
      uint64_t& numChunkBoundReads)
      : streamIndex_{streamIndex},
        filter_{filter},
        columnType_{columnType},
        chunks_{chunks},
        numChunkBoundReads_{numChunkBoundReads},
        firstBounds_{readChunkBounds(0)},
        lastBounds_{
            chunks.size() == 1
                ? firstBounds_
                : readChunkBounds(static_cast<uint32_t>(chunks.size() - 1))} {}

  // Returns the number of chunks with bounds.
  uint32_t numChunks() const {
    return static_cast<uint32_t>(chunks_.size());
  }

  // Returns whether a value of chunks 'first' through 'last' could pass
  // 'filter_'. Indexes are into the chunks with bounds.
  bool couldPass(uint32_t first, uint32_t last) {
    std::optional<ChunkBounds> readFirst;
    std::optional<ChunkBounds> readLast;
    const auto& firstBounds = boundsOf(first, readFirst);
    const auto& lastBounds =
        last == first ? firstBounds : boundsOf(last, readLast);
    const auto numRows =
        chunks_[last].rows.endRow - chunks_[first].rows.startRow;
    const auto stats = toColumnStatistics(
        ChunkBounds{
            std::min(firstBounds.first, lastBounds.first),
            std::max(firstBounds.second, lastBounds.second)},
        /*nullCount=*/std::nullopt,
        numRows,
        columnType_->kind());
    return stats == nullptr ||
        common::testFilter(&filter_, stats.get(), numRows, columnType_);
  }

 private:
  // Reads the stored bounds of chunk 'chunk'.
  ChunkBounds readChunkBounds(uint32_t chunk) {
    ++numChunkBoundReads_;
    return streamIndex_.chunkBounds(chunks_[chunk].chunkIndex).value();
  }

  // Returns the bounds of chunk 'chunk': the kept ones of the first or last
  // chunk, or ones read into 'storage'.
  const ChunkBounds& boundsOf(
      uint32_t chunk,
      std::optional<ChunkBounds>& storage) {
    if (chunk == 0) {
      return firstBounds_;
    }
    if (chunk + 1 == chunks_.size()) {
      return lastBounds_;
    }
    storage = readChunkBounds(chunk);
    return *storage;
  }

  const index::StreamIndex& streamIndex_;
  const common::Filter& filter_;
  const TypePtr& columnType_;

  // Chunks with bounds, in stream order.
  const std::vector<BoundedChunk>& chunks_;
  uint64_t& numChunkBoundReads_;

  // Bounds of the first and last of 'chunks_'.
  const ChunkBounds firstBounds_;
  const ChunkBounds lastBounds_;
};

// Prunes the chunks of a stream with binary searches, when the writer recorded
// that the stream's bounds in this stripe are sorted and 'filter' passes a
// single range of values. Finds the run of chunks that could pass
// (findPassingChunkRun()) and skips every bounded chunk outside it. For
// example, with chunk bounds [1, 3], [4, 6], [7, 9], [10, 12] and "value >= 8",
// the tests [1, 12], [1, 3], [1, 9] and [1, 6] find that chunk 2 is the first
// that could pass, and [10, 12] that the run reaches the last chunk, so chunks
// 0 and 1 are skipped.
//
// Searches only when there are at least kMinChunksForBinarySearch bounded
// chunks, so binary search always takes fewer tests than testing each chunk.
// Requires a filter that rejects nulls, so all-null chunks are ruled out.
// Chunks with values but no stored bounds are always read. Returns the number
// of chunks whose bounds were read, or std::nullopt when the caller must test
// each chunk.
std::optional<uint64_t> tryPruneSortedChunks(
    const index::StreamIndex& streamIndex,
    const common::Filter& filter,
    const TypePtr& columnType,
    std::vector<RowRange>& ranges) {
  const auto chunkBoundaryOrder = streamIndex.chunkBoundaryOrder();
  if (!chunkBoundaryOrder.has_value() ||
      *chunkBoundaryOrder == index::ChunkBoundaryOrder::kUnordered ||
      filter.testNull() || !hasRangeBounds(*columnType) ||
      !isSingleRangeFilter(filter)) {
    return std::nullopt;
  }
  const auto [startChunk, endChunk] = streamIndex.chunkRange();
  if (endChunk - startChunk < kMinChunksForBinarySearch) {
    return std::nullopt;
  }
  std::vector<BoundedChunk> chunks;
  std::vector<RowRange> allNullRanges;
  uint32_t startRow{0};
  for (uint32_t chunkIndex = startChunk; chunkIndex < endChunk; ++chunkIndex) {
    const uint32_t endRow = streamIndex.chunkEndRow(chunkIndex);
    NIMBLE_CHECK_FILE_GT(
        endRow, startRow, "Chunk rows must be strictly increasing.");
    const RowRange rows{startRow, endRow};
    startRow = endRow;
    if (streamIndex.chunkNullCount(chunkIndex) == rows.numRows()) {
      allNullRanges.push_back(rows);
    } else if (streamIndex.hasChunkBounds(chunkIndex)) {
      chunks.push_back({chunkIndex, rows});
    }
  }
  if (chunks.size() < kMinChunksForBinarySearch) {
    return std::nullopt;
  }
  ranges.insert(ranges.end(), allNullRanges.begin(), allNullRanges.end());

  uint64_t numChunkBoundReads{0};
  SortedChunkFilter chunkFilter{
      streamIndex, filter, columnType, chunks, numChunkBoundReads};
  const auto run = findPassingChunkRun(
      chunkFilter.numChunks(), [&chunkFilter](uint32_t first, uint32_t last) {
        return chunkFilter.couldPass(first, last);
      });
  if (!run.has_value()) {
    for (const auto& chunk : chunks) {
      ranges.push_back(chunk.rows);
    }
    return numChunkBoundReads;
  }
  for (uint32_t i = 0; i < run->first; ++i) {
    ranges.push_back(chunks[i].rows);
  }
  for (uint32_t i = run->second + 1; i < chunks.size(); ++i) {
    ranges.push_back(chunks[i].rows);
  }
  return numChunkBoundReads;
}

} // namespace

uint64_t ChunkPruner::addPrunedRanges(
    const index::StreamIndex& streamIndex,
    const common::Filter* filter,
    const TypePtr& columnType,
    uint32_t numStripeRows,
    std::vector<RowRange>& ranges) {
  const auto numStreamRows = streamIndex.rowCount();
  if (numStreamRows < numStripeRows) {
    // Top-level nulls may compact child streams. Their row coordinates cannot
    // be mapped to stripe rows without decoding the root null stream.
    return 0;
  }
  NIMBLE_CHECK_FILE_EQ(
      numStreamRows, numStripeRows, "Chunk rows exceed the stripe row count.");
  const auto [startChunk, endChunk] = streamIndex.chunkRange();
  NIMBLE_CHECK_FILE_LE(
      endChunk - startChunk,
      numStripeRows,
      "Chunk count exceeds stripe row count.");
  if (const auto numChunkBoundReads =
          tryPruneSortedChunks(streamIndex, *filter, columnType, ranges);
      numChunkBoundReads.has_value()) {
    return *numChunkBoundReads;
  }
  uint32_t startRow{0};
  for (uint32_t chunkIndex = startChunk; chunkIndex < endChunk; ++chunkIndex) {
    const uint32_t endRow = streamIndex.chunkEndRow(chunkIndex);
    NIMBLE_CHECK_FILE_GT(
        endRow, startRow, "Chunk rows must be strictly increasing.");
    auto stats = toColumnStatistics(
        streamIndex.chunkBounds(chunkIndex),
        streamIndex.chunkNullCount(chunkIndex),
        endRow - startRow,
        columnType->kind());
    if (stats != nullptr &&
        !common::testFilter(
            filter, stats.get(), endRow - startRow, columnType)) {
      ranges.emplace_back(startRow, endRow);
    }
    startRow = endRow;
  }
  return endChunk - startChunk;
}

void ChunkPruner::mergeRanges(std::vector<RowRange>& ranges) {
  if (ranges.empty()) {
    return;
  }
  std::sort(ranges.begin(), ranges.end(), [](const auto& lhs, const auto& rhs) {
    return lhs.startRow != rhs.startRow ? lhs.startRow < rhs.startRow
                                        : lhs.endRow < rhs.endRow;
  });
  size_t outputIndex{0};
  for (size_t inputIndex = 1; inputIndex < ranges.size(); ++inputIndex) {
    if (ranges[inputIndex].startRow <= ranges[outputIndex].endRow) {
      ranges[outputIndex].endRow =
          std::max(ranges[outputIndex].endRow, ranges[inputIndex].endRow);
    } else {
      ranges[++outputIndex] = ranges[inputIndex];
    }
  }
  ranges.resize(outputIndex + 1);
}

} // namespace facebook::nimble
