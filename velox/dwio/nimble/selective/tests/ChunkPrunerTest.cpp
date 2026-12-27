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

#include <fmt/format.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <optional>
#include <ostream>
#include <string>
#include <utility>
#include <vector>

#include "velox/dwio/nimble/common/Exceptions.h"
#include "velox/dwio/nimble/common/RowRange.h"
#include "velox/dwio/nimble/index/ChunkStatsGroup.h"
#include "velox/dwio/nimble/index/IndexFilter.h"
#include "velox/dwio/nimble/index/IndexTypes.h"
#include "velox/dwio/nimble/tablet/Chunk.h"
#include "velox/type/Filter.h"
#include "velox/type/Type.h"

namespace facebook::nimble {

// Prints a RowRange in test failure messages. gtest finds it by
// argument-dependent lookup, so it is in the namespace of RowRange.
void PrintTo(const RowRange& range, std::ostream* os) {
  *os << range.toString();
}

namespace {

using ChunkBounds = std::pair<ChunkStatValue, ChunkStatValue>;

// Number of rows in each chunk that the tests build.
constexpr uint32_t kRowsPerChunk{10};

// Describes one chunk of a TestStreamIndex.
struct TestChunk {
  // Number of rows in the chunk.
  uint32_t numRows;
  // Number of null rows, or std::nullopt when the index omits it.
  std::optional<uint32_t> nullCount;
  // Smallest and largest value of the chunk, or std::nullopt when the index
  // stores no bounds for it.
  std::optional<ChunkBounds> bounds;
};

// Returns a chunk without nulls whose values span [min, max].
TestChunk boundedChunk(int64_t min, int64_t max) {
  return {kRowsPerChunk, /*nullCount=*/0, ChunkBounds{min, max}};
}

// Returns 'numChunks' chunks whose values rise: chunk i holds the values
// 10 * i through 10 * i + 9.
std::vector<TestChunk> risingChunks(uint32_t numChunks) {
  std::vector<TestChunk> chunks;
  chunks.reserve(numChunks);
  for (int64_t i = 0; i < numChunks; ++i) {
    chunks.emplace_back(boundedChunk(10 * i, 10 * i + 9));
  }
  return chunks;
}

// Returns the exclusive end row of each of 'chunks'.
std::vector<uint32_t> endRowsOf(const std::vector<TestChunk>& chunks) {
  std::vector<uint32_t> endRows;
  endRows.reserve(chunks.size());
  uint32_t endRow{0};
  for (const auto& chunk : chunks) {
    endRow += chunk.numRows;
    endRows.emplace_back(endRow);
  }
  return endRows;
}

// Serves the chunk index of one stream from memory, and counts the chunks
// whose bounds ChunkPruner reads.
class TestStreamIndex : public index::StreamIndex {
 public:
  TestStreamIndex(
      std::vector<TestChunk> chunks,
      std::optional<index::ChunkBoundaryOrder> boundaryOrder)
      : index::StreamIndex{/*streamId=*/0},
        chunks_{std::move(chunks)},
        endRows_{endRowsOf(chunks_)},
        boundaryOrder_{boundaryOrder} {}

  index::ChunkLocation lookupChunk(uint32_t /*rowId*/) const override {
    NIMBLE_UNREACHABLE("ChunkPruner does not look up chunks by row.");
  }

  std::optional<uint32_t> chunkNullCount(uint32_t chunkIndex) const override {
    return chunks_.at(chunkIndex).nullCount;
  }

  uint32_t rowCount() const override {
    return endRows_.empty() ? 0 : endRows_.back();
  }

  std::pair<uint32_t, uint32_t> chunkRange() const override {
    return {0, static_cast<uint32_t>(chunks_.size())};
  }

  uint32_t chunkEndRow(uint32_t chunkIndex) const override {
    return endRows_.at(chunkIndex);
  }

  std::optional<ChunkBounds> chunkBounds(uint32_t chunkIndex) const override {
    ++numBoundReads_;
    return chunks_.at(chunkIndex).bounds;
  }

  bool hasChunkBounds(uint32_t chunkIndex) const override {
    return chunks_.at(chunkIndex).bounds.has_value();
  }

  std::optional<index::ChunkBoundaryOrder> chunkBoundaryOrder() const override {
    return boundaryOrder_;
  }

  // Returns how many times chunkBounds() ran.
  uint64_t numBoundReads() const {
    return numBoundReads_;
  }

 private:
  // Chunks of the stream, in row order.
  const std::vector<TestChunk> chunks_;
  // Exclusive end row of each chunk.
  const std::vector<uint32_t> endRows_;
  // Order of the chunk bounds that the index reports.
  const std::optional<index::ChunkBoundaryOrder> boundaryOrder_;

  // Number of chunkBounds() calls.
  mutable uint64_t numBoundReads_{0};
};

TEST(ChunkPrunerTest, mergeRanges) {
  {
    // Overlapping [0, 10) and [5, 12) merge, and so does the adjacent
    // [12, 15). The input does not need to be sorted.
    std::vector<RowRange> ranges{
        {40, 50}, {0, 10}, {12, 15}, {5, 12}, {20, 30}};
    ChunkPruner::mergeRanges(ranges);
    EXPECT_THAT(
        ranges,
        testing::ElementsAre(
            RowRange(0, 15), RowRange(20, 30), RowRange(40, 50)));
  }
  {
    std::vector<RowRange> ranges;
    ChunkPruner::mergeRanges(ranges);
    EXPECT_THAT(ranges, testing::IsEmpty());
  }
}

TEST(ChunkPrunerTest, prunesChunksTheFilterRejects) {
  const TestStreamIndex streamIndex{
      {boundedChunk(1, 3),
       boundedChunk(4, 9),
       {kRowsPerChunk, /*nullCount=*/kRowsPerChunk, /*bounds=*/std::nullopt},
       {kRowsPerChunk, /*nullCount=*/0, /*bounds=*/std::nullopt},
       boundedChunk(20, 30)},
      index::ChunkBoundaryOrder::kUnordered};
  const velox::common::BigintRange filter{5, 8, /*nullAllowed=*/false};
  std::vector<RowRange> ranges;
  const auto numChunkBoundReads = ChunkPruner::addPrunedRanges(
      streamIndex, &filter, velox::BIGINT(), streamIndex.rowCount(), ranges);

  // The values 1 to 3 and 20 to 30 fail the filter, and so do the nulls of the
  // all-null chunk. The chunk without bounds may hold values that pass.
  EXPECT_THAT(
      ranges,
      testing::ElementsAre(
          RowRange(0, 10), RowRange(20, 30), RowRange(40, 50)));
  EXPECT_EQ(numChunkBoundReads, uint64_t{5});
  EXPECT_EQ(streamIndex.numBoundReads(), numChunkBoundReads);
}

TEST(ChunkPrunerTest, skipsCompactedStreams) {
  // The stream has fewer rows than the stripe, as when nulls above its column
  // compact it. Its rows are then not stripe rows, so nothing is pruned.
  const TestStreamIndex streamIndex{
      {boundedChunk(1, 3), boundedChunk(20, 30)},
      index::ChunkBoundaryOrder::kUnordered};
  const velox::common::BigintRange filter{5, 8, /*nullAllowed=*/false};
  std::vector<RowRange> ranges;
  EXPECT_EQ(
      ChunkPruner::addPrunedRanges(
          streamIndex,
          &filter,
          velox::BIGINT(),
          streamIndex.rowCount() + 1,
          ranges),
      uint64_t{0});
  EXPECT_THAT(ranges, testing::IsEmpty());
  EXPECT_EQ(streamIndex.numBoundReads(), uint64_t{0});
}

TEST(ChunkPrunerTest, searchesSortedChunks) {
  constexpr uint32_t kNumSortedChunks{kMinChunksForBinarySearch + 4};
  auto chunks = risingChunks(kNumSortedChunks);
  // An all-null chunk is pruned without a search. A chunk with values but no
  // bounds is never pruned.
  chunks.push_back(
      {kRowsPerChunk, /*nullCount=*/kRowsPerChunk, /*bounds=*/std::nullopt});
  chunks.push_back({kRowsPerChunk, /*nullCount=*/0, /*bounds=*/std::nullopt});
  const TestStreamIndex streamIndex{
      std::move(chunks), index::ChunkBoundaryOrder::kAscending};

  // The values 55 to 74 lie in sorted chunks 5 to 7 only.
  const velox::common::BigintRange filter{55, 74, /*nullAllowed=*/false};
  std::vector<RowRange> ranges;
  const auto numChunkBoundReads = ChunkPruner::addPrunedRanges(
      streamIndex, &filter, velox::BIGINT(), streamIndex.rowCount(), ranges);
  ChunkPruner::mergeRanges(ranges);

  const uint32_t allNullChunkEnd{kRowsPerChunk * (kNumSortedChunks + 1)};
  EXPECT_THAT(
      ranges,
      testing::ElementsAre(RowRange(0, 50), RowRange(80, allNullChunkEnd)));
  // The search reads the bounds of fewer chunks than testing each one would.
  EXPECT_EQ(streamIndex.numBoundReads(), numChunkBoundReads);
  EXPECT_LT(numChunkBoundReads, kNumSortedChunks);
}

TEST(ChunkPrunerTest, testsEachChunkWithoutSearch) {
  struct TestParam {
    std::string testName;
    std::optional<index::ChunkBoundaryOrder> boundaryOrder;
    uint32_t numChunks;
    bool nullAllowed;

    std::string debugString() const {
      return fmt::format(
          "{}, numChunks {}, nullAllowed {}", testName, numChunks, nullAllowed);
    }
  };
  const std::vector<TestParam> testSettings{
      {"no recorded order", std::nullopt, kMinChunksForBinarySearch, false},
      {"unordered bounds",
       index::ChunkBoundaryOrder::kUnordered,
       kMinChunksForBinarySearch,
       false},
      {"filter passes nulls",
       index::ChunkBoundaryOrder::kAscending,
       kMinChunksForBinarySearch,
       true},
      {"too few chunks",
       index::ChunkBoundaryOrder::kAscending,
       kMinChunksForBinarySearch - 1,
       false},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    const TestStreamIndex streamIndex{
        risingChunks(testData.numChunks), testData.boundaryOrder};
    const velox::common::BigintRange filter{55, 74, testData.nullAllowed};
    std::vector<RowRange> ranges;
    const auto numChunkBoundReads = ChunkPruner::addPrunedRanges(
        streamIndex, &filter, velox::BIGINT(), streamIndex.rowCount(), ranges);
    ChunkPruner::mergeRanges(ranges);

    // Each chunk is tested alone, and still pruned when it cannot pass.
    EXPECT_THAT(
        ranges,
        testing::ElementsAre(
            RowRange(0, 50), RowRange(80, streamIndex.rowCount())));
    EXPECT_EQ(numChunkBoundReads, testData.numChunks);
    EXPECT_EQ(streamIndex.numBoundReads(), numChunkBoundReads);
  }
}

} // namespace
} // namespace facebook::nimble
