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

#include "velox/dwio/nimble/encodings/tests/EncodingViewTestUtils.h"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include <fmt/core.h>
#include <gtest/gtest.h>

#include "velox/dwio/nimble/common/tests/GTestUtils.h"
#include "velox/dwio/nimble/encodings/DeltaBlockEncoding.h"
#include "velox/dwio/nimble/encodings/common/EncodingPrefix.h"

using namespace facebook;

using DeltaBlockEncodingViewTest = nimble::test::EncodingViewTest;

TEST_P(DeltaBlockEncodingViewTest, readsDeltaBlockEncoding) {
  nimble::Encoding::Options options;
  options.deltaBlockSize = 4;

  expectReads<nimble::DeltaBlockEncoding<int32_t>>(
      makeVector<int32_t>({-10, -9, -9, -1, 0, 2, 2, 17, 18, 40, 41}),
      {10, 0, 3, 4, 7, 8},
      options);
  expectReads<nimble::DeltaBlockEncoding<uint64_t>>(
      makeVector<uint64_t>({0, 0, 1, 5, 9, 9, 100, 150, 151, 1000}),
      {9, 0, 1, 4, 6, 8},
      options);
}

TEST_P(DeltaBlockEncodingViewTest, readsRangesAcrossBlocks) {
  // Blocks of no deltas, of narrow deltas and of deltas wider than 32 bits.
  nimble::Vector<uint64_t> values{pool_.get()};
  uint64_t value{0};
  for (uint32_t row = 0; row < 600; ++row) {
    value += row < 72 ? 0 : (row < 360 ? row % 5 : (uint64_t{1} << 40) + row);
    values.push_back(value);
  }
  const auto numRows = static_cast<uint32_t>(values.size());
  // A view with cacheEncodingView keeps a checkpoint every 32 rows only for
  // blocks of more than 32 rows that 32 divides.
  for (const uint16_t blockSize : {8, 32, 48, 64, 256}) {
    SCOPED_TRACE(fmt::format("blockSize {}", blockSize));
    nimble::Encoding::Options options;
    options.deltaBlockSize = blockSize;
    options.cacheEncodingView = cacheEncodingView();
    const auto encoded =
        nimble::test::Encoder<nimble::DeltaBlockEncoding<uint64_t>>::encode(
            *buffer_, values, nimble::CompressionType::Uncompressed, options);
    auto view = nimble::createEncodingView(encoded, pool_.get(), options);
    for (const auto& [offset, length] :
         std::vector<std::pair<uint32_t, uint32_t>>{
             {0, numRows},
             {7, 18},
             {5, 3},
             {8, 8},
             {31, 2},
             {33, 70},
             {9, 450},
             {359, 2},
             {numRows - 1, 1},
         }) {
      expectRangeRead(*view, values, offset, length);
    }
    // Reads after, at and before the row that the thread read last.
    for (const uint32_t row : {0u, 1u, 31u, 32u, 63u, 40u, 40u, 599u, 361u}) {
      uint64_t actual{0};
      view->readAt(row, &actual);
      EXPECT_EQ(actual, values[row]) << row;
    }
  }
}

TEST_P(DeltaBlockEncodingViewTest, lowerBound) {
  for (const uint16_t blockSize : {8, 48, 64}) {
    SCOPED_TRACE(fmt::format("blockSize {}", blockSize));
    nimble::Encoding::Options options;
    options.deltaBlockSize = blockSize;
    {
      // One ascending sequence, as the child offsets of a level, with equal
      // values that make blocks of no deltas.
      nimble::Vector<uint32_t> values{pool_.get()};
      std::mt19937 rng{61};
      uint32_t value{0};
      for (uint32_t row = 0; row < 150; ++row) {
        value += row >= 48 && row < 128 ? 0 : rng() % 4;
        values.push_back(value);
      }
      std::vector<LowerBoundRange> ranges{
          {0, 150},
          {1, 149},
          {7, 9},
          {8, 9},
          {8, 16},
          {7, 17},
          {31, 33},
          {32, 64},
          {48, 128},
          {47, 129},
          {149, 150},
      };
      addSubRanges(/*numRanges=*/1, ranges);
      expectLowerBounds<nimble::DeltaBlockEncoding<uint32_t>>(
          values, ranges, options);
    }
    {
      // Sorted runs of whole blocks, whose values restart at each run, so the
      // bases of the blocks of the stream do not ascend, only those inside a
      // run.
      nimble::Vector<int64_t> values{pool_.get()};
      std::vector<LowerBoundRange> ranges;
      std::mt19937 rng{62};
      for (uint32_t run = 0; run < 20; ++run) {
        const auto begin = static_cast<uint32_t>(values.size());
        // The first run is short, as addSubRanges() adds all its ranges.
        const uint32_t numRows = blockSize * (run == 0 ? 2 : 1 + rng() % 4);
        for (uint32_t row = 0; row < numRows; ++row) {
          values.push_back(static_cast<int64_t>(rng() % 50) - 25);
        }
        std::sort(values.begin() + begin, values.end());
        ranges.push_back({begin, static_cast<uint32_t>(values.size())});
        ranges.push_back({begin + 1, static_cast<uint32_t>(values.size()) - 1});
      }
      addSubRanges(/*numRanges=*/1, ranges);
      expectLowerBounds<nimble::DeltaBlockEncoding<int64_t>>(
          values, ranges, options);
    }
  }
}

TEST_P(DeltaBlockEncodingViewTest, concurrent) {
  nimble::Encoding::Options options;
  options.deltaBlockSize = 64;

  nimble::Vector<uint64_t> values{pool_.get()};
  values.reserve(kConcurrentRows);
  uint64_t value{1000};
  for (uint32_t i = 0; i < kConcurrentRows; ++i) {
    value += 1 + (i % 7);
    values.push_back(value);
  }

  expectConcurrentReads<nimble::DeltaBlockEncoding<uint64_t>>(
      values, randomizedPositions(/*seed=*/41), options);
}

TEST_P(DeltaBlockEncodingViewTest, rebindReadsNewValuesAtTheSameAddress) {
  using Encoder = nimble::test::Encoder<nimble::DeltaBlockEncoding<int32_t>>;
  const nimble::Encoding::Options options{
      .cacheEncodingView = cacheEncodingView()};
  // The encodings differ only in their block base, so that the second,
  // written over the first, puts its packed data at the same address.
  const auto first = Encoder::encode(
      *buffer_,
      makeVector<int32_t>({10, 11, 12, 13}),
      nimble::CompressionType::Uncompressed,
      options);
  const auto second = Encoder::encode(
      *buffer_,
      makeVector<int32_t>({20, 21, 22, 23}),
      nimble::CompressionType::Uncompressed,
      options);
  ASSERT_EQ(first.size(), second.size());
  std::string bytes{first};
  auto view = nimble::createEncodingView(bytes, pool_.get(), options);
  // Leaves the third row in the read cache of this thread.
  int32_t value{0};
  view->readAt(2, &value);
  ASSERT_EQ(value, 12);

  std::memcpy(bytes.data(), second.data(), second.size());
  ASSERT_TRUE(view->rebind(bytes, options));
  view->readAt(2, &value);
  EXPECT_EQ(value, 22);
  view->readAt(3, &value);
  EXPECT_EQ(value, 23);
}

TEST_P(DeltaBlockEncodingViewTest, rejectsTruncatedData) {
  nimble::Encoding::Options options;
  options.cacheEncodingView = cacheEncodingView();
  options.deltaBlockSize = 3;
  const auto values = makeVector<uint32_t>({0, 3, 6, 9, 12});
  const auto encoded =
      nimble::test::Encoder<nimble::DeltaBlockEncoding<uint32_t>>::encode(
          *buffer_, values, nimble::CompressionType::Uncompressed, options);
  // Keeps the prefix, the block size, the block count and the two one-byte
  // block bases, and drops the bit widths.
  const auto bitWidthsIndex = nimble::EncodingPrefix::serializedSize(
                                  static_cast<uint32_t>(values.size()),
                                  /*useVarint=*/false) +
      4;
  const std::string truncated{encoded.substr(0, bitWidthsIndex)};
  NIMBLE_ASSERT_FILE_THROW(
      nimble::createEncodingView(truncated, pool_.get(), options),
      "Truncated DeltaBlock bit widths.");
}

INSTANTIATE_ENCODING_VIEW_TEST_SUITE(DeltaBlockEncodingViewTest);
