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

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <numeric>
#include <random>
#include <string>

#include "velox/buffer/BufferPool.h"
#include "velox/dwio/nimble/common/tests/GTestUtils.h"
#include "velox/dwio/nimble/encodings/HuffmanEncoding.h"
#include "velox/dwio/nimble/encodings/tests/EncodingViewTestUtils.h"

using namespace facebook;

using HuffmanEncodingViewTest = nimble::test::EncodingViewTest;

TEST_P(HuffmanEncodingViewTest, readsAcrossCheckpoints) {
  nimble::Vector<int32_t> values{pool_.get()};
  values.reserve(1025);
  for (uint32_t row = 0; row < 1025; ++row) {
    values.push_back(row % 13 == 0 ? -7 : static_cast<int32_t>(row % 5));
  }
  expectReads<nimble::HuffmanEncoding<int32_t>>(
      values, {1024, 0, 255, 256, 257, 511, 512, 768});
}

TEST_P(HuffmanEncodingViewTest, readsAllIntegralTypes) {
  expectReads<nimble::HuffmanEncoding<int8_t>>(
      makeVector<int8_t>({-2, -1, 0, 1, 2}), {4, 0, 2});
  expectReads<nimble::HuffmanEncoding<uint8_t>>(
      makeVector<uint8_t>({0, 1, 2, 3, 4}), {3, 1, 4});
  expectReads<nimble::HuffmanEncoding<int16_t>>(
      makeVector<int16_t>({-100, 0, 100, -100}), {3, 2, 0});
  expectReads<nimble::HuffmanEncoding<uint16_t>>(
      makeVector<uint16_t>({0, 100, 1000, 100}), {2, 0, 3});
  expectReads<nimble::HuffmanEncoding<int32_t>>(
      makeVector<int32_t>({-1000, 0, 1000, -1000}), {1, 3, 2});
  expectReads<nimble::HuffmanEncoding<uint32_t>>(
      makeVector<uint32_t>({0, 1000, 100000, 1000}), {2, 1, 0});
  expectReads<nimble::HuffmanEncoding<int64_t>>(
      makeVector<int64_t>({-100000, 0, 100000, -100000}), {3, 0, 2});
  expectReads<nimble::HuffmanEncoding<uint64_t>>(
      makeVector<uint64_t>({0, 100000, 1000000, 100000}), {2, 0, 3});
}

TEST_P(HuffmanEncodingViewTest, concurrent) {
  expectConcurrentReads<nimble::HuffmanEncoding<uint32_t>>(
      randomNarrowUnsigned<uint32_t>(/*seed=*/41),
      randomizedPositions(/*seed=*/42));
}

TEST_P(HuffmanEncodingViewTest, reusesMetadataBuffers) {
  auto values = randomNarrowUnsigned<uint32_t>(/*seed=*/43);
  const auto encoded =
      nimble::test::Encoder<nimble::HuffmanEncoding<uint32_t>>::encode(
          *buffer_, values);
  const std::vector<char> encodedStorage{encoded.begin(), encoded.end()};

  auto decodePool = velox::memory::deprecatedAddDefaultLeafMemoryPool();
  velox::BufferPool bufferPool{velox::BufferPool::kDefaultCapacity};
  const nimble::Encoding::Options options{.bufferPool = &bufferPool};

  auto readAndRelease = [&]() {
    auto view = nimble::createEncodingView(
        {encodedStorage.data(), encodedStorage.size()},
        decodePool.get(),
        options);
    uint32_t value;
    view->readAt(768, &value);
    EXPECT_EQ(value, values[768]);
  };

  readAndRelease();
  const auto numAllocsAfterFirstView = decodePool->stats().numAllocs;
  EXPECT_GT(bufferPool.size(), 0);

  readAndRelease();
  EXPECT_EQ(decodePool->stats().numAllocs, numAllocsAfterFirstView);
}

TEST_P(HuffmanEncodingViewTest, readsShortAndMaxCodeLengthStreams) {
  // Streams shorter than 8 bytes, which every read loads up to their end.
  expectReads<nimble::HuffmanEncoding<uint32_t>>(
      makeVector<uint32_t>({3, 9}), {1, 0});
  expectReads<nimble::HuffmanEncoding<uint32_t>>(
      makeVector<uint32_t>({3, 9, 3}), {2, 0, 1});

  // 4,096 values of the same frequency take codes of kMaxCodeBits.
  nimble::Vector<uint32_t> values{pool_.get()};
  for (uint32_t row = 0;
       row < 2 * nimble::HuffmanEncoding<uint32_t>::kMaxSymbols;
       ++row) {
    values.push_back((row * 2'654'435'761u) % 4'096);
  }
  std::vector<uint32_t> positions(values.size());
  std::iota(positions.begin(), positions.end(), 0);
  expectReads<nimble::HuffmanEncoding<uint32_t>>(values, positions);
}

TEST_P(HuffmanEncodingViewTest, lowerBound) {
  // A sorted run across five checkpoints, then short runs as the values of a
  // trie level ascend within each parent value.
  constexpr uint32_t kSortedRows{1'100};
  std::mt19937 rng{51};
  std::geometric_distribution<uint32_t> skew{0.15};
  nimble::Vector<uint32_t> values{pool_.get()};
  for (uint32_t row = 0; row < kSortedRows; ++row) {
    values.push_back(std::min<uint32_t>(skew(rng), 23));
  }
  std::sort(values.begin(), values.end());
  std::vector<LowerBoundRange> ranges{
      {0, kSortedRows},
      {1, kSortedRows - 1},
      {0, 1},
      {0, 256},
      {255, 257},
      {256, 257},
      {256, 512},
      {255, 513},
      {511, 1'025},
      {1'024, kSortedRows},
      {kSortedRows - 1, kSortedRows},
  };
  std::vector<LowerBoundRange> runRanges;
  const auto runs = sortedRuns<uint32_t>(
      /*seed=*/52, /*numRuns=*/200, /*maxRunRows=*/12, 0, 23, runRanges);
  addSubRanges(/*numRanges=*/1, runRanges);
  for (const auto& range : runRanges) {
    ranges.push_back({range.begin + kSortedRows, range.end + kSortedRows});
  }
  values.insert(values.end(), runs.begin(), runs.end());
  expectLowerBounds<nimble::HuffmanEncoding<uint32_t>>(values, ranges);
}

TEST_P(HuffmanEncodingViewTest, lowerBoundTypes) {
  {
    // Signed values compare by the signed order, not by their physical values.
    std::vector<LowerBoundRange> ranges;
    const auto values = sortedRuns<int32_t>(
        /*seed=*/53, /*numRuns=*/100, /*maxRunRows=*/40, -10, 10, ranges);
    addSubRanges(/*numRanges=*/2, ranges);
    expectLowerBounds<nimble::HuffmanEncoding<int32_t>>(values, ranges);
  }
  {
    std::vector<LowerBoundRange> ranges;
    const auto values = sortedRuns<uint8_t>(
        /*seed=*/54, /*numRuns=*/100, /*maxRunRows=*/40, 250, 255, ranges);
    expectLowerBounds<nimble::HuffmanEncoding<uint8_t>>(values, ranges);
  }
  {
    std::vector<LowerBoundRange> ranges;
    const auto values = sortedRuns<int64_t>(
        /*seed=*/55,
        /*numRuns=*/100,
        /*maxRunRows=*/40,
        std::numeric_limits<int64_t>::min(),
        std::numeric_limits<int64_t>::min() + 6,
        ranges);
    expectLowerBounds<nimble::HuffmanEncoding<int64_t>>(values, ranges);
  }
}

TEST_P(HuffmanEncodingViewTest, lowerBoundTwoSymbolsAndMaxCodeLength) {
  {
    // Two symbols, one of them in a single row, so most ranges hold one.
    nimble::Vector<uint32_t> values{pool_.get()};
    values.push_back(5);
    values.resize(601, 9);
    expectLowerBounds<nimble::HuffmanEncoding<uint32_t>>(
        values, {{0, 601}, {0, 1}, {1, 601}, {255, 513}, {256, 257}});
  }
  {
    // 4,096 distinct values take codes of kMaxCodeBits.
    nimble::Vector<uint32_t> values{pool_.get()};
    for (uint32_t value = 0;
         value < nimble::HuffmanEncoding<uint32_t>::kMaxSymbols;
         ++value) {
      values.push_back(value * 3);
    }
    expectLowerBounds<nimble::HuffmanEncoding<uint32_t>>(
        values,
        {{0, 4'096}, {1, 4'095}, {255, 257}, {256, 1'024}, {4'095, 4'096}});
  }
  {
    // Fibonacci frequencies make a tree deeper than kMaxCodeBits, which the
    // encoder length-limits.
    nimble::Vector<uint32_t> values{pool_.get()};
    uint32_t previous{0};
    uint32_t current{1};
    for (uint32_t value = 0; value < 20; ++value) {
      values.resize(values.size() + current, value);
      const auto next = previous + current;
      previous = current;
      current = next;
    }
    const auto numRows = static_cast<uint32_t>(values.size());
    expectLowerBounds<nimble::HuffmanEncoding<uint32_t>>(
        values, {{0, numRows}, {0, 64}, {255, 257}, {numRows - 300, numRows}});
  }
}

TEST_P(HuffmanEncodingViewTest, rejectsCorruptStreams) {
  const nimble::Encoding::Options options{
      .cacheEncodingView = cacheEncodingView()};
  {
    // Values 0, 0, 1, 2 take code lengths 1, 2, 2. Lengthening the first code
    // to 2 bits leaves a 2-bit lookahead that starts no code, which the bits
    // of row 3 then hold.
    const auto encoded =
        nimble::test::Encoder<nimble::HuffmanEncoding<uint32_t>>::encode(
            *buffer_,
            makeVector<uint32_t>({0, 0, 1, 2}),
            nimble::CompressionType::Uncompressed,
            options);
    std::string corrupt{encoded};
    const auto lengthsOffset =
        nimble::EncodingPrefix::prefixSize(corrupt, /*useVarint=*/false) +
        /*symbol count=*/1 + /*table log=*/1 + 3 * sizeof(uint32_t);
    ASSERT_EQ(corrupt[lengthsOffset], 1);
    corrupt[lengthsOffset] = 2;
    // A view with cacheEncodingView decodes every row when it is created.
    if (cacheEncodingView()) {
      NIMBLE_ASSERT_FILE_THROW(
          nimble::createEncodingView(corrupt, pool_.get(), options),
          "Invalid Huffman code");
    } else {
      auto view = nimble::createEncodingView(corrupt, pool_.get(), options);
      std::array<uint32_t, 4> output{};
      NIMBLE_ASSERT_FILE_THROW(
          view->read(0, 4, output.data()), "Invalid Huffman code");
    }
  }
  {
    // 8 rows of one bit each fill one data byte. A row count of 40 decodes
    // the rows past 7 from the decoder padding.
    const auto encoded =
        nimble::test::Encoder<nimble::HuffmanEncoding<uint32_t>>::encode(
            *buffer_,
            makeVector<uint32_t>({0, 1, 0, 1, 0, 1, 0, 1}),
            nimble::CompressionType::Uncompressed,
            options);
    std::string corrupt{encoded};
    const uint32_t rowCount{40};
    std::memcpy(corrupt.data() + 2, &rowCount, sizeof(rowCount));
    if (cacheEncodingView()) {
      NIMBLE_ASSERT_FILE_THROW(
          nimble::createEncodingView(corrupt, pool_.get(), options),
          "Huffman symbol starts past the end of the stream");
      return;
    }
    auto view = nimble::createEncodingView(corrupt, pool_.get(), options);
    uint32_t value{0};
    view->readAt(7, &value);
    EXPECT_EQ(value, 1);
    NIMBLE_ASSERT_FILE_THROW(
        view->readAt(8, &value),
        "Huffman symbol starts past the end of the stream");
    std::array<uint32_t, 40> output{};
    NIMBLE_ASSERT_FILE_THROW(
        view->read(0, 40, output.data()),
        "Huffman symbol starts past the end of the stream");
  }
}

INSTANTIATE_ENCODING_VIEW_TEST_SUITE(HuffmanEncodingViewTest);
