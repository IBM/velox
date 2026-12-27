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

#include <bit>
#include <cstdint>
#include <limits>
#include <random>
#include <span>
#include <string_view>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/dwio/nimble/encodings/RLEEncoding.h"
#include "velox/dwio/nimble/encodings/tests/EncodingLayoutTestHelper.h"

using namespace facebook;

using RLEEncodingViewTest = nimble::test::EncodingViewTest;

TEST_P(RLEEncodingViewTest, readsRleEncoding) {
  expectReads<nimble::RLEEncoding<int32_t>>(
      makeVector({1, 1, 1, 2, 2, 3, 3, 3, 3, 4}), {9, 0, 4, 5, 8, 2});
}

TEST_P(RLEEncodingViewTest, readsNoRowsOfStrings) {
  const nimble::Encoding::Options options{
      .cacheEncodingView = cacheEncodingView()};
  const auto encoded =
      nimble::test::Encoder<nimble::RLEEncoding<std::string_view>>::encode(
          *buffer_,
          makeVector<std::string_view>({"a", "a", "b", "b", "b", "c"}),
          nimble::CompressionType::Uncompressed,
          options);
  const auto view = nimble::createEncodingView(encoded, pool_.get(), options);
  std::vector<velox::BufferPtr> buffers;
  const auto addStringBuffer = [&](velox::BufferPtr buffer) {
    buffers.emplace_back(std::move(buffer));
  };
  std::string_view output;

  // A read of strings given addStringBuffer reads the value of each run of its
  // rows, so a read of no rows reads no run and passes no buffer.
  {
    EXPECT_EQ(
        view->read(
            std::span<const nimble::RowRange>{},
            /*setNull=*/[](uint32_t) {},
            addStringBuffer,
            &output),
        0);
    EXPECT_THAT(buffers, testing::IsEmpty());
  }
  {
    EXPECT_EQ(
        view->read(
            std::span<const uint32_t>{},
            /*setNull=*/[](uint32_t) {},
            addStringBuffer,
            &output),
        0);
    EXPECT_THAT(buffers, testing::IsEmpty());
  }
}

TEST_P(RLEEncodingViewTest, readsPhysicalNestedDeltaBlockValues) {
  const std::vector<int32_t> values{
      0,
      0,
      1,
      1,
      std::numeric_limits<int32_t>::max(),
      std::numeric_limits<int32_t>::max(),
      std::numeric_limits<int32_t>::min(),
      std::numeric_limits<int32_t>::min(),
      -1,
      -1,
  };
  const nimble::EncodingLayout rleLayout = nimble::RLEEnc{
      .runLengths = nimble::TrivialEnc{},
      .runValues =
          nimble::EncodingLayout{
              nimble::EncodingType::DeltaBlock,
              {},
              nimble::CompressionType::Uncompressed},
  };
  const auto physicalValue = [&](uint32_t row) {
    return std::bit_cast<uint32_t>(values[row]);
  };
  for (const auto useVarint : {false, true}) {
    SCOPED_TRACE(fmt::format("useVarint={}", useVarint));
    const nimble::Encoding::Options options{
        .useVarintRowCount = useVarint,
        .deltaBlockSize = 4,
    };
    auto policy =
        std::make_unique<nimble::ReplayedEncodingSelectionPolicy<int32_t>>(
            rleLayout,
            nimble::CompressionOptions{},
            [](nimble::DataType type)
                -> std::unique_ptr<nimble::EncodingSelectionPolicyBase> {
              UNIQUE_PTR_FACTORY(type, nimble::TrivialNestedPolicy);
            });
    const auto encoded = nimble::EncodingFactory::encode<int32_t>(
        std::move(policy), values, *buffer_, options);

    const char* position =
        encoded.data() + nimble::EncodingPrefix::prefixSize(encoded, useVarint);
    const auto runLengthsSize = nimble::encoding::readUint32(position);
    position += runLengthsSize;
    const std::string_view encodedRunValues{
        position, static_cast<size_t>(encoded.end() - position)};
    EXPECT_EQ(
        nimble::EncodingPrefix::encodingType(encodedRunValues),
        nimble::EncodingType::DeltaBlock);
    EXPECT_EQ(
        nimble::EncodingPrefix::readDataType(encodedRunValues),
        nimble::DataType::Uint32);

    const auto view = nimble::createEncodingView(encoded, pool_.get(), options);
    for (uint32_t row = 0; row < values.size(); ++row) {
      SCOPED_TRACE(fmt::format("row={}", row));
      uint32_t actual;
      view->readAt(row, &actual);
      EXPECT_EQ(actual, physicalValue(row));
    }

    const std::vector<uint32_t> positions{8, 0, 4, 5, 5, 6, 2, 9, 1, 7, 3};
    std::vector<uint32_t> actual(positions.size());
    view->readAt(positions, actual.data());
    std::vector<uint32_t> expected;
    expected.reserve(positions.size());
    for (const auto row : positions) {
      expected.push_back(physicalValue(row));
    }
    EXPECT_EQ(actual, expected);

    actual.resize(4);
    view->read(/*offset=*/4, /*length=*/4, actual.data());
    expected.clear();
    for (uint32_t row = 4; row < 8; ++row) {
      expected.push_back(physicalValue(row));
    }
    EXPECT_EQ(actual, expected);
  }
}

TEST_P(RLEEncodingViewTest, preservesFloatingPointRunValues) {
  expectReads<nimble::RLEEncoding<float>>(
      makeVector<float>({1.0F, 1.0F, -0.0F, -0.0F, 2.5F, 2.5F}), {5, 0, 2, 3});
}

TEST_P(RLEEncodingViewTest, readsRanges) {
  // Runs of 1 to 20 rows are shorter and longer than a vector, and there are
  // more of them than a range read reads at once. Every range that starts or
  // ends near a run end or an end of the view checks that a read writes its
  // rows only.
  const auto test = [&]<typename T>(const std::vector<T>& runValues) {
    std::mt19937 rng{31};
    nimble::Vector<T> values{pool_.get()};
    for (uint32_t run = 0; run < 200; ++run) {
      const uint32_t numRows = run % 3 == 0 ? 1 : 1 + rng() % 20;
      for (uint32_t row = 0; row < numRows; ++row) {
        values.push_back(runValues[run % runValues.size()]);
      }
    }
    const nimble::Encoding::Options options{
        .cacheEncodingView = cacheEncodingView()};
    const auto encoded = nimble::test::Encoder<nimble::RLEEncoding<T>>::encode(
        *buffer_, values, nimble::CompressionType::Uncompressed, options);
    const auto view = nimble::createEncodingView(encoded, pool_.get(), options);
    const auto rowCount = static_cast<uint32_t>(values.size());
    for (uint32_t offset = 0; offset < 40; ++offset) {
      for (uint32_t length = 1; length <= 40; ++length) {
        expectRangeRead(*view, values, offset, length);
      }
      expectRangeRead(*view, values, offset, rowCount - 2 * offset);
      expectRangeRead(*view, values, rowCount - 1 - offset, offset + 1);
    }
  };
  test(std::vector<int8_t>{-1, 0, 1});
  test(std::vector<uint32_t>{7, 0, std::numeric_limits<uint32_t>::max()});
  test(std::vector<int64_t>{-5, 0, std::numeric_limits<int64_t>::min()});
  test(std::vector<double>{-1.5, 0.0, 2.25});
  test(std::vector<std::string_view>{"", "a", "a string of 21 bytes."});
}

TEST_P(RLEEncodingViewTest, lowerBound) {
  // Few distinct values per run of rows make RLE runs of equal values, so the
  // ranges start, end and lie inside RLE runs.
  {
    std::vector<LowerBoundRange> ranges;
    const auto values = sortedRuns<uint32_t>(
        /*seed=*/21, /*numRuns=*/64, /*maxRunRows=*/40, 3, 9, ranges);
    addSubRanges(/*numRanges=*/4, ranges);
    expectLowerBounds<nimble::RLEEncoding<uint32_t>>(values, ranges);
  }
  // Signed values search the physical run values by the signed order.
  {
    std::vector<LowerBoundRange> ranges;
    const auto values = sortedRuns<int32_t>(
        /*seed=*/22, /*numRuns=*/64, /*maxRunRows=*/40, -4, 4, ranges);
    addSubRanges(/*numRanges=*/4, ranges);
    expectLowerBounds<nimble::RLEEncoding<int32_t>>(values, ranges);
  }
  {
    std::vector<LowerBoundRange> ranges;
    const auto values = sortedRuns<uint64_t>(
        /*seed=*/23,
        /*numRuns=*/64,
        /*maxRunRows=*/40,
        std::numeric_limits<uint64_t>::max() - 5,
        std::numeric_limits<uint64_t>::max(),
        ranges);
    expectLowerBounds<nimble::RLEEncoding<uint64_t>>(values, ranges);
  }
}

TEST_P(RLEEncodingViewTest, concurrent) {
  const auto positions = randomizedPositions(/*seed=*/11);

  expectConcurrentReads<nimble::RLEEncoding<int32_t>>(
      randomRleInt32(/*seed=*/12), positions);
  expectConcurrentReads<nimble::RLEEncoding<bool>>(
      randomRleBool(/*seed=*/13), positions);
}

INSTANTIATE_ENCODING_VIEW_TEST_SUITE(RLEEncodingViewTest);
