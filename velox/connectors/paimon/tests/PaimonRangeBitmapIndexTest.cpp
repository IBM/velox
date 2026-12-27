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
#include "velox/connectors/paimon/PaimonRangeBitmapIndex.h"

#include <fmt/format.h>
#include <folly/String.h>
#include <gtest/gtest.h>

#include <bit>
#include <limits>
#include <memory>
#include <numeric>
#include <string>
#include <string_view>
#include <vector>

#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::connector::paimon {
namespace {

using FileIndex = PaimonInsertTableHandle::WriteOptions::FileIndex;

// The default 'chunk-size' option of values other than BOOLEAN, TINYINT and
// SMALLINT.
constexpr int32_t kChunkSize{16 << 10};

// Paimon Java 1.4.1's RangeBitmapFileIndex of INTEGER values 3, 1, null, 3, 2.
constexpr std::string_view kIntegerBytes{
    "000000150100000005000000030000000100000003000000360000000d010000"
    "0001000000040000001900000000010000000100000000000000000000000200"
    "0000080000000400000002000000030000001a01020000001800000010000000"
    "000000001200000012000000143a300000010000000000030010000000000001"
    "00030004003a30000001000000000000001000000004003a3000000100000000"
    "0001001000000000000300"};

// The expected bytes are those of Paimon Java 1.4.1's RangeBitmapFileIndex of
// the same values.
class PaimonRangeBitmapIndexTest : public testing::Test,
                                   public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  // Returns a range-bitmap index of values of 'type', of Paimon precision
  // 'timestampPrecision' for TIMESTAMP values, whose chunks hold at most
  // 'chunkSize' bytes of values after their first.
  std::unique_ptr<PaimonRangeBitmapIndex> makeIndex(
      const TypePtr& type,
      int32_t timestampPrecision,
      int32_t chunkSize) {
    return std::make_unique<PaimonRangeBitmapIndex>(
        FileIndex{
            .kind = FileIndex::Kind::kRangeBitmap,
            .rangeBitmapChunkSize = chunkSize},
        *type,
        timestampPrecision,
        pool());
  }

  // Adds 'rows' of 'values' to 'index'.
  static void add(
      PaimonColumnIndex& index,
      const VectorPtr& values,
      const std::vector<vector_size_t>& rows) {
    const DecodedVector decoded(*values);
    index.add(decoded, rows);
  }

  // Adds the rows of 'values' to 'index', and returns the index in hex.
  static std::string serialize(
      PaimonColumnIndex& index,
      const VectorPtr& values) {
    std::vector<vector_size_t> rows(values->size());
    std::iota(rows.begin(), rows.end(), 0);
    add(index, values, rows);
    return folly::hexlify(index.serialize());
  }
};

TEST_F(PaimonRangeBitmapIndexTest, javaBytes) {
  struct TestParam {
    std::string testName;
    VectorPtr values;
    int32_t timestampPrecision;
    int32_t chunkSize;
    std::string expected;

    std::string debugString() const {
      return testName;
    }
  };
  const auto integers =
      makeNullableFlatVector<int32_t>({3, 1, std::nullopt, 3, 2});
  const Timestamp timestamp(1'704'067'200, 123'456'789);
  const std::vector<TestParam> testSettings{
      {"integers", integers, 0, kChunkSize, std::string(kIntegerBytes)},
      // A chunk of 4 bytes holds one value after its first.
      {"integers in chunks of 4 bytes",
       integers,
       0,
       4,
       "0000001501000000050000000300000001000000030000004f0000000d010000"
       "0002000000080000003200000000000000190100000001000000000000000000"
       "0000010000000400000004010000000300000002000000040000000000000000"
       "00000004000000020000001a0102000000180000001000000000000000120000"
       "0012000000143a30000001000000000003001000000000000100030004003a30"
       "000001000000000000001000000004003a300000010000000000010010000000"
       "00000300"},
      // The 'chunk-size' option of TINYINT values is 0 by default, which
      // makes each value start its own chunk.
      {"tinyints",
       makeFlatVector<int8_t>({2, 1, 2}),
       0,
       0,
       "0000000f0100000003000000020102000000450000000d010000000200000008"
       "0000002c00000000000000160101000000000000000000000000000000000000"
       "0001010200000001000000000000000000000000000000010000001201010000"
       "00160000000800000000000000143a3000000100000000000200100000000000"
       "010002003a30000001000000000001001000000000000200"},
      {"strings",
       makeNullableFlatVector<std::string>(
           {"b", "a", std::nullopt, "b", "ccc"}),
       0,
       kChunkSize,
       "0000001901000000050000000300000001610000000363636300000043000000"
       "0d0100000001000000040000001a000000000100000001610000000000000000"
       "00000002000000080000000c0000000000000005000000016200000003636363"
       "0000001a01020000001800000010000000000000001400000014000000123a30"
       "000001000000000003001000000000000100030004003a300000010000000000"
       "010010000000000003003a3000000100000000000000100000000400"},
      // Java sorts -0.0 before 0.0 and NaNs last, and keeps the bits of the
      // first NaN.
      {"doubles",
       makeFlatVector<double>({
           2.5,
           std::bit_cast<double>(uint64_t{0x7ff8'0000'0000'0001}),
           -0.0,
           0.0,
           -1.0,
           std::numeric_limits<double>::quiet_NaN(),
       }),
       0,
       kChunkSize,
       "0000001d010000000600000005bff00000000000007ff8000000000001000000"
       "520000000d0100000001000000040000001d0000000001bff000000000000000"
       "0000000000000000000004000000200000000880000000000000000000000000"
       "00000040040000000000007ff80000000000010000002201030000000f000000"
       "180000000000000014000000140000001400000028000000143b300000010000"
       "05000100000005003a300000010000000000010010000000000002003a300000"
       "010000000000010010000000000003003a300000010000000000010010000000"
       "01000500"},
      // Java indexes timestamps of precision 6 as their microseconds.
      {"timestamps",
       makeNullableFlatVector<Timestamp>(
           {timestamp, std::nullopt, Timestamp(-1, 0), timestamp}),
       6,
       kChunkSize,
       "0000001d010000000400000002fffffffffff0bdc000060dd710230240000000"
       "3a0000000d0100000001000000040000001d0000000001fffffffffff0bdc000"
       "0000000000000000000001000000080000000800060dd7102302400000001201"
       "01000000160000000800000000000000143a3000000100000000000200100000"
       "000000020003003a30000001000000000001001000000000000300"},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    auto index = makeIndex(
        testData.values->type(),
        testData.timestampPrecision,
        testData.chunkSize);
    EXPECT_EQ(serialize(*index, testData.values), testData.expected);
  }
}

TEST_F(PaimonRangeBitmapIndexTest, noValues) {
  // Java makes a slice of each of the 64 bits of the largest code, -1 as a
  // long, when there are no values, and each slice is an empty bitmap.
  constexpr std::string_view kEmptyBitmap{"3a30000000000000"};
  std::string expected{
      // The size of the header, version 1, no rows, no values, and the size
      // of the dictionary.
      "0000000d01000000000000000000000011"
      // The dictionary of no chunks: the size of its header, version 1, and
      // no chunks, chunk offsets or chunk heads.
      "0000000d01000000000000000000000000"
      // The size of the header of the codes, version 1, 64 slices, and the
      // sizes of the bitmap of the rows of values and of the slice starts and
      // sizes.
      "0000020a01400000000800000200"};
  for (int32_t slice = 0; slice < 64; ++slice) {
    expected += fmt::format("{:08x}00000008", slice * 8);
  }
  // The bitmap of the rows of values, then the slices.
  for (int32_t bitmap = 0; bitmap < 65; ++bitmap) {
    expected += kEmptyBitmap;
  }
  auto index = makeIndex(INTEGER(), /*timestampPrecision=*/0, kChunkSize);
  EXPECT_EQ(
      serialize(*index, makeFlatVector<int32_t>(std::vector<int32_t>{})),
      expected);
}

TEST_F(PaimonRangeBitmapIndexTest, batches) {
  // Rows added in several calls, with a null of kNullRow, make the index of
  // the rows added at once: 3, 1, null, 3, 2.
  auto index = makeIndex(INTEGER(), /*timestampPrecision=*/0, kChunkSize);
  add(*index,
      makeFlatVector<int32_t>({3, 1}),
      {0, 1, PaimonColumnIndex::kNullRow});
  add(*index, makeFlatVector<int32_t>(std::vector<int32_t>{}), {});
  add(*index, makeFlatVector<int32_t>({2, 3}), {1, 0});
  EXPECT_EQ(folly::hexlify(index->serialize()), kIntegerBytes);
}

} // namespace
} // namespace facebook::velox::connector::paimon
