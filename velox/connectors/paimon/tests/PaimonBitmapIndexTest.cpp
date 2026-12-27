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
#include "velox/connectors/paimon/PaimonBitmapIndex.h"

#include <folly/String.h>
#include <gtest/gtest.h>

#include <bit>
#include <limits>
#include <memory>
#include <numeric>
#include <string>
#include <string_view>
#include <vector>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::connector::paimon {
namespace {

using FileIndex = PaimonInsertTableHandle::WriteOptions::FileIndex;

// The default 'index-block-size' option of version 2.
constexpr int64_t kBlockSize{16 << 10};

// Paimon Java 1.4.1's BitmapFileIndex of version 1 of INTEGER values 1, 2, 1,
// null, 3, null.
constexpr std::string_view kVersion1Bytes{
    "0100000006000000030100000000000000010000001400000002fffffffe0000"
    "0003fffffffb3a300000010000000000010010000000030005003a3000000100"
    "0000000001001000000000000200"};

// The expected bytes are those of Paimon Java 1.4.1's BitmapFileIndex of the
// same values.
class PaimonBitmapIndexTest : public testing::Test,
                              public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  // Returns a bitmap index of version 'version' of values of 'type', with
  // blocks of at most 'blockSize' bytes for version 2.
  std::unique_ptr<PaimonBitmapIndex>
  makeIndex(const TypePtr& type, int32_t version, int64_t blockSize) {
    return std::make_unique<PaimonBitmapIndex>(
        FileIndex{
            .kind = FileIndex::Kind::kBitmap,
            .bitmapVersion = version,
            .bitmapIndexBlockSize = blockSize},
        *type,
        /*timestampPrecision=*/0,
        "c",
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

TEST_F(PaimonBitmapIndexTest, javaBytes) {
  struct TestParam {
    std::string testName;
    VectorPtr values;
    int32_t version;
    int64_t blockSize;
    std::string expected;

    std::string debugString() const {
      return testName;
    }
  };
  const auto integers =
      makeNullableFlatVector<int32_t>({1, 2, 1, std::nullopt, 3, std::nullopt});
  const auto oneNull = makeNullableFlatVector<int32_t>({5, std::nullopt, 5});
  const auto strings =
      makeNullableFlatVector<std::string>({"b", "a", std::nullopt, "b", "ccc"});
  // Java tells -0.0 from 0.0, but not NaNs apart, and writes the bits of its
  // canonical NaN for a NaN with other bits.
  const auto doubles = makeFlatVector<double>({
      0.0,
      -0.0,
      std::bit_cast<double>(uint64_t{0x7ff8'0000'0000'0001}),
      std::numeric_limits<double>::quiet_NaN(),
      0.0,
  });
  const auto noValues = makeFlatVector<int32_t>(std::vector<int32_t>{});
  const std::vector<TestParam> testSettings{
      {"version 1", integers, 1, kBlockSize, std::string(kVersion1Bytes)},
      {"version 2",
       integers,
       2,
       kBlockSize,
       "0200000006000000030100000000000000140000000100000001000000000000"
       "00280000000300000001000000140000001400000002fffffffeffffffff0000"
       "0003fffffffbffffffff3a300000010000000000010010000000030005003a30"
       "000001000000000001001000000000000200"},
      // The meta holds the row of a single null as -1 - row, as it holds the
      // row of a value of one row.
      {"version 1, one null",
       oneNull,
       1,
       kBlockSize,
       "01000000030000000101fffffffe00000005000000003a300000010000000000"
       "01001000000000000200"},
      {"version 2, one null",
       oneNull,
       2,
       kBlockSize,
       "02000000030000000101fffffffe000000120000000100000005000000000000"
       "0010000000010000000500000000000000143a30000001000000000001001000"
       "000000000200"},
      // A block of 28 bytes holds its number of entries and two entries of 12
      // bytes: a value, an offset and a length.
      {"version 2, blocks",
       makeFlatVector<int32_t>({4, 3, 2, 1, 4}),
       2,
       28,
       "02000000050000000400000000020000000100000000000000030000001c0000"
       "00380000000200000001fffffffcffffffff00000002fffffffdffffffff0000"
       "000200000003fffffffeffffffff0000000400000000000000143a3000000100"
       "0000000001001000000000000400"},
      {"version 1, strings",
       strings,
       1,
       kBlockSize,
       "01000000050000000301fffffffd0000000161fffffffe00000003636363ffff"
       "fffb0000000162000000003a30000001000000000001001000000000000300"},
      {"version 2, strings",
       strings,
       2,
       kBlockSize,
       "02000000050000000301fffffffd000000120000000100000001610000000000"
       "00002d000000030000000161fffffffeffffffff000000016200000000000000"
       "1400000003636363fffffffbffffffff3a300000010000000000010010000000"
       "00000300"},
      {"version 1, doubles",
       doubles,
       1,
       kBlockSize,
       "010000000500000003008000000000000000fffffffe00000000000000000000"
       "00007ff8000000000000000000143a3000000100000000000100100000000000"
       "04003a30000001000000000001001000000002000300"},
      {"version 2, doubles",
       doubles,
       2,
       kBlockSize,
       "0200000005000000030000000001800000000000000000000000000000340000"
       "00038000000000000000fffffffeffffffff0000000000000000000000000000"
       "00147ff800000000000000000014000000143a30000001000000000001001000"
       "0000000004003a30000001000000000001001000000002000300"},
      {"version 1, no values", noValues, 1, kBlockSize, "01000000000000000000"},
      {"version 2, no values",
       noValues,
       2,
       kBlockSize,
       "020000000000000000000000000000000000"},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    auto index = makeIndex(
        testData.values->type(), testData.version, testData.blockSize);
    EXPECT_EQ(serialize(*index, testData.values), testData.expected);
  }
}

TEST_F(PaimonBitmapIndexTest, hashMapResize) {
  // Version 1 lists the values in the order of Java's HashMap of them. 16 and
  // 0 share the first of 16 bins, where computeIfAbsent puts 0 before 16. A
  // HashMap of 16 bins holds up to 12 keys, and resizes at the start of the
  // lookup after it holds more: the lookup of a 14th row resizes the map of 13
  // keys to 32 bins, which moves 16 to its own bin after that of 11.
  std::vector<int32_t> values{16};
  for (int32_t value = 0; value < 12; ++value) {
    values.push_back(value);
  }
  {
    auto index = makeIndex(INTEGER(), /*version=*/1, kBlockSize);
    EXPECT_EQ(
        serialize(*index, makeFlatVector<int32_t>(values)),
        "010000000d0000000d0000000000fffffffe00000010ffffffff00000001ffff"
        "fffd00000002fffffffc00000003fffffffb00000004fffffffa00000005ffff"
        "fff900000006fffffff800000007fffffff700000008fffffff600000009ffff"
        "fff50000000afffffff40000000bfffffff3");
  }
  values.push_back(0);
  {
    auto index = makeIndex(INTEGER(), /*version=*/1, kBlockSize);
    EXPECT_EQ(
        serialize(*index, makeFlatVector<int32_t>(values)),
        "010000000e0000000d00000000000000000000000001fffffffd00000002ffff"
        "fffc00000003fffffffb00000004fffffffa00000005fffffff900000006ffff"
        "fff800000007fffffff700000008fffffff600000009fffffff50000000affff"
        "fff40000000bfffffff300000010ffffffff3a30000001000000000001001000"
        "000001000d00");
  }
}

TEST_F(PaimonBitmapIndexTest, batches) {
  // Rows added in several calls, with nulls of kNullRow, make the index of the
  // rows added at once: 1, 2, 1, null, 3, null.
  auto index = makeIndex(INTEGER(), /*version=*/1, kBlockSize);
  add(*index,
      makeFlatVector<int32_t>({1, 2, 1}),
      {0, 1, 2, PaimonColumnIndex::kNullRow});
  add(*index, makeFlatVector<int32_t>(std::vector<int32_t>{}), {});
  add(*index, makeFlatVector<int32_t>({3}), {0, PaimonColumnIndex::kNullRow});
  EXPECT_EQ(folly::hexlify(index->serialize()), kVersion1Bytes);
}

TEST_F(PaimonBitmapIndexTest, entryOverBlockSize) {
  // The entry of 'apple' takes 4 + 5 bytes of the string, then its offset and
  // length, more than a block of 16 bytes holds after its number of entries.
  // Paimon Java fails such writes too.
  auto index = makeIndex(VARCHAR(), /*version=*/2, /*blockSize=*/16);
  VELOX_ASSERT_THROW(
      serialize(*index, makeFlatVector<std::string>({"apple"})),
      "Paimon bitmap index must have an 'index-block-size' that fits each entry: c");
}

} // namespace
} // namespace facebook::velox::connector::paimon
