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
#include "velox/connectors/paimon/PaimonBsiIndex.h"

#include <fmt/format.h>
#include <folly/String.h>
#include <gtest/gtest.h>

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

// Paimon Java 1.4.1's BitSliceIndexBitmapFileIndex of BIGINT values 5, -3,
// null, 0, 7.
constexpr std::string_view kBigintBytes{
    "01000000050101000000000000000000000000000000073a3000000100000000"
    "00020010000000000003000400000000033a3000000100000000000100100000"
    "00000004003a30000001000000000000001000000004003a3000000100000000"
    "00010010000000000004000101000000000000000000000000000000033a3000"
    "000100000000000000100000000100000000023a300000010000000000000010"
    "00000001003a3000000100000000000000100000000100"};

// The expected bytes are those of Paimon Java 1.4.1's
// BitSliceIndexBitmapFileIndex of the same values.
class PaimonBsiIndexTest : public testing::Test, public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  // Returns a bsi index of values of 'type', of Paimon precision
  // 'timestampPrecision' for TIMESTAMP values.
  std::unique_ptr<PaimonBsiIndex> makeIndex(
      const TypePtr& type,
      int32_t timestampPrecision) {
    return std::make_unique<PaimonBsiIndex>(
        *type, timestampPrecision, "c", pool());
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

TEST_F(PaimonBsiIndexTest, javaBytes) {
  struct TestParam {
    std::string testName;
    VectorPtr values;
    std::string expected;

    std::string debugString() const {
      return testName;
    }
  };
  const std::vector<TestParam> testSettings{
      {"bigints",
       makeNullableFlatVector<int64_t>({5, -3, std::nullopt, 0, 7}),
       std::string(kBigintBytes)},
      // Without negative values, the index has no bit-sliced index of them.
      {"positive bigints",
       makeFlatVector<int64_t>({1, 2, 3}),
       "01000000030101000000000000000000000000000000033a3000000100000000"
       "00020010000000000001000200000000023a3000000100000000000100100000"
       "00000002003a3000000100000000000100100000000100020000"},
      // Without values that are not negative, the index has only the
      // bit-sliced index of the magnitudes of the negative values.
      {"negative bigints",
       makeFlatVector<int64_t>({-1, -2, -3}),
       "0100000003000101000000000000000000000000000000033a30000001000000"
       "0000020010000000000001000200000000023a30000001000000000001001000"
       "0000000002003a30000001000000000001001000000001000200"},
      {"integers",
       makeNullableFlatVector<int32_t>({3, -2, std::nullopt, 1}),
       "01000000040101000000000000000000000000000000033a3000000100000000"
       "0001001000000000000300000000023a30000001000000000001001000000000"
       "0003003a30000001000000000000001000000000000101000000000000000000"
       "000000000000023a3000000100000000000000100000000100000000023a3000"
       "00000000003a3000000100000000000000100000000100"},
      {"nulls",
       makeNullableFlatVector<int64_t>({std::nullopt, std::nullopt}),
       "01000000020000"},
      {"no values",
       makeFlatVector<int64_t>(std::vector<int64_t>{}),
       "01000000000000"},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    auto index = makeIndex(testData.values->type(), /*timestampPrecision=*/0);
    EXPECT_EQ(serialize(*index, testData.values), testData.expected);
  }
}

TEST_F(PaimonBsiIndexTest, timestamps) {
  // Paimon Java indexes a timestamp of precision up to 3 as its milliseconds,
  // and one of a higher precision as its microseconds: its indexes of these
  // timestamps have the bytes of its indexes of those as BIGINT values.
  const auto timestamps = makeNullableFlatVector<Timestamp>(
      {Timestamp(1'704'067'200, 123'456'789), std::nullopt, Timestamp(-1, 0)});
  struct TestParam {
    int32_t precision;
    VectorPtr bigints;

    std::string debugString() const {
      return fmt::format("precision {}", precision);
    }
  };
  const std::vector<TestParam> testSettings{
      {3,
       makeNullableFlatVector<int64_t>(
           {1'704'067'200'123, std::nullopt, -1'000})},
      {6,
       makeNullableFlatVector<int64_t>(
           {1'704'067'200'123'456, std::nullopt, -1'000'000})},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    auto index = makeIndex(TIMESTAMP(), testData.precision);
    auto bigintIndex = makeIndex(BIGINT(), /*timestampPrecision=*/0);
    EXPECT_EQ(
        serialize(*index, timestamps),
        serialize(*bigintIndex, testData.bigints));
  }
}

TEST_F(PaimonBsiIndexTest, decimals) {
  // Paimon Java indexes the unscaled value of a decimal as a long.
  {
    auto index = makeIndex(DECIMAL(10, 2), /*timestampPrecision=*/0);
    EXPECT_EQ(
        serialize(
            *index,
            makeNullableFlatVector<int64_t>(
                {5, -3, std::nullopt, 0, 7}, DECIMAL(10, 2))),
        kBigintBytes);
  }
  {
    auto index = makeIndex(DECIMAL(20, 2), /*timestampPrecision=*/0);
    EXPECT_EQ(
        serialize(
            *index,
            makeNullableFlatVector<int128_t>(
                {5, -3, std::nullopt, 0, 7}, DECIMAL(20, 2))),
        kBigintBytes);
  }
}

TEST_F(PaimonBsiIndexTest, valueOutOfRange) {
  // Paimon Java fails to negate the smallest long, also as the unscaled value
  // of a decimal, and to take the unscaled value of a decimal as a long unless
  // it fits in one.
  constexpr auto kMinBigint = std::numeric_limits<int64_t>::min();
  constexpr auto kMaxBigint = std::numeric_limits<int64_t>::max();
  {
    auto index = makeIndex(BIGINT(), /*timestampPrecision=*/0);
    VELOX_ASSERT_THROW(
        serialize(*index, makeFlatVector<int64_t>({kMinBigint})),
        "Paimon bsi index must not have the smallest BIGINT value: c");
  }
  {
    auto index = makeIndex(DECIMAL(20, 2), /*timestampPrecision=*/0);
    VELOX_ASSERT_THROW(
        serialize(
            *index,
            makeFlatVector<int128_t>({int128_t{kMinBigint}}, DECIMAL(20, 2))),
        "Paimon bsi index must not have the smallest BIGINT value: c");
  }
  for (const auto value :
       {int128_t{kMaxBigint} + 1, int128_t{kMinBigint} - 1}) {
    auto index = makeIndex(DECIMAL(20, 2), /*timestampPrecision=*/0);
    VELOX_ASSERT_THROW(
        serialize(*index, makeFlatVector<int128_t>({value}, DECIMAL(20, 2))),
        "Paimon bsi index must have DECIMAL values whose unscaled values fit "
        "in a BIGINT: c");
  }
}

TEST_F(PaimonBsiIndexTest, batches) {
  // Rows added in several calls, with a null of kNullRow, make the index of
  // the rows added at once: 5, -3, null, 0, 7.
  auto index = makeIndex(BIGINT(), /*timestampPrecision=*/0);
  add(*index,
      makeFlatVector<int64_t>({5, -3}),
      {0, 1, PaimonColumnIndex::kNullRow});
  add(*index, makeFlatVector<int64_t>(std::vector<int64_t>{}), {});
  add(*index, makeFlatVector<int64_t>({7, 0}), {1, 0});
  EXPECT_EQ(folly::hexlify(index->serialize()), kBigintBytes);
}

} // namespace
} // namespace facebook::velox::connector::paimon
