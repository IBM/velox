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
#include "velox/connectors/paimon/PaimonRowKeys.h"

#include <fmt/format.h>
#include <folly/String.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <bit>
#include <limits>
#include <numeric>
#include <string>
#include <vector>

#include "velox/connectors/paimon/PaimonColumnIndex.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::connector::paimon {
namespace {

constexpr auto kNullKey = PaimonRowKeys::kNullKey;

class PaimonRowKeysTest : public testing::Test, public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  // Adds 'rows' of 'values' to 'keys'.
  static void add(
      PaimonRowKeys& keys,
      const VectorPtr& values,
      const std::vector<vector_size_t>& rows) {
    const DecodedVector decoded(*values);
    keys.add(decoded, rows);
  }

  // Adds the rows of 'values' to 'keys'.
  static void addAll(PaimonRowKeys& keys, const VectorPtr& values) {
    std::vector<vector_size_t> rows(values->size());
    std::iota(rows.begin(), rows.end(), 0);
    add(keys, values, rows);
  }

  // Returns the key of each row of 'keys'.
  static std::vector<uint32_t> rowKeys(const PaimonRowKeys& keys) {
    std::vector<uint32_t> result;
    result.reserve(keys.numRows());
    for (uint32_t row = 0; row < keys.numRows(); ++row) {
      result.push_back(keys.keyOf(row));
    }
    return result;
  }
};

TEST_F(PaimonRowKeysTest, keys) {
  // Keys number the distinct values in the order of their first rows, over
  // the rows of several calls, and give nulls and rows of kNullRow kNullKey.
  PaimonRowKeys keys(*VARCHAR(), /*timestampPrecision=*/0, pool());
  addAll(keys, makeNullableFlatVector<std::string>({"b", "a", std::nullopt}));
  add(keys,
      makeFlatVector<std::string>({"ccc", "b"}),
      {1, PaimonColumnIndex::kNullRow, 0});
  EXPECT_EQ(keys.keyKind(), TypeKind::VARCHAR);
  EXPECT_EQ(keys.numRows(), 6);
  EXPECT_EQ(keys.numKeys(), 3);
  EXPECT_THAT(
      rowKeys(keys), testing::ElementsAre(0, 1, kNullKey, 0, kNullKey, 2));
  EXPECT_EQ(keys.stringKey(0), "b");
  EXPECT_EQ(keys.stringKey(1), "a");
  EXPECT_EQ(keys.stringKey(2), "ccc");
}

TEST_F(PaimonRowKeysTest, javaEquals) {
  // Java's Double.equals() tells -0.0 from 0.0, but not NaNs apart. A key
  // keeps the value of its first row, as Java's HashMap keeps its first key.
  const auto nanBits = uint64_t{0x7ff8'0000'0000'0001};
  PaimonRowKeys keys(*DOUBLE(), /*timestampPrecision=*/0, pool());
  addAll(
      keys,
      makeFlatVector<double>({
          0.0,
          -0.0,
          std::bit_cast<double>(nanBits),
          std::numeric_limits<double>::quiet_NaN(),
          0.0,
      }));
  EXPECT_EQ(keys.numKeys(), 3);
  EXPECT_THAT(rowKeys(keys), testing::ElementsAre(0, 1, 2, 2, 0));
  EXPECT_EQ(std::bit_cast<uint64_t>(keys.doubleKey(1)), uint64_t{1} << 63);
  EXPECT_EQ(std::bit_cast<uint64_t>(keys.doubleKey(2)), nanBits);
}

TEST_F(PaimonRowKeysTest, timestamps) {
  // Timestamps have BIGINT keys: their milliseconds up to precision 3, and
  // their microseconds above.
  const auto values =
      makeFlatVector<Timestamp>({Timestamp(1, 2'345'678), Timestamp(-1, 0)});
  struct TestParam {
    int32_t precision;
    std::vector<int64_t> expected;

    std::string debugString() const {
      return fmt::format("precision {}", precision);
    }
  };
  const std::vector<TestParam> testSettings{
      {3, {1'002, -1'000}},
      {6, {1'002'345, -1'000'000}},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    PaimonRowKeys keys(*TIMESTAMP(), testData.precision, pool());
    addAll(keys, values);
    EXPECT_EQ(keys.keyKind(), TypeKind::BIGINT);
    EXPECT_EQ(
        (std::vector<int64_t>{keys.fixedKey(0), keys.fixedKey(1)}),
        testData.expected);
  }
}

TEST_F(PaimonRowKeysTest, compareKeys) {
  // Keys compare as Java's comparators of their values: doubles with -0.0
  // before 0.0 and NaNs last, and strings by their unsigned bytes.
  PaimonRowKeys doubles(*DOUBLE(), /*timestampPrecision=*/0, pool());
  addAll(
      doubles,
      makeFlatVector<double>(
          {-1.0, -0.0, 0.0, std::numeric_limits<double>::quiet_NaN()}));
  PaimonRowKeys strings(*VARCHAR(), /*timestampPrecision=*/0, pool());
  addAll(strings, makeFlatVector<std::string>({"z", "za", "\xc3\xa9"}));
  for (const auto* keys : {&doubles, &strings}) {
    SCOPED_TRACE(fmt::format("{}", keys->keyKind()));
    for (uint32_t key = 0; key + 1 < keys->numKeys(); ++key) {
      EXPECT_LT(keys->compareKeys(key, key + 1), 0);
      EXPECT_GT(keys->compareKeys(key + 1, key), 0);
      EXPECT_EQ(keys->compareKeys(key, key), 0);
    }
  }
}

TEST_F(PaimonRowKeysTest, appendKey) {
  // appendKey() writes a value as Java's ByteBuffer does: big endian, with the
  // raw bits of a floating-point number, and the size of a string before its
  // bytes. keySize() is the number of those bytes.
  struct TestParam {
    VectorPtr values;
    std::string expected;

    std::string debugString() const {
      return values->type()->toString();
    }
  };
  const std::vector<TestParam> testSettings{
      {makeFlatVector<bool>({true}), "01"},
      {makeFlatVector<int8_t>({-2}), "fe"},
      {makeFlatVector<int16_t>({258}), "0102"},
      {makeFlatVector<int32_t>({-2}), "fffffffe"},
      {makeFlatVector<int64_t>({258}), "0000000000000102"},
      {makeFlatVector<float>({-0.0f}), "80000000"},
      {makeFlatVector<double>({1.0}), "3ff0000000000000"},
      {makeFlatVector<std::string>({"ab"}), "000000026162"},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    PaimonRowKeys keys(
        *testData.values->type(), /*timestampPrecision=*/0, pool());
    addAll(keys, testData.values);
    std::string bytes;
    keys.appendKey(0, bytes);
    EXPECT_EQ(folly::hexlify(bytes), testData.expected);
    EXPECT_EQ(keys.keySize(0), static_cast<int32_t>(bytes.size()));
  }
}

TEST_F(PaimonRowKeysTest, endsWithRepeatedKey) {
  struct TestParam {
    std::string testName;
    std::vector<std::optional<std::string>> values;
    bool expected;

    std::string debugString() const {
      return testName;
    }
  };
  const std::vector<TestParam> testSettings{
      {"no rows", {}, false},
      {"new keys", {"a", "b"}, false},
      {"repeated key", {"a", "b", "a"}, true},
      {"new key after a repeated key", {"a", "b", "a", "c"}, false},
      // Nulls have no keys.
      {"null after a repeated key", {"a", "b", "a", std::nullopt}, true},
      {"null after a new key", {"a", std::nullopt}, false},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    PaimonRowKeys keys(*VARCHAR(), /*timestampPrecision=*/0, pool());
    addAll(keys, makeNullableFlatVector<std::string>(testData.values));
    EXPECT_EQ(keys.endsWithRepeatedKey(), testData.expected);
  }
}

} // namespace
} // namespace facebook::velox::connector::paimon
