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

#include "velox/connectors/paimon/PaimonPartitionComputer.h"

#include <fstream>
#include <limits>
#include <sstream>

#include <folly/String.h>
#include <folly/json.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/dwio/common/tests/utils/DataFiles.h"
#include "velox/type/TimestampConversion.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::connector::paimon {
namespace {

using Key = PaimonPartitionComputer::Key;

// Returns the partition paths and the hex of the BinaryRows that Paimon Java
// wrote for the rows of partition values of case 'name', which
// examples/partitions.json holds under "paths" and "rows".
const folly::dynamic& fixture(const std::string& name) {
  static const folly::dynamic fixtures = [] {
    std::ifstream file(
        test::getDataFilePath(
            "velox/connectors/paimon/tests", "examples/partitions.json"));
    std::stringstream contents;
    contents << file.rdbuf();
    return folly::parseJson(contents.str());
  }();
  return fixtures.at(name);
}

// Returns the UTC time 'year'-'month'-'day' 'hour':'minute':'second' plus
// 'nanos'.
Timestamp timestamp(
    int32_t year,
    int32_t month,
    int32_t day,
    int32_t hour,
    int32_t minute,
    int32_t second,
    uint64_t nanos) {
  const auto days = util::daysSinceEpochFromDate(year, month, day).value();
  return Timestamp(days * 86'400 + hour * 3'600 + minute * 60 + second, nanos);
}

class PaimonPartitionComputerTest : public testing::Test,
                                    public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  // Computes the partition paths and BinaryRows of the rows of 'values' with
  // Velox and compares them with those of case 'name'.
  void assertPartitions(
      const std::string& name,
      const std::vector<Key>& keys,
      const std::string& defaultPartitionName,
      bool legacyPartitionName,
      const RowVectorPtr& values) {
    SCOPED_TRACE(name);
    PaimonPartitionComputer computer(
        keys, defaultPartitionName, legacyPartitionName);
    const auto& expected = fixture(name);
    ASSERT_EQ(expected.at("paths").size(), values->size());
    for (vector_size_t row = 0; row < values->size(); ++row) {
      SCOPED_TRACE(fmt::format("row {}", row));
      EXPECT_EQ(
          computer.partitionPath(*values, row),
          expected.at("paths")[row].asString());
      // Compares as hex, so that a mismatch shows the bytes.
      EXPECT_EQ(
          folly::hexlify(computer.partitionRow(*values, row)),
          expected.at("rows")[row].asString());
    }
  }

  // Returns the partition columns of the 'types' cases.
  static std::vector<Key> typeKeys() {
    return {
        {"b", BOOLEAN()},
        {"t", TINYINT()},
        {"s", SMALLINT()},
        {"i", INTEGER()},
        {"l", BIGINT()},
        {"d", DATE()},
        {"dec", DECIMAL(10, 2)},
        {"ldec", DECIMAL(38, 10)},
        {"str", VARCHAR()},
        {"ts", TIMESTAMP(), 3},
        {"ts0", TIMESTAMP(), 0},
        {"ts6", TIMESTAMP(), 6},
        {"ts9", TIMESTAMP(), 9},
    };
  }

  // Returns the partition values of the 'types' cases.
  RowVectorPtr typeValues() {
    return makeRowVector({
        makeNullableFlatVector<bool>({true, std::nullopt, false, true}),
        makeNullableFlatVector<int8_t>(
            {1,
             std::nullopt,
             std::numeric_limits<int8_t>::min(),
             std::numeric_limits<int8_t>::max()}),
        makeNullableFlatVector<int16_t>(
            {-2,
             std::nullopt,
             std::numeric_limits<int16_t>::min(),
             std::numeric_limits<int16_t>::max()}),
        makeNullableFlatVector<int32_t>(
            {3,
             std::nullopt,
             std::numeric_limits<int32_t>::min(),
             std::numeric_limits<int32_t>::max()}),
        makeNullableFlatVector<int64_t>(
            {4'000'000'000,
             std::nullopt,
             std::numeric_limits<int64_t>::min(),
             std::numeric_limits<int64_t>::max()}),
        makeNullableFlatVector<int32_t>(
            {19'723, std::nullopt, -1, 2'932'896}, DATE()),
        makeNullableFlatVector<int64_t>(
            {12'345, std::nullopt, 5, -99'999'999}, DECIMAL(10, 2)),
        makeNullableFlatVector<int128_t>(
            {HugeInt::parse("-1234567890123456780123456789"),
             std::nullopt,
             0,
             1},
            DECIMAL(38, 10)),
        makeNullableFlatVector<StringView>(
            {"2024-01-01",
             std::nullopt,
             "",
             "a string longer than seven bytes"}),
        makeNullableFlatVector<Timestamp>(
            {timestamp(2024, 1, 2, 3, 4, 5, 678'000'000),
             std::nullopt,
             Timestamp::fromMillis(-1),
             timestamp(99, 12, 31, 23, 59, 59, 999'000'000)}),
        makeNullableFlatVector<Timestamp>(
            {timestamp(2024, 1, 2, 3, 4, 0, 0),
             std::nullopt,
             Timestamp(0, 0),
             timestamp(10'000, 1, 1, 0, 0, 0, 0)}),
        makeNullableFlatVector<Timestamp>(
            {timestamp(2024, 1, 2, 3, 4, 5, 123'456'000),
             std::nullopt,
             timestamp(2024, 1, 2, 3, 4, 5, 1'000),
             timestamp(1, 1, 1, 0, 0, 1, 0)}),
        makeNullableFlatVector<Timestamp>(
            {timestamp(2024, 1, 2, 3, 4, 5, 123'456'789),
             std::nullopt,
             timestamp(2024, 1, 2, 3, 4, 5, 1),
             timestamp(1969, 7, 20, 20, 17, 40, 100'000'000)}),
    });
  }
};

TEST_F(PaimonPartitionComputerTest, typesLegacy) {
  assertPartitions(
      "types_legacy", typeKeys(), "__DEFAULT_PARTITION__", true, typeValues());
}

TEST_F(PaimonPartitionComputerTest, typesCast) {
  // The default name is escaped like any value.
  assertPartitions("types_cast", typeKeys(), "null/part", false, typeValues());
}

TEST_F(PaimonPartitionComputerTest, strings) {
  // The escaped characters, and blank values: Java's Character.isWhitespace
  // accepts an em space and an ideographic space but not a no-break space. A
  // partition column name is escaped too.
  assertPartitions(
      "strings",
      {{"p:q", VARCHAR()}},
      "__DEFAULT_PARTITION__",
      true,
      makeRowVector({makeNullableFlatVector<std::string>({
          "a/b=c%d:e#f?g\\h\"i'j*k{l}m[n]o^p",
          std::string("\0\x01\x1f\x7f", 4),
          "a b",
          "\xc3\xa9\xe6\xbc\xa2\xe5\xad\x97",
          " \t\n\v\f\r\x1c",
          "\xe2\x80\x83\xe3\x80\x80",
          "\xc2\xa0",
          "",
          std::nullopt,
      })}));
}

TEST_F(PaimonPartitionComputerTest, partitionValues) {
  // Values are not escaped, and null and blank values take the default name.
  const auto values = makeRowVector({
      makeNullableFlatVector<std::string>({"a/b=c", " ", std::nullopt}),
      makeFlatVector<int32_t>({7, 8, 9}),
  });
  PaimonPartitionComputer computer(
      {{"dt", VARCHAR()}, {"hr", INTEGER()}}, "null/part", true);
  EXPECT_THAT(
      computer.partitionValues(*values, 0), testing::ElementsAre("a/b=c", "7"));
  EXPECT_EQ(computer.partitionPath(*values, 0), "dt=a%2Fb%3Dc/hr=7/");
  EXPECT_THAT(
      computer.partitionValues(*values, 1),
      testing::ElementsAre("null/part", "8"));
  EXPECT_THAT(
      computer.partitionValues(*values, 2),
      testing::ElementsAre("null/part", "9"));
}

TEST_F(PaimonPartitionComputerTest, timestampOfPrecisionThreeKeepsMillis) {
  // A BinaryRow holds a timestamp of precision 3 or less in milliseconds, so
  // the path drops the rest of the nanoseconds too.
  const auto values = makeRowVector({makeFlatVector<Timestamp>({
      timestamp(2024, 1, 2, 3, 4, 5, 678'999'999),
      timestamp(2024, 1, 2, 3, 4, 5, 678'000'000),
  })});
  for (const bool legacy : {true, false}) {
    SCOPED_TRACE(fmt::format("legacy {}", legacy));
    PaimonPartitionComputer computer(
        {{"ts", TIMESTAMP(), 3}}, "__DEFAULT_PARTITION__", legacy);
    EXPECT_EQ(
        computer.partitionPath(*values, 0),
        legacy ? "ts=2024-01-02T03%3A04%3A05.678/"
               : "ts=2024-01-02 03%3A04%3A05.678/");
    EXPECT_EQ(
        computer.partitionRow(*values, 0), computer.partitionRow(*values, 1));
  }
}

TEST_F(PaimonPartitionComputerTest, multipleRows) {
  // The values come from any row of any encoding, and keys keep their order.
  const auto values = makeRowVector({
      wrapInDictionary(
          makeIndices({1, 0}), makeFlatVector<StringView>({"a", "b"})),
      makeConstant<int32_t>(7, 2),
  });
  PaimonPartitionComputer computer(
      {{"dt", VARCHAR()}, {"hr", INTEGER()}}, "__DEFAULT_PARTITION__", true);
  EXPECT_EQ(computer.partitionPath(*values, 0), "dt=b/hr=7/");
  EXPECT_EQ(computer.partitionPath(*values, 1), "dt=a/hr=7/");
}

TEST_F(PaimonPartitionComputerTest, invalidKeys) {
  for (const auto& type : std::vector<TypePtr>{
           REAL(),
           DOUBLE(),
           VARBINARY(),
           ARRAY(INTEGER()),
           ROW("x", BIGINT()),
           // Logical types on the kinds of supported types.
           INTERVAL_DAY_TIME(),
           INTERVAL_YEAR_MONTH()}) {
    SCOPED_TRACE(type->toString());
    VELOX_ASSERT_THROW(
        PaimonPartitionComputer({{"p", type}}, "__DEFAULT_PARTITION__", true),
        fmt::format(
            "Type of a Paimon partition key is not supported: p {}",
            type->toString()));
  }
  for (const auto precision : {-1, 10}) {
    SCOPED_TRACE(fmt::format("precision {}", precision));
    VELOX_ASSERT_THROW(
        PaimonPartitionComputer(
            {{"ts", TIMESTAMP(), precision}}, "__DEFAULT_PARTITION__", true),
        "Precision of a Paimon TIMESTAMP partition key must be from 0 to 9");
  }
  VELOX_ASSERT_THROW(
      PaimonPartitionComputer({{"p", nullptr}}, "__DEFAULT_PARTITION__", true),
      "Paimon partition key must have a type: p");
}

TEST_F(PaimonPartitionComputerTest, columnsMismatch) {
  PaimonPartitionComputer computer(
      {{"p", VARCHAR()}}, "__DEFAULT_PARTITION__", true);
  const auto values = makeRowVector(
      {makeFlatVector<std::string>({"a"}), makeFlatVector<std::string>({"b"})});
  VELOX_ASSERT_THROW(computer.partitionPath(*values, 0), "(2 vs. 1)");
  VELOX_ASSERT_THROW(computer.partitionRow(*values, 0), "(2 vs. 1)");
}

TEST_F(PaimonPartitionComputerTest, whitespaceCodePoints) {
  // Java's Character.isWhitespace() holds for U+205F, so a value of only it
  // is blank and takes the default name, but not for U+2014, which starts
  // with the same UTF-8 bytes.
  PaimonPartitionComputer computer(
      {{"p", VARCHAR()}}, "__DEFAULT_PARTITION__", true);
  const auto values = makeRowVector(
      {makeFlatVector<std::string>({"\xe2\x81\x9f", "\xe2\x80\x94"})});
  EXPECT_EQ(computer.partitionPath(*values, 0), "p=__DEFAULT_PARTITION__/");
  EXPECT_EQ(computer.partitionPath(*values, 1), "p=\xe2\x80\x94/");
}

TEST_F(PaimonPartitionComputerTest, emptyDefaultName) {
  // Paimon Java fails only when a path needs the default name.
  PaimonPartitionComputer computer({{"p", VARCHAR()}}, "", true);
  const auto values =
      makeRowVector({makeNullableFlatVector<std::string>({"a", " "})});
  EXPECT_EQ(computer.partitionPath(*values, 0), "p=a/");
  VELOX_ASSERT_THROW(
      computer.partitionPath(*values, 1),
      "Paimon table option 'partition.default-name' must not be empty");
}

} // namespace
} // namespace facebook::velox::connector::paimon
