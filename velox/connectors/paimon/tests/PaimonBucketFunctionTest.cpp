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

#include "velox/connectors/paimon/PaimonBucketFunction.h"

#include <bit>
#include <fstream>
#include <limits>
#include <sstream>
#include <unordered_set>

#include <fmt/format.h>
#include <folly/json.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/dwio/common/tests/utils/DataFiles.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::connector::paimon {
namespace {

using Key = PaimonBucketFunction::Key;

// Bucket counts of the buckets of each row in examples/buckets.json. None is a
// power of two, which Paimon does not require.
const std::vector<int32_t> kNumBuckets = {
    7,
    1'000,
    std::numeric_limits<int32_t>::max(),
};

// Returns the buckets that Paimon Java computed for the rows of case 'name',
// which examples/buckets.json holds as a list per row with a bucket per count
// in kNumBuckets.
std::vector<std::vector<uint32_t>> fixture(const std::string& name) {
  static const folly::dynamic fixtures = [] {
    std::ifstream file(
        test::getDataFilePath(
            "velox/connectors/paimon/tests", "examples/buckets.json"));
    std::stringstream contents;
    contents << file.rdbuf();
    return folly::parseJson(contents.str());
  }();
  std::vector<std::vector<uint32_t>> buckets;
  for (const auto& row : fixtures.at(name)) {
    auto& rowBuckets = buckets.emplace_back();
    for (const auto& bucket : row) {
      rowBuckets.emplace_back(bucket.asInt());
    }
  }
  return buckets;
}

// Returns a key per column of 'input', in order.
std::vector<Key> keysOf(const RowVector& input) {
  std::vector<Key> keys;
  keys.reserve(input.childrenSize());
  for (column_index_t i = 0; i < input.childrenSize(); ++i) {
    keys.push_back({i, input.childAt(i)->type()});
  }
  return keys;
}

// Returns the partitions that 'function' assigns to the rows of 'input'.
std::vector<uint32_t> partitionsOf(
    core::PartitionFunction& function,
    const RowVector& input) {
  std::vector<uint32_t> partitions;
  EXPECT_EQ(function.partition(input, partitions), std::nullopt);
  EXPECT_EQ(partitions.size(), input.size());
  return partitions;
}

// "\u00e9\u6f22\u5b57" in UTF-8, as the Java cases write it.
const std::string kUnicode{"\xc3\xa9\xe6\xbc\xa2\xe5\xad\x97"};

class PaimonBucketFunctionTest : public testing::Test,
                                 public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
    Type::registerSerDe();
    PaimonPartitionFunctionSpec::registerSerDe();
  }

  // Computes the buckets of the rows of 'input' with the function 'type' over
  // the bucket key 'keys', for each bucket count in kNumBuckets, and compares
  // them with those of case 'name'.
  void assertBuckets(
      PaimonBucketFunctionType type,
      const std::vector<Key>& keys,
      const RowVectorPtr& input,
      const std::string& name) {
    SCOPED_TRACE(name);
    std::vector<std::vector<uint32_t>> buckets(input->size());
    for (const auto numBuckets : kNumBuckets) {
      PaimonBucketFunction function(type, numBuckets, keys, {});
      const auto rowBuckets = partitionsOf(function, *input);
      for (vector_size_t row = 0; row < input->size(); ++row) {
        buckets[row].push_back(rowBuckets[row]);
      }
    }
    EXPECT_EQ(buckets, fixture(name));
  }

  // Returns a VARBINARY vector of 'values'.
  VectorPtr makeBinaries(
      const std::vector<std::optional<std::string>>& values) {
    std::vector<std::optional<StringView>> views;
    views.reserve(values.size());
    for (const auto& value : values) {
      views.push_back(
          value.has_value() ? std::optional<StringView>(StringView(*value))
                            : std::nullopt);
    }
    return makeNullableFlatVector<StringView>(views, VARBINARY());
  }
};

TEST_F(PaimonBucketFunctionTest, functionTypes) {
  struct TestParam {
    PaimonBucketFunctionType type;
    std::string value;

    std::string debugString() const {
      return value;
    }
  };
  const std::vector<TestParam> testSettings = {
      {PaimonBucketFunctionType::kDefault, "default"},
      {PaimonBucketFunctionType::kMod, "mod"},
      {PaimonBucketFunctionType::kHive, "hive"},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    EXPECT_EQ(paimonBucketFunctionTypeString(testData.type), testData.value);
    EXPECT_EQ(fmt::format("{}", testData.type), testData.value);
    EXPECT_EQ(
        paimonBucketFunctionTypeFromString(testData.value), testData.type);
  }
  EXPECT_EQ(
      paimonBucketFunctionTypeFromString("HiVe"),
      PaimonBucketFunctionType::kHive);
  VELOX_ASSERT_THROW(
      paimonBucketFunctionTypeFromString("murmur"),
      "Unknown Paimon bucket function type: murmur");
  VELOX_ASSERT_THROW(
      paimonBucketFunctionTypeString(static_cast<PaimonBucketFunctionType>(99)),
      "Unknown PaimonBucketFunctionType: 99");
}

TEST_F(PaimonBucketFunctionTest, bucketKeys) {
  const auto rowType = ROW({
      {"p", VARCHAR()},
      {"a", INTEGER()},
      {"b", BIGINT()},
      {"c", ARRAY(INTEGER())},
  });
  using testing::ElementsAre;
  // Without the option, the primary keys that are not partition columns.
  EXPECT_THAT(
      paimonBucketKeys(*rowType, {"p"}, {"p", "a", "b"}, {}),
      ElementsAre("a", "b"));
  // The option, in its order.
  EXPECT_THAT(
      paimonBucketKeys(
          *rowType, {"p"}, {"p", "a", "b"}, {{"bucket-key", "b,a"}}),
      ElementsAre("b", "a"));
  EXPECT_THAT(
      paimonBucketKeys(*rowType, {"p"}, {}, {{"bucket-key", "b,a"}}),
      ElementsAre("b", "a"));
  // Java's String.split drops trailing empty names, and an option that lists
  // no name falls back to the primary keys.
  EXPECT_THAT(
      paimonBucketKeys(*rowType, {}, {}, {{"bucket-key", "a,b,,"}}),
      ElementsAre("a", "b"));
  EXPECT_THAT(
      paimonBucketKeys(*rowType, {}, {"a"}, {{"bucket-key", ",,"}}),
      ElementsAre("a"));
  EXPECT_THAT(
      paimonBucketKeys(*rowType, {}, {"a"}, {{"bucket-key", " \t"}}),
      ElementsAre("a"));
  // Java's whitespace also takes the separators '\x1c' to '\x1f'.
  EXPECT_THAT(
      paimonBucketKeys(*rowType, {}, {"a"}, {{"bucket-key", " \x1c"}}),
      ElementsAre("a"));

  // Names are not trimmed.
  VELOX_ASSERT_THROW(
      paimonBucketKeys(*rowType, {}, {}, {{"bucket-key", "a, b"}}),
      "Paimon bucket key must be a column of the table:  b");
  VELOX_ASSERT_THROW(
      paimonBucketKeys(*rowType, {}, {}, {{"bucket-key", "a,d"}}),
      "Paimon bucket key must be a column of the table: d");
  VELOX_ASSERT_THROW(
      paimonBucketKeys(*rowType, {"p"}, {}, {{"bucket-key", "a,p"}}),
      "Paimon bucket key must not be a partition column: p");
  VELOX_ASSERT_THROW(
      paimonBucketKeys(*rowType, {}, {"a"}, {{"bucket-key", "b"}}),
      "Paimon bucket key of a primary-key table must be a primary key: b");
  VELOX_ASSERT_THROW(
      paimonBucketKeys(*rowType, {}, {}, {{"bucket-key", "a,b,a"}}),
      "Duplicate Paimon bucket key: a");
  VELOX_ASSERT_THROW(
      paimonBucketKeys(*rowType, {}, {}, {{"bucket-key", "a,c"}}),
      "Paimon bucket key must not be an ARRAY, MAP or ROW column: c");
  VELOX_ASSERT_THROW(
      paimonBucketKeys(*rowType, {}, {}, {}),
      "Paimon append-only table with a fixed number of buckets must set the 'bucket-key' option");
  VELOX_ASSERT_THROW(
      paimonBucketKeys(*rowType, {"p"}, {"p"}, {}),
      "Paimon primary keys must not all be partition columns: [p]");
}

TEST_F(PaimonBucketFunctionTest, defaultFunction) {
  const auto type = PaimonBucketFunctionType::kDefault;
  {
    const auto input = makeRowVector({makeNullableFlatVector<int32_t>(
        {0,
         1,
         -1,
         42,
         std::numeric_limits<int32_t>::min(),
         std::numeric_limits<int32_t>::max(),
         std::nullopt})});
    assertBuckets(type, keysOf(*input), input, "default_int");
  }
  {
    const auto input = makeRowVector({makeNullableFlatVector<int64_t>(
        {0,
         -1,
         5'000'000'000,
         std::numeric_limits<int64_t>::min(),
         std::numeric_limits<int64_t>::max(),
         std::nullopt})});
    assertBuckets(type, keysOf(*input), input, "default_bigint");
  }
  {
    // The BinaryRow keeps the sign of a zero and the bits of a NaN.
    const auto input = makeRowVector({
        makeNullableFlatVector<bool>({true, false, false, true, std::nullopt}),
        makeNullableFlatVector<int8_t>({-2, 0, 0, 127, std::nullopt}),
        makeNullableFlatVector<int16_t>({-300, 0, 0, -32'768, std::nullopt}),
        makeNullableFlatVector<int32_t>({-70'000, 0, 0, 1, std::nullopt}),
        makeNullableFlatVector<int64_t>(
            {-5'000'000'000, 0, 0, 1, std::nullopt}),
        makeNullableFlatVector<float>(
            {-1.5f,
             0.0f,
             -0.0f,
             std::bit_cast<float>(0x7fc00001U),
             std::nullopt}),
        makeNullableFlatVector<double>(
            {2.25,
             0.0,
             -0.0,
             std::numeric_limits<double>::infinity(),
             std::nullopt}),
        makeNullableFlatVector<int32_t>(
            {19'000, 0, 0, -1, std::nullopt}, DATE()),
    });
    assertBuckets(type, keysOf(*input), input, "default_primitives");
  }
  {
    // Strings and binaries of up to 7 bytes are inline in the BinaryRow.
    const auto input = makeRowVector({
        makeNullableFlatVector<std::string>(
            {"", "1234567", "12345678", kUnicode, std::nullopt}),
        makeBinaries(
            {"",
             "\x01\x02\x03\x04\x05\x06\x07",
             "\x01\x02\x03\x04\x05\x06\x07\x08",
             std::string("\xff\x80\x00", 3),
             std::nullopt}),
    });
    assertBuckets(type, keysOf(*input), input, "default_strings");
  }
  {
    // A null decimal of precision over 18 takes 16 bytes of the BinaryRow.
    const auto input = makeRowVector({
        makeNullableFlatVector<int64_t>(
            {150, -1, 0, std::nullopt}, DECIMAL(10, 2)),
        makeNullableFlatVector<int128_t>(
            {150,
             -HugeInt::parse("12345678901234567890123456789012345678"),
             0,
             std::nullopt},
            DECIMAL(38, 2)),
    });
    assertBuckets(type, keysOf(*input), input, "default_decimals");
  }
  {
    // A timestamp of precision 3 or less is its epoch milliseconds, and a null
    // timestamp of higher precision takes 8 bytes of the BinaryRow.
    const auto input = makeRowVector({
        makeNullableFlatVector<Timestamp>(
            {Timestamp::fromMillis(1'700'000'000'123),
             Timestamp::fromMillis(0),
             std::nullopt}),
        makeNullableFlatVector<Timestamp>(
            {Timestamp(1'700'000'000, 123'456'000),
             Timestamp::fromMillis(0),
             std::nullopt}),
        makeNullableFlatVector<Timestamp>(
            {Timestamp(-1, 999'999'999), Timestamp(0, 1), std::nullopt}),
    });
    auto keys = keysOf(*input);
    keys[0].timestampPrecision = 3;
    keys[1].timestampPrecision = 6;
    keys[2].timestampPrecision = 9;
    assertBuckets(type, keys, input, "default_timestamps");
  }
}

TEST_F(PaimonBucketFunctionTest, modFunction) {
  const auto type = PaimonBucketFunctionType::kMod;
  // A null key goes to bucket 0, as Paimon Java reads the slot of a null field
  // as 0.
  {
    const auto input = makeRowVector({makeNullableFlatVector<int32_t>(
        {0,
         6,
         7,
         -1,
         -8,
         std::numeric_limits<int32_t>::min(),
         std::numeric_limits<int32_t>::max(),
         std::nullopt})});
    assertBuckets(type, keysOf(*input), input, "mod_int");
  }
  {
    const auto input = makeRowVector({makeNullableFlatVector<int64_t>(
        {0,
         -1,
         5'000'000'000,
         -5'000'000'000,
         std::numeric_limits<int64_t>::min(),
         std::numeric_limits<int64_t>::max(),
         std::nullopt})});
    assertBuckets(type, keysOf(*input), input, "mod_bigint");
  }

  VELOX_ASSERT_THROW(
      PaimonBucketFunction(type, 4, {{0, BIGINT()}, {1, BIGINT()}}, {}),
      "(2 vs. 1) Paimon bucket function 'mod' must have a bucket key of one column");
  VELOX_ASSERT_THROW(
      PaimonBucketFunction(type, 4, {{0, DATE()}}, {}),
      "Paimon bucket function 'mod' must have an INTEGER or BIGINT bucket key: DATE");
  VELOX_ASSERT_THROW(
      PaimonBucketFunction(type, 4, {{0, DECIMAL(10, 2)}}, {}),
      "Paimon bucket function 'mod' must have an INTEGER or BIGINT bucket key: DECIMAL(10, 2)");
}

TEST_F(PaimonBucketFunctionTest, hiveFunction) {
  const auto type = PaimonBucketFunctionType::kHive;
  {
    const auto input = makeRowVector({
        makeNullableFlatVector<bool>({true, false, std::nullopt}),
        makeNullableFlatVector<int8_t>({-2, 127, std::nullopt}),
        makeNullableFlatVector<int16_t>({-300, 32'767, std::nullopt}),
        makeNullableFlatVector<int32_t>(
            {-70'000, std::numeric_limits<int32_t>::max(), std::nullopt}),
        makeNullableFlatVector<int64_t>(
            {-5'000'000'000,
             std::numeric_limits<int64_t>::min(),
             std::nullopt}),
        makeNullableFlatVector<int32_t>({19'000, -1, std::nullopt}, DATE()),
    });
    assertBuckets(type, keysOf(*input), input, "hive_primitives");
  }
  {
    // Every NaN hashes as Java's canonical NaN. Both zeros land in one bucket
    // either way: the sign of a zero changes only the sign bit of the hash,
    // which the function drops.
    const auto input = makeRowVector({
        makeNullableFlatVector<float>(
            {1.5f,
             -0.0f,
             0.0f,
             std::bit_cast<float>(0x7fc00001U),
             std::numeric_limits<float>::infinity(),
             std::nullopt}),
        makeNullableFlatVector<double>(
            {2.25,
             -0.0,
             0.0,
             std::bit_cast<double>(0x7ff8000000000001ULL),
             -std::numeric_limits<double>::infinity(),
             std::nullopt}),
    });
    assertBuckets(type, keysOf(*input), input, "hive_floats");
  }
  {
    // Bytes hash as signed values.
    const auto input = makeRowVector({
        makeNullableFlatVector<std::string>(
            {"", "abc", kUnicode, "a string longer than seven", std::nullopt}),
        makeBinaries(
            {"",
             "\x01\x02\x03",
             "\xff\x80",
             "\x09\x08\x07\x06\x05\x04\x03\x02\x01",
             std::nullopt}),
    });
    assertBuckets(type, keysOf(*input), input, "hive_strings");
  }
  {
    // Decimals hash without their trailing zeros after the decimal point.
    const auto input = makeRowVector({
        makeNullableFlatVector<int64_t>(
            {150, 0, -12'340, 10'000, std::nullopt}, DECIMAL(10, 2)),
        makeNullableFlatVector<int128_t>(
            {15'000'000'000,
             0,
             -HugeInt::parse("12345678901234567890123456789012345670"),
             HugeInt::parse(std::string(38, '9')),
             std::nullopt},
            DECIMAL(38, 10)),
    });
    assertBuckets(type, keysOf(*input), input, "hive_decimals");
  }

  // Paimon Java fails on a timestamp value.
  VELOX_ASSERT_THROW(
      PaimonBucketFunction(type, 4, {{0, TIMESTAMP(), 6}}, {}),
      "Paimon bucket function 'hive' must not have a TIMESTAMP bucket key");
}

TEST_F(PaimonBucketFunctionTest, encodings) {
  // Dictionary and constant columns get the buckets of their values.
  const auto flat = makeRowVector({
      makeNullableFlatVector<int64_t>({1, std::nullopt, 3}),
      makeFlatVector<std::string>({"x", "x", "x"}),
  });
  const auto encoded = makeRowVector({
      wrapInDictionary(
          makeIndices({2, 0, 1}),
          makeNullableFlatVector<int64_t>({std::nullopt, 3, 1})),
      makeConstant(StringView("x"), 3),
  });
  for (const auto type :
       {PaimonBucketFunctionType::kDefault, PaimonBucketFunctionType::kHive}) {
    SCOPED_TRACE(fmt::format("{}", type));
    PaimonBucketFunction function(type, 1'000, keysOf(*flat), {});
    EXPECT_EQ(partitionsOf(function, *encoded), partitionsOf(function, *flat));
  }
  PaimonBucketFunction function(
      PaimonBucketFunctionType::kMod, 1'000, {{0, BIGINT()}}, {});
  EXPECT_THAT(partitionsOf(function, *encoded), testing::ElementsAre(1, 0, 3));
}

TEST_F(PaimonBucketFunctionTest, keyChannels) {
  // The keys of the bucket key take any channels, in bucket key order.
  const auto input = makeRowVector({
      makeFlatVector<std::string>({"a", "b"}),
      makeFlatVector<int64_t>({1, 2}),
      makeFlatVector<int32_t>({3, 4}),
  });
  const auto keys = makeRowVector({input->childAt(2), input->childAt(0)});
  for (const auto type :
       {PaimonBucketFunctionType::kDefault, PaimonBucketFunctionType::kHive}) {
    SCOPED_TRACE(fmt::format("{}", type));
    PaimonBucketFunction function(
        type, 1'000, {{2, INTEGER()}, {0, VARCHAR()}}, {});
    PaimonBucketFunction expected(type, 1'000, keysOf(*keys), {});
    EXPECT_EQ(partitionsOf(function, *input), partitionsOf(expected, *keys));
  }
}

TEST_F(PaimonBucketFunctionTest, charKeys) {
  // Paimon Java stores and hashes a CHAR(4) value padded to 4 characters, so
  // a CHAR(4) key buckets as a VARCHAR key of the padded values, whose buckets
  // the Java cases check. kUnicode has 3 characters in 8 bytes, so it takes
  // one space.
  const auto chars = makeRowVector({makeNullableFlatVector<std::string>(
      {"", "ab", kUnicode, "abcd", "abcde", std::nullopt})});
  const auto padded = makeRowVector({makeNullableFlatVector<std::string>(
      {"    ", "ab  ", kUnicode + " ", "abcd", "abcde", std::nullopt})});
  const std::vector<Key> charKey = {
      {.channel = 0, .type = VARCHAR(), .charLength = 4}};
  for (const auto type :
       {PaimonBucketFunctionType::kDefault, PaimonBucketFunctionType::kHive}) {
    SCOPED_TRACE(fmt::format("{}", type));
    PaimonBucketFunction function(type, 1'000, charKey, {});
    PaimonBucketFunction expected(type, 1'000, keysOf(*padded), {});
    const auto partitions = partitionsOf(function, *chars);
    EXPECT_EQ(partitions, partitionsOf(expected, *padded));
    // Unpadded, the short values land in other buckets.
    PaimonBucketFunction unpadded(type, 1'000, keysOf(*chars), {});
    EXPECT_NE(partitionsOf(unpadded, *chars), partitions);
  }

  // The length survives serialization.
  const PaimonPartitionFunctionSpec spec(
      PaimonBucketFunctionType::kDefault, 1'000, charKey);
  const auto serialized = spec.serialize();
  EXPECT_EQ(serialized["keys"][0]["charLength"], 4);
  const auto copy = ISerializable::deserialize<core::PartitionFunctionSpec>(
      serialized, pool());
  EXPECT_EQ(
      partitionsOf(*copy->create(1'000, false), *chars),
      partitionsOf(*spec.create(1'000, false), *chars));
}

TEST_F(PaimonBucketFunctionTest, bucketToPartition) {
  const auto input = makeRowVector({makeFlatVector<int32_t>({0, 1, 2, 3, 5})});
  PaimonBucketFunction function(
      PaimonBucketFunctionType::kMod, 4, keysOf(*input), {3, 2, 1, 0});
  EXPECT_THAT(
      partitionsOf(function, *input), testing::ElementsAre(3, 2, 1, 0, 2));

  VELOX_ASSERT_THROW(
      PaimonBucketFunction(
          PaimonBucketFunctionType::kMod, 4, keysOf(*input), {1, 0}),
      "(2 vs. 4)");
}

TEST_F(PaimonBucketFunctionTest, keyColumnTypeMismatch) {
  const auto input = makeRowVector({makeFlatVector<int64_t>({1, 2})});
  PaimonBucketFunction function(
      PaimonBucketFunctionType::kDefault, 4, {{0, INTEGER()}}, {});
  std::vector<uint32_t> partitions;
  VELOX_ASSERT_THROW(
      function.partition(*input, partitions),
      "Paimon bucket key column has a different type: BIGINT vs. INTEGER");
}

TEST_F(PaimonBucketFunctionTest, unsupportedKeys) {
  const auto type = PaimonBucketFunctionType::kDefault;
  VELOX_ASSERT_THROW(
      PaimonBucketFunction(type, 0, {{0, INTEGER()}}, {}),
      "(0 vs. 0) Paimon table must have a positive number of buckets");
  VELOX_ASSERT_THROW(
      PaimonBucketFunction(type, 4, {}, {}),
      "Paimon bucket key must have a column");
  VELOX_ASSERT_THROW(
      PaimonBucketFunction(type, 4, {{0, ARRAY(INTEGER())}}, {}),
      "Type of a Paimon bucket key is not supported: ARRAY<INTEGER>");
  VELOX_ASSERT_THROW(
      PaimonBucketFunction(type, 4, {{0, TIME()}}, {}),
      "Type of a Paimon bucket key is not supported: TIME");
  VELOX_ASSERT_THROW(
      PaimonBucketFunction(type, 4, {{0, TIMESTAMP(), 10}}, {}),
      "(10 vs. 9) Precision of a Paimon TIMESTAMP bucket key must be from 0 to 9");
  VELOX_ASSERT_THROW(
      PaimonBucketFunction(type, 4, {{0, TIMESTAMP(), -1}}, {}),
      "(-1 vs. 0) Precision of a Paimon TIMESTAMP bucket key must be from 0 to 9");
  VELOX_ASSERT_THROW(
      PaimonBucketFunction(
          type, 4, {{.channel = 0, .type = VARBINARY(), .charLength = 4}}, {}),
      "Paimon CHAR bucket key must be a VARCHAR column: VARBINARY");
  VELOX_ASSERT_THROW(
      PaimonBucketFunction(
          type, 4, {{.channel = 0, .type = VARCHAR(), .charLength = -1}}, {}),
      "(-1 vs. 0) Length of a Paimon CHAR bucket key is negative");
  VELOX_ASSERT_THROW(
      PaimonBucketFunction(
          static_cast<PaimonBucketFunctionType>(99), 4, {{0, INTEGER()}}, {}),
      "Unknown PaimonBucketFunctionType: 99");
}

TEST_F(PaimonBucketFunctionTest, spec) {
  const auto input = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3, 4, 5, 6}),
      makeFlatVector<Timestamp>({
          Timestamp(0, 1'000),
          Timestamp(1, 2'000),
          Timestamp(2, 3'000),
          Timestamp(3, 4'000),
          Timestamp(4, 5'000),
          Timestamp(5, 6'000),
      }),
  });
  const std::vector<Key> keys = {{1, TIMESTAMP(), 6}, {0, BIGINT()}};
  const PaimonPartitionFunctionSpec spec(
      PaimonBucketFunctionType::kDefault, 8, keys);
  EXPECT_EQ(spec.toString(), "PAIMON(default, (1, 0) buckets: 8)");

  // Bucket 'b' goes to partition 'b % numPartitions'.
  PaimonBucketFunction function(
      PaimonBucketFunctionType::kDefault, 8, keys, {});
  auto expected = partitionsOf(function, *input);
  for (auto& partition : expected) {
    partition %= 3;
  }
  EXPECT_EQ(partitionsOf(*spec.create(3, false), *input), expected);
  VELOX_ASSERT_THROW(spec.create(0, false), "(0 vs. 0)");

  // The timestamp precision survives serialization.
  const auto copy = ISerializable::deserialize<core::PartitionFunctionSpec>(
      spec.serialize(), pool());
  EXPECT_EQ(copy->toString(), spec.toString());
  EXPECT_EQ(partitionsOf(*copy->create(3, false), *input), expected);

  // So does the function type.
  for (const auto type :
       {PaimonBucketFunctionType::kMod, PaimonBucketFunctionType::kHive}) {
    SCOPED_TRACE(fmt::format("{}", type));
    const PaimonPartitionFunctionSpec typeSpec(type, 8, {{0, BIGINT()}});
    const auto typeCopy =
        ISerializable::deserialize<core::PartitionFunctionSpec>(
            typeSpec.serialize(), pool());
    EXPECT_EQ(typeCopy->toString(), typeSpec.toString());
    EXPECT_EQ(
        partitionsOf(*typeCopy->create(3, false), *input),
        partitionsOf(*typeSpec.create(3, false), *input));
  }
}

TEST_F(PaimonBucketFunctionTest, localExchange) {
  // The mod function puts key 'b' in bucket 'b', so the partitions of the
  // rows are the partitions of the buckets.
  const int32_t numBuckets = 64;
  const int32_t numPartitions = 4;
  const auto input = makeRowVector(
      {makeFlatVector<int32_t>(numBuckets, [](auto row) { return row; })});
  const PaimonPartitionFunctionSpec spec(
      PaimonBucketFunctionType::kMod, numBuckets, keysOf(*input));
  const auto remote = partitionsOf(*spec.create(numPartitions, false), *input);
  const auto local = partitionsOf(*spec.create(numPartitions, true), *input);
  for (int32_t bucket = 0; bucket < numBuckets; ++bucket) {
    EXPECT_EQ(remote[bucket], bucket % numPartitions);
  }
  // Each run of 'numPartitions' buckets gives every partition one bucket.
  for (int32_t start = 0; start < numBuckets; start += numPartitions) {
    SCOPED_TRACE(fmt::format("run at bucket {}", start));
    EXPECT_THAT(
        std::vector<uint32_t>(
            local.begin() + start, local.begin() + start + numPartitions),
        testing::UnorderedElementsAre(0, 1, 2, 3));
  }
  // A remote exchange to 'numTasks' tasks sends task 't' the buckets 'b' with
  // 'b % numTasks == t'. Those reach more than one driver of the task,
  // whether the task has as many drivers as there are tasks or not.
  for (const int32_t numTasks : {2, 4, 8}) {
    for (int32_t task = 0; task < numTasks; ++task) {
      SCOPED_TRACE(fmt::format("task {} of {}", task, numTasks));
      std::unordered_set<uint32_t> drivers;
      for (int32_t bucket = task; bucket < numBuckets; bucket += numTasks) {
        drivers.insert(local[bucket]);
      }
      EXPECT_GT(drivers.size(), 1);
    }
  }

  // A last run shorter than 'numPartitions' shuffles within itself.
  const auto shortInput =
      makeRowVector({makeFlatVector<int32_t>({0, 1, 2, 3, 4, 5})});
  const PaimonPartitionFunctionSpec shortSpec(
      PaimonBucketFunctionType::kMod, 6, keysOf(*shortInput));
  const auto shortLocal =
      partitionsOf(*shortSpec.create(numPartitions, true), *shortInput);
  EXPECT_THAT(
      std::vector<uint32_t>(shortLocal.begin(), shortLocal.begin() + 4),
      testing::UnorderedElementsAre(0, 1, 2, 3));
  EXPECT_THAT(
      std::vector<uint32_t>(shortLocal.begin() + 4, shortLocal.end()),
      testing::UnorderedElementsAre(0, 1));
}

} // namespace
} // namespace facebook::velox::connector::paimon
