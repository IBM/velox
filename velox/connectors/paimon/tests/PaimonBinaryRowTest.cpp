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

#include "velox/connectors/paimon/PaimonBinaryRow.h"

#include <bit>
#include <cmath>
#include <fstream>
#include <functional>
#include <iterator>
#include <limits>
#include <sstream>

#include <fmt/format.h>
#include <folly/String.h>
#include <folly/json.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/dwio/common/tests/utils/DataFiles.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/tests/utils/VectorMaker.h"

namespace facebook::velox::connector::paimon {
namespace {

// Returns the bytes that Paimon Java wrote for case 'name', which
// examples/binary_rows.json holds as hex.
std::string fixture(const std::string& name) {
  static const folly::dynamic fixtures = [] {
    std::ifstream file(
        test::getDataFilePath(
            "velox/connectors/paimon/tests", "examples/binary_rows.json"));
    std::stringstream contents;
    contents << file.rdbuf();
    return folly::parseJson(contents.str());
  }();
  return folly::unhexlify(fixtures.at(name).asString());
}

// Compares as hex, so that a mismatch shows the bytes.
void assertBytes(std::string_view actual, const std::string& name) {
  EXPECT_EQ(folly::hexlify(actual), folly::hexlify(fixture(name)));
}

// Returns the row of 'numFields' fields that 'write' writes.
std::string makeRow(
    int32_t numFields,
    const std::function<void(PaimonBinaryWriter&)>& write) {
  auto writer = PaimonBinaryWriter::row(numFields);
  write(writer);
  return std::string(writer.complete());
}

// Returns the array of 'numElements' elements of 'elementType' that
// 'write' writes.
std::string makeArray(
    int32_t numElements,
    const TypePtr& elementType,
    const std::function<void(PaimonBinaryWriter&)>& write) {
  auto writer = PaimonBinaryWriter::array(numElements, *elementType);
  write(writer);
  return std::string(writer.complete());
}

const std::string kLongString{"longer than seven"};

TEST(PaimonBinaryRowTest, empty) {
  assertBytes(makeRow(0, [](auto&) {}), "empty");
  EXPECT_EQ(PaimonBinaryReader::row(fixture("empty"), 0).size(), 0);
}

TEST(PaimonBinaryRowTest, rowKinds) {
  struct TestParam {
    PaimonRowKind kind;
    std::string name;

    std::string debugString() const {
      return name;
    }
  };
  const std::vector<TestParam> testSettings = {
      {PaimonRowKind::kInsert, "row_kind_insert"},
      {PaimonRowKind::kUpdateBefore, "row_kind_update_before"},
      {PaimonRowKind::kUpdateAfter, "row_kind_update_after"},
      {PaimonRowKind::kDelete, "row_kind_delete"},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    assertBytes(
        makeRow(
            1,
            [&](auto& writer) {
              writer.writeRowKind(testData.kind);
              writer.writeInt(0, 1);
            }),
        testData.name);
    const auto bytes = fixture(testData.name);
    const auto reader = PaimonBinaryReader::row(bytes, 1);
    EXPECT_EQ(reader.rowKind(), testData.kind);
    EXPECT_EQ(reader.getInt(0), 1);
  }
}

TEST(PaimonBinaryRowTest, primitives) {
  assertBytes(
      makeRow(
          8,
          [](auto& writer) {
            writer.writeBoolean(0, true);
            writer.writeByte(1, -2);
            writer.writeShort(2, -300);
            writer.writeInt(3, -70'000);
            writer.writeLong(4, -5'000'000'000);
            writer.writeFloat(5, -1.5f);
            writer.writeDouble(6, 2.25);
            writer.writeInt(7, 19'000);
          }),
      "primitives");

  const auto bytes = fixture("primitives");
  const auto reader = PaimonBinaryReader::row(bytes, 8);
  EXPECT_EQ(reader.rowKind(), PaimonRowKind::kInsert);
  for (auto i = 0; i < 8; ++i) {
    EXPECT_FALSE(reader.isNullAt(i));
  }
  EXPECT_TRUE(reader.getBoolean(0));
  EXPECT_EQ(reader.getByte(1), -2);
  EXPECT_EQ(reader.getShort(2), -300);
  EXPECT_EQ(reader.getInt(3), -70'000);
  EXPECT_EQ(reader.getLong(4), -5'000'000'000);
  EXPECT_EQ(reader.getFloat(5), -1.5f);
  EXPECT_EQ(reader.getDouble(6), 2.25);
  EXPECT_EQ(reader.getInt(7), 19'000);
}

TEST(PaimonBinaryRowTest, nulls) {
  // Fields: BOOLEAN, INT, BIGINT, STRING, BYTES, DECIMAL(10, 2),
  // DECIMAL(38, 2), TIMESTAMP(3), TIMESTAMP(6), ARRAY<INT>, MAP<INT, INT> and
  // ROW<INT>. Paimon Java writes null decimals of precision over 18 and null
  // timestamps of precision over 3 into the variable-length part.
  assertBytes(
      makeRow(
          12,
          [](auto& writer) {
            for (auto i = 0; i < 6; ++i) {
              writer.setNullAt(i);
            }
            writer.writeDecimal(6, std::nullopt, 38);
            writer.setNullAt(7);
            writer.writeTimestamp(8, std::nullopt, 6);
            for (auto i = 9; i < 12; ++i) {
              writer.setNullAt(i);
            }
          }),
      "nulls");

  const auto bytes = fixture("nulls");
  const auto reader = PaimonBinaryReader::row(bytes, 12);
  for (auto i = 0; i < 12; ++i) {
    EXPECT_TRUE(reader.isNullAt(i));
  }
}

TEST(PaimonBinaryRowTest, floatSpecialValues) {
  const auto nan = std::bit_cast<float>(uint32_t{0x7fc00001});
  const auto doubleNan = std::bit_cast<double>(uint64_t{0x7ff8000000000001});
  assertBytes(
      makeRow(
          6,
          [&](auto& writer) {
            writer.writeFloat(0, nan);
            writer.writeFloat(1, -0.0f);
            writer.writeFloat(2, -std::numeric_limits<float>::infinity());
            writer.writeDouble(3, doubleNan);
            writer.writeDouble(4, -0.0);
            writer.writeDouble(5, std::numeric_limits<double>::infinity());
          }),
      "float_special_values");

  // Rows keep the bits of a NaN.
  const auto bytes = fixture("float_special_values");
  const auto reader = PaimonBinaryReader::row(bytes, 6);
  EXPECT_EQ(std::bit_cast<uint32_t>(reader.getFloat(0)), 0x7fc00001);
  EXPECT_TRUE(std::signbit(reader.getFloat(1)));
  EXPECT_EQ(reader.getFloat(2), -std::numeric_limits<float>::infinity());
  EXPECT_EQ(std::bit_cast<uint64_t>(reader.getDouble(3)), 0x7ff8000000000001);
  EXPECT_TRUE(std::signbit(reader.getDouble(4)));
  EXPECT_EQ(reader.getDouble(5), std::numeric_limits<double>::infinity());
}

TEST(PaimonBinaryRowTest, strings) {
  // Values of up to 7 bytes fill their slot. The last value has 3 characters
  // in 8 bytes.
  const std::vector<std::string> values = {
      "",
      "a",
      "1234567",
      "12345678",
      "123456789",
      "0123456789abcdef",
      "0123456789abcdefg",
      "\xc3\xa9\xe6\xbc\xa2\xe5\xad\x97",
  };
  assertBytes(
      makeRow(
          8,
          [&](auto& writer) {
            for (int32_t i = 0; i < std::ssize(values); ++i) {
              writer.writeBinary(i, values[i]);
            }
          }),
      "strings");

  const auto bytes = fixture("strings");
  const auto reader = PaimonBinaryReader::row(bytes, 8);
  for (int32_t i = 0; i < std::ssize(values); ++i) {
    EXPECT_EQ(reader.getBinary(i), values[i]);
  }
}

TEST(PaimonBinaryRowTest, binaries) {
  const std::vector<std::string> values = {
      std::string(),
      std::string("\x00\x01\x02\x03\x04\x05\xff", 7),
      std::string("\xff\x00\x00\x00\x00\x00\x00\x01", 8),
  };
  assertBytes(
      makeRow(
          3,
          [&](auto& writer) {
            for (int32_t i = 0; i < std::ssize(values); ++i) {
              writer.writeBinary(i, values[i]);
            }
          }),
      "binaries");

  const auto bytes = fixture("binaries");
  const auto reader = PaimonBinaryReader::row(bytes, 3);
  for (int32_t i = 0; i < std::ssize(values); ++i) {
    EXPECT_EQ(reader.getBinary(i), values[i]);
  }
}

TEST(PaimonBinaryRowTest, decimals) {
  struct TestParam {
    int128_t unscaled;
    int32_t precision;
  };
  const auto maxUnscaled = HugeInt::parse(std::string(38, '9'));
  const std::vector<TestParam> values = {
      {999'999'999'999'999'999, 18},
      {-123'456'789'012'345'678, 18},
      {0, 19},
      {1, 38},
      {-1, 38},
      {127, 38},
      {128, 38},
      {-128, 38},
      {-129, 38},
      {maxUnscaled, 38},
      {-maxUnscaled, 38},
      {HugeInt::parse("12345678901234567890123456789012345678"), 38},
  };
  assertBytes(
      makeRow(
          std::ssize(values),
          [&](auto& writer) {
            for (int32_t i = 0; i < std::ssize(values); ++i) {
              writer.writeDecimal(i, values[i].unscaled, values[i].precision);
            }
          }),
      "decimals");

  const auto bytes = fixture("decimals");
  const auto reader = PaimonBinaryReader::row(bytes, std::ssize(values));
  for (int32_t i = 0; i < std::ssize(values); ++i) {
    SCOPED_TRACE(fmt::format("field {}", i));
    EXPECT_EQ(reader.getDecimal(i, values[i].precision), values[i].unscaled);
  }
}

TEST(PaimonBinaryRowTest, timestamps) {
  struct TestParam {
    Timestamp value;
    int32_t precision;
    // The value that Paimon keeps, without the nanoseconds of the millisecond
    // for precisions up to 3.
    Timestamp stored;
  };
  const std::vector<TestParam> values = {
      {Timestamp::fromMillis(1'700'000'000'123),
       3,
       Timestamp::fromMillis(1'700'000'000'123)},
      {Timestamp::fromMillis(-1), 3, Timestamp::fromMillis(-1)},
      {Timestamp(0, 5'999'999), 3, Timestamp::fromMillis(5)},
      {Timestamp(1'700'000'000, 123'456'000),
       6,
       Timestamp(1'700'000'000, 123'456'000)},
      {Timestamp(1'700'000'000, 123'456'789),
       9,
       Timestamp(1'700'000'000, 123'456'789)},
      {Timestamp(-1, 999'999'999), 9, Timestamp(-1, 999'999'999)},
      {Timestamp(86'400, 1'000), 6, Timestamp(86'400, 1'000)},
  };
  assertBytes(
      makeRow(
          std::ssize(values),
          [&](auto& writer) {
            for (int32_t i = 0; i < std::ssize(values); ++i) {
              writer.writeTimestamp(i, values[i].value, values[i].precision);
            }
          }),
      "timestamps");

  const auto bytes = fixture("timestamps");
  const auto reader = PaimonBinaryReader::row(bytes, std::ssize(values));
  for (int32_t i = 0; i < std::ssize(values); ++i) {
    SCOPED_TRACE(fmt::format("field {}", i));
    EXPECT_EQ(reader.getTimestamp(i, values[i].precision), values[i].stored);
  }
}

// Returns the memory pool of the vectors of the tests.
memory::MemoryPool* pool() {
  static const auto leafPool = [] {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
    return memory::memoryManager()->addLeafPool();
  }();
  return leafPool.get();
}

TEST(PaimonBinaryRowTest, writeField) {
  test::VectorMaker maker(pool());
  const Timestamp timestamp(1'700'000'000, 123'456'789);
  const auto longUnscaled = HugeInt::build(1, 2);
  struct Field {
    VectorPtr values;
    int32_t timestampPrecision{0};
  };
  // Row 0 of each field holds a value, and row 1 a null.
  const std::vector<Field> fields = {
      {maker.flatVectorNullable<bool>({true, std::nullopt})},
      {maker.flatVectorNullable<int8_t>({-8, std::nullopt})},
      {maker.flatVectorNullable<int16_t>({-16, std::nullopt})},
      {maker.flatVectorNullable<int32_t>({-32, std::nullopt})},
      {maker.flatVectorNullable<int64_t>({-64, std::nullopt})},
      {maker.flatVectorNullable<float>({1.5F, std::nullopt})},
      {maker.flatVectorNullable<double>({2.5, std::nullopt})},
      {maker.flatVectorNullable<int32_t>({19'000, std::nullopt}, DATE())},
      {maker.flatVectorNullable<int64_t>(
          {12'345, std::nullopt}, DECIMAL(10, 2))},
      {maker.flatVectorNullable<int128_t>(
          {longUnscaled, std::nullopt}, DECIMAL(38, 2))},
      {maker.flatVectorNullable<std::string>({"short", std::nullopt})},
      {maker.flatVectorNullable<std::string>({kLongString, std::nullopt})},
      {maker.flatVectorNullable<std::string>(
          {kLongString, std::nullopt}, VARBINARY())},
      {maker.flatVectorNullable<Timestamp>({timestamp, std::nullopt}), 3},
      {maker.flatVectorNullable<Timestamp>({timestamp, std::nullopt}), 6},
  };
  const auto numFields = static_cast<int32_t>(fields.size());
  const auto writeRow = [&](vector_size_t row) {
    auto writer = PaimonBinaryWriter::row(numFields);
    for (int32_t i = 0; i < numFields; ++i) {
      const DecodedVector decoded(*fields[i].values);
      writer.writeField(
          i,
          decoded,
          row,
          *fields[i].values->type(),
          fields[i].timestampPrecision);
    }
    return std::string(writer.complete());
  };
  // Writes the fields from the Variants of the same values.
  const auto writeVariantRow = [&](vector_size_t row) {
    auto writer = PaimonBinaryWriter::row(numFields);
    for (int32_t i = 0; i < numFields; ++i) {
      writer.writeField(
          i,
          fields[i].values->variantAt(row),
          *fields[i].values->type(),
          fields[i].timestampPrecision);
    }
    return std::string(writer.complete());
  };

  const auto values = makeRow(numFields, [&](auto& writer) {
    writer.writeBoolean(0, true);
    writer.writeByte(1, -8);
    writer.writeShort(2, -16);
    writer.writeInt(3, -32);
    writer.writeLong(4, -64);
    writer.writeFloat(5, 1.5F);
    writer.writeDouble(6, 2.5);
    writer.writeInt(7, 19'000);
    writer.writeDecimal(8, 12'345, 10);
    writer.writeDecimal(9, longUnscaled, 38);
    writer.writeBinary(10, "short");
    writer.writeBinary(11, kLongString);
    writer.writeBinary(12, kLongString);
    writer.writeTimestamp(13, timestamp, 3);
    writer.writeTimestamp(14, timestamp, 6);
  });
  EXPECT_EQ(folly::hexlify(writeRow(0)), folly::hexlify(values));
  EXPECT_EQ(folly::hexlify(writeVariantRow(0)), folly::hexlify(values));

  // A null decimal of precision over 18 and a null timestamp of precision over
  // 3 keep their bytes of the variable-length part, as in Paimon Java.
  const auto nulls = makeRow(numFields, [&](auto& writer) {
    for (int32_t i = 0; i < numFields; ++i) {
      writer.setNullAt(i);
    }
    writer.writeDecimal(9, std::nullopt, 38);
    writer.writeTimestamp(14, std::nullopt, 6);
  });
  EXPECT_EQ(folly::hexlify(writeRow(1)), folly::hexlify(nulls));
  EXPECT_EQ(folly::hexlify(writeVariantRow(1)), folly::hexlify(nulls));

  const auto arrays = maker.arrayVector<int32_t>({{1}});
  const DecodedVector decoded(*arrays);
  auto writer = PaimonBinaryWriter::row(1);
  VELOX_ASSERT_THROW(
      writer.writeField(0, decoded, 0, *arrays->type(), 0),
      "Type of a Paimon BinaryRow field is not supported: ARRAY<INTEGER>");
  VELOX_ASSERT_THROW(
      writer.writeField(0, arrays->variantAt(0), *arrays->type(), 0),
      "Type of a Paimon BinaryRow field is not supported: ARRAY<INTEGER>");
}

TEST(PaimonBinaryRowTest, setNullField) {
  // A null DECIMAL of precision over 18 and a null TIMESTAMP of precision over
  // 3 keep their bytes of the variable-length part. Other nulls only set their
  // null bit, a TIMESTAMP of precision 3 and a short DECIMAL included.
  const auto actual = makeRow(5, [](auto& writer) {
    writer.setNullField(0, *DECIMAL(38, 2), 0);
    writer.setNullField(1, *TIMESTAMP(), 6);
    writer.setNullField(2, *TIMESTAMP(), 3);
    writer.setNullField(3, *DECIMAL(10, 2), 0);
    writer.setNullField(4, *VARCHAR(), 0);
  });
  const auto expected = makeRow(5, [](auto& writer) {
    writer.writeDecimal(0, std::nullopt, 38);
    writer.writeTimestamp(1, std::nullopt, 6);
    writer.setNullAt(2);
    writer.setNullAt(3);
    writer.setNullAt(4);
  });
  EXPECT_EQ(folly::hexlify(actual), folly::hexlify(expected));
  // 8 bytes of row kind and null bits, 5 slots, 16 bytes of the decimal and
  // 8 bytes of the timestamp.
  EXPECT_EQ(actual.size(), 8 + 5 * 8 + 16 + 8);
}

TEST(PaimonBinaryRowTest, nestedRows) {
  // Fields: ROW<INT, STRING, ROW<BIGINT, DECIMAL(38, 2)>> twice, then INT.
  const auto first = makeRow(3, [](auto& writer) {
    writer.writeInt(0, 1);
    writer.writeBinary(1, kLongString);
    writer.writeNested(2, makeRow(2, [](auto& inner) {
                         inner.writeLong(0, 2);
                         inner.writeDecimal(1, std::nullopt, 38);
                       }));
  });
  const auto second = makeRow(3, [](auto& writer) {
    writer.writeRowKind(PaimonRowKind::kDelete);
    writer.setNullAt(0);
    writer.writeBinary(1, "short");
    writer.setNullAt(2);
  });
  assertBytes(
      makeRow(
          3,
          [&](auto& writer) {
            writer.writeNested(0, first);
            writer.writeNested(1, second);
            writer.writeInt(2, 3);
          }),
      "nested_rows");

  const auto bytes = fixture("nested_rows");
  const auto reader = PaimonBinaryReader::row(bytes, 3);
  EXPECT_EQ(reader.getInt(2), 3);

  const auto firstReader = PaimonBinaryReader::row(reader.getNested(0), 3);
  EXPECT_EQ(firstReader.rowKind(), PaimonRowKind::kInsert);
  EXPECT_EQ(firstReader.getInt(0), 1);
  EXPECT_EQ(firstReader.getBinary(1), kLongString);
  const auto innerReader = PaimonBinaryReader::row(firstReader.getNested(2), 2);
  EXPECT_EQ(innerReader.getLong(0), 2);
  EXPECT_TRUE(innerReader.isNullAt(1));

  const auto secondReader = PaimonBinaryReader::row(reader.getNested(1), 3);
  EXPECT_EQ(secondReader.rowKind(), PaimonRowKind::kDelete);
  EXPECT_TRUE(secondReader.isNullAt(0));
  EXPECT_EQ(secondReader.getBinary(1), "short");
  EXPECT_TRUE(secondReader.isNullAt(2));
}

TEST(PaimonBinaryRowTest, arrays) {
  const auto nan = std::bit_cast<float>(uint32_t{0x7fc00001});
  const auto doubleNan = std::bit_cast<double>(uint64_t{0x7ff8000000000001});
  // Arrays write a NaN as Java's canonical NaN, and write no null decimal or
  // timestamp into the variable-length part.
  const std::vector<std::string> arrays = {
      makeArray(
          3,
          INTEGER(),
          [](auto& writer) {
            writer.writeInt(0, 1);
            writer.setNullAt(1);
            writer.writeInt(2, 3);
          }),
      makeArray(
          3,
          BOOLEAN(),
          [](auto& writer) {
            writer.writeBoolean(0, true);
            writer.writeBoolean(1, false);
            writer.setNullAt(2);
          }),
      makeArray(
          2,
          SMALLINT(),
          [](auto& writer) {
            writer.writeShort(0, -1);
            writer.setNullAt(1);
          }),
      makeArray(0, BIGINT(), [](auto&) {}),
      makeArray(
          3,
          VARCHAR(),
          [](auto& writer) {
            writer.writeBinary(0, "a");
            writer.setNullAt(1);
            writer.writeBinary(2, kLongString);
          }),
      makeArray(
          2,
          REAL(),
          [&](auto& writer) {
            writer.writeFloat(0, nan);
            writer.writeFloat(1, -0.0f);
          }),
      makeArray(
          2,
          DOUBLE(),
          [&](auto& writer) {
            writer.writeDouble(0, doubleNan);
            writer.setNullAt(1);
          }),
      makeArray(
          2,
          DECIMAL(38, 2),
          [](auto& writer) {
            writer.writeDecimal(0, 123, 38);
            writer.setNullAt(1);
          }),
      makeArray(
          2,
          TIMESTAMP(),
          [](auto& writer) {
            writer.writeTimestamp(0, Timestamp(0, 1'002'000), 6);
            writer.setNullAt(1);
          }),
      makeArray(
          3,
          ARRAY(INTEGER()),
          [](auto& writer) {
            writer.writeNested(0, makeArray(1, INTEGER(), [](auto& inner) {
                                 inner.writeInt(0, 1);
                               }));
            writer.setNullAt(1);
            writer.writeNested(2, makeArray(0, INTEGER(), [](auto&) {}));
          }),
      makeArray(
          2,
          ROW({INTEGER(), VARCHAR()}),
          [](auto& writer) {
            writer.writeNested(0, makeRow(2, [](auto& inner) {
                                 inner.writeInt(0, 1);
                                 inner.writeBinary(1, "x");
                               }));
            writer.setNullAt(1);
          }),
  };
  assertBytes(
      makeRow(
          std::ssize(arrays),
          [&](auto& writer) {
            for (int32_t i = 0; i < std::ssize(arrays); ++i) {
              writer.writeNested(i, arrays[i]);
            }
          }),
      "arrays");

  const auto bytes = fixture("arrays");
  const auto reader = PaimonBinaryReader::row(bytes, std::ssize(arrays));
  {
    const auto ints = PaimonBinaryReader::array(reader.getNested(0));
    ASSERT_EQ(ints.size(), 3);
    EXPECT_EQ(ints.getInt(0), 1);
    EXPECT_TRUE(ints.isNullAt(1));
    EXPECT_EQ(ints.getInt(2), 3);
  }
  {
    const auto booleans = PaimonBinaryReader::array(reader.getNested(1));
    ASSERT_EQ(booleans.size(), 3);
    EXPECT_TRUE(booleans.getBoolean(0));
    EXPECT_FALSE(booleans.getBoolean(1));
    EXPECT_TRUE(booleans.isNullAt(2));
  }
  {
    const auto shorts = PaimonBinaryReader::array(reader.getNested(2));
    ASSERT_EQ(shorts.size(), 2);
    EXPECT_EQ(shorts.getShort(0), -1);
    EXPECT_TRUE(shorts.isNullAt(1));
  }
  EXPECT_EQ(PaimonBinaryReader::array(reader.getNested(3)).size(), 0);
  {
    const auto strings = PaimonBinaryReader::array(reader.getNested(4));
    ASSERT_EQ(strings.size(), 3);
    EXPECT_EQ(strings.getBinary(0), "a");
    EXPECT_TRUE(strings.isNullAt(1));
    EXPECT_EQ(strings.getBinary(2), kLongString);
  }
  {
    const auto floats = PaimonBinaryReader::array(reader.getNested(5));
    ASSERT_EQ(floats.size(), 2);
    EXPECT_EQ(std::bit_cast<uint32_t>(floats.getFloat(0)), 0x7fc00000);
    EXPECT_TRUE(std::signbit(floats.getFloat(1)));
  }
  {
    const auto doubles = PaimonBinaryReader::array(reader.getNested(6));
    ASSERT_EQ(doubles.size(), 2);
    EXPECT_EQ(
        std::bit_cast<uint64_t>(doubles.getDouble(0)), 0x7ff8000000000000);
    EXPECT_TRUE(doubles.isNullAt(1));
  }
  {
    const auto decimals = PaimonBinaryReader::array(reader.getNested(7));
    ASSERT_EQ(decimals.size(), 2);
    EXPECT_EQ(decimals.getDecimal(0, 38), 123);
    EXPECT_TRUE(decimals.isNullAt(1));
  }
  {
    const auto timestamps = PaimonBinaryReader::array(reader.getNested(8));
    ASSERT_EQ(timestamps.size(), 2);
    EXPECT_EQ(timestamps.getTimestamp(0, 6), Timestamp(0, 1'002'000));
    EXPECT_TRUE(timestamps.isNullAt(1));
  }
  {
    const auto nested = PaimonBinaryReader::array(reader.getNested(9));
    ASSERT_EQ(nested.size(), 3);
    const auto first = PaimonBinaryReader::array(nested.getNested(0));
    ASSERT_EQ(first.size(), 1);
    EXPECT_EQ(first.getInt(0), 1);
    EXPECT_TRUE(nested.isNullAt(1));
    EXPECT_EQ(PaimonBinaryReader::array(nested.getNested(2)).size(), 0);
  }
  {
    const auto rows = PaimonBinaryReader::array(reader.getNested(10));
    ASSERT_EQ(rows.size(), 2);
    const auto first = PaimonBinaryReader::row(rows.getNested(0), 2);
    EXPECT_EQ(first.getInt(0), 1);
    EXPECT_EQ(first.getBinary(1), "x");
    EXPECT_TRUE(rows.isNullAt(1));
  }
}

TEST(PaimonBinaryRowTest, wideArray) {
  // 33 elements take two 4-byte words of null bits.
  const auto isNull = [](int32_t i) { return i == 0 || i == 31 || i == 32; };
  const auto elements = makeArray(33, INTEGER(), [&](auto& writer) {
    for (auto i = 0; i < 33; ++i) {
      if (isNull(i)) {
        writer.setNullAt(i);
      } else {
        writer.writeInt(i, i);
      }
    }
  });
  assertBytes(
      makeRow(1, [&](auto& writer) { writer.writeNested(0, elements); }),
      "wide_array");

  const auto bytes = fixture("wide_array");
  const auto reader =
      PaimonBinaryReader::array(PaimonBinaryReader::row(bytes, 1).getNested(0));
  ASSERT_EQ(reader.size(), 33);
  for (auto i = 0; i < 33; ++i) {
    SCOPED_TRACE(fmt::format("element {}", i));
    EXPECT_EQ(reader.isNullAt(i), isNull(i));
    if (!isNull(i)) {
      EXPECT_EQ(reader.getInt(i), i);
    }
  }
}

TEST(PaimonBinaryRowTest, maps) {
  const std::string longKey{"a key longer than seven"};
  // MAP<STRING, INT> {"a": 1, longKey: null}.
  const auto stringToInt = PaimonBinaryWriter::map(
      makeArray(
          2,
          VARCHAR(),
          [&](auto& writer) {
            writer.writeBinary(0, "a");
            writer.writeBinary(1, longKey);
          }),
      makeArray(2, INTEGER(), [](auto& writer) {
        writer.writeInt(0, 1);
        writer.setNullAt(1);
      }));
  // MAP<INT, ARRAY<STRING>> {1: ["x"], 2: null}.
  const auto intToArray = PaimonBinaryWriter::map(
      makeArray(
          2,
          INTEGER(),
          [](auto& writer) {
            writer.writeInt(0, 1);
            writer.writeInt(1, 2);
          }),
      makeArray(2, ARRAY(VARCHAR()), [](auto& writer) {
        writer.writeNested(0, makeArray(1, VARCHAR(), [](auto& inner) {
                             inner.writeBinary(0, "x");
                           }));
        writer.setNullAt(1);
      }));
  assertBytes(
      makeRow(
          2,
          [&](auto& writer) {
            writer.writeNested(0, stringToInt);
            writer.writeNested(1, intToArray);
          }),
      "maps");

  const auto bytes = fixture("maps");
  const auto reader = PaimonBinaryReader::row(bytes, 2);
  {
    const auto [keys, values] = PaimonBinaryReader::map(reader.getNested(0));
    ASSERT_EQ(keys.size(), 2);
    EXPECT_EQ(keys.getBinary(0), "a");
    EXPECT_EQ(keys.getBinary(1), longKey);
    EXPECT_EQ(values.getInt(0), 1);
    EXPECT_TRUE(values.isNullAt(1));
  }
  {
    const auto [keys, values] = PaimonBinaryReader::map(reader.getNested(1));
    ASSERT_EQ(keys.size(), 2);
    EXPECT_EQ(keys.getInt(0), 1);
    EXPECT_EQ(keys.getInt(1), 2);
    const auto first = PaimonBinaryReader::array(values.getNested(0));
    ASSERT_EQ(first.size(), 1);
    EXPECT_EQ(first.getBinary(0), "x");
    EXPECT_TRUE(values.isNullAt(1));
  }
}

TEST(PaimonBinaryRowTest, wideRow) {
  // The header byte and 57 fields take two 8-byte words of null bits.
  assertBytes(
      makeRow(
          57,
          [](auto& writer) {
            for (auto i = 0; i < 55; ++i) {
              writer.writeLong(i, i);
            }
            writer.setNullAt(55);
            writer.setNullAt(56);
          }),
      "wide_row");

  const auto bytes = fixture("wide_row");
  const auto reader = PaimonBinaryReader::row(bytes, 57);
  for (auto i = 0; i < 55; ++i) {
    EXPECT_FALSE(reader.isNullAt(i));
    EXPECT_EQ(reader.getLong(i), i);
  }
  EXPECT_TRUE(reader.isNullAt(55));
  EXPECT_TRUE(reader.isNullAt(56));
}

TEST(PaimonBinaryRowTest, reset) {
  auto writer = PaimonBinaryWriter::row(2);
  writer.writeRowKind(PaimonRowKind::kDelete);
  writer.writeBinary(0, kLongString);
  writer.setNullAt(1);

  writer.reset();
  writer.writeInt(0, 1);
  writer.writeLong(1, 2);
  EXPECT_EQ(
      folly::hexlify(writer.complete()),
      folly::hexlify(makeRow(2, [](auto& fresh) {
        fresh.writeInt(0, 1);
        fresh.writeLong(1, 2);
      })));
}

TEST(PaimonBinaryRowTest, serialize) {
  // The number of fields as a big-endian int, then the row.
  const auto empty = makeRow(0, [](auto&) {});
  const auto serializedEmpty = PaimonBinaryRow::serialize(0, empty);
  EXPECT_EQ(folly::hexlify(serializedEmpty), "000000000000000000000000");
  EXPECT_EQ(PaimonBinaryRow::deserialize(serializedEmpty, 0), empty);

  const auto row = makeRow(1, [](auto& writer) { writer.writeInt(0, 5); });
  const auto serialized = PaimonBinaryRow::serialize(1, row);
  EXPECT_EQ(
      folly::hexlify(serialized),
      "00000001000000000000000005000000"
      "00000000");
  EXPECT_EQ(PaimonBinaryRow::deserialize(serialized, 1), row);

  VELOX_ASSERT_USER_THROW(
      PaimonBinaryRow::deserialize(serialized, 2),
      "(1 vs. 2) Serialized BinaryRow must have the expected number of fields.");
  VELOX_ASSERT_USER_THROW(
      PaimonBinaryRow::deserialize(std::string_view("\0\0", 2), 0),
      "(2 vs. 4) Serialized BinaryRow is too short for its number of fields.");
  VELOX_ASSERT_THROW(PaimonBinaryRow::serialize(-1, row), "(-1 vs. 0)");
}

TEST(PaimonBinaryRowTest, errors) {
  auto writer = PaimonBinaryWriter::row(1);
  VELOX_ASSERT_THROW(
      writer.writeDecimal(0, std::nullopt, 18),
      "A null decimal of precision 18 or less must be written with setNullAt(): precision 18");
  VELOX_ASSERT_THROW(
      writer.writeTimestamp(0, std::nullopt, 3),
      "A null timestamp of precision 3 or less must be written with setNullAt(): precision 3");
  VELOX_ASSERT_THROW(writer.writeInt(1, 0), "(1 vs. 1)");

  auto arrayWriter = PaimonBinaryWriter::array(1, *INTEGER());
  VELOX_ASSERT_THROW(
      arrayWriter.writeRowKind(PaimonRowKind::kDelete),
      "Row kind must be written to a row, not an array.");

  VELOX_ASSERT_THROW(
      PaimonBinaryWriter::row(std::numeric_limits<int32_t>::max()),
      "BinaryRow or BinaryArray is too large: 17448304640 bytes");
  VELOX_ASSERT_THROW(
      PaimonBinaryWriter::array(std::numeric_limits<int32_t>::max(), *BIGINT()),
      "BinaryRow or BinaryArray is too large: 17448304640 bytes");

  VELOX_ASSERT_THROW(
      PaimonBinaryReader::row(fixture("empty"), 1),
      "BinaryRow is too short for its fields: 1");
  VELOX_ASSERT_THROW(
      PaimonBinaryReader::array(std::string_view("\x01\x00", 2)),
      "BinaryArray is too short.");
  VELOX_ASSERT_THROW(
      PaimonBinaryReader::array(std::string_view("\xff\xff\xff\x7f", 4)),
      "BinaryArray is too short for its elements: 2147483647");

  // The null bits of the array fit, but its slots do not.
  auto truncated = makeArray(1'000, BOOLEAN(), [](auto& /*writer*/) {});
  truncated.resize(200);
  VELOX_ASSERT_THROW(
      PaimonBinaryReader::array(truncated),
      "BinaryArray is too short for its elements: 1000");

  // The last string of the row points past its end.
  auto bytes = fixture("strings");
  bytes.resize(bytes.size() - 8);
  VELOX_ASSERT_THROW(
      PaimonBinaryReader::row(bytes, 8).getBinary(7),
      "Value in BinaryRow is out of bounds");
}

} // namespace
} // namespace facebook::velox::connector::paimon
