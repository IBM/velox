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
#include "velox/connectors/paimon/PaimonFileIndexWriter.h"

#include <folly/String.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::connector::paimon {
namespace {

// A file index in Paimon Java's FileIndexFormat: its column, its type and its
// bytes.
struct Index {
  std::string column;
  std::string type;
  std::string bytes;
};

// Returns the file indexes in 'bytes' in the order of the head, and checks the
// layout: the head and its size, then the indexes one after another up to the
// end of 'bytes'.
std::vector<Index> parseFileIndex(std::string_view bytes) {
  size_t position{0};
  const auto read = [&](uint64_t size) {
    VELOX_CHECK_LE(position + size, bytes.size());
    const auto value = bytes.substr(position, size);
    position += size;
    return value;
  };
  const auto readBigEndian = [&](uint64_t size) {
    uint64_t value{0};
    for (const auto byte : read(size)) {
      value = (value << 8) | static_cast<uint8_t>(byte);
    }
    return value;
  };
  EXPECT_EQ(readBigEndian(8), uint64_t{1'493'475'289'347'502});
  EXPECT_EQ(readBigEndian(4), uint64_t{1});
  const auto headSize = readBigEndian(4);
  const auto numColumns = readBigEndian(4);
  std::vector<Index> indexes;
  uint64_t end{headSize};
  for (uint64_t i = 0; i < numColumns; ++i) {
    const std::string column(read(readBigEndian(2)));
    const auto numIndexes = readBigEndian(4);
    for (uint64_t j = 0; j < numIndexes; ++j) {
      std::string type(read(readBigEndian(2)));
      const auto start = readBigEndian(4);
      const auto size = readBigEndian(4);
      EXPECT_EQ(start, end);
      VELOX_CHECK_LE(start + size, bytes.size());
      indexes.push_back(
          {column, std::move(type), std::string(bytes.substr(start, size))});
      end = start + size;
    }
  }
  EXPECT_EQ(readBigEndian(4), uint64_t{0});
  EXPECT_EQ(position, headSize);
  EXPECT_EQ(end, bytes.size());
  return indexes;
}

class PaimonFileIndexWriterTest : public testing::Test,
                                  public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  static RowTypePtr rowType() {
    return ROW({
        {"i", INTEGER()},
        {"s", VARCHAR()},
        {"ts", TIMESTAMP()},
        {"m", MAP(VARCHAR(), BIGINT())},
    });
  }

  static PaimonInsertTableHandle makeHandle(
      std::unordered_map<std::string, std::string> options) {
    return PaimonInsertTableHandle(
        "file:/warehouse/db.db/t",
        /*schemaId=*/0,
        rowType(),
        {{1, {}}, {2, {}}, {3, {}}, {4, {{-1, {}}, {-1, {}}}}},
        /*timestampPrecisions=*/{{"ts", 6}},
        /*charLengths=*/{},
        /*partitionKeys=*/{},
        /*primaryKeys=*/{},
        std::move(options),
        /*overwrite=*/false,
        /*restore=*/nullptr,
        /*schemas=*/{});
  }

  // Options of a bloom filter and a bitmap index of each column, and of the
  // values of map keys 'a' and 'b'.
  static std::unordered_map<std::string, std::string> allIndexes() {
    return {
        {"file-index.bloom-filter.columns", "s,i,ts,m[b]"},
        {"file-index.bloom-filter.i.items", "10"},
        {"file-index.bloom-filter.s.items", "10"},
        {"file-index.bloom-filter.ts.items", "10"},
        {"file-index.bloom-filter.m.items", "10"},
        {"file-index.bitmap.columns", "s,i,ts,m[a]"},
    };
  }

  // Returns rows 'firstRow' to 'firstRow' + 'numRows' - 1 of 20 rows with
  // nulls, values that repeat, and maps that lack a key or are null.
  RowVectorPtr makeRows(int32_t firstRow, vector_size_t numRows) {
    static const std::vector<std::string> kStrings{
        "apple", "\xc3\xa9", "", "apple pie"};
    std::vector<std::optional<
        std::vector<std::pair<StringView, std::optional<int64_t>>>>>
        maps;
    for (vector_size_t row = 0; row < numRows; ++row) {
      const auto r = firstRow + row;
      if (r % 5 == 0) {
        maps.emplace_back(std::nullopt);
        continue;
      }
      std::vector<std::pair<StringView, std::optional<int64_t>>> entries;
      entries.emplace_back(
          "a", r % 7 == 1 ? std::nullopt : std::optional<int64_t>(r % 3));
      if (r % 2 == 0) {
        entries.emplace_back("b", r);
      }
      maps.emplace_back(std::move(entries));
    }
    return makeRowVector(
        rowType()->names(),
        {
            makeFlatVector<int32_t>(
                numRows,
                [&](auto row) { return (firstRow + row) * 7 % 5; },
                [&](auto row) { return (firstRow + row) % 6 == 0; }),
            makeFlatVector<std::string>(
                numRows,
                [&](auto row) { return kStrings[(firstRow + row) % 4]; },
                [&](auto row) { return (firstRow + row) % 8 == 4; }),
            makeFlatVector<Timestamp>(
                numRows,
                [&](auto row) {
                  const auto r = firstRow + row;
                  return Timestamp(1'704'067'200 + r % 3, r % 2 * 456'789);
                }),
            makeNullableMapVector<StringView, int64_t>(maps),
        });
  }

  // Returns the indexes of 'batches' that a writer of 'handle' writes.
  std::string write(
      const PaimonInsertTableHandle& handle,
      const std::vector<RowVectorPtr>& batches) {
    PaimonFileIndexWriter writer(handle, pool());
    for (const auto& batch : batches) {
      writer.add(*batch);
    }
    return writer.serialize();
  }
};

TEST_F(PaimonFileIndexWriterTest, layout) {
  const auto indexes =
      parseFileIndex(write(makeHandle(allIndexes()), {makeRows(0, 20)}));
  // The format lists the indexes by column, map key and type, and the indexes
  // of a column together.
  std::vector<std::pair<std::string, std::string>> columnsAndTypes;
  for (const auto& index : indexes) {
    EXPECT_FALSE(index.bytes.empty());
    columnsAndTypes.emplace_back(index.column, index.type);
  }
  EXPECT_THAT(
      columnsAndTypes,
      testing::ElementsAre(
          testing::Pair("i", "bloom-filter"),
          testing::Pair("i", "bitmap"),
          testing::Pair("m[a]", "bitmap"),
          testing::Pair("m[b]", "bloom-filter"),
          testing::Pair("s", "bloom-filter"),
          testing::Pair("s", "bitmap"),
          testing::Pair("ts", "bloom-filter"),
          testing::Pair("ts", "bitmap")));
}

TEST_F(PaimonFileIndexWriterTest, batches) {
  // The indexes of rows do not depend on the batches that bring them, or on
  // the encodings of their columns.
  const auto handle = makeHandle(allIndexes());
  const auto expected = write(handle, {makeRows(0, 20)});
  const auto split = [&](const std::vector<vector_size_t>& batchSizes) {
    std::vector<RowVectorPtr> batches;
    int32_t firstRow{0};
    for (const auto batchSize : batchSizes) {
      batches.emplace_back(makeRows(firstRow, batchSize));
      firstRow += batchSize;
    }
    VELOX_CHECK_EQ(firstRow, 20);
    return batches;
  };
  struct TestParam {
    std::string testName;
    std::vector<RowVectorPtr> batches;

    std::string debugString() const {
      return testName;
    }
  };
  const auto rows = makeRows(0, 20);
  std::vector<VectorPtr> dictionaryColumns;
  for (const auto& column : rows->children()) {
    dictionaryColumns.emplace_back(wrapInDictionary(
        makeIndices(20, [](auto row) { return row; }), column));
  }
  const std::vector<TestParam> testSettings{
      {"batches of 1 row", split(std::vector<vector_size_t>(20, 1))},
      {"batches of 3 and 7 rows", split({3, 7, 3, 7})},
      {"empty batches", split({0, 0, 7, 0, 13, 0})},
      {"dictionaries", {makeRowVector(rowType()->names(), dictionaryColumns)}},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    EXPECT_EQ(
        folly::hexlify(write(handle, testData.batches)),
        folly::hexlify(expected));
  }
}

TEST_F(PaimonFileIndexWriterTest, duplicateMapKeys) {
  // An index of a map key takes the first value of the key in a map that
  // repeats it, as subscripts read it, so that the rows after the map keep
  // their numbers.
  const auto handle = makeHandle(allIndexes());
  const auto rowsWithMaps = [&](const VectorPtr& maps) {
    return makeRowVector(
        rowType()->names(),
        {
            makeFlatVector<int32_t>({1, 2, 3}),
            makeFlatVector<std::string>({"x", "y", "z"}),
            makeFlatVector<Timestamp>(
                {Timestamp(1, 0), Timestamp(2, 0), Timestamp(3, 0)}),
            maps,
        });
  };
  const auto duplicateKeys = rowsWithMaps(
      makeMapVector<StringView, int64_t>({
          {{"a", 1}, {"b", 2}, {"a", 3}, {"b", 4}},
          {{"a", 5}},
          {{"b", 6}},
      }));
  const auto firstValues = rowsWithMaps(
      makeMapVector<StringView, int64_t>({
          {{"a", 1}, {"b", 2}},
          {{"a", 5}},
          {{"b", 6}},
      }));
  EXPECT_EQ(
      folly::hexlify(write(handle, {duplicateKeys})),
      folly::hexlify(write(handle, {firstValues})));
}

TEST_F(PaimonFileIndexWriterTest, noRows) {
  // A writer of no rows, or of empty batches only, writes each index.
  const auto handle = makeHandle(allIndexes());
  const auto expected = write(handle, {});
  EXPECT_EQ(parseFileIndex(expected).size(), 8);
  EXPECT_EQ(
      folly::hexlify(write(handle, {makeRows(0, 0), makeRows(0, 0)})),
      folly::hexlify(expected));
}

TEST_F(PaimonFileIndexWriterTest, noFileIndexes) {
  VELOX_ASSERT_THROW(
      PaimonFileIndexWriter(makeHandle({}), pool()),
      "Paimon table must have file indexes");
}

TEST_F(PaimonFileIndexWriterTest, entryOverBlockSize) {
  // The entry of 'apple' in a bitmap index of version 2 takes 4 + 5 bytes of
  // the string, then its offset and length, more than a block of 16 bytes
  // holds after its number of entries. Paimon Java fails such writes too.
  const auto handle = makeHandle({
      {"file-index.bitmap.columns", "s"},
      {"file-index.bitmap.s.index-block-size", "16 b"},
  });
  VELOX_ASSERT_THROW(
      write(handle, {makeRows(0, 20)}),
      "Paimon bitmap index must have an 'index-block-size' that fits each entry: s");
}

} // namespace
} // namespace facebook::velox::connector::paimon
