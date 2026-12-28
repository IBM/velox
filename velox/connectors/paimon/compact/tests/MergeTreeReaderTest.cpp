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
#include "velox/connectors/paimon/compact/MergeTreeReader.h"

#include <algorithm>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include <fmt/ranges.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/connectors/paimon/PaimonBinaryRow.h"
#include "velox/connectors/paimon/tests/PaimonMergeReaderTestBase.h"

namespace facebook::velox::connector::paimon::compact {
namespace {

class MergeTreeReaderTest : public PaimonMergeReaderTestBase {
 protected:
  // Returns the comparator of the keys of the table of 'tableHandle', whose
  // TIMESTAMP keys have 'timestampPrecision'.
  static KeyComparator makeKeyComparator(
      const PaimonTableHandle& tableHandle,
      int32_t timestampPrecision = 0) {
    const auto& keys = tableHandle.nonPartitionPrimaryKeys();
    std::vector<TypePtr> types;
    types.reserve(keys.size());
    for (const auto& key : keys) {
      types.emplace_back(tableHandle.rowType()->findChild(key));
    }
    return KeyComparator(
        ROW(std::vector<std::string>(keys), std::move(types)),
        std::vector<int32_t>(keys.size(), timestampPrecision));
  }

  // Reads 'sections', the sections of the files that a compaction of a table
  // of the columns 'rowType' keyed by 'id' with 'options' rewrites, 'batchSize'
  // rows at a time. Drops DELETE and UPDATE_BEFORE rows if 'dropDelete'.
  // Returns the rows in order.
  RowVectorPtr readMergeTree(
      const RowTypePtr& rowType,
      std::unordered_map<std::string, std::string> options,
      std::vector<std::vector<PaimonDataFile>> sections,
      bool dropDelete,
      uint64_t batchSize) {
    return readMergeTree(
        *makeTableHandle(rowType, std::move(options)),
        std::move(sections),
        dropDelete,
        batchSize);
  }

  // Reads 'sections' of the table of 'tableHandle' as above.
  RowVectorPtr readMergeTree(
      const PaimonTableHandle& tableHandle,
      std::vector<std::vector<PaimonDataFile>> sections,
      bool dropDelete,
      uint64_t batchSize) {
    MergeTreeReader reader(
        tableHandle,
        makeKeyComparator(tableHandle),
        std::move(sections),
        dropDelete,
        connectorQueryCtx_.get(),
        fileConfig_,
        &fileHandleFactory_,
        /*executor=*/nullptr);
    auto rows = BaseVector::create<RowVector>(
        MergeTreeReader::outputType(tableHandle), 0, pool());
    while (const auto batch = reader.next(batchSize)) {
      EXPECT_GT(batch->size(), 0);
      EXPECT_LE(batch->size(), batchSize);
      rows->append(batch.get());
    }
    // The reader stays at its end.
    EXPECT_EQ(reader.next(batchSize), nullptr);
    return rows;
  }
};

TEST_F(MergeTreeReaderTest, outputType) {
  const auto tableHandle =
      makeTableHandle(ROW({"id", "value"}, BIGINT()), /*options=*/{});
  EXPECT_EQ(
      *MergeTreeReader::outputType(*tableHandle),
      *ROW(
          {{"id", BIGINT()},
           {"value", BIGINT()},
           {"_SEQUENCE_NUMBER", BIGINT()},
           {"_VALUE_KIND", TINYINT()}}));
}

// A compaction merges the rows of each key with the merge engine of the table
// and returns the merged rows in key order. The deduplicate and first-row merge
// engines pick the rows that merge-on-read picks from the same files, those of
// PaimonConnectorTest.primaryKeyMergeOnReadLookup, which explains the picks.
TEST_F(MergeTreeReaderTest, picks) {
  const auto rowType = ROW({"id", "ts", "value"}, BIGINT());
  const auto levelTwo = makeRowVector(
      {"id", "ts", "value"},
      {makeFlatVector<int64_t>({1, 2, 4, 6}),
       makeFlatVector<int64_t>({30, 10, 1, 70}),
       makeFlatVector<int64_t>({120, 220, 420, 620})});
  const auto levelOne = makeRowVector(
      {"id", "ts", "value"},
      {makeFlatVector<int64_t>({1, 3, 4, 6}),
       makeFlatVector<int64_t>({20, 25, 2, 60}),
       makeFlatVector<int64_t>({110, 310, 410, 610})});
  const auto levelZero = makeRowVector(
      {"id", "ts", "value"},
      {makeFlatVector<int64_t>({2, 3}),
       makeFlatVector<int64_t>({15, 5}),
       makeFlatVector<int64_t>({200, 300})});
  const auto newerLevelZero = makeRowVector(
      {"id", "ts", "value"},
      {makeFlatVector<int64_t>({2, 4}),
       makeFlatVector<int64_t>({5, 3}),
       makeFlatVector<int64_t>({230, 430})});
  struct TestParam {
    std::unordered_map<std::string, std::string> options;
    std::vector<int64_t> expectedIds;
    std::vector<int64_t> expectedValues;

    std::string debugString() const {
      std::vector<std::string> entries;
      entries.reserve(options.size());
      for (const auto& [key, value] : options) {
        entries.push_back(fmt::format("{}={}", key, value));
      }
      std::sort(entries.begin(), entries.end());
      return fmt::format("options [{}]", fmt::join(entries, ", "));
    }
  };
  const std::vector<TestParam> testSettings{
      {{{"sequence.field", "ts"}}, {1, 2, 3, 6}, {120, 200, 310, 620}},
      {{{"sequence.field", "ts"}, {"ignore-delete", "true"}},
       {1, 2, 3, 4, 6},
       {120, 200, 310, 410, 620}},
      {{{"sequence.field", "ts"}, {"changelog-producer", "lookup"}},
       {1, 2, 3},
       {110, 200, 310}},
      {{{"sequence.field", "ts"},
        {"force-lookup", "true"},
        {"ignore-delete", "true"}},
       {1, 2, 3, 4},
       {110, 200, 310, 410}},
      {{{"merge-engine", "first-row"}, {"ignore-delete", "true"}},
       {1, 2, 3, 4, 6},
       {120, 220, 310, 420, 620}},
  };
  const auto levelTwoFile = writeDataFile(levelTwo, {1, 2, 3, 4}, /*level=*/2);
  const auto levelOneFile = writeDataFile(
      levelOne,
      {5, 6, 7, 8},
      /*level=*/1,
      {PaimonRowKind::kInsert,
       PaimonRowKind::kInsert,
       PaimonRowKind::kInsert,
       PaimonRowKind::kDelete});
  const auto levelZeroFile = writeDataFile(levelZero, {9, 10});
  const auto newerLevelZeroFile = writeDataFile(
      newerLevelZero,
      {11, 12},
      /*level=*/0,
      {PaimonRowKind::kInsert, PaimonRowKind::kDelete});
  const std::vector<PaimonDataFile> section{
      levelTwoFile, levelOneFile, levelZeroFile, newerLevelZeroFile};
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    const auto rows = readMergeTree(
        rowType,
        testData.options,
        {section},
        /*dropDelete=*/true,
        /*batchSize=*/2);
    test::assertEqualVectors(
        makeFlatVector<int64_t>(testData.expectedIds), rows->childAt("id"));
    test::assertEqualVectors(
        makeFlatVector<int64_t>(testData.expectedValues),
        rows->childAt("value"));
  }
  VELOX_ASSERT_USER_THROW(
      readMergeTree(
          rowType,
          {{"merge-engine", "first-row"}},
          {section},
          /*dropDelete=*/true,
          /*batchSize=*/2),
      fmt::format(
          "Paimon first-row merge engine cannot merge a DELETE or "
          "UPDATE_BEFORE row unless 'ignore-delete' is true: {}",
          newerLevelZeroFile.path));
}

// A compaction returns the merged rows of each section in key order after the
// rows of the sections before it, with the sequence number and kind of each
// merged row. It drops DELETE and UPDATE_BEFORE rows only when asked to, also
// when they end a batch or a section.
TEST_F(MergeTreeReaderTest, sections) {
  const auto rowType = ROW({"id", "value"}, BIGINT());
  const auto older = makeRowVector(
      {"id", "value"},
      {makeFlatVector<int64_t>({1, 2, 3}),
       makeFlatVector<int64_t>({10, 20, 30})});
  const auto newer = makeRowVector(
      {"id", "value"},
      {makeFlatVector<int64_t>({1, 3}), makeFlatVector<int64_t>({11, 31})});
  // Key 4 has only an UPDATE_BEFORE row.
  const auto other = makeRowVector(
      {"id", "value"},
      {makeFlatVector<int64_t>({4, 5}), makeFlatVector<int64_t>({40, 50})});
  const auto rows = makeMergedRows(
      {1, 2, 3, 4, 5},
      {11, 20, 31, 40, 50},
      {4, 2, 5, 6, 7},
      {PaimonRowKind::kUpdateAfter,
       PaimonRowKind::kInsert,
       PaimonRowKind::kDelete,
       PaimonRowKind::kUpdateBefore,
       PaimonRowKind::kInsert});
  const auto rowsWithoutDeletes = makeMergedRows(
      {1, 2, 5},
      {11, 20, 50},
      {4, 2, 7},
      {PaimonRowKind::kUpdateAfter,
       PaimonRowKind::kInsert,
       PaimonRowKind::kInsert});
  struct TestParam {
    bool dropDelete;
    uint64_t batchSize;

    std::string debugString() const {
      return fmt::format("dropDelete {}, batchSize {}", dropDelete, batchSize);
    }
  };
  const std::vector<TestParam> testSettings{
      {false, 1},
      {false, 1'000},
      {true, 1},
      {true, 1'000},
  };
  const auto olderFile = writeDataFile(older, {1, 2, 3});
  const auto newerFile = writeDataFile(
      newer,
      {4, 5},
      /*level=*/0,
      {PaimonRowKind::kUpdateAfter, PaimonRowKind::kDelete});
  const auto otherFile = writeDataFile(
      other,
      {6, 7},
      /*level=*/0,
      {PaimonRowKind::kUpdateBefore, PaimonRowKind::kInsert});
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    test::assertEqualVectors(
        testData.dropDelete ? rowsWithoutDeletes : rows,
        readMergeTree(
            rowType,
            /*options=*/{},
            {{olderFile, newerFile}, {otherFile}},
            testData.dropDelete,
            testData.batchSize));
  }
}

// The reader checks the order of the sections by the key ranges of their files
// before it reads any. The order of the files of a section does not matter.
TEST_F(MergeTreeReaderTest, sectionOrder) {
  const auto key = [](int64_t id) {
    auto writer = PaimonBinaryWriter::row(1);
    writer.writeLong(0, id);
    return PaimonBinaryRow::serialize(1, writer.complete());
  };
  // The files do not exist, so a reader that opened one would fail.
  const auto makeFile = [&](int64_t minId, int64_t maxId) {
    PaimonDataFile file;
    file.path = fmt::format("{}-{}.orc", minId, maxId);
    file.fileFormat = dwio::common::FileFormat::ORC;
    file.minKey = key(minId);
    file.maxKey = key(maxId);
    return file;
  };
  const auto makeReader = [&](std::vector<std::vector<PaimonDataFile>> sections,
                              const TypePtr& keyType = BIGINT(),
                              int32_t timestampPrecision = 0) {
    const auto tableHandle =
        makeTableHandle(ROW("id", keyType), /*options=*/{});
    MergeTreeReader(
        *tableHandle,
        makeKeyComparator(*tableHandle, timestampPrecision),
        std::move(sections),
        /*dropDelete=*/true,
        connectorQueryCtx_.get(),
        fileConfig_,
        &fileHandleFactory_,
        /*executor=*/nullptr);
  };
  // Keys order by value, not by their bytes.
  const auto low = makeFile(-5, 300);
  const auto lowOverlap = makeFile(1, 200);
  const auto high = makeFile(301, 400);
  makeReader({});
  makeReader({{high}});
  makeReader({{low, lowOverlap}, {high}});
  makeReader({{lowOverlap, low}, {high}});
  makeReader({{low}, {high}, {makeFile(401, 401)}});

  const std::string message{
      "Paimon compaction sections must be in key order and not share keys: "};
  VELOX_ASSERT_THROW(
      makeReader({{high}, {low, lowOverlap}}), message + "-5-300.orc");
  // The largest key of a section can be in any of its files.
  VELOX_ASSERT_THROW(
      makeReader({{low, lowOverlap}, {makeFile(250, 500)}}),
      message + "250-500.orc");
  VELOX_ASSERT_THROW(
      makeReader({{lowOverlap, low}, {makeFile(250, 500)}}),
      message + "250-500.orc");
  VELOX_ASSERT_THROW(
      makeReader({{low}, {makeFile(300, 500)}}), message + "300-500.orc");
  VELOX_ASSERT_THROW(
      makeReader({{low}, {high, makeFile(300, 500)}}), message + "300-500.orc");

  auto noMinKey = high;
  noMinKey.minKey.reset();
  VELOX_ASSERT_THROW(
      makeReader({{low}, {noMinKey}}),
      "Paimon compaction file must have a min key: 301-400.orc");
  auto noMaxKey = high;
  noMaxKey.maxKey.reset();
  VELOX_ASSERT_THROW(
      makeReader({{low}, {noMaxKey}}),
      "Paimon compaction file must have a max key: 301-400.orc");

  const std::string emptyMessage{
      "Paimon compaction section must have files: paimon_table"};
  VELOX_ASSERT_THROW(makeReader({{}}), emptyMessage);
  VELOX_ASSERT_THROW(makeReader({{low}, {}, {high}}), emptyMessage);
  VELOX_ASSERT_THROW(makeReader({{low}, {}}, DOUBLE()), emptyMessage);

  // The comparator decodes TIMESTAMP keys by their precision.
  for (const int32_t precision : {3, 9}) {
    SCOPED_TRACE(fmt::format("precision {}", precision));
    const auto makeTimestampFile = [&](int64_t minSeconds, int64_t maxSeconds) {
      const auto timestampKey = [&](int64_t seconds) {
        auto writer = PaimonBinaryWriter::row(1);
        writer.writeTimestamp(0, Timestamp(seconds, 0), precision);
        return PaimonBinaryRow::serialize(1, writer.complete());
      };
      auto file = makeFile(minSeconds, maxSeconds);
      file.minKey = timestampKey(minSeconds);
      file.maxKey = timestampKey(maxSeconds);
      return file;
    };
    const auto early = makeTimestampFile(1, 300);
    const auto late = makeTimestampFile(301, 400);
    makeReader({{early}, {late}}, TIMESTAMP(), precision);
    VELOX_ASSERT_THROW(
        makeReader({{late}, {early}}, TIMESTAMP(), precision),
        message + "1-300.orc");
  }

  // NaNs have no order, so sections of REAL and DOUBLE keys are not checked.
  for (const auto& type : std::vector<TypePtr>{REAL(), DOUBLE()}) {
    SCOPED_TRACE(type->toString());
    makeReader({{high}, {low}}, type);
  }
}

// The files of a bucket store the value of its partition, which the compacted
// files must store too, so the reader returns it like any other column.
// Sequence fields that are partition columns do not order the rows of a key.
TEST_F(MergeTreeReaderTest, partitionColumns) {
  const auto rowType =
      ROW({{"id", BIGINT()}, {"value", BIGINT()}, {"dt", VARCHAR()}});
  const auto makeRows = [&](const std::vector<int64_t>& ids,
                            const std::vector<int64_t>& values) {
    return makeRowVector(
        {"id", "value", "dt"},
        {makeFlatVector<int64_t>(ids),
         makeFlatVector<int64_t>(values),
         makeFlatVector<std::string>(
             std::vector<std::string>(ids.size(), "2026-12-28"))});
  };
  const std::vector<PaimonDataFile> section{
      writeDataFile(makeRows({1, 2}, {10, 20}), {1, 2}),
      writeDataFile(makeRows({2, 3}, {21, 31}), {3, 4}),
  };
  const auto expected = makeRows({1, 2, 3}, {10, 21, 31});
  const std::vector<std::unordered_map<std::string, std::string>> testOptions{
      {},
      {{"sequence.field", "dt"}},
      {{"sequence.field", "dt,value"}},
      {{"merge-engine", "partial-update"}, {"sequence.field", "dt"}},
  };
  for (const auto& options : testOptions) {
    SCOPED_TRACE(fmt::format("options {}", options));
    const auto rows = readMergeTree(
        *makeTableHandle(
            rowType,
            options,
            /*primaryKeys=*/{"dt", "id"},
            /*partitionKeys=*/{"dt"}),
        {section},
        /*dropDelete=*/true,
        /*batchSize=*/10);
    for (const auto& name : rowType->names()) {
      SCOPED_TRACE(name);
      test::assertEqualVectors(expected->childAt(name), rows->childAt(name));
    }
  }
}

// A section can lose all its rows to deletes, and a compaction can have no
// sections.
TEST_F(MergeTreeReaderTest, noRows) {
  const auto rowType = ROW({"id", "value"}, BIGINT());
  const auto deletedFile = writeDataFile(
      makeRowVector(
          {"id", "value"},
          {makeFlatVector<int64_t>({1, 2}), makeFlatVector<int64_t>({10, 20})}),
      {1, 2},
      /*level=*/0,
      {PaimonRowKind::kDelete, PaimonRowKind::kDelete});
  const auto file = writeDataFile(
      makeRowVector(
          {"id", "value"},
          {makeFlatVector<int64_t>({3}), makeFlatVector<int64_t>({30})}),
      {3});
  test::assertEqualVectors(
      makeMergedRows({3}, {30}, {3}, {PaimonRowKind::kInsert}),
      readMergeTree(
          rowType,
          /*options=*/{},
          {{deletedFile}, {file}},
          /*dropDelete=*/true,
          /*batchSize=*/10));
  const std::vector<std::vector<std::vector<PaimonDataFile>>> testSections{
      {},
      {{deletedFile}},
  };
  for (const auto& sections : testSections) {
    SCOPED_TRACE(fmt::format("{} sections", sections.size()));
    EXPECT_EQ(
        readMergeTree(
            rowType,
            /*options=*/{},
            sections,
            /*dropDelete=*/true,
            /*batchSize=*/10)
            ->size(),
        0);
  }
}

// A compaction that leaves out rows would lose them.
TEST_F(MergeTreeReaderTest, rejectsFilters) {
  const auto tableHandle =
      makeTableHandle(ROW({"id", "value"}, BIGINT()), /*options=*/{});
  const auto read = [&](common::SubfieldFilters subfieldFilters,
                        const core::TypedExprPtr& remainingFilter,
                        double sampleRate) {
    readMergeTree(
        PaimonTableHandle(
            tableHandle->connectorId(),
            tableHandle->name(),
            tableHandle->schemaId(),
            tableHandle->rowType(),
            tableHandle->fieldIds(),
            tableHandle->tableType(),
            tableHandle->partitionKeys(),
            tableHandle->options(),
            std::move(subfieldFilters),
            remainingFilter,
            /*filterColumnHandles=*/{},
            sampleRate,
            tableHandle->dbName(),
            tableHandle->primaryKeys()),
        /*sections=*/{},
        /*dropDelete=*/true,
        /*batchSize=*/10);
  };
  common::SubfieldFilters subfieldFilters;
  subfieldFilters.emplace(
      common::Subfield("value"),
      std::make_shared<common::BigintRange>(0, 10, /*nullAllowed=*/false));
  VELOX_ASSERT_THROW(
      read(std::move(subfieldFilters), nullptr, 1.0),
      "Paimon compaction must not have subfield filters: paimon_table");
  VELOX_ASSERT_THROW(
      read(
          {},
          std::make_shared<core::ConstantTypedExpr>(BOOLEAN(), Variant(true)),
          1.0),
      "Paimon compaction must not have a remaining filter: paimon_table");
  VELOX_ASSERT_THROW(
      read({}, nullptr, 0.5),
      "Paimon compaction must not sample rows: paimon_table");
}

TEST_F(MergeTreeReaderTest, unsupportedSequenceSnapshotOrdering) {
  VELOX_ASSERT_THROW(
      readMergeTree(
          ROW({"id", "value"}, BIGINT()),
          {{"sequence.snapshot-ordering", "true"}},
          /*sections=*/{},
          /*dropDelete=*/true,
          /*batchSize=*/10),
      "Paimon compaction does not support the table option: "
      "sequence.snapshot-ordering");
}

} // namespace
} // namespace facebook::velox::connector::paimon::compact
