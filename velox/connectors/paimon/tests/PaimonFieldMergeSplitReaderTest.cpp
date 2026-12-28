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
#include "velox/connectors/paimon/PaimonFieldMergeSplitReader.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include <fmt/format.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/connectors/common/FileDataSource.h"
#include "velox/connectors/paimon/PaimonColumnHandle.h"
#include "velox/connectors/paimon/tests/PaimonMergeReaderTestBase.h"
#include "velox/type/Filter.h"

namespace facebook::velox::connector::paimon {
namespace {

using PartitionValues =
    std::unordered_map<std::string, std::optional<std::string>>;

class PaimonFieldMergeSplitReaderTest : public PaimonMergeReaderTestBase {
 protected:
  // Output of a reader.
  struct Output {
    // Return value of each call of next(), the last of which is 0.
    std::vector<uint64_t> numFileRows;
    // Rows of all calls in order.
    RowVectorPtr rows;
  };

  // Reads the columns 'outputType' of a split of 'dataFiles' of the table of
  // 'tableHandle' in the partition 'partitionValues', 'batchSize' rows at a
  // time. 'filters' are the filters of the scan by column.
  Output read(
      const std::shared_ptr<const PaimonTableHandle>& tableHandle,
      const RowTypePtr& outputType,
      const std::vector<PaimonDataFile>& dataFiles,
      uint64_t batchSize,
      const std::unordered_map<std::string, std::shared_ptr<common::Filter>>&
          filters = {},
      const PartitionValues& partitionValues = {}) {
    std::unordered_map<std::string, connector::FileColumnHandlePtr>
        partitionKeys;
    for (const auto& name : tableHandle->partitionKeys()) {
      partitionKeys.emplace(
          name,
          std::make_shared<PaimonColumnHandle>(
              name,
              static_cast<int32_t>(tableHandle->rowType()->getChildIdx(name)),
              connector::FileColumnHandle::ColumnType::kPartitionKey,
              tableHandle->rowType()->findChild(name)));
    }
    const auto scanSpec = connector::FileDataSource::makeScanSpec(
        outputType,
        /*outputSubfields=*/{},
        /*subfieldFilters=*/{},
        outputType,
        /*partitionKeys=*/{},
        /*infoColumns=*/{},
        /*specialColumns=*/{},
        /*disableStatsBasedFilterReorder=*/false,
        pool());
    for (const auto& [name, filter] : filters) {
      scanSpec->childByName(name)->setFilter(filter);
    }
    PaimonFieldMergeSplitReader reader(
        std::make_shared<PaimonConnectorSplit>(
            tableHandle->connectorId(),
            /*snapshotId=*/1,
            PaimonTableType::kPrimaryKey,
            dataFiles,
            partitionValues,
            /*tableBucketNumber=*/std::nullopt,
            /*rawConvertible=*/false),
        tableHandle,
        &partitionKeys,
        connectorQueryCtx_.get(),
        fileConfig_,
        outputType,
        std::make_shared<io::IoStatistics>(),
        std::make_shared<io::IoStatistics>(),
        std::make_shared<IoStats>(),
        &fileHandleFactory_,
        /*executor=*/nullptr,
        scanSpec);
    reader.initialize(/*randomSkip=*/nullptr, /*remainingFilterColumns=*/{});
    dwio::common::RuntimeStats runtimeStats;
    reader.prepareSplit(/*metadataFilter=*/nullptr, runtimeStats);

    Output output{
        .numFileRows = {},
        .rows = BaseVector::create<RowVector>(outputType, 0, pool()),
    };
    VectorPtr batch;
    do {
      output.numFileRows.emplace_back(reader.next(batchSize, batch));
      if (output.numFileRows.back() > 0) {
        EXPECT_LE(batch->size(), batchSize);
        output.rows->append(batch.get());
      }
    } while (output.numFileRows.back() > 0);
    return output;
  }

  // Returns rows of the BIGINT columns 'id' and 'value'.
  RowVectorPtr makeRows(
      const std::vector<int64_t>& ids,
      const std::vector<int64_t>& values) {
    return makeRowVector(
        {"id", "value"},
        {makeFlatVector<int64_t>(ids), makeFlatVector<int64_t>(values)});
  }

  const RowTypePtr rowType_{ROW({"id", "value"}, BIGINT())};
  // The columns of rowType_, then the system columns of the merged rows.
  const RowTypePtr mergedType_{ROW(
      {{"id", BIGINT()},
       {"value", BIGINT()},
       {"_SEQUENCE_NUMBER", BIGINT()},
       {"_VALUE_KIND", TINYINT()}})};
  // Options of a table that adds up 'value'.
  const std::unordered_map<std::string, std::string> sumOptions_{
      {"merge-engine", "aggregation"},
      {"fields.value.aggregate-function", "sum"}};
};

// Returns a row per key in key order, whatever the batch size. A call returns
// the number of file rows of the keys that it merges, and never splits a key.
TEST_F(PaimonFieldMergeSplitReaderTest, mergesByKey) {
  const std::vector<PaimonDataFile> dataFiles{
      writeDataFile(makeRows({1, 2, 3}, {10, 20, 30}), {1, 2, 3}),
      writeDataFile(makeRows({1, 3, 4}, {1, 3, 4}), {4, 5, 6})};
  struct TestParam {
    uint64_t batchSize;
    std::vector<uint64_t> expectedNumFileRows;

    std::string debugString() const {
      return fmt::format("batchSize {}", batchSize);
    }
  };
  const std::vector<TestParam> testSettings{
      {1, {2, 1, 2, 1, 0}},
      {2, {3, 3, 0}},
      {3, {5, 1, 0}},
      {1'000, {6, 0}},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    const auto output = read(
        makeTableHandle(rowType_, sumOptions_),
        mergedType_,
        dataFiles,
        testData.batchSize);
    EXPECT_EQ(output.numFileRows, testData.expectedNumFileRows);
    // A merged row has the sequence number of the last row of its key.
    test::assertEqualVectors(
        makeMergedRows(
            {1, 2, 3, 4},
            {11, 20, 33, 4},
            {4, 2, 5, 6},
            std::vector<PaimonRowKind>(4, PaimonRowKind::kInsert)),
        output.rows);
  }
}

// Reads the columns that the merge needs but the scan does not, and returns
// only those of the scan.
TEST_F(PaimonFieldMergeSplitReaderTest, projectsColumns) {
  const std::vector<PaimonDataFile> dataFiles{
      writeDataFile(makeRows({1, 2}, {10, 20}), {1, 2}),
      writeDataFile(makeRows({1}, {1}), {3})};
  const auto output = read(
      makeTableHandle(rowType_, sumOptions_),
      ROW("value", BIGINT()),
      dataFiles,
      /*batchSize=*/10);
  test::assertEqualVectors(
      makeRowVector({"value"}, {makeFlatVector<int64_t>({11, 20})}),
      output.rows);
}

// Filters apply to the merged rows, whose values may be in no file. A call can
// return no row before the end of the split.
TEST_F(PaimonFieldMergeSplitReaderTest, filtersMergedRows) {
  const std::vector<PaimonDataFile> dataFiles{
      writeDataFile(makeRows({1, 2}, {10, 20}), {1, 2}),
      writeDataFile(makeRows({1, 2}, {1, 2}), {3, 4})};
  const auto output = read(
      makeTableHandle(rowType_, sumOptions_),
      rowType_,
      dataFiles,
      /*batchSize=*/1,
      {{"value",
        std::make_shared<common::BigintRange>(22, 22, /*nullAllowed=*/false)}});
  EXPECT_THAT(output.numFileRows, testing::ElementsAre(2, 2, 0));
  test::assertEqualVectors(makeRows({2}, {22}), output.rows);
}

// Drops the keys whose row is a delete, whether it is the only row of the key
// or the merge picks it, unless the read is of the audit_log table.
TEST_F(PaimonFieldMergeSplitReaderTest, deletes) {
  const std::vector<PaimonDataFile> dataFiles{
      writeDataFile(makeRows({1, 2}, {10, 20}), {1, 2}),
      writeDataFile(
          makeRows({1, 3}, {11, 30}),
          {3, 4},
          /*level=*/0,
          {PaimonRowKind::kDelete, PaimonRowKind::kDelete})};
  for (const bool auditLog : {false, true}) {
    SCOPED_TRACE(fmt::format("auditLog {}", auditLog));
    const auto output = read(
        makeTableHandle(
            rowType_,
            /*options=*/{},
            /*primaryKeys=*/{"id"},
            /*partitionKeys=*/{},
            auditLog),
        mergedType_,
        dataFiles,
        /*batchSize=*/10);
    EXPECT_THAT(output.numFileRows, testing::ElementsAre(4, 0));
    test::assertEqualVectors(
        auditLog ? makeMergedRows(
                       {1, 2, 3},
                       {11, 20, 30},
                       {3, 2, 4},
                       {PaimonRowKind::kDelete,
                        PaimonRowKind::kInsert,
                        PaimonRowKind::kDelete})
                 : makeMergedRows({2}, {20}, {2}, {PaimonRowKind::kInsert}),
        output.rows);
  }
}

// With lookup compaction, the row of level 1 already includes that of level 2,
// so the merge takes it and the rows of level 0 only.
TEST_F(PaimonFieldMergeSplitReaderTest, lookupLevels) {
  const std::vector<PaimonDataFile> dataFiles{
      writeDataFile(makeRows({1}, {100}), {1}, /*level=*/2),
      writeDataFile(makeRows({1}, {110}), {2}, /*level=*/1),
      writeDataFile(makeRows({1}, {5}), {3}),
      writeDataFile(makeRows({1}, {7}), {4})};
  for (const bool lookup : {false, true}) {
    SCOPED_TRACE(fmt::format("lookup {}", lookup));
    auto options = sumOptions_;
    options["force-lookup"] = lookup ? "true" : "false";
    const auto output = read(
        makeTableHandle(rowType_, options),
        rowType_,
        dataFiles,
        /*batchSize=*/10);
    test::assertEqualVectors(makeRows({1}, {lookup ? 122 : 222}), output.rows);
  }
}

// Partition columns take their values from the split rather than the files. A
// partition value that fails its filter ends the split before it opens files.
TEST_F(PaimonFieldMergeSplitReaderTest, partitionValues) {
  const auto rowType =
      ROW({{"id", BIGINT()}, {"value", BIGINT()}, {"dt", VARCHAR()}});
  const auto tableHandle = makeTableHandle(
      rowType,
      sumOptions_,
      /*primaryKeys=*/{"dt", "id"},
      /*partitionKeys=*/{"dt"});
  const auto writePartitionFile = [&](int64_t value, int64_t sequenceNumber) {
    return writeDataFile(
        makeRowVector(
            {"id", "value", "dt"},
            {makeFlatVector<int64_t>({1}),
             makeFlatVector<int64_t>(std::vector<int64_t>{value}),
             makeFlatVector<std::string>({"in the file"})}),
        {sequenceNumber});
  };
  const PartitionValues partitionValues{{"dt", "2026-12-28"}};
  const auto makeFilter = [](const std::string& value) {
    return std::make_shared<common::BytesValues>(
        std::vector<std::string>{value}, /*nullAllowed=*/false);
  };
  const auto output = read(
      tableHandle,
      rowType,
      {writePartitionFile(10, 1), writePartitionFile(1, 2)},
      /*batchSize=*/10,
      {{"dt", makeFilter("2026-12-28")}},
      partitionValues);
  test::assertEqualVectors(
      makeRowVector(
          {"id", "value", "dt"},
          {makeFlatVector<int64_t>({1}),
           makeFlatVector<int64_t>({11}),
           makeFlatVector<std::string>({"2026-12-28"})}),
      output.rows);

  PaimonDataFile missingFile;
  missingFile.path = "/no/such/file";
  missingFile.fileFormat = dwio::common::FileFormat::DWRF;
  missingFile.rowCount = 1;
  EXPECT_THAT(
      read(
          tableHandle,
          rowType,
          {missingFile},
          /*batchSize=*/10,
          {{"dt", makeFilter("2026-12-27")}},
          partitionValues)
          .numFileRows,
      testing::ElementsAre(0));
}

} // namespace
} // namespace facebook::velox::connector::paimon
