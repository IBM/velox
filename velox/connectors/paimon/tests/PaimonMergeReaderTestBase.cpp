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
#include "velox/connectors/paimon/tests/PaimonMergeReaderTestBase.h"

#include <algorithm>

#include "velox/connectors/paimon/PaimonBinaryRow.h"
#include "velox/connectors/paimon/PaimonConfig.h"
#include "velox/connectors/paimon/PaimonSpecialFields.h"
#include "velox/dwio/dwrf/writer/Writer.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::connector::paimon {
namespace {

// Returns the field IDs of the columns 'rowType' of a table: their positions.
std::vector<PaimonFieldId> makeFieldIds(const RowType& rowType) {
  std::vector<PaimonFieldId> fieldIds;
  fieldIds.reserve(rowType.size());
  for (column_index_t i = 0; i < rowType.size(); ++i) {
    fieldIds.push_back({.id = static_cast<int32_t>(i), .children = {}});
  }
  return fieldIds;
}

std::vector<int8_t> toValueKinds(const std::vector<PaimonRowKind>& rowKinds) {
  std::vector<int8_t> valueKinds;
  valueKinds.reserve(rowKinds.size());
  for (const auto rowKind : rowKinds) {
    valueKinds.emplace_back(static_cast<int8_t>(rowKind));
  }
  return valueKinds;
}

} // namespace

// static
std::shared_ptr<const connector::FileConfig>
PaimonMergeReaderTestBase::makeFileConfig() {
  return std::make_shared<PaimonConfig>(std::make_shared<config::ConfigBase>(
      std::unordered_map<std::string, std::string>{}));
}

void PaimonMergeReaderTestBase::SetUp() {
  HiveConnectorTestBase::SetUp();
  connectorQueryCtx_ = ConnectorQueryCtx::Builder()
                           .operatorPool(pool())
                           .connectorPool(rootPool_.get())
                           .sessionProperties(sessionProperties_.get())
                           .queryId("PaimonMergeReaderTest")
                           .taskId("PaimonMergeReaderTest")
                           .planNodeId("scan")
                           .build();
}

void PaimonMergeReaderTestBase::TearDown() {
  connectorQueryCtx_.reset();
  HiveConnectorTestBase::TearDown();
}

// static
std::shared_ptr<const PaimonTableHandle>
PaimonMergeReaderTestBase::makeTableHandle(
    const RowTypePtr& rowType,
    std::unordered_map<std::string, std::string> options,
    std::vector<std::string> primaryKeys,
    std::vector<std::string> partitionKeys,
    bool auditLog) {
  return std::make_shared<PaimonTableHandle>(
      "test-paimon",
      "paimon_table",
      /*schemaId=*/0,
      rowType,
      makeFieldIds(*rowType),
      PaimonTableType::kPrimaryKey,
      std::move(partitionKeys),
      std::move(options),
      common::SubfieldFilters{},
      /*remainingFilter=*/nullptr,
      std::vector<connector::FileColumnHandlePtr>{},
      /*sampleRate=*/1.0,
      /*dbName=*/"",
      std::move(primaryKeys),
      std::unordered_map<int64_t, PaimonTableHandle::Schema>{},
      auditLog);
}

PaimonDataFile PaimonMergeReaderTestBase::writeDataFile(
    const RowVectorPtr& rows,
    const std::vector<int64_t>& sequenceNumbers,
    int32_t level,
    const std::vector<PaimonRowKind>& rowKinds) {
  VELOX_CHECK_EQ(sequenceNumbers.size(), rows->size());
  auto valueKinds = toValueKinds(rowKinds);
  if (valueKinds.empty()) {
    valueKinds.resize(
        rows->size(), static_cast<int8_t>(PaimonRowKind::kInsert));
  }
  VELOX_CHECK_EQ(valueKinds.size(), rows->size());

  const auto& rowType = rows->rowType();
  std::vector<std::string> names{
      "_KEY_id",
      std::string(PaimonSpecialFields::kSequenceNumberColumn),
      std::string(PaimonSpecialFields::kValueKindColumn),
  };
  std::vector<VectorPtr> columns{
      rows->childAt("id"),
      makeFlatVector<int64_t>(sequenceNumbers),
      makeFlatVector<int8_t>(valueKinds),
  };
  std::vector<PaimonFieldId> fieldIds{
      {.id = PaimonSpecialFields::keyFieldId(
           static_cast<int32_t>(rowType->getChildIdx("id"))),
       .children = {}},
      {.id = PaimonSpecialFields::kSequenceNumberFieldId, .children = {}},
      {.id = PaimonSpecialFields::kValueKindFieldId, .children = {}},
  };
  const auto columnFieldIds = makeFieldIds(*rowType);
  names.insert(names.end(), rowType->names().begin(), rowType->names().end());
  columns.insert(
      columns.end(), rows->children().begin(), rows->children().end());
  fieldIds.insert(fieldIds.end(), columnFieldIds.begin(), columnFieldIds.end());
  const auto input = makeRowVector(names, columns);

  auto dwrfOptions = std::make_shared<dwrf::DwrfWriterOptions>(
      std::make_shared<dwrf::Config>());
  // Readers find the columns of a file by the field IDs that Paimon Java
  // stamps on every node of its schema but the root.
  const auto nodeFieldIds =
      PaimonSpecialFields::preorderFieldIds(*input->rowType(), fieldIds);
  for (uint32_t node = 1; node < nodeFieldIds.size(); ++node) {
    dwrfOptions->schemaAttributes[node] = {
        {std::string(PaimonSpecialFields::kFieldIdAttribute),
         std::to_string(nodeFieldIds[node])},
    };
  }
  dwio::common::WriterOptions options;
  options.schema = input->rowType();
  options.memoryPool = rootPool_.get();
  options.formatSpecificOptions = std::move(dwrfOptions);
  auto file = exec::test::TempFilePath::create();
  dwrf::Writer writer(
      std::make_unique<dwio::common::WriteFileSink>(
          std::make_unique<LocalWriteFile>(file->getPath(), false, false),
          file->getPath()),
      options);
  writer.write(input);
  writer.close();

  // The rows of a file are in key order.
  const auto& idType = rowType->findChild("id");
  const DecodedVector ids(*rows->childAt("id"));
  const auto serializeId = [&](vector_size_t row) {
    auto rowWriter = PaimonBinaryWriter::row(1);
    rowWriter.writeField(0, ids, row, *idType, /*timestampPrecision=*/0);
    return PaimonBinaryRow::serialize(1, rowWriter.complete());
  };

  PaimonDataFile dataFile;
  dataFile.path = file->getPath();
  dataFile.minKey = serializeId(0);
  dataFile.maxKey = serializeId(rows->size() - 1);
  dataFile.fileFormat = dwio::common::FileFormat::DWRF;
  dataFile.rowCount = rows->size();
  dataFile.level = level;
  dataFile.minSequenceNumber =
      *std::min_element(sequenceNumbers.begin(), sequenceNumbers.end());
  dataFile.maxSequenceNumber =
      *std::max_element(sequenceNumbers.begin(), sequenceNumbers.end());
  files_.push_back(std::move(file));
  return dataFile;
}

RowVectorPtr PaimonMergeReaderTestBase::makeMergedRows(
    const std::vector<int64_t>& ids,
    const std::vector<int64_t>& values,
    const std::vector<int64_t>& sequenceNumbers,
    const std::vector<PaimonRowKind>& rowKinds) {
  return makeRowVector(
      {"id", "value", "_SEQUENCE_NUMBER", "_VALUE_KIND"},
      {makeFlatVector<int64_t>(ids),
       makeFlatVector<int64_t>(values),
       makeFlatVector<int64_t>(sequenceNumbers),
       makeFlatVector<int8_t>(toValueKinds(rowKinds))});
}

} // namespace facebook::velox::connector::paimon
