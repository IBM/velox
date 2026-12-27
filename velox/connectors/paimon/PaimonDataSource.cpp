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
#include "velox/connectors/paimon/PaimonDataSource.h"

#include "velox/common/Casts.h"
#include "velox/connectors/paimon/PaimonColumnHandle.h"
#include "velox/connectors/paimon/PaimonConnectorSplit.h"
#include "velox/connectors/paimon/PaimonFieldMergeSplitReader.h"
#include "velox/connectors/paimon/PaimonMergeSplitReader.h"
#include "velox/connectors/paimon/PaimonSpecialFields.h"
#include "velox/connectors/paimon/PaimonSplitReader.h"
#include "velox/connectors/paimon/PaimonTableHandle.h"
#include "velox/connectors/paimon/PaimonTableOptions.h"

namespace facebook::velox::connector::paimon {
namespace {

// Returns whether 'split' needs merge-on-read, which only splits of primary-key
// tables do.
bool needsMerge(const PaimonConnectorSplit& split) {
  if (split.tableType() != PaimonTableType::kPrimaryKey) {
    return false;
  }
  if (!split.rawConvertible()) {
    return true;
  }
  // Paimon's split planning makes a split rawConvertible only if no file has
  // DELETE or UPDATE_BEFORE rows, so a file that records its number of them
  // must record 0. Older Paimon versions do not record the number, and the
  // planning treats a missing number as zero. Paimon Java still merges a split
  // with such a file, since it may hold those rows, and the merge drops them.
  bool missingDeleteRowCount{false};
  for (const auto& file : split.dataFiles()) {
    if (!file.deleteRowCount.has_value()) {
      missingDeleteRowCount = true;
      continue;
    }
    VELOX_USER_CHECK_EQ(
        *file.deleteRowCount,
        0,
        "Paimon rawConvertible split must not have DELETE or UPDATE_BEFORE "
        "rows: {}",
        file.path);
  }
  return missingDeleteRowCount;
}

// A column of Paimon Java's audit_log table that data files do not have as it
// is.
struct SystemColumn {
  std::string_view name;
  int32_t fieldId;
  TypePtr type;
};

// Returns whether the boolean table option 'key' of 'tableHandle' is true.
bool booleanOption(const PaimonTableHandle& tableHandle, std::string_view key) {
  const auto& options = tableHandle.options();
  const auto it = options.find(std::string(key));
  return it != options.end() &&
      PaimonTableOptions::parseBoolean(it->first, it->second);
}

// Returns whether 'tableHandle' has the table option 'row-tracking.enabled'.
bool rowTrackingEnabled(const PaimonTableHandle& tableHandle) {
  return booleanOption(tableHandle, PaimonTableOptions::kRowTrackingEnabled);
}

// Returns whether 'tableHandle' has the table option
// 'table-read.sequence-number.enabled', with which Paimon Java's audit_log
// table of a primary-key table has the _SEQUENCE_NUMBER column.
bool sequenceNumberEnabled(const PaimonTableHandle& tableHandle) {
  return booleanOption(
      tableHandle, PaimonTableOptions::kTableReadSequenceNumberEnabled);
}

// Checks 'handle', a column of a scan of 'tableHandle'. The rowkind and
// _SEQUENCE_NUMBER columns, which readers find by name, must have the names,
// field IDs and types of those of Paimon Java's audit_log table. Only the
// audit_log table has rowkind, and of a primary-key table only with the table
// option 'table-read.sequence-number.enabled' also _SEQUENCE_NUMBER. Paimon
// Java gives append-only tables _SEQUENCE_NUMBER only with row tracking, and
// fills it from file metadata for the rows whose files lack it. Without row
// tracking, the column reads what files store under its field ID.
void checkSystemColumn(
    const connector::FileColumnHandle& handle,
    const PaimonTableHandle& tableHandle) {
  static const std::vector<SystemColumn> systemColumns{
      {.name = PaimonSpecialFields::kRowKindColumn,
       .fieldId = PaimonSpecialFields::kRowKindFieldId,
       .type = VARCHAR()},
      {.name = PaimonSpecialFields::kSequenceNumberColumn,
       .fieldId = PaimonSpecialFields::kSequenceNumberFieldId,
       .type = BIGINT()},
  };

  // TODO: Require a PaimonColumnHandle here once every caller passes one. Some
  // callers still pass the column handles of another connector, which have no
  // Paimon field ID, so the cast can return null.
  const auto* paimonHandle = dynamic_cast<const PaimonColumnHandle*>(&handle);
  const auto fieldId = paimonHandle == nullptr
      ? std::nullopt
      : std::optional<int32_t>(paimonHandle->fieldId());
  for (const auto& column : systemColumns) {
    if (handle.name() != column.name && fieldId != column.fieldId) {
      continue;
    }
    VELOX_USER_CHECK_EQ(
        handle.name(),
        column.name,
        "Paimon column with the field ID of {} must have its name",
        column.name);
    VELOX_USER_CHECK_EQ(
        fieldId.value_or(-1),
        column.fieldId,
        "Paimon {} column must have the field ID that Paimon Java gives it",
        column.name);
    VELOX_USER_CHECK_EQ(
        handle.columnType(),
        connector::FileColumnHandle::ColumnType::kRegular,
        "Paimon {} column must be a regular column",
        column.name);
    VELOX_USER_CHECK(
        handle.dataType()->equivalent(*column.type),
        "Paimon {} column must be {}: {}",
        column.name,
        column.type->toString(),
        handle.dataType()->toString());
    if (column.name == PaimonSpecialFields::kRowKindColumn) {
      VELOX_USER_CHECK(
          tableHandle.auditLog(),
          "Paimon rowkind column must be read from the audit_log table: {}",
          tableHandle.name());
    }
    if (column.name == PaimonSpecialFields::kSequenceNumberColumn &&
        tableHandle.tableType() == PaimonTableType::kPrimaryKey) {
      VELOX_USER_CHECK(
          tableHandle.auditLog(),
          "Paimon _SEQUENCE_NUMBER column of a primary-key table must be read "
          "from the audit_log table: {}",
          tableHandle.name());
      VELOX_USER_CHECK(
          sequenceNumberEnabled(tableHandle),
          "Paimon _SEQUENCE_NUMBER column of a primary-key table needs the "
          "table option 'table-read.sequence-number.enabled': {}",
          tableHandle.name());
    }
    if (column.name == PaimonSpecialFields::kSequenceNumberColumn &&
        tableHandle.tableType() == PaimonTableType::kAppendOnly &&
        rowTrackingEnabled(tableHandle)) {
      VELOX_NYI(
          "Paimon reader does not support _SEQUENCE_NUMBER of row-tracking "
          "tables: {}",
          tableHandle.name());
    }
  }
}

} // namespace

PaimonDataSource::PaimonDataSource(
    const RowTypePtr& outputType,
    const std::shared_ptr<const PaimonTableHandle>& tableHandle,
    const ColumnHandleMap& assignments,
    FileHandleFactory* fileHandleFactory,
    folly::Executor* ioExecutor,
    const ConnectorQueryCtx* connectorQueryCtx,
    const std::shared_ptr<PaimonConfig>& paimonConfig)
    : connector::FileDataSource(
          outputType,
          tableHandle,
          assignments,
          fileHandleFactory,
          ioExecutor,
          connectorQueryCtx,
          paimonConfig),
      paimonTableHandle_(tableHandle) {
  // Readers find rowkind and _SEQUENCE_NUMBER by name and handle them
  // specially, so a handle of either with a wrong name, field ID, type or
  // column kind must fail here, before any split is read. Both loops are
  // needed: 'assignments' has only the output columns, so a column that only
  // filters read is only in filterColumnHandles().
  for (const auto& [_, handle] : assignments) {
    checkSystemColumn(
        *checkedPointerCast<const connector::FileColumnHandle>(handle),
        *paimonTableHandle_);
  }
  for (const auto& handle : paimonTableHandle_->filterColumnHandles()) {
    checkSystemColumn(*handle, *paimonTableHandle_);
  }
}

void PaimonDataSource::addSplit(std::shared_ptr<ConnectorSplit> split) {
  auto paimonSplit = checkedPointerCast<PaimonConnectorSplit>(split);
  VELOX_USER_CHECK_EQ(
      paimonSplit->tableType(),
      paimonTableHandle_->tableType(),
      "Paimon split table type does not match table handle");
  // Changelog files serve streaming reads, which return row kinds.
  for (const auto& file : paimonSplit->dataFiles()) {
    VELOX_USER_CHECK_EQ(
        file.type,
        PaimonDataFile::Type::kData,
        "Paimon reader does not support changelog files: {}",
        file.path);
  }

  // Append-only splits that are not raw convertible come from data evolution,
  // whose files must be merged by column.
  if (paimonSplit->tableType() == PaimonTableType::kAppendOnly &&
      !paimonSplit->rawConvertible()) {
    VELOX_NYI(
        "Paimon data-evolution column merging is not implemented yet: {}",
        paimonTableHandle_->name());
  }
  if (needsMerge(*paimonSplit)) {
    VELOX_USER_CHECK(
        !paimonTableHandle_->nonPartitionPrimaryKeys().empty(),
        "Paimon table handle must have primary keys for merge-on-read: {}",
        paimonTableHandle_->name());
    if (paimonTableHandle_->mergeOptions().sequenceSnapshotOrdering) {
      VELOX_NYI(
          "Paimon merge-on-read does not support the table option: "
          "sequence.snapshot-ordering");
    }
  }
  paimonSplit_ = std::move(paimonSplit);

  // Use the first file to enter the FileDataSource scan pipeline;
  // PaimonSplitReader keeps the full file list.
  connector::FileDataSource::addSplit(
      PaimonSplitReader::makeFileConnectorSplit(
          *paimonSplit_, paimonSplit_->dataFiles().front()));
}

std::unique_ptr<connector::FileSplitReader>
PaimonDataSource::createSplitReader() {
  if (needsMerge(*paimonSplit_)) {
    const auto mergeEngine = paimonTableHandle_->mergeOptions().mergeEngine;
    if (mergeEngine == PaimonMergeEngine::kPartialUpdate ||
        mergeEngine == PaimonMergeEngine::kAggregation) {
      return std::make_unique<PaimonFieldMergeSplitReader>(
          paimonSplit_,
          paimonTableHandle_,
          &partitionKeys_,
          connectorQueryCtx_,
          fileConfig_,
          readerOutputType_,
          dataIoStats_,
          metadataIoStats_,
          ioStats_,
          fileHandleFactory_,
          ioExecutor_,
          fileScanState_->scanSpec);
    }
    return std::make_unique<PaimonMergeSplitReader>(
        paimonSplit_,
        paimonTableHandle_,
        &partitionKeys_,
        connectorQueryCtx_,
        fileConfig_,
        readerOutputType_,
        dataIoStats_,
        metadataIoStats_,
        ioStats_,
        fileHandleFactory_,
        ioExecutor_,
        fileScanState_->scanSpec);
  }

  return std::make_unique<PaimonSplitReader>(
      paimonSplit_,
      paimonTableHandle_,
      &partitionKeys_,
      connectorQueryCtx_,
      fileConfig_,
      readerOutputType_,
      dataIoStats_,
      metadataIoStats_,
      ioStats_,
      fileHandleFactory_,
      ioExecutor_,
      fileScanState_->scanSpec);
}

void PaimonDataSource::setFromDataSource(
    std::unique_ptr<DataSource> sourceUnique) {
  auto* source = checkedPointerCast<PaimonDataSource>(sourceUnique.get());
  paimonSplit_ = std::move(source->paimonSplit_);
  connector::FileDataSource::setFromDataSource(std::move(sourceUnique));
  // Rebind the lazy reader's borrowed stats pointer after ownership transfer.
  // A skipped split has no reader.
  if (splitReader_ != nullptr) {
    checkedPointerCast<PaimonSplitReader>(splitReader_.get())
        ->setRuntimeStats(runtimeStats_);
  }
}

} // namespace facebook::velox::connector::paimon
