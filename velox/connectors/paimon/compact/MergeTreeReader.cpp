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
#include <string>
#include <vector>

#include "velox/common/Casts.h"
#include "velox/connectors/common/FileDataSource.h"
#include "velox/connectors/paimon/PaimonFieldMergeSplitReader.h"
#include "velox/connectors/paimon/PaimonSpecialFields.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::connector::paimon::compact {
namespace {

// Returns the handle of the table of 'tableHandle', or of its audit_log table
// if 'keepDeletes', whose reads keep DELETE and UPDATE_BEFORE rows.
std::shared_ptr<const PaimonTableHandle> makeReadTableHandle(
    const PaimonTableHandle& tableHandle,
    bool keepDeletes) {
  VELOX_CHECK_EQ(tableHandle.tableType(), PaimonTableType::kPrimaryKey);
  VELOX_CHECK(
      !tableHandle.nonPartitionPrimaryKeys().empty(),
      "Paimon table handle must have primary keys to compact: {}",
      tableHandle.name());
  if (tableHandle.mergeOptions().sequenceSnapshotOrdering) {
    VELOX_NYI(
        "Paimon compaction does not support the table option: "
        "sequence.snapshot-ordering");
  }
  // A compaction replaces its files, so it would lose the rows that a filter or
  // a sample leaves out.
  VELOX_CHECK(
      tableHandle.subfieldFilters().empty(),
      "Paimon compaction must not have subfield filters: {}",
      tableHandle.name());
  VELOX_CHECK_NULL(
      tableHandle.remainingFilter(),
      "Paimon compaction must not have a remaining filter: {}",
      tableHandle.name());
  VELOX_CHECK(
      tableHandle.filterColumnHandles().empty(),
      "Paimon compaction must not have filter columns: {}",
      tableHandle.name());
  VELOX_CHECK_EQ(
      tableHandle.sampleRate(),
      1.0,
      "Paimon compaction must not sample rows: {}",
      tableHandle.name());
  return std::make_shared<PaimonTableHandle>(
      tableHandle.connectorId(),
      tableHandle.name(),
      tableHandle.schemaId(),
      tableHandle.rowType(),
      tableHandle.fieldIds(),
      tableHandle.tableType(),
      tableHandle.partitionKeys(),
      tableHandle.options(),
      common::SubfieldFilters{},
      /*remainingFilter=*/nullptr,
      std::vector<connector::FileColumnHandlePtr>{},
      /*sampleRate=*/1.0,
      tableHandle.dbName(),
      tableHandle.primaryKeys(),
      tableHandle.schemas(),
      /*auditLog=*/keepDeletes);
}

// Returns whether 'tableHandle' has a REAL or DOUBLE primary key that is not a
// partition column.
bool hasFloatingPointKey(const PaimonTableHandle& tableHandle) {
  const auto& keys = tableHandle.nonPartitionPrimaryKeys();
  return std::any_of(keys.begin(), keys.end(), [&](const auto& key) {
    const auto& type = tableHandle.rowType()->findChild(key);
    return type->isReal() || type->isDouble();
  });
}

// Checks that each of 'sections' has files and, by the key ranges in the
// metadata of the files, starts after the keys of the sections before it.
void checkSections(
    const PaimonTableHandle& tableHandle,
    const KeyComparator& keyComparator,
    const std::vector<std::vector<PaimonDataFile>>& sections) {
  for (const auto& section : sections) {
    VELOX_CHECK(
        !section.empty(),
        "Paimon compaction section must have files: {}",
        tableHandle.name());
  }
  // Paimon compares NaN as equal to every number, so key ranges with a NaN have
  // no consistent order, and the check could fail on correct sections.
  if (sections.size() < 2 || hasFloatingPointKey(tableHandle)) {
    return;
  }
  // Largest key of the sections before the current one.
  const std::string* prevMaxKey{nullptr};
  for (const auto& section : sections) {
    const std::string* maxKey{prevMaxKey};
    for (const auto& file : section) {
      VELOX_CHECK(
          file.minKey.has_value(),
          "Paimon compaction file must have a min key: {}",
          file.path);
      VELOX_CHECK(
          file.maxKey.has_value(),
          "Paimon compaction file must have a max key: {}",
          file.path);
      if (prevMaxKey != nullptr) {
        VELOX_CHECK_GT(
            keyComparator.compare(*file.minKey, *prevMaxKey),
            0,
            "Paimon compaction sections must be in key order and not share "
            "keys: {}",
            file.path);
      }
      if (maxKey == nullptr ||
          keyComparator.compare(*file.maxKey, *maxKey) > 0) {
        maxKey = &file.maxKey.value();
      }
    }
    prevMaxKey = maxKey;
  }
}

} // namespace

MergeTreeReader::MergeTreeReader(
    const PaimonTableHandle& tableHandle,
    const KeyComparator& keyComparator,
    std::vector<std::vector<PaimonDataFile>> sections,
    bool dropDelete,
    const ConnectorQueryCtx* connectorQueryCtx,
    std::shared_ptr<const connector::FileConfig> fileConfig,
    FileHandleFactory* fileHandleFactory,
    folly::Executor* executor)
    : tableHandle_(makeReadTableHandle(tableHandle, !dropDelete)),
      sections_(std::move(sections)),
      connectorQueryCtx_(connectorQueryCtx),
      fileConfig_(std::move(fileConfig)),
      fileHandleFactory_(fileHandleFactory),
      executor_(executor),
      outputType_(outputType(tableHandle)),
      dataIoStats_(std::make_shared<io::IoStatistics>()),
      metadataIoStats_(std::make_shared<io::IoStatistics>()),
      ioStats_(std::make_shared<IoStats>()) {
  checkSections(tableHandle, keyComparator, sections_);
}

// static
RowTypePtr MergeTreeReader::outputType(const PaimonTableHandle& tableHandle) {
  auto names = tableHandle.rowType()->names();
  auto types = tableHandle.rowType()->children();
  names.emplace_back(PaimonSpecialFields::kSequenceNumberColumn);
  types.emplace_back(BIGINT());
  names.emplace_back(PaimonSpecialFields::kValueKindColumn);
  types.emplace_back(TINYINT());
  return ROW(std::move(names), std::move(types));
}

RowVectorPtr MergeTreeReader::next(uint64_t size) {
  VectorPtr output;
  for (;;) {
    if (reader_ == nullptr && !openSection()) {
      return nullptr;
    }
    if (reader_->next(size, output) == 0) {
      reader_.reset();
      continue;
    }
    // Merges can drop every row of a batch, such as DELETE rows.
    if (output->size() > 0) {
      return checkedPointerCast<RowVector>(output);
    }
  }
}

bool MergeTreeReader::openSection() {
  if (nextSection_ == sections_.size()) {
    return false;
  }
  // A split of the files of the section that is not rawConvertible, which the
  // reader merges. PaimonFieldMergeSplitReader serves every merge engine here,
  // though scans of deduplicate and first-row tables use
  // PaimonMergeSplitReader: that one returns the picked rows file by file,
  // while the files that a compaction writes need the rows in key order.
  auto split = std::make_shared<PaimonConnectorSplit>(
      tableHandle_->connectorId(),
      /*snapshotId=*/0,
      PaimonTableType::kPrimaryKey,
      sections_[nextSection_++],
      /*partitionKeys=*/
      std::unordered_map<std::string, std::optional<std::string>>{},
      /*tableBucketNumber=*/std::nullopt,
      /*rawConvertible=*/false);
  reader_ = std::make_unique<PaimonFieldMergeSplitReader>(
      std::move(split),
      tableHandle_,
      &partitionKeys_,
      connectorQueryCtx_,
      fileConfig_,
      outputType_,
      dataIoStats_,
      metadataIoStats_,
      ioStats_,
      fileHandleFactory_,
      executor_,
      connector::FileDataSource::makeScanSpec(
          outputType_,
          /*outputSubfields=*/{},
          /*subfieldFilters=*/{},
          outputType_,
          /*partitionKeys=*/{},
          /*infoColumns=*/{},
          /*specialColumns=*/{},
          /*disableStatsBasedFilterReorder=*/false,
          connectorQueryCtx_->memoryPool()));
  reader_->initialize(/*randomSkip=*/nullptr, /*remainingFilterColumns=*/{});
  reader_->prepareSplit(/*metadataFilter=*/nullptr, runtimeStats_);
  return true;
}

} // namespace facebook::velox::connector::paimon::compact
