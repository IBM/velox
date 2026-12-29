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
#include "velox/connectors/paimon/PaimonMergeTreeWriter.h"

#include <algorithm>
#include <numeric>
#include <string_view>

#include <fmt/format.h>

#include "velox/common/base/Exceptions.h"
#include "velox/connectors/paimon/PaimonRowKind.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::connector::paimon {
namespace {

// Returns the row kind of row 'row' of 'batch', whose column 'channel' holds
// the row kinds.
PaimonRowKind
rowKind(const RowVector& batch, column_index_t channel, vector_size_t row) {
  return static_cast<PaimonRowKind>(
      batch.childAt(channel)->asChecked<FlatVector<int8_t>>()->valueAt(row));
}

// Returns the channels of the columns 'names' of 'rowType', in order.
std::vector<column_index_t> columnChannels(
    const RowType& rowType,
    const std::vector<std::string>& names) {
  std::vector<column_index_t> channels;
  channels.reserve(names.size());
  for (const auto& name : names) {
    channels.emplace_back(rowType.getChildIdx(name));
  }
  return channels;
}

// Returns the columns of the buffered rows of a table of the columns
// 'rowType': those columns, _SEQUENCE_NUMBER and _VALUE_KIND.
RowTypePtr makeBufferRowType(const RowType& rowType) {
  auto names = rowType.names();
  auto types = rowType.children();
  names.emplace_back(PaimonSpecialFields::kSequenceNumberColumn);
  types.emplace_back(BIGINT());
  names.emplace_back(PaimonSpecialFields::kValueKindColumn);
  types.emplace_back(TINYINT());
  return ROW(std::move(names), std::move(types));
}

// Returns the channels that the buffered rows of the table of 'handle' sort
// by, as Paimon Java's SortBufferWriteBuffer sorts them: the key columns, the
// sequence fields and _SEQUENCE_NUMBER.
std::vector<column_index_t> makeSortChannels(
    const PaimonInsertTableHandle& handle) {
  const auto& rowType = *handle.rowType();
  const auto& primaryKeyOptions =
      handle.writeOptions().primaryKeyOptions.value();
  auto channels = columnChannels(rowType, primaryKeyOptions.keys);
  for (const auto& field : primaryKeyOptions.mergeOptions.sequenceFields) {
    channels.emplace_back(rowType.getChildIdx(field));
  }
  channels.emplace_back(rowType.size());
  return channels;
}

// Returns the function that merges the rows of a key of a partial-update or
// aggregation table with 'options', whose buffered rows have the columns
// 'bufferType' and the first 'numColumns' of them are the columns of the
// table. Returns nullptr for deduplicate and first-row tables, which merge no
// columns: they keep one row of a key as it is, the last or the first, which
// finishKey() copies.
std::unique_ptr<PaimonMergeFunction> makeMergeFunction(
    const PaimonTableHandle::MergeOptions& options,
    const RowTypePtr& bufferType,
    column_index_t numColumns) {
  if (options.mergeEngine != PaimonMergeEngine::kPartialUpdate &&
      options.mergeEngine != PaimonMergeEngine::kAggregation) {
    return nullptr;
  }
  std::vector<column_index_t> channels(numColumns);
  std::iota(channels.begin(), channels.end(), 0);
  return PaimonMergeFunction::create(bufferType, channels, options);
}

// Adds 'stats' to 'mergedStats'.
void mergeRuntimeStats(
    const folly::F14FastMap<std::string, RuntimeMetric>& stats,
    folly::F14FastMap<std::string, RuntimeMetric>& mergedStats) {
  for (const auto& [name, metric] : stats) {
    auto [it, inserted] = mergedStats.emplace(name, metric);
    if (!inserted) {
      VELOX_CHECK_EQ(it->second.unit, metric.unit);
      it->second.merge(metric);
    }
  }
}

} // namespace

// static
RowTypePtr PaimonMergeTreeWriter::keyValueType(
    const PaimonInsertTableHandle& handle) {
  const auto& rowType = *handle.rowType();
  const auto& primaryKeyOptions =
      handle.writeOptions().primaryKeyOptions.value();
  std::vector<std::string> names;
  std::vector<TypePtr> types;
  // In thin mode, the data files leave out the _KEY_<column> copies of the key
  // columns, and readers take the keys from the columns of the table.
  if (!primaryKeyOptions.thinMode) {
    for (const auto& key : primaryKeyOptions.keys) {
      names.emplace_back(
          fmt::format("{}{}", PaimonSpecialFields::kKeyColumnPrefix, key));
      types.emplace_back(rowType.findChild(key));
    }
  }
  names.emplace_back(PaimonSpecialFields::kSequenceNumberColumn);
  types.emplace_back(BIGINT());
  names.emplace_back(PaimonSpecialFields::kValueKindColumn);
  types.emplace_back(TINYINT());
  for (column_index_t i = 0; i < rowType.size(); ++i) {
    names.emplace_back(rowType.nameOf(i));
    types.emplace_back(rowType.childAt(i));
  }
  return ROW(std::move(names), std::move(types));
}

// static
std::vector<PaimonFieldId> PaimonMergeTreeWriter::keyValueFieldIds(
    const PaimonInsertTableHandle& handle) {
  const auto& rowType = *handle.rowType();
  const auto& primaryKeyOptions =
      handle.writeOptions().primaryKeyOptions.value();
  std::vector<PaimonFieldId> fieldIds;
  if (!primaryKeyOptions.thinMode) {
    for (const auto& key : primaryKeyOptions.keys) {
      fieldIds.push_back(
          {.id = PaimonSpecialFields::keyFieldId(
               handle.fieldIds()[rowType.getChildIdx(key)].id),
           .children = {}});
    }
  }
  fieldIds.push_back(
      {.id = PaimonSpecialFields::kSequenceNumberFieldId, .children = {}});
  fieldIds.push_back(
      {.id = PaimonSpecialFields::kValueKindFieldId, .children = {}});
  fieldIds.insert(
      fieldIds.end(), handle.fieldIds().begin(), handle.fieldIds().end());
  return fieldIds;
}

PaimonMergeTreeWriter::PaimonMergeTreeWriter(
    std::shared_ptr<const PaimonInsertTableHandle> handle,
    int64_t firstSequenceNumber,
    memory::MemoryPool* sortPool,
    memory::MemoryPool* pool,
    tsan_atomic<bool>* nonReclaimableSection,
    const common::PrefixSortConfig& prefixSortConfig,
    std::function<std::unique_ptr<dwio::common::Writer>(DataFileCallback)>
        newDataFileWriter,
    std::function<uint64_t()> dataFileBytes)
    : handle_(std::move(handle)),
      primaryKeyOptions_(handle_->writeOptions().primaryKeyOptions.value()),
      keyValueType_(keyValueType(*handle_)),
      bufferType_(makeBufferRowType(*handle_->rowType())),
      sequenceNumberChannel_(handle_->rowType()->size()),
      valueKindChannel_(handle_->rowType()->size() + 1),
      primaryKeyChannels_(
          columnChannels(*handle_->rowType(), handle_->primaryKeys())),
      keyChannels_(
          columnChannels(*handle_->rowType(), primaryKeyOptions_.keys)),
      rowKindChannel_(
          primaryKeyOptions_.rowKindField.has_value()
              ? std::optional<column_index_t>(handle_->rowType()->getChildIdx(
                    *primaryKeyOptions_.rowKindField))
              : std::nullopt),
      sortChannels_(makeSortChannels(*handle_)),
      // Rolls over after each batch if 'target-file-size' is 0, as Paimon Java
      // does after each check.
      targetFileSize_(
          static_cast<uint64_t>(
              std::max<int64_t>(handle_->writeOptions().targetFileSize, 1))),
      sortPool_(sortPool),
      pool_(pool),
      nonReclaimableSection_(nonReclaimableSection),
      prefixSortConfig_(prefixSortConfig),
      newDataFileWriter_(std::move(newDataFileWriter)),
      dataFileBytes_(std::move(dataFileBytes)),
      mergeFunction_(makeMergeFunction(
          primaryKeyOptions_.mergeOptions,
          bufferType_,
          handle_->rowType()->size())),
      nextSequenceNumber_(firstSequenceNumber) {
  VELOX_CHECK_NOT_NULL(sortPool_);
  VELOX_CHECK_NOT_NULL(pool_);
  setState(State::kRunning);
}

PaimonMergeTreeWriter::~PaimonMergeTreeWriter() {
  sortBuffer_.reset();
  sortPool_->release();
}

void PaimonMergeTreeWriter::write(const VectorPtr& data) {
  checkRunning();
  const auto& input = *data->asChecked<RowVector>();
  const auto numRows = input.size();
  if (numRows == 0) {
    return;
  }
  const auto& rowType = *handle_->rowType();
  for (const auto channel : primaryKeyChannels_) {
    decoded_.decode(*input.childAt(channel));
    if (!decoded_.mayHaveNulls()) {
      continue;
    }
    for (vector_size_t row = 0; row < numRows; ++row) {
      VELOX_USER_CHECK(
          !decoded_.isNullAt(row),
          "Paimon primary key column must not be null: {}",
          rowType.nameOf(channel));
    }
  }

  auto kinds =
      BaseVector::create<FlatVector<int8_t>>(TINYINT(), numRows, pool_);
  if (rowKindChannel_.has_value()) {
    decoded_.decode(*input.childAt(*rowKindChannel_));
    for (vector_size_t row = 0; row < numRows; ++row) {
      VELOX_USER_CHECK(
          !decoded_.isNullAt(row),
          "Paimon row kind column must not be null: {}",
          rowType.nameOf(*rowKindChannel_));
      const auto value = decoded_.valueAt<StringView>(row);
      kinds->set(
          row,
          static_cast<int8_t>(paimonRowKindFromShortString(
              std::string_view(value.data(), value.size()))));
    }
  } else {
    for (vector_size_t row = 0; row < numRows; ++row) {
      kinds->set(row, static_cast<int8_t>(PaimonRowKind::kInsert));
    }
  }

  // Paimon Java drops the rows that the table ignores before they take
  // sequence numbers.
  const bool ignoreDelete = primaryKeyOptions_.mergeOptions.ignoreDelete;
  const bool ignoreUpdateBefore =
      ignoreDelete || primaryKeyOptions_.ignoreUpdateBefore;
  vector_size_t numKeptRows{numRows};
  if (ignoreUpdateBefore) {
    const auto numBytes = numRows * sizeof(vector_size_t);
    if (keptRows_ == nullptr || !keptRows_->isMutable() ||
        keptRows_->capacity() < numBytes) {
      keptRows_ = allocateIndices(numRows, pool_);
    }
    keptRows_->setSize(numBytes);
    auto* rawKeptRows = keptRows_->asMutable<vector_size_t>();
    numKeptRows = 0;
    for (vector_size_t row = 0; row < numRows; ++row) {
      const auto kind = static_cast<PaimonRowKind>(kinds->valueAt(row));
      if ((kind == PaimonRowKind::kDelete && ignoreDelete) ||
          kind == PaimonRowKind::kUpdateBefore) {
        continue;
      }
      rawKeptRows[numKeptRows++] = row;
    }
    if (numKeptRows == 0) {
      return;
    }
  }
  // Returns 'column' with the rows that the table keeps.
  const auto keep = [&](const VectorPtr& column) -> VectorPtr {
    if (numKeptRows == numRows) {
      return column;
    }
    return BaseVector::wrapInDictionary(
        nullptr, keptRows_, numKeptRows, column);
  };

  auto sequenceNumbers =
      BaseVector::create<FlatVector<int64_t>>(BIGINT(), numKeptRows, pool_);
  for (vector_size_t row = 0; row < numKeptRows; ++row) {
    sequenceNumbers->set(row, nextSequenceNumber_ + row);
  }
  nextSequenceNumber_ += numKeptRows;
  std::vector<VectorPtr> columns;
  columns.reserve(bufferType_->size());
  for (const auto& column : input.children()) {
    columns.emplace_back(keep(column));
  }
  columns.emplace_back(std::move(sequenceNumbers));
  columns.emplace_back(keep(kinds));
  ensureSortBuffer().addInput(
      std::make_shared<RowVector>(
          pool_, bufferType_, nullptr, numKeptRows, std::move(columns)));
  if (sortPool_->usedBytes() >= primaryKeyOptions_.writeBufferSize) {
    writeBuffer();
  }
}

exec::ExternalSorter& PaimonMergeTreeWriter::ensureSortBuffer() {
  if (sortBuffer_ == nullptr) {
    const std::vector<CompareFlags> compareFlags(
        sortChannels_.size(),
        CompareFlags{.nullsFirst = true, .ascending = true});
    sortBuffer_ = std::make_unique<exec::ExternalSorter>(
        bufferType_,
        sortChannels_,
        compareFlags,
        sortPool_,
        nonReclaimableSection_,
        prefixSortConfig_,
        /*spillConfig=*/nullptr,
        /*spillStats=*/nullptr);
  }
  return *sortBuffer_;
}

void PaimonMergeTreeWriter::flush() {
  checkRunning();
  writeBuffer();
}

bool PaimonMergeTreeWriter::finish() {
  if (isRunning()) {
    setState(State::kFinishing);
  }
  writeBuffer();
  return true;
}

void PaimonMergeTreeWriter::writeBuffer() {
  if (sortBuffer_ == nullptr) {
    return;
  }
  sortBuffer_->noMoreInput();
  for (auto batch = sortBuffer_->getOutput(kBatchSize); batch != nullptr;
       batch = sortBuffer_->getOutput(kBatchSize)) {
    for (vector_size_t row = 0; row < batch->size(); ++row) {
      if (!keyRows_.empty() && !sameKey(keyRows_.back(), *batch, row)) {
        finishKey();
      }
      keyRows_.push_back({.batch = batch, .row = row});
    }
  }
  finishKey();
  writeOutput();
  // Each write of the buffered rows goes to data files of its own.
  closeDataFile();
  sortBuffer_.reset();
  sortPool_->release();
}

bool PaimonMergeTreeWriter::sameKey(
    const KeyRow& keyRow,
    const RowVector& batch,
    vector_size_t row) const {
  for (const auto channel : keyChannels_) {
    if (!batch.childAt(channel)->equalValueAt(
            keyRow.batch->childAt(channel).get(), row, keyRow.row)) {
      return false;
    }
  }
  return true;
}

void PaimonMergeTreeWriter::finishKey() {
  if (keyRows_.empty()) {
    return;
  }
  if (output_ == nullptr) {
    output_ = BaseVector::create<RowVector>(bufferType_, kBatchSize, pool_);
  }
  if (keyRows_.size() == 1) {
    // Paimon Java's ReducerMergeFunctionWrapper keeps the row of a key with
    // one row as it is.
    copyRow(keyRows_.front());
  } else if (mergeFunction_ != nullptr) {
    mergeFunction_->reset();
    for (const auto& keyRow : keyRows_) {
      mergeFunction_->add(
          *keyRow.batch,
          keyRow.row,
          rowKind(*keyRow.batch, valueKindChannel_, keyRow.row));
    }
    mergeFunction_->write(numOutputRows_, *output_);
    // The merged row takes the sequence number of the last row it merges.
    const auto& lastRow = keyRows_.back();
    output_->childAt(sequenceNumberChannel_)
        ->copy(
            lastRow.batch->childAt(sequenceNumberChannel_).get(),
            numOutputRows_,
            lastRow.row,
            1);
    output_->childAt(valueKindChannel_)
        ->asChecked<FlatVector<int8_t>>()
        ->set(
            numOutputRows_, static_cast<int8_t>(mergeFunction_->resultKind()));
    ++numOutputRows_;
  } else if (
      primaryKeyOptions_.mergeOptions.mergeEngine ==
      PaimonMergeEngine::kFirstRow) {
    for (const auto& keyRow : keyRows_) {
      VELOX_USER_CHECK(
          !isRetract(rowKind(*keyRow.batch, valueKindChannel_, keyRow.row)),
          "Paimon first-row table cannot merge a DELETE or UPDATE_BEFORE row "
          "unless 'ignore-delete' is true");
    }
    copyRow(keyRows_.front());
  } else {
    copyRow(keyRows_.back());
  }
  keyRows_.clear();
  if (numOutputRows_ == kBatchSize) {
    writeOutput();
  }
}

void PaimonMergeTreeWriter::copyRow(const KeyRow& keyRow) {
  output_->copy(keyRow.batch.get(), numOutputRows_, keyRow.row, 1);
  ++numOutputRows_;
}

void PaimonMergeTreeWriter::writeOutput() {
  if (numOutputRows_ == 0) {
    return;
  }
  for (const auto& column : output_->children()) {
    column->resize(numOutputRows_);
  }
  // A data file has the key columns twice unless thin mode drops the first:
  // as _KEY_ columns and as columns of the table.
  std::vector<VectorPtr> columns;
  columns.reserve(keyValueType_->size());
  if (!primaryKeyOptions_.thinMode) {
    for (const auto channel : keyChannels_) {
      columns.emplace_back(output_->childAt(channel));
    }
  }
  columns.emplace_back(output_->childAt(sequenceNumberChannel_));
  columns.emplace_back(output_->childAt(valueKindChannel_));
  for (column_index_t i = 0; i < sequenceNumberChannel_; ++i) {
    columns.emplace_back(output_->childAt(i));
  }
  const auto rows = std::make_shared<RowVector>(
      pool_, keyValueType_, nullptr, numOutputRows_, std::move(columns));
  output_.reset();
  numOutputRows_ = 0;
  ensureDataFile().write(rows);
  if (dataFileBytes_() >= targetFileSize_) {
    closeDataFile();
  }
}

dwio::common::Writer& PaimonMergeTreeWriter::ensureDataFile() {
  if (dataFileWriter_ == nullptr) {
    dataFileWriter_ =
        newDataFileWriter_([this](PaimonCommitMessage::DataFile file) {
          dataFiles_.emplace_back(std::move(file));
        });
  }
  return *dataFileWriter_;
}

void PaimonMergeTreeWriter::closeDataFile() {
  if (dataFileWriter_ == nullptr) {
    return;
  }
  dataFileWriter_->close();
  mergeRuntimeStats(dataFileWriter_->runtimeStats(), closedFileStats_);
  dataFileWriter_.reset();
}

std::unique_ptr<dwio::common::FileMetadata> PaimonMergeTreeWriter::close() {
  VELOX_CHECK(isFinishing());
  setState(State::kClosed);
  VELOX_CHECK_NULL(sortBuffer_);
  VELOX_CHECK_NULL(dataFileWriter_);
  return nullptr;
}

void PaimonMergeTreeWriter::abort() {
  setState(State::kAborted);
  keyRows_.clear();
  output_.reset();
  sortBuffer_.reset();
  sortPool_->release();
  if (dataFileWriter_ != nullptr) {
    dataFileWriter_->abort();
    dataFileWriter_.reset();
  }
}

folly::F14FastMap<std::string, RuntimeMetric>
PaimonMergeTreeWriter::runtimeStats() const {
  auto stats = closedFileStats_;
  if (dataFileWriter_ != nullptr) {
    mergeRuntimeStats(dataFileWriter_->runtimeStats(), stats);
  }
  return stats;
}

} // namespace facebook::velox::connector::paimon
