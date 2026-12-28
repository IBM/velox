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

#include <algorithm>
#include <limits>

#include "velox/connectors/paimon/PaimonRowKind.h"
#include "velox/connectors/paimon/PaimonSpecialFields.h"
#include "velox/connectors/paimon/aggregate/PaimonValues.h"
#include "velox/dwio/common/Mutation.h"
#include "velox/dwio/common/Reader.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::connector::paimon {
namespace {

// Returns the columns of 'scanSpec' that the merge reads after the merge
// columns of 'tableHandle': all but the partition columns of 'split', which
// take their values from the split, and the primary keys and sequence fields,
// which are merge columns. Columns 'readerOutputType' does not have, such as
// columns only filters read, take the table type. The columns the merge
// function needs to merge these come last.
RowTypePtr makeValueColumns(
    const common::ScanSpec& scanSpec,
    const PaimonConnectorSplit& split,
    const PaimonTableHandle& tableHandle,
    const RowType& readerOutputType) {
  const auto& keys = tableHandle.nonPartitionPrimaryKeys();
  // Table columns that the sequence.field option names, such as ts, which
  // order the rows of a key. Not the _SEQUENCE_NUMBER system column, which
  // breaks their ties.
  const auto& sequenceFields = tableHandle.mergeOptions().sequenceFields;
  const auto& partitionKeys = tableHandle.partitionKeys();
  const auto contains = [](const std::vector<std::string>& names,
                           const std::string& name) {
    return std::find(names.begin(), names.end(), name) != names.end();
  };
  std::vector<std::string> names;
  std::vector<TypePtr> types;
  for (const auto& childSpec : scanSpec.children()) {
    const auto& name = childSpec->fieldName();
    if (split.partitionKeys().contains(name)) {
      continue;
    }
    VELOX_USER_CHECK_EQ(
        childSpec->columnType(),
        common::ScanSpec::ColumnType::kRegular,
        "Paimon merge-on-read does not support the column: {}",
        name);
    // PaimonMergeLayout::create() already reads the primary keys, the sequence
    // fields that are not partition columns, _SEQUENCE_NUMBER and _VALUE_KIND,
    // and fails on duplicates. rowkind is not in the files. The merged rows
    // take it from _VALUE_KIND.
    if (name == PaimonSpecialFields::kRowKindColumn ||
        name == PaimonSpecialFields::kSequenceNumberColumn ||
        name == PaimonSpecialFields::kValueKindColumn || contains(keys, name) ||
        (contains(sequenceFields, name) && !contains(partitionKeys, name))) {
      continue;
    }
    names.push_back(name);
    types.push_back(
        readerOutputType.containsChild(name)
            ? readerOutputType.findChild(name)
            : tableHandle.rowType()->findChild(name));
  }

  std::vector<std::string> readNames = keys;
  readNames.insert(
      readNames.end(), sequenceFields.begin(), sequenceFields.end());
  readNames.insert(readNames.end(), names.begin(), names.end());
  for (auto& name : PaimonMergeFunction::extraColumns(
           tableHandle.mergeOptions(), readNames)) {
    types.push_back(tableHandle.rowType()->findChild(name));
    names.push_back(std::move(name));
  }
  return ROW(std::move(names), std::move(types));
}

// Creates the merge function of 'options' for every column of 'layout' but
// _SEQUENCE_NUMBER and _VALUE_KIND, the primary keys and sequence fields
// included. Returns null for the deduplicate and first-row merge engines,
// whose merges pick a row of each key.
std::unique_ptr<PaimonMergeFunction> makeMergeFunction(
    const PaimonMergeLayout& layout,
    const PaimonTableHandle::MergeOptions& options) {
  if (options.mergeEngine == PaimonMergeEngine::kDeduplicate ||
      options.mergeEngine == PaimonMergeEngine::kFirstRow) {
    return nullptr;
  }
  std::vector<column_index_t> mergeChannels;
  for (column_index_t channel = 0; channel < layout.type->size(); ++channel) {
    if (channel != layout.sequenceNumberChannel() &&
        channel != layout.valueKindChannel()) {
      mergeChannels.push_back(channel);
    }
  }
  return PaimonMergeFunction::create(layout.type, mergeChannels, options);
}

} // namespace

PaimonFieldMergeSplitReader::PaimonFieldMergeSplitReader(
    std::shared_ptr<const PaimonConnectorSplit> paimonSplit,
    const std::shared_ptr<const PaimonTableHandle>& tableHandle,
    const std::unordered_map<std::string, connector::FileColumnHandlePtr>*
        partitionKeys,
    const ConnectorQueryCtx* connectorQueryCtx,
    const std::shared_ptr<const connector::FileConfig>& fileConfig,
    const RowTypePtr& readerOutputType,
    const std::shared_ptr<io::IoStatistics>& dataIoStats,
    const std::shared_ptr<io::IoStatistics>& metadataIoStats,
    const std::shared_ptr<IoStats>& ioStats,
    FileHandleFactory* fileHandleFactory,
    folly::Executor* executor,
    const std::shared_ptr<common::ScanSpec>& scanSpec)
    : PaimonSplitReader(
          paimonSplit,
          tableHandle,
          partitionKeys,
          connectorQueryCtx,
          fileConfig,
          readerOutputType,
          dataIoStats,
          metadataIoStats,
          ioStats,
          fileHandleFactory,
          executor,
          scanSpec),
      paimonSplit_(std::move(paimonSplit)),
      valueColumns_(makeValueColumns(
          *scanSpec,
          *paimonSplit_,
          *paimonTableHandle_,
          *readerOutputType)),
      layout_(PaimonMergeLayout::create(*paimonTableHandle_, valueColumns_)),
      mergeFunction_(
          makeMergeFunction(layout_, paimonTableHandle_->mergeOptions())),
      readsRowKinds_(
          scanSpec->childByName(
              std::string(PaimonSpecialFields::kRowKindColumn)) != nullptr) {}

bool PaimonFieldMergeSplitReader::open(uint64_t batchSize) {
  // The merged rows take partition values from the split, as raw reads do,
  // and every other column of the scan from the files.
  const auto& partitionValues = paimonSplit_->partitionKeys();
  for (const auto& childSpec : scanSpec_->children()) {
    const auto& name = childSpec->fieldName();
    if (auto it = partitionValues.find(name); it != partitionValues.end()) {
      setPartitionValue(childSpec.get(), name, it->second);
      // Merged rows apply no filter to constants.
      if (childSpec->filter() != nullptr) {
        uint64_t passed{1};
        childSpec->applyFilter(*childSpec->constantValue(), 1, &passed);
        if (passed == 0) {
          return false;
        }
      }
      continue;
    }
    // A raw split read before may have left the column missing from its file.
    childSpec->setConstantValue(nullptr);
  }
  scanSpec_->resetCachedValues(false);
  merge_ = std::make_unique<TreeOfLosers<PaimonMergeStream>>(
      openMergeStreams(*paimonTableHandle_, valueColumns_, batchSize));
  return true;
}

uint64_t PaimonFieldMergeSplitReader::next(uint64_t size, VectorPtr& output) {
  VELOX_CHECK_GT(size, 0);
  if (merge_ == nullptr && !atEnd_) {
    atEnd_ = !open(size);
  }
  if (atEnd_) {
    return 0;
  }

  const auto maxRows = static_cast<vector_size_t>(
      std::min<uint64_t>(size, std::numeric_limits<vector_size_t>::max()));
  // The previous output shares the columns of merged_, and the caller is done
  // with it.
  output.reset();
  auto* merged = ensureMergeVector(maxRows);
  numOutputRows_ = 0;
  uint64_t numFileRows{0};
  for (;;) {
    auto* stream = merge_->next();
    if (stream == nullptr) {
      finishKey(*merged);
      atEnd_ = true;
      break;
    }
    if (!keyRows_.empty() &&
        !stream->hasSameKey(*keyRows_.front().batch, keyRows_.front().row)) {
      finishKey(*merged);
      // The current row starts the first key of the next call.
      if (numOutputRows_ == maxRows) {
        break;
      }
    }
    keyRows_.push_back(
        {.batch = stream->batch(),
         .row = stream->row(),
         .level = stream->level(),
         .kind = stream->rowKind(),
         .fileIndex = stream->fileIndex()});
    stream->pop();
    ++numFileRows;
  }
  flushCopies(*merged);
  if (numFileRows == 0) {
    return 0;
  }
  merged->resize(numOutputRows_);
  VectorPtr rows = merged_;
  if (readsRowKinds_) {
    auto names = layout_.type->names();
    auto types = layout_.type->children();
    auto columns = merged->children();
    names.emplace_back(PaimonSpecialFields::kRowKindColumn);
    types.emplace_back(VARCHAR());
    columns.emplace_back(rowKindStrings(
        *merged->childAt(layout_.valueKindChannel()), numOutputRows_, pool_));
    rows = std::make_shared<RowVector>(
        pool_,
        ROW(std::move(names), std::move(types)),
        /*nulls=*/nullptr,
        numOutputRows_,
        std::move(columns));
  }

  dwio::common::Mutation mutation;
  mutation.randomSkip = baseReaderOpts_.randomSkip().get();
  output = dwio::common::RowReader::projectColumns(rows, *scanSpec_, &mutation);
  return numFileRows;
}

RowVector* PaimonFieldMergeSplitReader::ensureMergeVector(
    vector_size_t numRows) {
  if (merged_ == nullptr) {
    merged_ = BaseVector::create<RowVector>(layout_.type, numRows, pool_);
  } else {
    BaseVector::prepareForReuse(merged_, numRows);
  }
  return merged_->asUnchecked<RowVector>();
}

namespace {

// Writes _SEQUENCE_NUMBER and _VALUE_KIND of a merged row of kind 'kind' to row
// 'row' of 'output'. The merged row takes the sequence number of row
// 'sourceRow' of 'source', the last row that the merge function does not skip,
// or 0 if 'source' is null, as Paimon Java's merge functions start from 0.
void writeSystemColumns(
    const PaimonMergeLayout& layout,
    const RowVector* source,
    vector_size_t sourceRow,
    PaimonRowKind kind,
    vector_size_t row,
    RowVector& output) {
  // Sequence numbers are BIGINT values without nulls.
  const auto sequenceNumberChannel = layout.sequenceNumberChannel();
  const auto sequenceNumber = source == nullptr
      ? 0
      : aggregate::valueAt<int64_t>(
            *source->childAt(sequenceNumberChannel), sourceRow);
  output.childAt(sequenceNumberChannel)
      ->asChecked<FlatVector<int64_t>>()
      ->set(row, sequenceNumber);
  output.childAt(layout.valueKindChannel())
      ->asChecked<FlatVector<int8_t>>()
      ->set(row, static_cast<int8_t>(kind));
}

} // namespace

void PaimonFieldMergeSplitReader::finishKey(RowVector& output) {
  if (keyRows_.empty()) {
    return;
  }
  // Paimon Java's ReducerMergeFunctionWrapper returns the row of a single-row
  // key unmerged, before any lookup.
  if (keyRows_.size() == 1) {
    const auto& keyRow = keyRows_.front();
    if (keepDeletes() || !isRetract(keyRow.kind)) {
      copyRow(keyRow.batch, keyRow.row, output);
    }
    keyRows_.clear();
    return;
  }

  if (mergeFunction_ == nullptr) {
    const auto* picked = pickRow();
    if (picked != nullptr && (keepDeletes() || !isRetract(picked->kind))) {
      copyRow(picked->batch, picked->row, output);
    }
    keyRows_.clear();
    return;
  }

  // With lookup compaction, the merge function takes the rows of level 0 and
  // only the row of pickHighLevelRow(), so that no row counts twice.
  const bool lookup = paimonTableHandle_->mergeOptions().needLookup;
  const auto* highLevelRow = lookup ? pickHighLevelRow() : nullptr;
  size_t numMergedRows{0};
  // Row whose sequence number the merged row gets: the last row that sets it.
  const KeyRow* sequenceRow{nullptr};
  mergeFunction_->reset();
  for (const auto& keyRow : keyRows_) {
    if (lookup && keyRow.level > 0 && &keyRow != highLevelRow) {
      continue;
    }
    mergeFunction_->add(*keyRow.batch, keyRow.row, keyRow.kind);
    ++numMergedRows;
    if (mergeFunction_->setsSequenceNumber(keyRow.kind)) {
      sequenceRow = &keyRow;
    }
  }
  VELOX_CHECK_GT(numMergedRows, 0);
  const auto kind = mergeFunction_->resultKind();
  if (keepDeletes() || !isRetract(kind)) {
    mergeFunction_->write(numOutputRows_, output);
    writeSystemColumns(
        layout_,
        sequenceRow == nullptr ? nullptr : sequenceRow->batch.get(),
        sequenceRow == nullptr ? 0 : sequenceRow->row,
        kind,
        numOutputRows_,
        output);
    ++numOutputRows_;
  }
  keyRows_.clear();
}

const PaimonFieldMergeSplitReader::KeyRow*
PaimonFieldMergeSplitReader::pickRow() const {
  const auto& options = paimonTableHandle_->mergeOptions();
  const KeyRow* picked{nullptr};
  if (options.mergeEngine == PaimonMergeEngine::kFirstRow) {
    for (const auto& keyRow : keyRows_) {
      if (isRetract(keyRow.kind)) {
        VELOX_USER_CHECK(
            options.ignoreDelete,
            "Paimon first-row merge engine cannot merge a DELETE or "
            "UPDATE_BEFORE row unless 'ignore-delete' is true: {}",
            paimonSplit_->dataFiles()[keyRow.fileIndex].path);
        continue;
      }
      if (picked == nullptr) {
        picked = &keyRow;
      }
    }
    return picked;
  }
  VELOX_CHECK_EQ(options.mergeEngine, PaimonMergeEngine::kDeduplicate);
  // Deduplicate keeps the last row in merge order. With lookup compaction, that
  // is the last of the rows of level 0 and the row of pickHighLevelRow(). A key
  // may have both, and either may come last, as sequence fields order rows
  // before sequence numbers do.
  const auto* highLevelRow = options.needLookup ? pickHighLevelRow() : nullptr;
  for (const auto& keyRow : keyRows_) {
    if (options.needLookup && keyRow.level > 0 && &keyRow != highLevelRow) {
      continue;
    }
    if (options.ignoreDelete && isRetract(keyRow.kind)) {
      continue;
    }
    picked = &keyRow;
  }
  return picked;
}

const PaimonFieldMergeSplitReader::KeyRow*
PaimonFieldMergeSplitReader::pickHighLevelRow() const {
  const KeyRow* highLevelRow{nullptr};
  for (const auto& keyRow : keyRows_) {
    if (keyRow.level > 0 &&
        (highLevelRow == nullptr || keyRow.level < highLevelRow->level)) {
      highLevelRow = &keyRow;
    }
  }
  return highLevelRow;
}

void PaimonFieldMergeSplitReader::copyRow(
    const RowVectorPtr& batch,
    vector_size_t row,
    RowVector& output) {
  if (batch != copySource_) {
    flushCopies(output);
    copySource_ = batch;
  }
  if (!copyRanges_.empty()) {
    auto& range = copyRanges_.back();
    // finishKey() writes merged rows to 'output' directly, so the last range
    // can end before row numOutputRows_ even when the source rows continue it.
    if (range.sourceIndex + range.count == row &&
        range.targetIndex + range.count == numOutputRows_) {
      ++range.count;
      ++numOutputRows_;
      return;
    }
  }
  copyRanges_.push_back({row, numOutputRows_, 1});
  ++numOutputRows_;
}

void PaimonFieldMergeSplitReader::flushCopies(RowVector& output) {
  if (!copyRanges_.empty()) {
    output.copyRanges(copySource_.get(), copyRanges_);
    copyRanges_.clear();
  }
  copySource_ = nullptr;
}

} // namespace facebook::velox::connector::paimon
