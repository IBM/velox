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

#include "velox/experimental/wave/dwio/EncodedFormatData.h"

#include <folly/container/F14Map.h>
#include <gflags/gflags.h>
#include <algorithm>
#include <bit>
#include <cstring>
#include <optional>

#include "velox/experimental/wave/common/IntSet.h"
#include "velox/experimental/wave/dwio/ColumnReader.h"
#include "velox/experimental/wave/dwio/decode/ReaderKernel.h"

// NOLINTNEXTLINE(facebook-hte-PreventUseOfDeclareGflag)
DECLARE_int32(wave_reader_rows_per_tb);

namespace facebook::velox::wave {

namespace {

bool isEncoding(const EncodingNode& node, WaveEncoding encoding) {
  return node.encoding == static_cast<uint8_t>(encoding);
}

// Returns the result of 'filter' on 'bits', a non-null value of a node of
// 'dataType'. Returns nullopt for strings and bools.
std::optional<bool>
testOnHost(const common::Filter& filter, uint8_t dataType, int64_t bits) {
  // NOLINTNEXTLINE(clang-diagnostic-switch-enum)
  switch (static_cast<WaveDataType>(dataType)) {
    case WaveDataType::kInt8:
      return filter.testInt64(static_cast<int8_t>(bits));
    case WaveDataType::kUint8:
      return filter.testInt64(static_cast<uint8_t>(bits));
    case WaveDataType::kInt16:
      return filter.testInt64(static_cast<int16_t>(bits));
    case WaveDataType::kUint16:
      return filter.testInt64(static_cast<uint16_t>(bits));
    case WaveDataType::kInt32:
      return filter.testInt64(static_cast<int32_t>(bits));
    case WaveDataType::kUint32:
      return filter.testInt64(static_cast<uint32_t>(bits));
    case WaveDataType::kInt64:
    case WaveDataType::kUint64:
      return filter.testInt64(bits);
    case WaveDataType::kFloat:
      return filter.testFloat(
          std::bit_cast<float>(static_cast<uint32_t>(bits)));
    case WaveDataType::kDouble:
      return filter.testDouble(std::bit_cast<double>(bits));
    default:
      return std::nullopt;
  }
}

// Returns true if the device tests 'filter' on each alphabet entry of a
// dictionary of 'dataType'. Null filters need no test of values.
bool hasAlphabetFilter(const common::Filter& filter, uint8_t dataType) {
  switch (filter.kind()) { // NOLINT(clang-diagnostic-switch-enum)
    case common::FilterKind::kBytesRange:
    case common::FilterKind::kNegatedBytesRange:
    case common::FilterKind::kBytesValues:
    case common::FilterKind::kNegatedBytesValues:
      return dataType == static_cast<uint8_t>(WaveDataType::kString);
    case common::FilterKind::kBigintRange:
    case common::FilterKind::kNegatedBigintRange:
    case common::FilterKind::kBigintValuesUsingBitmask:
    case common::FilterKind::kBigintValuesUsingHashTable:
    case common::FilterKind::kNegatedBigintValuesUsingBitmask:
    case common::FilterKind::kNegatedBigintValuesUsingHashTable:
    case common::FilterKind::kFloatRange:
    case common::FilterKind::kDoubleRange:
      return dataType != static_cast<uint8_t>(WaveDataType::kString) &&
          dataType != static_cast<uint8_t>(WaveDataType::kBool);
    default:
      return false;
  }
}

// Returns true if the device tests 'filter' on the value of each run of an
// RLE with values of 'dataType'. Null filters need no test of values.
bool hasRunFilter(const common::Filter& filter, uint8_t dataType) {
  return hasAlphabetFilter(filter, dataType);
}

} // namespace

EncodedFormatData::EncodedFormatData(
    WaveTypeKind kind,
    const common::Filter* filter,
    ColumnRole role,
    bool isNested)
    : FormatData(role), kind_(kind), filter_(filter), isNested_(isNested) {
  if (!filter_) {
    return;
  }
  if (const auto layout = bigintSetLayout(*filter_)) {
    filterValues_ = bigintSetWords(*filter_, *layout);
  } else if (const auto strings = stringFilterData(*filter_)) {
    filterValues_.resize(strings->size() / sizeof(int64_t));
    std::memcpy(filterValues_.data(), strings->data(), strings->size());
  }
}

void EncodedFormatData::clear() {
  FormatData::clear();
  totalRows_ = 0;
  data_.reset();
  prepareNodes_.clear();
  auxSize_ = 0;
  descriptors_.clear();
  buffers_.clear();
  if (arrayLengths_ != nullptr) {
    arrayLengths_->clear();
  }
  arrayLengthsAux_ = 0;
  nullBelowArray_ = false;
}

void EncodedFormatData::bind(
    int32_t totalRows,
    std::optional<StreamBytes> stream,
    std::vector<const FormatData*> levels,
    std::optional<StreamBytes> arrayLengths,
    memory::MemoryPool& pool) {
  clear();
  setStripeLevels(std::move(levels));
  totalRows_ = totalRows;
  data_ = std::move(stream);
  if (arrayLengths_ != nullptr) {
    arrayLengths_->bind(
        totalRows, std::move(arrayLengths), {}, std::nullopt, pool);
  }
  if (!data_) {
    stream_ = EncodedStream{};
    return;
  }
  encode(pool);
  if (stream_.topRows) {
    setStripeLevels({});
  }
  if (levels_.empty() && !isNested_) {
    // The rows of a column in a nullable struct are the non-null rows of the
    // struct. The rows of a column below an array or map are elements.
    VELOX_CHECK_EQ(
        stream_.numRows, totalRows_, "Stream and stripe row counts differ");
  }
  // The nodes of a stream of struct nulls that need a prepare op are Delta or
  // DeltaBlock positions of a SparseBool.
  prepareNodes_ = stream_.prepareNodes;
  if (role_ == ColumnRole::kStructNulls) {
    auxSize_ = EncodedStream::rankBitmapSize(stream_.numRows);
  } else {
    auto accessors = stream_.accessorList();
    if (accessors != accessors_ || accessors_.empty()) {
      accessorsId_ = accessorListId(accessors);
      accessors_ = std::move(accessors);
    }
  }
  if (filter_) {
    setFilterPreparation();
  }
  for (auto nodeIdx : prepareNodes_) {
    auto& node = stream_.nodes[nodeIdx];
    node.aux = auxSize_;
    auxSize_ += bits::roundUp(stream_.auxBytes(node), sizeof(int64_t));
  }
  for (const auto& [nodeIdx, stage] : stream_.pagePrepareNodes) {
    auto& node = stream_.nodes[nodeIdx];
    node.aux = auxSize_;
    auxSize_ += bits::roundUp(stream_.auxBytes(node), sizeof(int64_t));
  }
  for (const auto& [nodeIdx, owner] : sharedAlphabets_) {
    stream_.nodes[nodeIdx].aux = stream_.nodes[owner].aux;
  }
  if (role_ == ColumnRole::kLengths) {
    lengthsAux_ = auxSize_;
    auxSize_ += lengthsAuxBytes();
    if (arrayLengths_ != nullptr) {
      arrayLengthsAux_ = auxSize_;
      auxSize_ += static_cast<int32_t>(
          bits::roundUp(arrayLengths_->auxSize_, sizeof(int64_t)));
    }
  }
  const auto chunkBytes = stream_.chunks.size() * sizeof(ChunkDesc);
  nodesOffset_ =
      static_cast<int64_t>(bits::roundUp(chunkBytes, sizeof(int64_t)));
  // EncodingNode has 8 byte alignment, so the filter values after the nodes are
  // aligned.
  filterValuesOffset_ = static_cast<int64_t>(
      nodesOffset_ + stream_.nodes.size() * sizeof(EncodingNode));
  descriptors_.resize(
      filterValuesOffset_ + filterValues_.size() * sizeof(int64_t));
  memcpy(descriptors_.data(), stream_.chunks.data(), chunkBytes);
  memcpy(
      descriptors_.data() + nodesOffset_,
      stream_.nodes.data(),
      stream_.nodes.size() * sizeof(EncodingNode));
  if (!filterValues_.empty()) {
    memcpy(
        descriptors_.data() + filterValuesOffset_,
        filterValues_.data(),
        filterValues_.size() * sizeof(int64_t));
  }
  buffers_.add(Staging(
      descriptors_.data(),
      static_cast<int32_t>(descriptors_.size()),
      common::Region{}));
  if (data_->stripeBuffers) {
    return;
  }
  Staging dataStaging(
      data_->data.data(),
      static_cast<int32_t>(data_->data.size() + HostStripe::kStreamPadding),
      common::Region{});
  dataStaging.pinned = data_->pinned;
  buffers_.add(dataStaging);
}

void EncodedFormatData::encode(memory::MemoryPool& /*pool*/) {
  VELOX_CHECK_NOT_NULL(
      data_->encoded, "The stream has no encoding trees from its producer");
  stream_ = *data_->encoded;
}

void EncodedFormatData::stageBuffers(SplitStaging& staging) {
  if (data_ && data_->stripeBuffers) {
    data_->stripeBuffers->stage(staging);
  }
  buffers_.stage(staging);
}

void EncodedFormatData::setDataPointer(
    const char*& pointer,
    SplitStaging& staging) const {
  if (data_->stripeBuffers) {
    data_->stripeBuffers->setPointer(0, pointer, data_->stripeOffset, staging);
  } else {
    buffers_.setPointer(kData, pointer, 0, staging);
  }
}

int32_t EncodedFormatData::lengthsAuxBytes() const {
  const int32_t numRows = stream_.numRows;
  if (hasEnds()) {
    return lengthsEndsOffset(numRows) +
        static_cast<int32_t>(numRows * sizeof(int32_t));
  }
  // Start of each row's elements, end of the last, null flag of each row.
  return static_cast<int32_t>(bits::roundUp(
      (numRows + 1) * sizeof(int32_t) + numRows, sizeof(int64_t)));
}

int64_t EncodedFormatData::sumOfLengths(memory::MemoryPool& /*pool*/) const {
  VELOX_CHECK(role_ == ColumnRole::kLengths);
  if (!data_ || stream_.allNullValues) {
    return 0;
  }
  VELOX_CHECK(
      stream_.levelLengths, "The lengths must be decoded by the format");
  // The entries of the leaf bound the elements.
  int64_t numEntries{0};
  for (const auto& chunk : stream_.chunks) {
    numEntries += stream_.nodes[chunk.root].numRows;
  }
  return numEntries;
}

void EncodedFormatData::setFilterPreparation() {
  const auto& filter = *filter_;
  sharedAlphabets_.clear();
  // The dictionary node with the alphabet filter of each alphabet.
  folly::F14FastMap<int32_t, int32_t> alphabetOwners;
  for (const auto& chunk : stream_.chunks) {
    int32_t top = chunk.root;
    if (isEncoding(stream_.nodes[top], WaveEncoding::kNullable)) {
      top = stream_.nodes[top].children[0];
    }
    auto& node = stream_.nodes[top];
    if (isEncoding(node, WaveEncoding::kConstant) ||
        isEncoding(node, WaveEncoding::kMainlyConstant)) {
      // The single value is tested here instead of on every row.
      if (auto passes = testOnHost(filter, node.dataType, node.value)) {
        node.flags = EncodingNodeFlags::kHasVerdict |
            (*passes ? EncodingNodeFlags::kPasses : 0);
      }
    } else if (isEncoding(node, WaveEncoding::kDictionary)) {
      // The filter is tested on the alphabet by a prepare op.
      const auto& alphabet = stream_.nodes[node.children[0]];
      const bool isScalar = isEncoding(alphabet, WaveEncoding::kTrivial) ||
          isEncoding(alphabet, WaveEncoding::kFixedBitWidth) ||
          isEncoding(alphabet, WaveEncoding::kConstant) ||
          isEncoding(alphabet, WaveEncoding::kVarint) ||
          isEncoding(alphabet, WaveEncoding::kSimdForBitpack) ||
          isEncoding(alphabet, WaveEncoding::kBlockBitPacking) ||
          isEncoding(alphabet, WaveEncoding::kBlockBitPackingV2);
      const auto* alphabetEncoding = formatEncoding(alphabet.encoding);
      const bool isFormatScalar =
          alphabetEncoding != nullptr && alphabetEncoding->isScalarAlphabet;
      if ((isScalar || isFormatScalar) &&
          hasAlphabetFilter(filter, alphabet.dataType)) {
        const auto [it, isNew] = alphabetOwners.emplace(node.children[0], top);
        if (isNew) {
          prepareNodes_.push_back(top);
        } else if (it->second != top) {
          sharedAlphabets_.emplace_back(top, it->second);
        }
      }
    } else if (
        isEncoding(node, WaveEncoding::kRle) && node.children[1] >= 0 &&
        hasRunFilter(filter, stream_.nodes[node.children[1]].dataType)) {
      // The prepare op of the RLE also tests the value of each run.
      node.flags |= EncodingNodeFlags::kRunFilter;
    }
  }
}

void EncodedFormatData::setPointers(
    GpuDecode::Encoded& encoded,
    int32_t firstChunk,
    int32_t numChunks,
    SplitStaging& staging) const {
  auto& column = encoded.column;
  column.aux = deviceAux_;
  column.numChunks = numChunks;
  setDataPointer(column.base, staging);
  buffers_.setPointer(
      kDescriptors,
      column.chunks,
      firstChunk * static_cast<int64_t>(sizeof(ChunkDesc)),
      staging);
  buffers_.setPointer(kDescriptors, encoded.nodes, nodesOffset_, staging);
}

void EncodedFormatData::setFilterValues(GpuDecode& step, SplitStaging& staging)
    const {
  switch (step.filterKind) { // NOLINT(clang-diagnostic-switch-enum)
    case WaveFilterKind::kBigintBitmap:
    case WaveFilterKind::kNegatedBigintBitmap:
      VELOX_CHECK_EQ(
          intBitmapSetWords(step.filter._.bitmap.range), filterValues_.size());
      buffers_.setPointer(
          kDescriptors,
          step.filter._.bitmap.bits,
          filterValuesOffset_,
          staging);
      break;
    case WaveFilterKind::kBigintHash:
    case WaveFilterKind::kNegatedBigintHash:
      VELOX_CHECK_EQ(step.filter._.hashSet.size, filterValues_.size());
      buffers_.setPointer(
          kDescriptors,
          step.filter._.hashSet.table,
          filterValuesOffset_,
          staging);
      break;
    case WaveFilterKind::kBytesRange:
    case WaveFilterKind::kNegatedBytesRange:
    case WaveFilterKind::kBytesValues:
    case WaveFilterKind::kNegatedBytesValues:
      VELOX_CHECK(!filterValues_.empty());
      buffers_.setPointer(
          kDescriptors,
          step.filter._.strings.table,
          filterValuesOffset_,
          staging);
      break;
    default:
      break;
  }
}

int32_t EncodedFormatData::auxBytes() const {
  if (griddized_ || !data_ ||
      (prepareNodes_.empty() && stream_.pagePrepareNodes.empty() &&
       role_ != ColumnRole::kStructNulls && role_ != ColumnRole::kLengths)) {
    return 0;
  }
  return auxSize_;
}

void EncodedFormatData::griddize(
    ColumnOp& op,
    int32_t /*blockSize*/,
    int32_t /*numBlocks*/,
    ResultStaging& deviceStaging,
    ResultStaging& /*resultStaging*/,
    SplitStaging& staging,
    DecodePrograms& programs,
    ReadStream& stream) {
  if (griddized_) {
    return;
  }
  griddized_ = true;
  if (!data_ ||
      (prepareNodes_.empty() && stream_.pagePrepareNodes.empty() &&
       role_ != ColumnRole::kStructNulls && role_ != ColumnRole::kLengths)) {
    return;
  }
  allocateAux(stream, auxSize_);
  // The ops of nodes with a TB of their own come first, in their stages.
  int32_t sequentialStage{0};
  for (const auto& [nodeIdx, stage] : stream_.pagePrepareNodes) {
    auto& stagePrograms = stage == 0 ? programs : stream.prepareStage(stage);
    stagePrograms.programs.emplace_back();
    addPrepareStep(
        op,
        deviceStaging,
        staging,
        stream,
        nodeIdx,
        stagePrograms.programs.back());
    sequentialStage = std::max(sequentialStage, stage + 1);
  }
  if (prepareNodes_.empty() && role_ != ColumnRole::kStructNulls &&
      role_ != ColumnRole::kLengths) {
    return;
  }
  auto& sequentialPrograms =
      sequentialStage == 0 ? programs : stream.prepareStage(sequentialStage);
  sequentialPrograms.programs.emplace_back();
  auto& program = sequentialPrograms.programs.back();
  if (arrayLengths_ != nullptr) {
    // The element starts of the distinct arrays come before the rows that
    // refer to them.
    arrayLengths_->addPrepareSteps(
        op,
        deviceStaging,
        staging,
        stream,
        deviceAux_ + arrayLengthsAux_,
        program);
  }
  addPrepareSteps(op, deviceStaging, staging, stream, deviceAux_, program);
}

void EncodedFormatData::addPrepareSteps(
    ColumnOp& op,
    ResultStaging& deviceStaging,
    SplitStaging& staging,
    ReadStream& stream,
    char* aux,
    std::vector<std::unique_ptr<GpuDecode>>& program) {
  deviceAux_ = aux;
  if (!data_) {
    return;
  }
  std::vector<int32_t> nodes = prepareNodes_;
  if (role_ == ColumnRole::kStructNulls) {
    // One op makes the bitmap of all chunks.
    nodes.push_back(GpuDecode::Encoded::kStructNulls);
  } else if (role_ == ColumnRole::kLengths) {
    nodes.push_back(
        arrayLengths_ != nullptr ? GpuDecode::Encoded::kArrayOffsets
                                 : GpuDecode::Encoded::kLengths);
  }
  for (auto nodeIdx : nodes) {
    addPrepareStep(op, deviceStaging, staging, stream, nodeIdx, program);
  }
}

void EncodedFormatData::addPrepareStep(
    ColumnOp& op,
    ResultStaging& deviceStaging,
    SplitStaging& staging,
    ReadStream& stream,
    int32_t nodeIdx,
    std::vector<std::unique_ptr<GpuDecode>>& program) {
  stageBuffers(staging);
  // The alphabet step has the filter of the column.
  auto step =
      makePrepareStep(op, filter_ != nullptr, deviceStaging, staging, stream);
  VELOX_CHECK_NOT_NULL(step);
  step->step = DecodeStep::kEncodedPrepare;
  step->encoding = DecodeStep::kEncoded;
  auto& encoded = step->data.encoded;
  setPointers(encoded, 0, static_cast<int32_t>(stream_.chunks.size()), staging);
  setFilterValues(*step, staging);
  // Only a dictionary and an RLE with kRunFilter test the filter.
  if (nodeIdx < 0 ||
      !(isEncoding(stream_.nodes[nodeIdx], WaveEncoding::kDictionary) ||
        (stream_.nodes[nodeIdx].flags & EncodingNodeFlags::kRunFilter))) {
    step->filterKind = WaveFilterKind::kAlwaysTrue;
  }
  encoded.column.accessorsId = accessorListId(stream_.prepareFunction(nodeIdx));
  encoded.node = nodeIdx;
  encoded.column.numLevels = 0;
  if (nodeIdx == GpuDecode::Encoded::kStructNulls) {
    encoded.column.streamRows = stream_.numRows;
  }
  if (nodeIdx == GpuDecode::Encoded::kLengths ||
      nodeIdx == GpuDecode::Encoded::kArrayOffsets) {
    encoded.column.streamRows = stream_.numRows;
    encoded.column.offsets =
        reinterpret_cast<int32_t*>(deviceAux_ + lengthsAux_);
  }
  if (nodeIdx == GpuDecode::Encoded::kArrayOffsets && arrayLengths_ &&
      arrayLengths_->data_) {
    encoded.arrayStarts = reinterpret_cast<const int32_t*>(
        arrayLengths_->deviceAux_ + arrayLengths_->lengthsAux_);
    encoded.numArrays = arrayLengths_->stream_.numRows;
  }
  program.push_back(std::move(step));
}

void EncodedFormatData::setNestedDecode(
    GpuDecode& step,
    SplitStaging& staging) {
  step.encoding = DecodeStep::kEncoded;
  auto& encoded = step.data.encoded;
  encoded.column.hasEnds = hasEnds();
  if (data_) {
    setPointers(
        encoded, 0, static_cast<int32_t>(stream_.chunks.size()), staging);
  }
  encoded.column.accessorsId = accessorsId_;
  encoded.node = 0;
}

void EncodedFormatData::setDecode(
    GpuDecode& step,
    ColumnOp& op,
    int32_t blockIdx,
    SplitStaging& staging) {
  if (role_ == ColumnRole::kStructNulls) {
    // IS NULL or IS NOT NULL of the struct, or the nulls of a whole struct
    // column. Its own nulls are the last level, as for its children. See
    // StructColumnReader.
    step.step = op.reader->scanSpec().filter() ? DecodeStep::kStructNullFilter
                                               : DecodeStep::kStructNulls;
    step.encoding = DecodeStep::kEncoded;
    auto& column = step.data.encoded.column;
    setLevels(column);
    if (hasNulls() && numEncodedRows() > 0) {
      VELOX_CHECK_LT(column.numLevels, kMaxLevels);
      column.levelAux[column.numLevels] = deviceAux();
      VELOX_CHECK_NOT_NULL(column.levelAux[column.numLevels]);
      column.levelRows[column.numLevels] = numEncodedRows();
      ++column.numLevels;
    }
    return;
  }
  VELOX_CHECK(data_.has_value());
  const auto rowsPerBlock = FLAGS_wave_reader_rows_per_tb;
  const auto numRows = static_cast<int32_t>(op.rows.size());
  const int32_t firstRow = currentRow_ + blockIdx * rowsPerBlock;
  const int32_t lastRow =
      currentRow_ + std::min(numRows, (blockIdx + 1) * rowsPerBlock) - 1;
  step.encoding = DecodeStep::kEncoded;
  auto& encoded = step.data.encoded;
  encoded.column.accessorsId = accessorsId_;
  encoded.column.hasEnds = hasEnds();
  encoded.node = 0;
  setLevels(encoded.column);
  const auto [firstChunk, numChunks] =
      tbChunks(stream_.chunks, firstRow, lastRow);
  setPointers(encoded, firstChunk, numChunks, staging);
  setFilterValues(step, staging);
}

} // namespace facebook::velox::wave
