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

#include <optional>

#include "velox/common/process/TraceContext.h"
#include "velox/experimental/wave/dwio/ColumnReader.h"
#include "velox/experimental/wave/dwio/StructColumnReader.h"

DEFINE_int32(
    wave_reader_rows_per_tb,
    1024,
    "Number of items per thread block in Wave reader");

DECLARE_int32(wave_max_reader_batch_rows);

DEFINE_int32(
    wave_max_nested_elements,
    64 << 20,
    "Maximum number of elements of the arrays and maps of one level of nesting "
    "in a batch of a Wave reader");

DEFINE_int32(
    wave_result_nulls_fill,
    -1,
    "Byte the reader fills the nulls of nullable results with before "
    "decoding, or -1 for no fill. The decode writes the null flag of every "
    "result row. Testing with 0 (null) finds decode paths that do not");

DEFINE_int32(
    wave_max_nesting_depth,
    64,
    "Maximum depth of arrays and maps in the Wave reader");

namespace facebook::velox::wave {

namespace {

constexpr int32_t kAuxAlignment = 16;

void allOperands(const ColumnReader* reader, OperandSet& operands) {
  if (reader->hasOperand()) {
    operands.add(reader->operandId());
  }
  for (auto& child : reader->children()) {
    allOperands(child, operands);
  }
}

// True if 'reader' reads a whole struct column into a ROW vector of its
// operand, whose field vectors the readers below it fill.
bool isWholeStruct(const ColumnReader& reader) {
  return reader.hasOperand() && !reader.isRepeated() &&
      !reader.children().empty() && reader.requestedType()->isRow();
}

// Appends the readers below 'reader' to 'all' and the ones that read top
// level rows to 'leaves', in depth first order. These are the readers without
// children and the arrays and maps that are not below an array or map. The
// leaves that fill a field of a whole struct column are added to
// 'structFields'. 'field' is the field of a whole struct that 'reader' is in.
void collectReaders(
    const ColumnReader* reader,
    std::vector<ColumnReader*>& all,
    std::vector<ColumnReader*>& leaves,
    folly::F14FastMap<const ColumnReader*, StructField>& structFields,
    bool isNested = false,
    const StructField* field = nullptr) {
  for (auto* child : reader->children()) {
    all.push_back(child);
    // The field of a whole struct that 'child' is in. A struct reader that is
    // not of a ROW type, e.g. a key of a flat map, adds no level of fields.
    std::optional<StructField> childField;
    if (!isNested && (field != nullptr || isWholeStruct(*reader))) {
      if (field != nullptr) {
        childField = *field;
      } else {
        childField = StructField{.structReader = reader};
      }
      if (reader->requestedType()->isRow()) {
        childField->fieldPath.push_back(
            static_cast<int32_t>(reader->requestedType()->asRow().getChildIdx(
                child->scanSpec().fieldName())));
      }
      if (child->hasOperand()) {
        VELOX_NYI(
            "Reading a whole struct column and its fields is not supported in the Wave reader: {}",
            child->scanSpec().fieldName());
      }
    }
    auto addLeaf = [&]() {
      leaves.push_back(child);
      if (childField.has_value()) {
        structFields[child] = *childField;
      }
    };
    if (child->isRepeated()) {
      if (child->scanSpec().filter()) {
        VELOX_NYI(
            "Filters on arrays and maps are not supported in the Wave reader: {}",
            child->scanSpec().fieldName());
      }
      if (!isNested && (child->hasOperand() || childField.has_value())) {
        addLeaf();
      }
      collectReaders(child, all, leaves, structFields, true);
    } else if (child->children().empty()) {
      // A reader without a result or filter, e.g. a map without requested
      // keys, has nothing to read.
      if (!isNested &&
          (child->hasOperand() || child->scanSpec().filter() ||
           childField.has_value())) {
        addLeaf();
      }
    } else {
      // A struct with a filter is a leaf that tests the nulls of the struct.
      // A whole struct column and the structs in it are leaves that write
      // their nulls. The struct reader of a flat map key is not: its nulls,
      // whether the key is in the row, are a level of the value below it.
      if (child->scanSpec().filter()) {
        if (isNested) {
          VELOX_NYI(
              "Filters below arrays and maps are not supported in the Wave reader: {}",
              child->scanSpec().fieldName());
        }
        if (isWholeStruct(*child)) {
          VELOX_NYI(
              "Filters on whole struct columns are not supported in the Wave reader: {}",
              child->scanSpec().fieldName());
        }
        if (childField.has_value()) {
          VELOX_NYI(
              "Filters on fields of whole struct columns are not supported in the Wave reader: {}",
              child->scanSpec().fieldName());
        }
        leaves.push_back(child);
      } else if (
          !isNested &&
          (isWholeStruct(*child) ||
           (childField.has_value() && child->requestedType()->isRow()))) {
        addLeaf();
      }
      collectReaders(
          child,
          all,
          leaves,
          structFields,
          isNested,
          childField.has_value() ? &*childField : nullptr);
    }
  }
}
} // namespace

ReadStream::ReadStream(
    std::shared_ptr<StripeBinding> binding,
    WaveStream& _waveStream,
    io::IoStatistics* ioStatistics,
    FileInfo& fileInfo,
    const OperandSet* firstColumns)
    : Executable(),
      ioStats_(ioStatistics),
      reader_(binding->root()),
      binding_(std::move(binding)),
      fileInfo_(fileInfo) {
  VELOX_CHECK_EQ(
      0,
      FLAGS_wave_reader_rows_per_tb & 1023,
      "wave_reader_rows_per_tb must be a multiple of 1K");
  waveStream = &_waveStream;
  allOperands(reader_, outputOperands);
  output.resize(outputOperands.size());
  collectReaders(reader_, allReaders_, leaves_, structFields_);
  newStaging();
}

void ReadStream::attachBinding(
    std::shared_ptr<StripeBinding> binding,
    io::IoStatistics* ioStatistics,
    FileInfo& fileInfo) {
  VELOX_CHECK(binding->root() == reader_);
  binding_ = std::move(binding);
  ioStats_ = ioStatistics;
  fileInfo_ = fileInfo;
  commands_.clear();
  nestedBuffers_.clear();
  gridStatus_ = nullptr;
  stripeInited_ = false;
  newStaging();
}

char* ReadStream::allocateAux(int32_t bytes) {
  auto* result = auxFill_;
  auxFill_ += bits::roundUp(bytes, kAuxAlignment);
  VELOX_CHECK_LE(auxFill_, auxEnd_, "auxBytes() is less than allocateAux()");
  return result;
}

int32_t* ReadStream::allocateTotals(int32_t count) {
  // Rounds to 16 bytes.
  count = bits::roundUp(std::max<int32_t>(count, 1), 4);
  if (totalsBuffers_.empty() ||
      totalsFill_ + count >
          totalsBuffers_.back()->capacity() / sizeof(int32_t)) {
    totalsBuffers_.push_back(
        getSmallTransferArena().allocate<int32_t>(
            std::max<int32_t>(4096, 2 * count)));
    totalsFill_ = 0;
  }
  auto* result = totalsBuffers_.back()->as<int32_t>() + totalsFill_;
  totalsFill_ += count;
  return result;
}

void ReadStream::resetTotals() {
  if (totalsBuffers_.size() > 1) {
    size_t capacity = 0;
    for (auto& buffer : totalsBuffers_) {
      capacity += buffer->capacity();
    }
    totalsBuffers_.clear();
    totalsBuffers_.push_back(
        getSmallTransferArena().allocate<int32_t>(capacity / sizeof(int32_t)));
  }
  totalsFill_ = 0;
  for (auto& op : ops_) {
    op.totals = nullptr;
  }
}

void ReadStream::newStaging() {
  // The id is the index in splitStaging(), which the ReadStreams of all
  // batches of the stripe share.
  auto& staging = binding_->splitStaging();
  const auto id = static_cast<int32_t>(staging.size());
  staging.push_back(std::make_unique<SplitStaging>(fileInfo_, id));
  currentStaging_ = staging.back().get();
}

void ReadStream::setBlockStatusAndTemp(DecodePrograms& programs) {
  if (programs.programs.empty()) {
    return;
  }
  auto* status = control_->deviceData->as<BlockStatus>();
  auto maxRowsPerThread = FLAGS_wave_reader_rows_per_tb / kBlockSize;
  auto tempSize = programs.programs[0][0]->tempSize();
  auto size = programs.programs.size() * tempSize;
  auto id = deviceStaging_.reserve(size);
  for (auto blockIdx = 0; blockIdx < programs.programs.size(); ++blockIdx) {
    auto& program = programs.programs[blockIdx];
    for (auto& op : program) {
      op->temp = reinterpret_cast<int32_t*>(blockIdx * tempSize);
      deviceStaging_.registerPointer(id, &op->temp, false);
      op->blockStatus = status + maxRowsPerThread * op->nthBlock;
    }
  }
}

void ReadStream::setGridStatus(DecodePrograms& programs, Stream& stream) {
  const auto maxRowsPerThread = FLAGS_wave_reader_rows_per_tb / kBlockSize;
  int32_t numStatuses = 0;
  for (auto& program : programs.programs) {
    for (auto& op : program) {
      numStatuses =
          std::max<int32_t>(numStatuses, (op->nthBlock + 1) * maxRowsPerThread);
    }
  }
  gridStatus_ = waveStream->deviceArena().allocate<BlockStatus>(numStatuses);
  stream.memset(gridStatus_->as<char>(), 0, numStatuses * sizeof(BlockStatus));
  auto* status = gridStatus_->as<BlockStatus>();
  for (auto& program : programs.programs) {
    for (auto& op : program) {
      op->blockStatus = status + maxRowsPerThread * op->nthBlock;
    }
  }
  binding_->keepGriddizeBuffers({gridStatus_});
}

namespace {
void maybeRecordTransferTime(Stream& stream, WaveStream& waveStream) {
  if (stream.getAndClearIsTransfer() && FLAGS_wave_transfer_timing) {
    WaveTimer t(waveStream.mutableStats().transferWaitTime);
    stream.wait();
  }
}

void recordDecodeLaunch(WaveStream& waveStream, const DecodeLaunchInfo& info) {
  WaveStats& stats = waveStream.stats();
  stats.numThreadBlocks += info.numBlocks;
  stats.numReaderKernels += info.numBlocks > 0;
  stats.numNewReaderKernels += info.isNewKernel;
  stats.readerLaunchMicros += info.launchMicros;
}
} // namespace

DecodePrograms& ReadStream::prepareStage(int32_t stage) {
  VELOX_CHECK_GE(stage, 1);
  if (laterStages_.size() < stage) {
    laterStages_.resize(stage);
  }
  return laterStages_[stage - 1];
}

void ReadStream::launchPrepareStages(Stream& stream) {
  std::vector<DecodePrograms*> stages;
  if (!programs_.programs.empty()) {
    stages.push_back(&programs_);
  }
  for (auto& stage : laterStages_) {
    if (!stage.programs.empty()) {
      stages.push_back(&stage);
    }
  }
  WaveStats& stats = waveStream->stats();
  recordBytesToDevice();
  for (auto* stage : stages) {
    ++stats.numKernels;
    const auto numPrograms = static_cast<int64_t>(stage->programs.size());
    stats.numPrograms += numPrograms;
    stats.numThreads += numPrograms *
        std::min<int64_t>(static_cast<int64_t>(rows_.size()), kBlockSize);
    setBlockStatusAndTemp(*stage);
    setGridStatus(*stage, stream);
  }
  deviceStaging_.makeDeviceBuffer(waveStream->deviceArena());
  binding_->keepGriddizeBuffers(deviceStaging_.releaseBuffers());
  currentStaging_->transfer(*waveStream, stream, true);
  maybeRecordTransferTime(stream, *waveStream);
  for (auto* stage : stages) {
    LaunchParams params(waveStream->deviceArena());
    {
      PrintTime l("grid");
      recordDecodeLaunch(*waveStream, launchDecode(*stage, params, &stream));
    }
    if (params.device) {
      commands_.push_back(std::move(params));
    }
  }
  binding_->recordGriddize(stream);
}

void ReadStream::recordBytesToDevice() {
  const auto bytes = currentStaging_->bytesToDevice();
  if (countBytesToDevice()) {
    ioStats_->incRawBytesRead(bytes);
  }
  waveStream->stats().bytesToDevice += bytes;
}

bool ReadStream::makeGrid(Stream* stream) {
  programs_.clear();
  laterStages_.clear();
  auto total = formatData(*reader_)->totalRows();
  auto blockSize = FLAGS_wave_reader_rows_per_tb;
  auto numBlocks = bits::roundUp(total, blockSize) / blockSize;
  int32_t nthFilter = 0;
  int32_t nthNonFilter = 0;
  int32_t nthLeaf = 0;
  int64_t auxBytes = 0;
  for (auto* child : allReaders_) {
    auxBytes += bits::roundUp(formatData(*child)->auxBytes(), kAuxAlignment);
  }
  auxFill_ = nullptr;
  auxEnd_ = nullptr;
  if (auxBytes > 0) {
    auto buffer = waveStream->deviceArena().allocate<char>(auxBytes);
    auxFill_ = buffer->as<char>();
    auxEnd_ = auxFill_ + auxBytes;
    binding_->keepGriddizeBuffers({std::move(buffer)});
  }
  for (auto* child : allReaders_) {
    // A struct or a column below an array has no op. Its griddize prepares
    // the data that does not depend on the rows that are read.
    ColumnOp localOp;
    localOp.reader = child;
    auto* op = &localOp;
    if (nthLeaf < leaves_.size() && leaves_[nthLeaf] == child) {
      ++nthLeaf;
      op = child->scanSpec().filter() ? &filters_[nthFilter++]
                                      : &ops_[nthNonFilter++];
    }
    formatData(*child)->griddize(
        *op,
        blockSize,
        numBlocks,
        deviceStaging_,
        resultStaging_,
        *currentStaging_,
        programs_,
        *this);
  }
  const bool anyStage = !programs_.programs.empty() ||
      std::any_of(
          laterStages_.begin(), laterStages_.end(), [](const auto& stage) {
            return !stage.programs.empty();
          });
  if (anyStage) {
    launchPrepareStages(*stream);
    newStaging();
    return true;
  }
  return false;
}

void ReadStream::makeCompact(bool isSerial) {
  auto rowsPerBlock = FLAGS_wave_reader_rows_per_tb;
  auto maxRowsPerThread = FLAGS_wave_reader_rows_per_tb / kBlockSize;
  for (int32_t i = 0; i < static_cast<int32_t>(filters_.size()) - 1; ++i) {
    if (filters_[i].waveVector) {
      int32_t numTBs =
          bits::roundUp(numBlocks_, maxRowsPerThread) / maxRowsPerThread;
      for (auto blockIdx = 0; blockIdx < numTBs; ++blockIdx) {
        auto step = std::make_unique<GpuDecode>();
        step->step = DecodeStep::kCompact64;
        step->nthBlock = blockIdx;
        step->numRowsPerThread = blockIdx == numTBs - 1
            ? numBlocks_ - (numTBs - 1) * maxRowsPerThread
            : maxRowsPerThread;
        step->gridNumRowsPerThread = maxRowsPerThread;
        if (filters_.back().deviceResult) {
          step->data.compact.finalRows =
              filters_.back().deviceResult + blockIdx * rowsPerBlock;
          step->data.compact.sourceNumRows =
              filters_[i].extraRowCount + blockIdx * maxRowsPerThread;
        } else {
          step->data.compact.finalRows = reinterpret_cast<int32_t*>(
              blockIdx * rowsPerBlock * sizeof(int32_t));
          deviceStaging_.registerPointer(
              filters_.back().deviceResultId,
              &step->data.compact.finalRows,
              false);
          step->data.compact.sourceNumRows = reinterpret_cast<int32_t*>(
              blockIdx * maxRowsPerThread * sizeof(int32_t));
          deviceStaging_.registerPointer(
              filters_[i].extraRowCountId,
              &step->data.compact.sourceNumRows,
              false);
        }
        if (filters_[i].deviceResult) {
          step->data.compact.sourceRows =
              filters_[i].deviceResult + blockIdx * rowsPerBlock;
        } else {
          step->data.compact.sourceRows = reinterpret_cast<int32_t*>(
              blockIdx * rowsPerBlock * sizeof(int32_t));
          deviceStaging_.registerPointer(
              filters_[i].deviceResultId,
              &step->data.compact.sourceRows,
              false);
        }
        auto& vector = filters_[i].waveVector;
        step->dataType = static_cast<WaveTypeKind>(vector->type()->kind());
        step->data.compact.source = vector->values<char>() +
            waveTypeKindSize(step->dataType) * blockIdx * rowsPerBlock;
        if (vector->nulls()) {
          step->data.compact.sourceNull =
              vector->nulls() + blockIdx * rowsPerBlock;
        }
        if (isSerial) {
          programs_.programs[blockIdx].push_back(std::move(step));
        } else {
          programs_.programs.emplace_back();
          programs_.programs.back().push_back(std::move(step));
        }
      }
    }
  }
}

void ReadStream::makeOps() {
  for (auto* child : leaves_) {
    if (child->scanSpec().filter()) {
      hasFilters_ = true;
      filters_.emplace_back();
      // The values of a struct are read by its children.
      const bool filterOnly =
          !child->scanSpec().keepValues() || !child->children().empty();
      child->makeOp(
          this,
          filterOnly ? ColumnAction::kFilter : ColumnAction::kValues,
          filters_.back());
      setStructField(*child, filters_.back());
    }
  }
  for (auto* child : leaves_) {
    if (child->scanSpec().filter()) {
      continue;
    }
    ops_.emplace_back();
    auto& op = ops_.back();
    child->makeOp(this, ColumnAction::kValues, op);
    setStructField(*child, op);
  }
}

void ReadStream::setStructField(const ColumnReader& reader, ColumnOp& op) {
  auto it = structFields_.find(&reader);
  if (it == structFields_.end()) {
    return;
  }
  const auto& field = it->second;
  auto* vector = operandVector(
      field.structReader->operandId(), field.structReader->requestedType());
  for (const auto index : field.fieldPath) {
    vector = &vector->childAt(index);
  }
  // The field has nulls if its reader has, like the vector of an operand.
  vector->resize(
      vector->size(),
      formatData(reader)->hasNulls() && !reader.hasNonNullFilter());
  op.waveVector = vector;
}

bool ReadStream::decodenonFiltersInFiltersKernel() {
  return ops_.size() == 1;
}

void ReadStream::prepareRead() {
  filtersDone_ = false;
  filtersCompacted_ = false;
  for (auto& op : filters_) {
    formatData(*op.reader)->newBatch(row_);
    op.isFinal = false;
    op.rows = rows_;
  }
  for (auto& op : ops_) {
    formatData(*op.reader)->newBatch(row_);
    op.isFinal = false;
    op.rows = rows_;
  }
}

bool ReadStream::makePrograms(bool& needSync) {
  bool allDone = true;
  needSync = false;
  programs_.clear();
  ColumnOp* previousFilter = nullptr;

  auto filterOpsFinal = [&]() {
    return std::all_of(filters_.begin(), filters_.end(), [](auto& filter) {
      return filter.isFinal;
    });
  };

  if (!filtersDone_ && !filters_.empty()) {
    // Filters are done consecutively, each TB does all the filters for its
    // range.
    for (auto& filter : filters_) {
      auto* filterData = formatData(*filter.reader);
      VELOX_CHECK_NOT_NULL(filterData);
      filterData->startOp(
          filter,
          previousFilter,
          deviceStaging_,
          resultStaging_,
          *currentStaging_,
          programs_,
          *this);
      previousFilter = &filter;
    }
    filtersDone_ = filterOpsFinal();

    // the decode is already done here if the filters are dispatched and there
    // is only one filter kernel (hence makeCompact is not needed) and there are
    // no non-filter columns to decode.
    return filtersDone_ && filters_.size() == 1 && ops_.empty();
    // TODO(bowenwu): revisit this optimization of
    // decodenonFiltersInFiltersKernel().
  }
  if (!filtersCompacted_) {
    // makeCompact is not idempotent can only be called once per batch.
    makeCompact(!filtersDone_);
    filtersCompacted_ = true;
  }
  previousFilter = filters_.empty() ? nullptr : &filters_.back();
  for (auto i = 0; i < ops_.size(); ++i) {
    auto& op = ops_[i];
    if (op.isFinal) {
      continue;
    }
    if (op.prerequisite == ColumnOp::kNoPrerequisite ||
        ops_[op.prerequisite].isFinal) {
      formatData(*op.reader)
          ->startOp(
              op,
              previousFilter,
              deviceStaging_,
              resultStaging_,
              *currentStaging_,
              programs_,
              *this);
      if (!op.isFinal) {
        allDone = false;
      }
      if (op.needsResult) {
        needSync = true;
      }
    } else {
      allDone = false;
    }
  }
  filtersDone_ = true;
  if ((filters_.empty() || gridStatusBytes_ > 0) && allDone) {
    auto setCount = std::make_unique<GpuDecode>();
    setCount->step = DecodeStep::kRowCountNoFilter;
    setCount->data.rowCountNoFilter.numRows = rows_.size();
    setCount->data.rowCountNoFilter.status =
        control_->deviceData->as<BlockStatus>();
    setCount->data.rowCountNoFilter.gridStatusSize = gridStatusBytes_;
    setCount->data.rowCountNoFilter.gridOnly = !filters_.empty();

    programs_.programs.emplace_back();
    programs_.programs.back().push_back(std::move(setCount));
  }
  ++nthWave_;
  resultStaging_.setReturnBuffer(waveStream->arena(), programs_.result);
  return allDone;
}

void ReadStream::syncStaging(Stream& stream) {
  auto& set = currentStaging_->dependsOn();
  if (set.empty()) {
    return;
  }
  set.forEach([&](int32_t id) {
    auto dep = binding_->splitStaging()[id].get();
    auto event = dep->event();
    VELOX_CHECK(event);
    event->wait(stream);
  });
}

void ReadStream::initializeResultNulls(Stream& stream) {
  if (FLAGS_wave_result_nulls_fill < 0) {
    return;
  }
  const auto fill = FLAGS_wave_result_nulls_fill;
  for (auto i = 0; i < filters_.size(); ++i) {
    if (formatData(*filters_[i].reader)->hasNulls()) {
      auto waveVector = filters_[i].waveVector;
      if (waveVector && waveVector->nulls()) {
        stream.memset(waveVector->nulls(), fill, waveVector->size());
      }
    }
  }
  for (auto i = 0; i < ops_.size(); ++i) {
    if (formatData(*ops_[i].reader)->hasNulls()) {
      auto waveVector = ops_[i].waveVector;
      VELOX_CHECK(waveVector != nullptr && waveVector->nulls() != nullptr);
      stream.memset(waveVector->nulls(), fill, waveVector->size());
    }
  }
}

void ReadStream::launch(
    std::unique_ptr<ReadStream> readStream,
    int32_t row,
    RowSet rows) {
  using UniqueExe = std::unique_ptr<Executable>;
  readStream->row_ = row;
  readStream->rows_ = rows;

  // The function of control here is to have a status and row count for each
  // kBlockSize top level rows of output and to have Operand structs for the
  // produced column.
  readStream->makeControl();
  auto waveStream = readStream->waveStream;
  WaveStats& stats = waveStream->stats();
  bool firstLaunch = true;
  waveStream->installExecutables(
      folly::Range<UniqueExe*>(reinterpret_cast<UniqueExe*>(&readStream), 1),
      [&](Stream* stream, folly::Range<Executable**> exes) {
        auto* readStream = reinterpret_cast<ReadStream*>(exes[0]);
        readStream->control_->copyToDevice(stream);
        // The totals of the previous launch were read after a sync in its
        // readNested().
        readStream->resetTotals();
        bool needSync = false;
        bool griddizedHere = false;
        if (!readStream->opsMade_) {
          readStream->makeOps();
          readStream->opsMade_ = true;
        }
        if (!readStream->stripeInited_) {
          // A ReadStream for a later batch of the same stripe makes no
          // prepare ops. Those of the first batch may still run on another
          // stream.
          griddizedHere = readStream->makeGrid(stream);
          readStream->initializeResultNulls(*stream);
          readStream->stripeInited_ = true;
        }
        // The decodes read the aux data made by the prepare ops.
        auto waitGriddize = [&]() {
          if (!griddizedHere && firstLaunch) {
            if (auto* event = readStream->binding_->griddizeEvent()) {
              event->wait(*stream);
            }
          }
          firstLaunch = false;
        };
        readStream->prepareRead();
        for (;;) {
          bool done = readStream->makePrograms(needSync);
          readStream->recordBytesToDevice();
          ++stats.numKernels;
          stats.numPrograms += readStream->programs_.programs.size();
          stats.numThreads += readStream->programs_.programs.size() *
              std::min<int32_t>(readStream->rows_.size(), kBlockSize);
          readStream->currentStaging_->transfer(*waveStream, *stream, true);
          if (done) {
            break;
          }
          readStream->setBlockStatusAndTemp(readStream->programs_);
          readStream->deviceStaging_.makeDeviceBuffer(
              waveStream->deviceArena());
          WaveBufferPtr extra;
          waitGriddize();
          readStream->syncStaging(*stream);
          LaunchParams params(waveStream->deviceArena());
          {
            maybeRecordTransferTime(*stream, *readStream->waveStream);
            PrintTime l("decode");
            recordDecodeLaunch(
                *readStream->waveStream,
                launchDecode(readStream->programs(), params, stream));
          }
          if (params.device) {
            readStream->commands_.push_back(std::move(params));
          }
          readStream->newStaging();
          if (needSync) {
            waveStream->setState(WaveStream::State::kWait);
            stream->wait();
            readStream->waveStream->setState(WaveStream::State::kHost);
          } else {
            readStream->waveStream->setState(WaveStream::State::kParallel);
          }
        }

        readStream->setBlockStatusAndTemp(readStream->programs_);
        readStream->deviceStaging_.makeDeviceBuffer(waveStream->deviceArena());
        LaunchParams params(readStream->waveStream->deviceArena());
        waitGriddize();
        readStream->syncStaging(*stream);
        {
          maybeRecordTransferTime(*stream, *readStream->waveStream);
          PrintTime l("decode-f");
          recordDecodeLaunch(
              *readStream->waveStream,
              launchDecode(readStream->programs(), params, stream));
        }
        if (params.device) {
          readStream->commands_.push_back(std::move(params));
        }
        readStream->readNested(stream);
        readStream->waveStream->setState(WaveStream::State::kParallel);
        readStream->waveStream->markLaunch(*stream, *readStream);
      });
}

std::unique_ptr<WaveVector> ReadStream::makeNestedVector(
    const ColumnReader& reader,
    int32_t numRows) {
  auto vector =
      std::make_unique<WaveVector>(reader.requestedType(), waveStream->arena());
  vector->resize(numRows, formatData(reader)->hasNulls());
  if (!reader.isRepeated() && !reader.children().empty()) {
    std::vector<std::unique_ptr<WaveVector>> children;
    for (auto* child : reader.children()) {
      children.push_back(makeNestedVector(*child, numRows));
    }
    vector->setChildren(std::move(children));
  }
  return vector;
}

void ReadStream::addNestedOps(NestedOp op, std::vector<NestedOp>& arrays) {
  auto* reader = op.reader;
  if (reader->isRepeated()) {
    const int32_t numBlocks =
        bits::divRoundUp(op.numRows, FLAGS_wave_reader_rows_per_tb);
    op.totals = allocateTotals(numBlocks);
  }
  formatData(*reader)->startNestedOp(
      op, deviceStaging_, *currentStaging_, programs_, *this);
  if (reader->isRepeated()) {
    arrays.push_back(std::move(op));
    return;
  }
  for (auto i = 0; i < reader->children().size(); ++i) {
    NestedOp child = op;
    child.reader = reader->children()[i];
    child.vector = &op.vector->childAt(i);
    addNestedOps(std::move(child), arrays);
  }
}

void ReadStream::fillNullElements(const NestedOp& op, bool isLengths) {
  if (op.numRows == 0) {
    // A vector of no rows has no nulls.
    return;
  }
  const auto numRows = static_cast<size_t>(op.numRows);
  VELOX_CHECK_NOT_NULL(op.vector->nulls());
  pendingFills_.push_back({op.vector->nulls(), kNull, numRows});
  if (!isLengths) {
    return;
  }
  pendingFills_.push_back({op.vector->offsets(), 0, numRows * sizeof(int32_t)});
  pendingFills_.push_back({op.vector->sizes(), 0, numRows * sizeof(int32_t)});
  // The totals are in host memory that the device writes.
  const int32_t numBlocks =
      bits::divRoundUp(op.numRows, FLAGS_wave_reader_rows_per_tb);
  std::fill(op.totals, op.totals + numBlocks, 0);
}

void ReadStream::flushFills(Stream& stream) {
  for (const auto& fill : pendingFills_) {
    stream.memset(fill.address, fill.value, fill.bytes);
  }
  pendingFills_.clear();
}

void ReadStream::launchNested(Stream* stream) {
  WaveStats& stats = waveStream->stats();
  recordBytesToDevice();
  ++stats.numKernels;
  stats.numPrograms += static_cast<int64_t>(programs_.programs.size());
  currentStaging_->transfer(*waveStream, *stream, true);
  setBlockStatusAndTemp(programs_);
  deviceStaging_.makeDeviceBuffer(waveStream->deviceArena());
  syncStaging(*stream);
  LaunchParams params(waveStream->deviceArena());
  {
    PrintTime l("decode-nested");
    recordDecodeLaunch(*waveStream, launchDecode(programs_, params, stream));
  }
  if (params.device) {
    commands_.push_back(std::move(params));
  }
  newStaging();
}

void ReadStream::readNested(Stream* stream) {
  std::vector<NestedOp> arrays;
  for (auto& op : ops_) {
    if (op.reader->isRepeated()) {
      NestedOp array;
      array.reader = op.reader;
      array.numRows =
          static_cast<int32_t>(bits::roundUp(rows_.size(), kBlockSize));
      array.vector = op.waveVector;
      array.totals = op.totals;
      arrays.push_back(std::move(array));
    }
  }
  if (arrays.empty()) {
    return;
  }
  const int32_t rowsPerBlock = FLAGS_wave_reader_rows_per_tb;
  newStaging();
  // Each level of nesting syncs to get the number of elements of the arrays
  // and maps of the level. Then a kernel turns the sizes into offsets and
  // element rows and a kernel reads the elements, including the sizes of the
  // next level.
  int32_t depth = 0;
  while (!arrays.empty()) {
    VELOX_CHECK_LT(
        depth++, FLAGS_wave_max_nesting_depth, "Arrays nested too deep");
    waveStream->setState(WaveStream::State::kWait);
    stream->wait();
    waveStream->setState(WaveStream::State::kHost);
    programs_.clear();
    std::vector<NestedOp> elements;
    for (auto& array : arrays) {
      const int32_t numBlocks = bits::divRoundUp(array.numRows, rowsPerBlock);
      const auto* totals = array.totals;
      int32_t numElements = 0;
      std::vector<GpuDecode*> steps;
      for (auto block = 0; block < numBlocks; ++block) {
        auto step = std::make_unique<GpuDecode>();
        step->step = DecodeStep::kExpandLengths;
        step->nthBlock = block;
        auto& expand = step->data.expandLengths;
        expand.offsets = array.vector->offsets() + block * rowsPerBlock;
        expand.sizes = array.vector->sizes() + block * rowsPerBlock;
        expand.base = numElements;
        expand.numRows =
            std::min(rowsPerBlock, array.numRows - block * rowsPerBlock);
        // Element counts come from device. Bad counts must not make huge
        // allocations.
        VELOX_CHECK_GE(totals[block], 0, "Negative array element count");
        VELOX_CHECK_LE(
            static_cast<int64_t>(numElements) + totals[block],
            FLAGS_wave_max_nested_elements,
            "Too many array elements in a batch");
        numElements += totals[block];
        steps.push_back(step.get());
        programs_.programs.emplace_back();
        programs_.programs.back().push_back(std::move(step));
      }
      VLOG(1) << "Nested level " << depth << ": " << numBlocks << " TBs, "
              << numElements << " elements";
      auto rows = waveStream->deviceArena().allocate<int32_t>(
          std::max<int32_t>(numElements, 1));
      for (auto* step : steps) {
        step->data.expandLengths.rows = rows->as<int32_t>();
      }
      std::vector<std::unique_ptr<WaveVector>> children;
      for (auto* child : array.reader->children()) {
        children.push_back(makeNestedVector(*child, numElements));
      }
      array.vector->setChildren(std::move(children));
      for (auto i = 0; i < array.reader->children().size(); ++i) {
        NestedOp element;
        element.reader = array.reader->children()[i];
        element.numRows = numElements;
        element.elementRows = rows->as<int32_t>();
        element.vector = &array.vector->childAt(i);
        elements.push_back(std::move(element));
      }
      nestedBuffers_.push_back(std::move(rows));
    }
    if (!programs_.programs.empty()) {
      launchNested(stream);
    }
    programs_.clear();
    arrays.clear();
    for (auto& element : elements) {
      addNestedOps(std::move(element), arrays);
    }
    flushFills(*stream);
    if (!programs_.programs.empty()) {
      launchNested(stream);
    }
  }
  programs_.clear();
  refreshNestedOperands(*stream);
  // A level without elements stages its buffers without a launch. Later
  // batches of the stripe use the device copies of these buffers.
  if (currentStaging_->bytesToDevice() > 0) {
    currentStaging_->transfer(*waveStream, *stream, true);
    newStaging();
  }
}

void ReadStream::refreshNestedOperands(Stream& stream) {
  if (deviceOperands == nullptr) {
    return;
  }
  for (auto i = 0; i < output.size(); ++i) {
    auto* vector = output[i].get();
    if (vector == nullptr ||
        (vector->type()->kind() != TypeKind::ARRAY &&
         vector->type()->kind() != TypeKind::MAP &&
         vector->type()->kind() != TypeKind::ROW)) {
      continue;
    }
    auto& host = operands[firstOutputOperandIdx + i];
    // The wrap of a later filter is the executable's, not the vector's.
    auto* indices = host.indices;
    // The Operands of the children are in the control block after the
    // Operands, sized for the type.
    Operand* childBegin =
        i < outputChildren.size() ? outputChildren[i] : nullptr;
    Operand* childEnd = childBegin;
    if (childBegin != nullptr) {
      vector->toOperand(&host, &childEnd, operandDeviceOffset);
      if (i + 1 < outputChildren.size()) {
        VELOX_CHECK_LE(
            childEnd - childBegin,
            outputChildren[i + 1] - childBegin,
            "Child Operands of an output must not overrun the next output's: {}, {}",
            i,
            vector->type()->toString());
      }
    } else {
      vector->toOperand(&host);
    }
    host.indices = indices;
    if (deviceOperands != operands) {
      stream.hostToDeviceAsync(
          &deviceOperands[firstOutputOperandIdx + i], &host, sizeof(Operand));
      if (childEnd > childBegin) {
        stream.hostToDeviceAsync(
            reinterpret_cast<char*>(childBegin) + operandDeviceOffset,
            childBegin,
            (childEnd - childBegin) * sizeof(Operand));
      }
    }
  }
}

void ReadStream::makeControl() {
  auto numRows = rows_.size();
  numBlocks_ = bits::roundUp(numRows, kBlockSize) / kBlockSize;
  waveStream->setNumRows(numRows);
  WaveStream::ExeLaunchInfo info;
  waveStream->exeLaunchInfo(*this, numBlocks_, info);
  auto instructionStatus = waveStream->instructionStatus();
  int32_t instructionBytes =
      instructionStatusSize(instructionStatus, numBlocks_);
  statusBytes_ = bits::roundUp(sizeof(BlockStatus) * numBlocks_, 8);
  auto deviceBytes = statusBytes_ + instructionBytes + info.totalBytes;
  auto control = std::make_unique<LaunchControl>(0, numRows);
  control->allocate(deviceBytes, waveStream->deviceArenaShared());
  control->params.status = control->deviceData->as<BlockStatus>();
  // The WaveStream may have read another stripe where the nulls differ.
  for (auto* reader : leaves_) {
    if (reader->hasOperand()) {
      waveStream->operandNullable()[reader->operandId()] =
          formatData(*reader)->hasNulls() && !reader->hasNonNullFilter();
    }
  }
  for (auto* reader : allReaders_) {
    if (isWholeStruct(*reader)) {
      waveStream->operandNullable()[reader->operandId()] =
          formatData(*reader)->hasNulls();
    }
  }
  waveStream->fillOperands(
      *this,
      control->hostData->as<char>() + statusBytes_ + instructionBytes,
      control->deviceOffset(),
      info);
  control_ = control.get();
  waveStream->setLaunchControl(0, 0, std::move(control));
}

} // namespace facebook::velox::wave
