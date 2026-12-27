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

#include "velox/exec/sort/ExternalSorter.h"
#include <folly/container/F14Set.h>
#include <thread>
#include "velox/common/base/AsyncSource.h"
#include "velox/common/base/RuntimeMetrics.h"
#include "velox/exec/MemoryReclaimer.h"
#include "velox/exec/Spiller.h"

namespace facebook::velox::exec {

namespace {

bool isScalarSchema(const RowTypePtr& rowType) {
  VELOX_CHECK_NOT_NULL(rowType);
  for (column_index_t i{0}; i < rowType->size(); ++i) {
    const auto& childType = rowType->childAt(i);
    if (!childType->isPrimitiveType() ||
        childType->kind() == TypeKind::UNKNOWN) {
      return false;
    }
  }
  return true;
}

// Verifies that every projected source column in 'pinnedSources' is FLAT so
// existing gatherCopy() executes the zero-allocation scalarGatherCopy fast
// path on the worker thread, and pre-allocates null bitmaps on 'target' for
// any column whose source batches may contain nulls.
bool prepareParallelGatherTarget(
    const std::vector<RowVectorPtr>& pinnedSources,
    const std::vector<IdentityProjection>& columnMap,
    RowVector* target) {
  VELOX_CHECK_NOT_NULL(target);
  VELOX_CHECK(!target->mayHaveNulls());
  std::vector<bool> needNulls(target->childrenSize(), false);
  for (const auto& source : pinnedSources) {
    VELOX_CHECK_NOT_NULL(source);
    VELOX_CHECK(!source->mayHaveNulls());
    for (const auto& projection : columnMap) {
      const auto& sourceChild = source->childAt(projection.inputChannel);
      if (sourceChild->encoding() != VectorEncoding::Simple::FLAT) {
        return false;
      }
      if (sourceChild->mayHaveNulls()) {
        needNulls[projection.outputChannel] = true;
      }
    }
  }
  for (const auto& projection : columnMap) {
    if (needNulls[projection.outputChannel]) {
      // Pre-allocate the null bitmap on the driver thread so the worker's
      // gatherCopy() does not allocate on 'pool_'.
      target->childAt(projection.outputChannel)->mutableRawNulls();
    }
  }
  return true;
}

} // namespace

ExternalSorter::ExternalSorter(
    const RowTypePtr& input,
    const std::vector<column_index_t>& sortColumnIndices,
    const std::vector<CompareFlags>& sortCompareFlags,
    velox::memory::MemoryPool* pool,
    tsan_atomic<bool>* nonReclaimableSection,
    common::PrefixSortConfig prefixSortConfig,
    const common::SpillConfig* spillConfig,
    exec::SpillStats* spillStats)
    : input_(input),
      pool_(pool),
      nonReclaimableSection_(nonReclaimableSection),
      spillConfig_(spillConfig),
      spillStats_(spillStats),
      sorter_(
          input,
          sortColumnIndices,
          sortCompareFlags,
          prefixSortConfig,
          pool) {
  VELOX_CHECK_NOT_NULL(nonReclaimableSection_);
}

ExternalSorter::~ExternalSorter() {
  drainPendingGatherTasks();
  pool_->release();
}

void ExternalSorter::addInput(const VectorPtr& input) {
  velox::common::testutil::TestValue::adjust(
      "facebook::velox::exec::ExternalSorter::addInput", this);

  VELOX_CHECK(!noMoreInput_);
  const auto& rows = *input->asChecked<RowVector>();
  ensureInputFits(rows);
  sorter_.addInput(rows);
  numInputRows_ += rows.size();
}

void ExternalSorter::noMoreInput(
    const folly::CancellationToken& cancellationToken) {
  velox::common::testutil::TestValue::adjust(
      "facebook::velox::exec::ExternalSorter::noMoreInput", this);
  VELOX_CHECK(!noMoreInput_);
  VELOX_CHECK_NULL(outputSpiller_);

  // It may trigger spill, make sure it's triggered before noMoreInput_ is set.
  ensureSortFits();

  noMoreInput_ = true;

  // No data.
  if (numInputRows_ == 0) {
    return;
  }

  if (inputSpiller_ == nullptr) {
    VELOX_CHECK_EQ(numInputRows_, sorter_.numRows());
    updateEstimatedOutputRowSize();
    sorter_.sort(cancellationToken);
  } else {
    // Spill the remaining in-memory state to disk if spilling has been
    // triggered on this sort buffer. This is to simplify query OOM prevention
    // when producing output as we don't support to spill during that stage as
    // for now.
    spill();

    finishSpill();
  }

  // Releases the unused memory reservation after procesing input.
  pool_->release();
}

RowVectorPtr ExternalSorter::getOutput(vector_size_t maxOutputRows) {
  SCOPE_EXIT {
    pool_->release();
  };

  VELOX_CHECK(noMoreInput_);

  // Free the rows once all of them have been returned as output. A driver
  // closes its operators only after the last one finishes, so a sort that
  // feeds another blocking operator in the same pipeline would otherwise hold
  // its rows until the whole task completes.
  if (numOutputRows_ == numInputRows_) {
    VELOX_CHECK(!hasSpillOutputGather());
    sorter_.clear();
    return nullptr;
  }
  VELOX_CHECK_GT(maxOutputRows, 0);
  VELOX_CHECK_GT(numInputRows_, numOutputRows_);

  if (hasSpilled()) {
    prepareOutputWithSpill();
    if (hasSpillOutputGather()) {
      return getOutputWithParallelSpillGather(maxOutputRows);
    }
  }

  const vector_size_t batchSize =
      std::min<uint64_t>(numInputRows_ - numOutputRows_, maxOutputRows);
  ensureOutputFits(batchSize);
  prepareOutput(batchSize);
  if (hasSpilled()) {
    getOutputWithSpill();
  } else {
    getOutputWithoutSpill();
  }
  return std::move(output_);
}

bool ExternalSorter::hasSpilled() const {
  if (inputSpiller_ != nullptr) {
    VELOX_CHECK_NULL(outputSpiller_);
    return true;
  }
  return outputSpiller_ != nullptr;
}

void ExternalSorter::spill() {
  VELOX_CHECK_NOT_NULL(
      spillConfig_, "spill config is null when ExternalSorter spill is called");

  // During spilled output merge, OrderBy::reclaim() / SortingWriter::reclaim()
  // can invoke spill() between getOutput() calls (for example when a
  // downstream operator or output writer triggers memory arbitration). Wait
  // for any in-flight parallel gather tasks and release their pinned source
  // batches on this thread before pool_->release().
  if (hasSpillOutputGather()) {
    reclaimPendingGatherMemory();
  }

  // Check if sort buffer is empty or not, and skip spill if it is empty.
  if (sorter_.numRows() == 0) {
    return;
  }
  updateEstimatedOutputRowSize();

  if (!sorter_.isSorted()) {
    spillInput();
  } else {
    spillOutput();
  }
}

std::optional<uint64_t> ExternalSorter::estimateOutputRowSize() const {
  return estimatedOutputRowSize_;
}

void ExternalSorter::ensureInputFits(const RowVector& input) {
  // Check if spilling is enabled or not.
  if (spillConfig_ == nullptr) {
    return;
  }

  if (sorter_.numRows() == 0) {
    // Nothing to spill.
    return;
  }

  // Test-only spill path.
  if (testingTriggerSpill(pool_->name())) {
    spill();
    return;
  }

  const auto currentMemoryUsage = pool_->usedBytes();
  const auto minReservationBytes =
      currentMemoryUsage * spillConfig_->minSpillableReservationPct / 100;
  const auto availableReservationBytes = pool_->availableReservation();
  const int64_t estimatedIncrementalBytes =
      sorter_.estimateInputGrowthBytes(input);
  if (availableReservationBytes > minReservationBytes) {
    // If we have enough free rows for input rows and enough variable length
    // free space for the vector's flat size, no need for spilling.
    if (estimatedIncrementalBytes == 0) {
      return;
    }

    // If the current available reservation in memory pool is 2X the
    // estimatedIncrementalBytes, no need to spill.
    if (availableReservationBytes > 2 * estimatedIncrementalBytes) {
      return;
    }
  }

  // Try reserving targetIncrementBytes more in memory pool, if succeed, no
  // need to spill.
  const auto targetIncrementBytes = std::max<int64_t>(
      estimatedIncrementalBytes * 2,
      currentMemoryUsage * spillConfig_->spillableReservationGrowthPct / 100);
  {
    memory::ReclaimableSectionGuard guard(nonReclaimableSection_);
    if (pool_->maybeReserve(targetIncrementBytes)) {
      return;
    }
  }
  LOG(WARNING) << "Failed to reserve " << succinctBytes(targetIncrementBytes)
               << " for memory pool " << pool()->name()
               << ", root pool: " << pool()->root()->name()
               << ", used: " << succinctBytes(pool()->usedBytes())
               << ", reservation: " << succinctBytes(pool()->reservedBytes())
               << ", root pool reservation: "
               << succinctBytes(pool()->root()->reservedBytes());
}

void ExternalSorter::ensureOutputFits(vector_size_t batchSize) {
  VELOX_CHECK_GT(batchSize, 0);
  // Check if spilling is enabled or not.
  if (spillConfig_ == nullptr) {
    return;
  }

  // Test-only spill path.
  if (testingTriggerSpill(pool_->name())) {
    spill();
    return;
  }

  if (!estimatedOutputRowSize_.has_value() || hasSpilled()) {
    return;
  }

  const uint64_t outputBufferSizeToReserve =
      estimatedOutputRowSize_.value() * batchSize * 1.2;
  {
    memory::ReclaimableSectionGuard guard(nonReclaimableSection_);
    if (pool_->maybeReserve(outputBufferSizeToReserve)) {
      return;
    }
  }
  LOG(WARNING) << "Failed to reserve "
               << succinctBytes(outputBufferSizeToReserve)
               << " for memory pool " << pool_->name()
               << ", root pool: " << pool_->root()->name()
               << ", used: " << succinctBytes(pool_->usedBytes())
               << ", reservation: " << succinctBytes(pool_->reservedBytes())
               << ", root pool reservation: "
               << succinctBytes(pool_->root()->reservedBytes());
}

void ExternalSorter::ensureSortFits() {
  // Check if spilling is enabled or not.
  if (spillConfig_ == nullptr) {
    return;
  }

  // Test-only spill path.
  if (testingTriggerSpill(pool_->name())) {
    spill();
    return;
  }

  if (numInputRows_ == 0 || inputSpiller_ != nullptr) {
    return;
  }

  // The memory for std::vector sorted rows and prefix sort required buffer.
  const auto sortBufferToReserve = sorter_.sortRequiredBytes();
  {
    memory::ReclaimableSectionGuard guard(nonReclaimableSection_);
    if (pool_->maybeReserve(sortBufferToReserve)) {
      return;
    }
  }

  LOG(WARNING) << fmt::format(
      "Failed to reserve {} for memory pool {}, usage: {}, reservation: {}",
      succinctBytes(sortBufferToReserve),
      pool_->name(),
      succinctBytes(pool_->usedBytes()),
      succinctBytes(pool_->reservedBytes()));
}

void ExternalSorter::updateEstimatedOutputRowSize() {
  const auto optionalRowSize = sorter_.estimateRowSize();
  if (!optionalRowSize.has_value() || optionalRowSize.value() == 0) {
    return;
  }

  const auto rowSize = optionalRowSize.value();
  if (!estimatedOutputRowSize_.has_value()) {
    estimatedOutputRowSize_ = rowSize;
  } else if (rowSize > estimatedOutputRowSize_.value()) {
    estimatedOutputRowSize_ = rowSize;
  }
}

void ExternalSorter::spillInput() {
  if (inputSpiller_ == nullptr) {
    VELOX_CHECK(!noMoreInput_);
    const auto sortingKeys =
        SpillState::makeSortingKeys(sorter_.sortCompareFlags());
    inputSpiller_ = std::make_unique<SortInputSpiller>(
        sorter_.rowContainerForSpill(),
        sorter_.rowContainerType(),
        sortingKeys,
        spillConfig_,
        spillStats_);
  }
  inputSpiller_->spill();
  sorter_.clear();
}

void ExternalSorter::spillOutput() {
  if (hasSpilled()) {
    // Already spilled.
    return;
  }
  const auto remainingRows = sorter_.remainingSortedRows();
  if (remainingRows.empty()) {
    // All the output has been produced.
    return;
  }

  outputSpiller_ = std::make_unique<SortOutputSpiller>(
      sorter_.rowContainerForSpill(),
      sorter_.rowContainerType(),
      spillConfig_,
      spillStats_);
  auto spillRows = SpillerBase::SpillRows(
      remainingRows.begin(), remainingRows.end(), *memory::spillMemoryPool());
  outputSpiller_->spill(spillRows);
  sorter_.clear();
  // Finish right after spilling as the output spiller only spills at most
  // once.
  finishSpill();
}

void ExternalSorter::prepareOutput(vector_size_t batchSize) {
  if (output_ != nullptr) {
    VectorPtr output = std::move(output_);
    BaseVector::prepareForReuse(output, batchSize);
    output_ = std::static_pointer_cast<RowVector>(output);
  } else {
    output_ = std::static_pointer_cast<RowVector>(
        BaseVector::create(input_, batchSize, pool_));
  }

  if (hasSpilled()) {
    spillSources_.resize(batchSize);
    spillSourceRows_.resize(batchSize);
    prepareOutputWithSpill();
  }

  VELOX_CHECK_GT(output_->size(), 0);
  VELOX_CHECK_LE(output_->size() + numOutputRows_, numInputRows_);
}

void ExternalSorter::getOutputWithoutSpill() {
  sorter_.copyNextRows(*output_);
  numOutputRows_ += output_->size();
}

void ExternalSorter::getOutputWithSpill() {
  VELOX_CHECK_NOT_NULL(spillMerger_);
  VELOX_DCHECK(!sorter_.isSorted());

  int32_t outputRow = 0;
  int32_t outputSize = 0;
  bool isEndOfBatch = false;
  while (outputRow + outputSize < output_->size()) {
    SpillMergeStream* stream = spillMerger_->next();
    VELOX_CHECK_NOT_NULL(stream);

    spillSources_[outputSize] = stream->current().get();
    spillSourceRows_[outputSize] = stream->currentIndex(&isEndOfBatch);
    ++outputSize;
    if (isEndOfBatch) [[unlikely]] {
      // The stream is at end of input batch. Need to copy out the rows before
      // fetching next batch in 'pop'.
      gatherCopy(
          output_.get(),
          outputRow,
          outputSize,
          spillSources_,
          spillSourceRows_,
          sorter_.columnMap());
      outputRow += outputSize;
      outputSize = 0;
    }
    // Advance the stream.
    stream->pop();
  }
  VELOX_CHECK_EQ(outputRow + outputSize, output_->size());

  if (outputSize != 0) [[likely]] {
    gatherCopy(
        output_.get(),
        outputRow,
        outputSize,
        spillSources_,
        spillSourceRows_,
        sorter_.columnMap());
  }

  numOutputRows_ += output_->size();
}

void ExternalSorter::finishSpill() {
  VELOX_CHECK_NULL(spillMerger_);
  VELOX_CHECK(spillPartitionSet_.empty());
  VELOX_CHECK_EQ(
      !!(outputSpiller_ != nullptr) + !!(inputSpiller_ != nullptr),
      1,
      "inputSpiller_ {}, outputSpiller_ {}",
      inputSpiller_ == nullptr ? "set" : "null",
      outputSpiller_ == nullptr ? "set" : "null");
  if (inputSpiller_ != nullptr) {
    VELOX_CHECK(!inputSpiller_->finalized());
    inputSpiller_->finishSpill(spillPartitionSet_);
  } else {
    VELOX_CHECK(!outputSpiller_->finalized());
    outputSpiller_->finishSpill(spillPartitionSet_);
  }
  VELOX_CHECK_EQ(spillPartitionSet_.size(), 1);
}

bool ExternalSorter::canParallelGatherMerge() const {
  static constexpr uint64_t kMinParallelGatherRows{4'096};
  VELOX_CHECK_GE(numInputRows_, numOutputRows_);
  return spillConfig_ != nullptr && spillConfig_->parallelMergeEnabled &&
      spillConfig_->executor != nullptr && spillMerger_ != nullptr &&
      spillMerger_->numStreams() >= 2 &&
      (numInputRows_ - numOutputRows_) >= kMinParallelGatherRows &&
      isScalarSchema(input_);
}

bool ExternalSorter::hasSpillOutputGather() const {
  return parallelSpillOutputGather_.has_value();
}

RowVectorPtr ExternalSorter::getOutputWithParallelSpillGather(
    vector_size_t maxOutputRows) {
  VELOX_CHECK(parallelSpillOutputGather_.has_value());
  const vector_size_t targetRows = static_cast<vector_size_t>(
      std::min<uint64_t>(numInputRows_ - numOutputRows_, maxOutputRows));
  while (parallelSpillOutputGather_->numGatherRows < numInputRows_) {
    const vector_size_t nextBatchRows =
        static_cast<vector_size_t>(std::min<uint64_t>(
            numInputRows_ - parallelSpillOutputGather_->numGatherRows,
            maxOutputRows));
    if (!canPrefetchNextGatherBatch(nextBatchRows, targetRows)) {
      break;
    }
    scheduleParallelGatherBatch(nextBatchRows);
  }
  return getParallelGatherOutput(targetRows);
}

bool ExternalSorter::canPrefetchNextGatherBatch(
    vector_size_t nextBatchRows,
    vector_size_t targetRows) const {
  static constexpr size_t kMaxPrefetchGatherBatches{4};
  static constexpr uint64_t kMaxPrefetchGatherBytes{32ULL << 20};
  VELOX_CHECK(parallelSpillOutputGather_.has_value());
  // 'spillMerger_' is reset once all source rows have been scheduled into
  // 'gatherTasks' ('numGatherRows == numInputRows_').
  VELOX_CHECK_NOT_NULL(spillMerger_);
  const uint64_t outputRows =
      parallelSpillOutputGather_->gatherOutput != nullptr
      ? static_cast<uint64_t>(
            parallelSpillOutputGather_->gatherOutput->size() -
            parallelSpillOutputGather_->outputOffset)
      : 0;
  if (parallelSpillOutputGather_->gatherTasks.empty() &&
      outputRows < static_cast<uint64_t>(targetRows)) {
    // Always schedule when no tasks are in flight and 'gatherOutput' alone
    // cannot satisfy 'targetRows'.
    return true;
  }
  if (parallelSpillOutputGather_->gatherTasks.size() >=
      kMaxPrefetchGatherBatches) {
    return false;
  }
  uint64_t bufferedOutputRows =
      outputRows + static_cast<uint64_t>(nextBatchRows);
  for (const auto& task : parallelSpillOutputGather_->gatherTasks) {
    if (task.output != nullptr) {
      bufferedOutputRows += static_cast<uint64_t>(task.output->size());
    }
  }
  VELOX_CHECK(estimatedOutputRowSize_.has_value());
  VELOX_CHECK_GT(estimatedOutputRowSize_.value(), 0);
  return bufferedOutputRows <=
      kMaxPrefetchGatherBytes / estimatedOutputRowSize_.value();
}

ExternalSorter::ParallelSpillOutputGather::MergeBatchInputs
ExternalSorter::collectMergeBatch(vector_size_t batchSize) {
  VELOX_CHECK(parallelSpillOutputGather_.has_value());
  VELOX_CHECK_NOT_NULL(spillMerger_);
  ParallelSpillOutputGather::MergeBatchInputs mergeInputs;
  mergeInputs.sources.resize(batchSize);
  mergeInputs.sourceRows.resize(batchSize);

  folly::F14FastSet<const RowVector*> pinnedRowSet;
  const RowVector* lastSourceRow{nullptr};

  for (vector_size_t row{0}; row < batchSize; ++row) {
    SpillMergeStream* stream = spillMerger_->next();
    VELOX_CHECK_NOT_NULL(stream);

    const RowVector* sourceRow{stream->current().get()};
    mergeInputs.sources[row] = sourceRow;
    mergeInputs.sourceRows[row] = stream->currentIndex();

    if (sourceRow != lastSourceRow) {
      lastSourceRow = sourceRow;
      if (pinnedRowSet.insert(sourceRow).second) {
        mergeInputs.pinnedSources.push_back(stream->current());
      }
    }
    stream->pop(/*detachBatch=*/true);
  }

  parallelSpillOutputGather_->numGatherRows += batchSize;
  if (parallelSpillOutputGather_->numGatherRows == numInputRows_) {
    // All rows have been popped from the merge tree; release SpillReadFile
    // buffers immediately rather than waiting for the trailing nullptr call.
    spillMerger_.reset();
  }
  return mergeInputs;
}

void ExternalSorter::scheduleParallelGatherBatch(vector_size_t batchSize) {
  VELOX_CHECK(parallelSpillOutputGather_.has_value());
  VELOX_CHECK_GT(batchSize, 0);
  ensureOutputFits(batchSize);
  RowVectorPtr targetBatch =
      BaseVector::create<RowVector>(input_, batchSize, pool_);

  auto mergeInputs = collectMergeBatch(batchSize);

  // Validate flat scalar invariants and pre-allocate required null bitmaps on
  // the driver thread so the worker's gatherCopy() performs zero pool_
  // allocations. If any source is non-flat (e.g. ConstantVector), execute
  // gatherCopy synchronously on the driver thread and still enqueue
  // 'targetBatch' (with 'asyncTask == nullptr') to preserve FIFO row order.
  if (!prepareParallelGatherTarget(
          mergeInputs.pinnedSources, sorter_.columnMap(), targetBatch.get())) {
    gatherCopy(
        targetBatch.get(),
        0,
        batchSize,
        mergeInputs.sources,
        mergeInputs.sourceRows,
        sorter_.columnMap());
    mergeInputs.pinnedSources.clear();
    parallelSpillOutputGather_->gatherTasks.push_back(
        ParallelSpillOutputGather::GatherTask{
            .pinnedSources = {},
            .output = std::move(targetBatch),
            .asyncTask = nullptr,
            .error = nullptr,
        });
    return;
  }

  RowVector* targetRaw{targetBatch.get()};
  const vector_size_t numRows{targetBatch->size()};
  const uint64_t batchOrdinal{parallelSpillOutputGather_->numGatherBatches};
  const auto* columnMapPtr = &sorter_.columnMap();
  const auto driverThreadId = std::this_thread::get_id();
  // Capture only raw pointers and moved index vectors inside the worker lambda
  // so 'output' and 'pinnedSources' stay owned by 'gatherTasks' and are never
  // destroyed on the executor thread even if an exception occurs. Return
  // whether execution actually ran off the driver thread so driver-thread
  // fallback via move() is not attributed to off-thread CPU time.
  auto asyncTask = std::make_shared<AsyncSource<bool>>(
      [targetRaw,
       numRows,
       batchOrdinal,
       driverThreadId,
       sources = std::move(mergeInputs.sources),
       sourceRows = std::move(mergeInputs.sourceRows),
       columnMapPtr]() {
        uint64_t ordinal{batchOrdinal};
        velox::common::testutil::TestValue::adjust(
            "facebook::velox::exec::ExternalSorter::parallelGather", &ordinal);
        gatherCopy(targetRaw, 0, numRows, sources, sourceRows, *columnMapPtr);
        return std::make_unique<bool>(
            std::this_thread::get_id() != driverThreadId);
      });
  try {
    parallelSpillOutputGather_->gatherTasks.push_back(
        ParallelSpillOutputGather::GatherTask{
            .pinnedSources = std::move(mergeInputs.pinnedSources),
            .output = std::move(targetBatch),
            .asyncTask = asyncTask,
            .error = nullptr,
        });
  } catch (...) {
    asyncTask->close();
    throw;
  }
  try {
    spillConfig_->executor->add([asyncTask]() { asyncTask->prepare(); });
    ++parallelSpillOutputGather_->numGatherBatches;
  } catch (...) {
    // Executor rejected submission; execute 'asyncTask' inline on the driver
    // thread. Keep the completed entry in 'gatherTasks' rather than calling
    // pop_back(), because 'collectMergeBatch()' already popped these rows from
    // the forward-only 'spillMerger_' and they must be returned in FIFO order.
    try {
      waitForGatherTask(parallelSpillOutputGather_->gatherTasks.back());
    } catch (...) {
      parallelSpillOutputGather_->gatherTasks.pop_back();
      throw;
    }
  }
}

void ExternalSorter::waitForGatherTask(
    ParallelSpillOutputGather::GatherTask& task) {
  VELOX_CHECK(parallelSpillOutputGather_.has_value());
  if (task.asyncTask == nullptr) {
    return;
  }
  SCOPE_EXIT {
    task.asyncTask.reset();
    task.pinnedSources.clear();
  };
  auto ranOffThread = task.asyncTask->move();
  VELOX_CHECK_NOT_NULL(ranOffThread);
  if (*ranOffThread) {
    parallelSpillOutputGather_->cpuNs +=
        task.asyncTask->prepareTiming().cpuNanos;
  }
}

RowVectorPtr ExternalSorter::getNextParallelGatherOutputBatch() {
  VELOX_CHECK(parallelSpillOutputGather_.has_value());
  VELOX_CHECK(!parallelSpillOutputGather_->gatherTasks.empty());
  auto task = std::move(parallelSpillOutputGather_->gatherTasks.front());
  parallelSpillOutputGather_->gatherTasks.pop_front();
  waitForGatherTask(task);
  if (task.error != nullptr) {
    std::rethrow_exception(task.error);
  }
  return std::move(task.output);
}

RowVectorPtr ExternalSorter::getParallelGatherOutput(vector_size_t targetRows) {
  VELOX_CHECK(parallelSpillOutputGather_.has_value());
  VELOX_CHECK_GT(targetRows, 0);
  if (parallelSpillOutputGather_->gatherOutput == nullptr) {
    parallelSpillOutputGather_->gatherOutput =
        getNextParallelGatherOutputBatch();
    VELOX_CHECK_NOT_NULL(parallelSpillOutputGather_->gatherOutput);
    parallelSpillOutputGather_->outputOffset = 0;
  }

  RowVectorPtr result;
  if (parallelSpillOutputGather_->outputOffset == 0 &&
      parallelSpillOutputGather_->gatherOutput->size() == targetRows) {
    // Zero-copy fast path when 'maxOutputRows' is unchanged: 'gatherOutput'
    // was already allocated in scheduleParallelGatherBatch().
    result = std::move(parallelSpillOutputGather_->gatherOutput);
  } else {
    // Fallback when caller varies 'maxOutputRows' across calls; only this path
    // allocates a new combined RowVector.
    ensureOutputFits(targetRows);
    result = BaseVector::create<RowVector>(input_, targetRows, pool_);
    vector_size_t copied{0};
    while (copied < targetRows) {
      if (parallelSpillOutputGather_->gatherOutput == nullptr) {
        if (parallelSpillOutputGather_->gatherTasks.empty()) {
          scheduleParallelGatherBatch(
              static_cast<vector_size_t>(std::min<uint64_t>(
                  numInputRows_ - parallelSpillOutputGather_->numGatherRows,
                  targetRows - copied)));
        }
        parallelSpillOutputGather_->gatherOutput =
            getNextParallelGatherOutputBatch();
        VELOX_CHECK_NOT_NULL(parallelSpillOutputGather_->gatherOutput);
        parallelSpillOutputGather_->outputOffset = 0;
      }
      const vector_size_t outputBatchRows{std::min<vector_size_t>(
          parallelSpillOutputGather_->gatherOutput->size() -
              parallelSpillOutputGather_->outputOffset,
          targetRows - copied)};
      result->copy(
          parallelSpillOutputGather_->gatherOutput.get(),
          copied,
          parallelSpillOutputGather_->outputOffset,
          outputBatchRows);
      copied += outputBatchRows;
      parallelSpillOutputGather_->outputOffset += outputBatchRows;
      if (parallelSpillOutputGather_->outputOffset ==
          parallelSpillOutputGather_->gatherOutput->size()) {
        parallelSpillOutputGather_->gatherOutput.reset();
        parallelSpillOutputGather_->outputOffset = 0;
      }
    }
  }

  numOutputRows_ += targetRows;
  if (numOutputRows_ == numInputRows_) {
    finishParallelSpillGather();
  }
  return result;
}

void ExternalSorter::finishParallelSpillGather() {
  VELOX_CHECK(parallelSpillOutputGather_.has_value());
  VELOX_CHECK(parallelSpillOutputGather_->gatherTasks.empty());
  VELOX_CHECK_NULL(parallelSpillOutputGather_->gatherOutput);
  if (parallelSpillOutputGather_->numGatherBatches > 0) {
    addThreadLocalRuntimeStat(
        kNumParallelGatherBatches,
        RuntimeCounter(
            static_cast<int64_t>(parallelSpillOutputGather_->numGatherBatches),
            RuntimeCounter::Unit::kNone));
  }
  if (parallelSpillOutputGather_->cpuNs > 0) {
    addThreadLocalRuntimeStat(
        kParallelGatherCpuNanos,
        RuntimeCounter(
            static_cast<int64_t>(parallelSpillOutputGather_->cpuNs),
            RuntimeCounter::Unit::kNanos));
  }
  parallelSpillOutputGather_.reset();
}

void ExternalSorter::reclaimPendingGatherMemory() {
  VELOX_CHECK(parallelSpillOutputGather_.has_value());
  // Because queued tasks hold rows already popped from the forward-only
  // 'spillMerger_', their gathered 'output' batches (or any deferred worker
  // exception) are preserved for subsequent getOutput() calls while
  // 'pinnedSources' are released.
  for (auto& task : parallelSpillOutputGather_->gatherTasks) {
    try {
      waitForGatherTask(task);
    } catch (...) {
      task.error = std::current_exception();
      task.output.reset();
    }
  }
}

void ExternalSorter::drainPendingGatherTasks() noexcept {
  if (!hasSpillOutputGather()) {
    return;
  }
  // Use AsyncSource::close() to discard unstarted tasks without running them
  // inline while still waiting for any actively executing worker before freeing
  // 'output' and 'pinnedSources'. Kept strictly non-allocating because this
  // runs from ~ExternalSorter().
  for (auto& task : parallelSpillOutputGather_->gatherTasks) {
    if (task.asyncTask != nullptr) {
      task.asyncTask->close();
      task.asyncTask.reset();
    }
    task.pinnedSources.clear();
  }
  parallelSpillOutputGather_.reset();
}

void ExternalSorter::prepareOutputWithSpill() {
  VELOX_CHECK(hasSpilled());
  if (spillMerger_ != nullptr || hasSpillOutputGather()) {
    VELOX_CHECK(spillPartitionSet_.empty());
    return;
  }

  VELOX_CHECK_EQ(spillPartitionSet_.size(), 1);
  spillMerger_ = spillPartitionSet_.begin()->second->createOrderedReader(
      *spillConfig_, pool(), spillStats_);
  spillPartitionSet_.clear();
  if (canParallelGatherMerge()) {
    VELOX_CHECK_EQ(numOutputRows_, 0);
    parallelSpillOutputGather_.emplace();
  }
}
} // namespace facebook::velox::exec
