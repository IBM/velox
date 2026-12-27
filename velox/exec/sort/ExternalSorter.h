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

#pragma once

#include <deque>
#include <exception>

#include <folly/CancellationToken.h>

#include "velox/exec/ContainerRowSerde.h"
#include "velox/exec/Operator.h"
#include "velox/exec/OperatorUtils.h"
#include "velox/exec/RowContainer.h"
#include "velox/exec/sort/PrefixSort.h"
#include "velox/exec/sort/Sorter.h"
#include "velox/vector/BaseVector.h"

namespace facebook::velox {
template <typename T>
class AsyncSource;
} // namespace facebook::velox

namespace facebook::velox::exec {
class SortInputSpiller;
class SortOutputSpiller;

/// A utility class to accumulate data inside and output the sorted result.
/// Sorts in memory with a Sorter, and adds memory reservation and spilling:
/// spilling would be triggered if spilling is enabled and memory usage exceeds
/// limit.
class ExternalSorter {
 public:
  ExternalSorter(
      const RowTypePtr& input,
      const std::vector<column_index_t>& sortColumnIndices,
      const std::vector<CompareFlags>& sortCompareFlags,
      velox::memory::MemoryPool* pool,
      tsan_atomic<bool>* nonReclaimableSection,
      common::PrefixSortConfig prefixSortConfig,
      const common::SpillConfig* spillConfig = nullptr,
      exec::SpillStats* spillStats = nullptr);

  ~ExternalSorter();

  /// The runtime stat with the number of rows that noMoreInput() found
  /// already in sort order, and so output without sorting.
  static constexpr std::string_view kNumPresortedRows{
      Sorter::kNumPresortedRows};

  /// Runtime stats for parallel gatherCopy spill merge batches and off-thread
  /// worker CPU time.
  static constexpr std::string_view kNumParallelGatherBatches{
      "numParallelGatherBatches"};
  static constexpr std::string_view kParallelGatherCpuNanos{
      "parallelGatherCpuNanos"};

  void addInput(const VectorPtr& input);

  /// Indicates no more input and triggers either of:
  ///  - In-memory sorting of the rows in 'sorter_' if spilling is not enabled.
  ///    Skips the sort if the rows are already in sort order, and then outputs
  ///    rows that tie on the sort columns in input order.
  ///  - Finish spilling and setup the sort merge reader for the un-spilling
  ///  processing for the output.
  void noMoreInput(const folly::CancellationToken& cancellationToken = {});

  /// Returns the sorted output rows in batch.
  RowVectorPtr getOutput(vector_size_t maxOutputRows);

  /// Indicates if this sort buffer can spill or not.
  bool canSpill() const {
    return spillConfig_ != nullptr;
  }

  /// Invoked to spill all the rows from 'sorter_'.
  void spill();

  memory::MemoryPool* pool() const {
    return pool_;
  }

  std::optional<uint64_t> estimateOutputRowSize() const;

  /// Returns the row container that holds the accumulated input rows. Used only
  /// for testing the RowContainer's construction (e.g. that the non-spillable
  /// row-pointer index is not enabled).
  const RowContainer* testingData() const {
    return sorter_.testingRowContainer();
  }

 private:
  // Ensures there is sufficient memory reserved to process 'input'.
  void ensureInputFits(const RowVector& input);

  // Reserves memory for output processing. If reservation cannot be increased,
  // spills enough to make output fit.
  void ensureOutputFits(vector_size_t outputBatchSize);

  // Reserves memory for sort. If reservation cannot be increased, spills enough
  // to make output fit.
  void ensureSortFits();

  void updateEstimatedOutputRowSize();

  // Invoked to initialize or reset the reusable output buffer to get output.
  void prepareOutput(vector_size_t outputBatchSize);

  // Invoked to initialize reader to read the spilled data from storage for
  // output processing.
  void prepareOutputWithSpill();

  void getOutputWithoutSpill();

  void getOutputWithSpill();

  // Encapsulates pipeline state and runtime counters for off-thread parallel
  // gatherCopy during spilled output merge.
  struct ParallelSpillOutputGather {
    // Collected source coordinates and pinned source batches popped from
    // 'spillMerger_' for a single gatherCopy batch.
    struct MergeBatchInputs {
      // Source batch pointer per output row.
      std::vector<const RowVector*> sources;
      // Source row index within 'sources[row]' per output row.
      std::vector<vector_size_t> sourceRows;
      // Distinct spilled source batches kept alive until gatherCopy completes.
      std::vector<RowVectorPtr> pinnedSources;
    };

    // Pairs an optional background gatherCopy task ('nullptr' when already
    // complete) with driver-owned output and pinned source vectors so
    // RowVectorPtrs are never captured or destroyed on worker threads.
    // 'pinnedSources' and 'output' are declared before 'asyncTask' so
    // destruction releases 'asyncTask' before the vectors it references.
    struct GatherTask {
      // Spilled source batches kept alive until 'asyncTask' completes.
      std::vector<RowVectorPtr> pinnedSources;
      // Gathered output batch ready to return once 'asyncTask' completes.
      RowVectorPtr output;
      // Async gatherCopy completion handle, or nullptr if already complete.
      std::shared_ptr<AsyncSource<bool>> asyncTask;
      // Exception captured if 'asyncTask' failed during memory reclamation.
      std::exception_ptr error;
    };

    ParallelSpillOutputGather()
        : outputOffset{0}, numGatherRows{0}, numGatherBatches{0}, cpuNs{0} {}

    // Queued gatherCopy batches in FIFO output order.
    std::deque<GatherTask> gatherTasks;
    // Remainder slice when a caller varies 'maxOutputRows' across calls.
    RowVectorPtr gatherOutput;
    // Next unread row in 'gatherOutput'.
    vector_size_t outputOffset;
    // Number of spilled rows popped from 'spillMerger_' into 'gatherTasks'.
    uint64_t numGatherRows;
    // Accumulated runtime stats emitted once on merge completion.
    uint64_t numGatherBatches;
    // Accumulated off-thread worker CPU time in nanoseconds.
    uint64_t cpuNs;
  };

  // Returns true when spilled output merge can dispatch gatherCopy batches in
  // parallel onto 'spillConfig_->executor'.
  bool canParallelGatherMerge() const;

  // Returns true when parallel spilled output gather merge is active.
  bool hasSpillOutputGather() const;

  // Prefetches and returns the next output batch using
  // 'parallelSpillOutputGather_'.
  RowVectorPtr getOutputWithParallelSpillGather(vector_size_t maxOutputRows);

  // Returns true when another gather batch of 'nextBatchRows' fits within
  // batch-count and byte prefetch limits while satisfying 'targetRows'.
  bool canPrefetchNextGatherBatch(
      vector_size_t nextBatchRows,
      vector_size_t targetRows) const;

  // Pops 'batchSize' ordered rows from 'spillMerger_' and records their source
  // batches, row indices, and pinning metadata.
  ParallelSpillOutputGather::MergeBatchInputs collectMergeBatch(
      vector_size_t batchSize);

  // Allocates an output batch and dispatches gatherCopy for 'batchSize' rows.
  void scheduleParallelGatherBatch(vector_size_t batchSize);

  // Waits for 'task.asyncTask' if still active, records off-thread CPU time if
  // it executed on a worker thread, and releases 'task.asyncTask' and
  // 'task.pinnedSources'.
  void waitForGatherTask(ParallelSpillOutputGather::GatherTask& task);

  // Pops the next completed batch from
  // 'parallelSpillOutputGather_->gatherTasks', releasing pinned source vectors
  // on this thread.
  RowVectorPtr getNextParallelGatherOutputBatch();

  // Returns an output RowVector of exact 'targetRows' from the parallel gather
  // pipeline.
  RowVectorPtr getParallelGatherOutput(vector_size_t targetRows);

  // Emits accumulated parallel gather runtime stats onto thread-local operator
  // stats and resets 'parallelSpillOutputGather_' on normal merge completion.
  void finishParallelSpillGather();

  // Waits for in-flight gather tasks during memory reclamation and releases
  // their pinned source vectors while preserving gathered output rows.
  void reclaimPendingGatherMemory();

  // Drains and discards all queued gather state on teardown without allocating.
  void drainPendingGatherTasks() noexcept;

  // Spill during input stage.
  void spillInput();

  // Spill during output stage.
  void spillOutput();

  // Finish spill, and we shouldn't get any rows from non-spilled partition as
  // there is only one hash partition for ExternalSorter.
  void finishSpill();

  // Returns true if the sort buffer has spilled, regardless of during input or
  // output processing. If spilled() is true, it means the sort buffer is in
  // minimal memory mode and could not be spilled further.
  bool hasSpilled() const;

  const RowTypePtr input_;

  velox::memory::MemoryPool* const pool_;

  // The flag is passed from the associated operator such as OrderBy or
  // TableWriter to indicate if this sort buffer object is under non-reclaimable
  // execution section or not.
  tsan_atomic<bool>* const nonReclaimableSection_;

  const common::SpillConfig* const spillConfig_;

  exec::SpillStats* const spillStats_;

  // Indicates no more input. Once it is set, addInput() can't be called on this
  // sort buffer object.
  bool noMoreInput_ = false;

  // The number of received input rows.
  uint64_t numInputRows_ = 0;

  // Sorts the rows that have not been spilled. Spilled rows have the type of
  // its row container, with the sort columns first.
  Sorter sorter_;

  std::unique_ptr<SortInputSpiller> inputSpiller_;

  std::unique_ptr<SortOutputSpiller> outputSpiller_;

  SpillPartitionSet spillPartitionSet_;

  // Used to merge the sorted runs from in-memory rows and spilled rows on disk.
  std::unique_ptr<TreeOfLosers<SpillMergeStream>> spillMerger_;

  // Records the source rows to copy to 'output_' in order.
  std::vector<const RowVector*> spillSources_;

  std::vector<vector_size_t> spillSourceRows_;

  // Reusable output vector.
  RowVectorPtr output_;

  // Estimated size of a single output row by using the max
  // row container's estimateRowSize() across all accumulated data set.
  std::optional<uint64_t> estimatedOutputRowSize_{};

  // The number of rows that has been returned.
  uint64_t numOutputRows_{0};

  // Populated when parallel gatherCopy merge is active.
  std::optional<ParallelSpillOutputGather> parallelSpillOutputGather_;
};
} // namespace facebook::velox::exec
