/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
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

#include "velox/exec/Operator.h"
#include "velox/experimental/wave/exchange/DevicePartitioner.h"
#include "velox/experimental/wave/exchange/ExchangeSource.h"
#include "velox/experimental/wave/exchange/OutputQueueManager.h"
#include "velox/experimental/wave/exec/WaveTransport.h"
#include "velox/experimental/wave/serial/PageReader.h"
#include "velox/experimental/wave/serial/PageWriter.h"

/// A shuffle between Wave pipelines: the PartitionedOutput and Exchange of the
/// Wave UCX transport. The rows stay on the device from the producer's Wave
/// pipeline to the consumer's.
namespace facebook::velox::wave::exchange {

/// Transport id of PartitionedOutputNode and ExchangeNode for the Wave UCX
/// shuffle.
inline constexpr std::string_view kWaveUcxTransport{"WAVE_UCX"};

/// Registers the Wave UCX transport and starts the communicator listening on
/// 'ucxPort', which is the worker's HTTP port + kUcxPortOffset, of
/// 'listenAddress'. This is a numeric IP address where consumers reach the
/// host in the worker's task URLs, see Communicator::initAndGet().
void registerWaveUcxTransport(
    const std::string& listenAddress,
    uint16_t ucxPort);

void unregisterWaveUcxTransport();

/// Partitions the device batches at the end of a Wave pipeline, serializes the
/// rows of each destination into pages and queues these in the
/// OutputQueueManager. A page is closed at kShuffleRowsPerPage rows or at
/// max(60 KB, min(1 MB, max_page_partitioning_buffer_size / destinations))
/// bytes, the page size of the CPU PartitionedOutput. With
/// replicateNullsAndAny, rows with a null key and one more row, the first of
/// the first batch, go to every destination, as with the CPU
/// PartitionedOutput.
class PartitionedOutputSink : public WaveOutputSink {
 public:
  PartitionedOutputSink(
      std::string taskId,
      const core::PartitionedOutputNode& node,
      std::shared_ptr<OutputQueueManager> queues,
      memory::MemoryPool* pool,
      int64_t maxPartitionedOutputBufferSize);

  void addBatch(const WaveDeviceResult& batch) override;

  exec::BlockingReason isBlocked(ContinueFuture* future) override;

  void finish() override;

 private:
  // Queues the closed pages of the writer.
  void enqueuePages();

  // Appends the rows whose entry in 'destinations' is kReplicatedRow to the
  // pages of every destination.
  void appendReplicated(
      const Operand* columns,
      int32_t numRows,
      const int32_t* destinations);

  const std::string taskId_;
  const std::shared_ptr<OutputQueueManager> queues_;
  const RowTypePtr inputType_;
  const bool replicateNullsAndAny_;
  // Input column of each column of the pages.
  std::vector<column_index_t> outputChannels_;
  std::shared_ptr<GpuArena> arena_;
  std::unique_ptr<DevicePartitioner> partitioner_;
  std::unique_ptr<PageWriter> writer_;
  std::unique_ptr<Stream> stream_;
  // Count of the replicated rows of a batch, host readable after the batch.
  WaveBufferPtr numReplicated_;
  // True once the first row went to every destination. The CPU
  // PartitionedOutput does this once per operator.
  bool replicatedAny_{false};
};

/// The PartitionedOutput of the Wave UCX transport. The Wave pipeline before
/// it replaces it with a PartitionedOutputSink. On the CPU it only takes
/// empty input.
class WavePartitionedOutput : public exec::Operator, public WaveSinkProvider {
 public:
  WavePartitionedOutput(
      int32_t operatorId,
      exec::DriverCtx* ctx,
      const std::shared_ptr<const core::PartitionedOutputNode>& node,
      std::shared_ptr<OutputQueueManager> queues);

  std::unique_ptr<WaveOutputSink> makeWaveSink() override;

  bool needsInput() const override {
    return !noMoreInput_;
  }

  void addInput(RowVectorPtr input) override;

  void noMoreInput() override;

  RowVectorPtr getOutput() override {
    return nullptr;
  }

  exec::BlockingReason isBlocked(ContinueFuture* /*future*/) override {
    return exec::BlockingReason::kNotBlocked;
  }

  bool isFinished() override {
    return noMoreInput_;
  }

 private:
  const std::shared_ptr<const core::PartitionedOutputNode> node_;
  const std::shared_ptr<OutputQueueManager> queues_;
};

/// Device batches from the pages an ExchangeClient receives.
class ShuffleBatchSource : public WaveBatchSource {
 public:
  /// Takes the splits of 'planNodeId' from 'task' if 'processSplits'; the
  /// task gives the remote tasks to 'client' itself.
  ShuffleBatchSource(
      std::shared_ptr<ExchangeClient> client,
      RowTypePtr type,
      std::shared_ptr<exec::Task> task,
      exec::DriverCtx* driverCtx,
      core::PlanNodeId planNodeId,
      bool processSplits);

  std::unique_ptr<WaveVector> next(
      int32_t maxRows,
      GpuArena& arena,
      Stream& stream,
      bool& atEnd,
      ContinueFuture* future) override;

 private:
  void drainSplits();

  const std::shared_ptr<ExchangeClient> client_;
  const RowTypePtr type_;
  const std::shared_ptr<exec::Task> task_;
  exec::DriverCtx* const driverCtx_;
  const core::PlanNodeId planNodeId_;
  const bool processSplits_;
  bool noMoreSplits_{false};
  std::unique_ptr<PageReader> reader_;
};

/// The Exchange of the Wave UCX transport. A Wave pipeline that starts with
/// it takes its batches on the device. On the CPU, makes Velox vectors that
/// view the device batches.
class WaveExchange : public exec::SourceOperator, public WaveSourceProvider {
 public:
  WaveExchange(
      int32_t operatorId,
      exec::DriverCtx* ctx,
      const std::shared_ptr<const core::ExchangeNode>& node,
      std::shared_ptr<ExchangeClient> client);

  std::unique_ptr<WaveBatchSource> makeWaveSource() override;

  exec::BlockingReason isBlocked(ContinueFuture* future) override;

  RowVectorPtr getOutput() override;

  bool isFinished() override {
    return atEnd_ && batch_ == nullptr;
  }

 private:
  std::unique_ptr<ShuffleBatchSource> makeSource();

  const std::shared_ptr<ExchangeClient> client_;
  // For the CPU path.
  std::unique_ptr<ShuffleBatchSource> source_;
  std::unique_ptr<Stream> stream_;
  std::unique_ptr<WaveVector> batch_;
  bool atEnd_{false};
};

} // namespace facebook::velox::wave::exchange
