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

#include "velox/experimental/wave/exchange/WaveShuffle.h"

#include <algorithm>
#include <limits>

#include "velox/exec/ExchangeTransportRegistry.h"
#include "velox/exec/OutputTransportRegistry.h"
#include "velox/exec/Task.h"
#include "velox/experimental/wave/exchange/ExchangeProtocol.h"
#include "velox/experimental/wave/exchange/ExchangeServer.h"
#include "velox/experimental/wave/exec/Wave.h"

namespace facebook::velox::wave::exchange {

namespace {

// Bounds of the bytes of a page, as in the CPU PartitionedOutput.
constexpr int64_t kMinPageBytes = 60 * 1024;
constexpr int64_t kMaxPageBytes = 1 << 20;

// Rows of the batches the CPU path of WaveExchange makes.
constexpr int32_t kCpuBatchRows = 10'000;

int32_t numPageDestinations(const core::PartitionedOutputNode& node) {
  return node.kind() == core::PartitionedOutputNode::Kind::kPartitioned
      ? node.numPartitions()
      : 1;
}

} // namespace

PartitionedOutputSink::PartitionedOutputSink(
    std::string taskId,
    const core::PartitionedOutputNode& node,
    std::shared_ptr<OutputQueueManager> queues,
    memory::MemoryPool* pool,
    int64_t maxPartitionedOutputBufferSize)
    : taskId_(std::move(taskId)),
      queues_(std::move(queues)),
      inputType_(node.sources()[0]->outputType()),
      replicateNullsAndAny_(
          node.isReplicateNullsAndAny() && numPageDestinations(node) > 1),
      arena_(ExchangeClient::pageArena()),
      stream_(std::make_unique<Stream>()) {
  const auto& outputType = node.outputType();
  for (const auto& name : outputType->names()) {
    outputChannels_.push_back(inputType_->getChildIdx(name));
  }
  const auto numDestinations = numPageDestinations(node);
  partitioner_ = std::make_unique<DevicePartitioner>(
      node.partitionFunctionSpec(), inputType_, numDestinations, *arena_, pool);
  PageWriterOptions options;
  options.rowsPerPage = kShuffleRowsPerPage;
  options.chunkBytes = kShuffleChunkBytes;
  options.targetPageBytes = std::max(
      kMinPageBytes,
      std::min(
          kMaxPageBytes, maxPartitionedOutputBufferSize / numDestinations));
  writer_ = std::make_unique<PageWriter>(
      outputType, numDestinations, options, *arena_);
  if (replicateNullsAndAny_) {
    numReplicated_ = arena_->allocate<int32_t>(1);
  }
}

void PartitionedOutputSink::addBatch(const WaveDeviceResult& batch) {
  const auto numColumns = static_cast<int32_t>(inputType_->size());
  VELOX_CHECK_EQ(batch.vectors.size(), numColumns);
  VELOX_CHECK_EQ(batch.indices.size(), numColumns);
  const int32_t numRows = batch.numBlocks * kBlockSize;
  if (numRows == 0) {
    return;
  }
  auto operands =
      arena_->allocate<Operand>(numColumns + outputChannels_.size());
  Operand* input = operands->as<Operand>();
  Operand* output = input + numColumns;
  for (int32_t i = 0; i < numColumns; ++i) {
    batch.vectors[i]->toOperand(&input[i]);
    input[i].indices = const_cast<int32_t**>(batch.indices[i]);
  }
  for (size_t i = 0; i < outputChannels_.size(); ++i) {
    output[i] = input[outputChannels_[i]];
  }
  ReplicatedRows replicated;
  if (replicateNullsAndAny_) {
    replicated.nullKeys = true;
    replicated.firstRow = !replicatedAny_;
    replicated.numRows = numReplicated_->as<int32_t>();
  }
  auto destinations = arena_->allocate<int32_t>(numRows);
  partitioner_->partition(
      input,
      numRows,
      batch.status,
      replicated,
      destinations->as<int32_t>(),
      nullptr,
      *stream_);
  // Waits for the stream.
  writer_->append(output, numRows, destinations->as<int32_t>(), *stream_);
  if (replicateNullsAndAny_ && *numReplicated_->as<int32_t>() > 0) {
    // The first replicated batch had the first row.
    replicatedAny_ = true;
    appendReplicated(output, numRows, destinations->as<int32_t>());
  }
  enqueuePages();
}

void PartitionedOutputSink::appendReplicated(
    const Operand* columns,
    int32_t numRows,
    const int32_t* destinations) {
  const auto numReplicated = *numReplicated_->as<int32_t>();
  const auto numColumns = static_cast<int32_t>(outputChannels_.size());
  auto replicatedRows = arena_->allocate<int32_t>(numReplicated);
  auto counter = arena_->allocate<int32_t>(1);
  *counter->as<int32_t>() = 0;
  launchReplicatedRows(
      destinations,
      numRows,
      replicatedRows->as<int32_t>(),
      counter->as<int32_t>(),
      *stream_);

  // Columns that share indices share the indices of the copies.
  std::vector<int32_t**> distinct;
  std::vector<int32_t> indicesOf;
  for (int32_t i = 0; i < numColumns; ++i) {
    const auto it =
        std::find(distinct.begin(), distinct.end(), columns[i].indices);
    indicesOf.push_back(static_cast<int32_t>(it - distinct.begin()));
    if (it == distinct.end()) {
      distinct.push_back(columns[i].indices);
    }
  }
  const auto numIndices = static_cast<int32_t>(distinct.size());
  auto indices = arena_->allocate<int32_t**>(numIndices);
  std::copy(distinct.begin(), distinct.end(), indices->as<int32_t**>());

  // The copies are appended in batches of up to the size of the input, so
  // that one append does when few rows are replicated.
  const auto numCopies =
      static_cast<int64_t>(numReplicated) * partitioner_->numPartitions();
  VELOX_CHECK_LE(numCopies, std::numeric_limits<int32_t>::max());
  const auto batchRows =
      static_cast<int32_t>(std::min<int64_t>(numCopies, numRows));
  const auto numBlocks = bits::divRoundUp(batchRows, kBlockSize);
  auto replicaDestinations = arena_->allocate<int32_t>(batchRows);
  auto replicaIndices =
      arena_->allocate<int32_t>(static_cast<int64_t>(numIndices) * batchRows);
  auto blocks =
      arena_->allocate<int32_t*>(static_cast<int64_t>(numIndices) * numBlocks);
  auto operands = arena_->allocate<Operand>(numColumns);
  for (int32_t i = 0; i < numColumns; ++i) {
    operands->as<Operand>()[i] = columns[i];
    operands->as<Operand>()[i].indices =
        blocks->as<int32_t*>() + static_cast<int64_t>(indicesOf[i]) * numBlocks;
  }
  for (int64_t first = 0; first < numCopies; first += batchRows) {
    const auto numBatch =
        static_cast<int32_t>(std::min<int64_t>(batchRows, numCopies - first));
    for (int32_t i = 0; i < numIndices; ++i) {
      for (int32_t block = 0; block < numBlocks; ++block) {
        blocks->as<int32_t*>()[static_cast<int64_t>(i) * numBlocks + block] =
            replicaIndices->as<int32_t>() + static_cast<int64_t>(i) * numBatch +
            static_cast<int64_t>(block) * kBlockSize;
      }
    }
    ReplicaParams params{};
    params.replicatedRows = replicatedRows->as<int32_t>();
    params.numReplicated = numReplicated;
    params.firstReplica = static_cast<int32_t>(first);
    params.numRows = numBatch;
    params.destinations = replicaDestinations->as<int32_t>();
    params.numIndices = numIndices;
    params.indices = indices->as<int32_t**>();
    params.replicaIndices = replicaIndices->as<int32_t>();
    launchReplicas(params, *stream_);
    // Waits for the stream.
    writer_->append(
        operands->as<Operand>(),
        numBatch,
        replicaDestinations->as<int32_t>(),
        *stream_);
  }
}

void PartitionedOutputSink::enqueuePages() {
  for (int32_t destination = 0; destination < partitioner_->numPartitions();
       ++destination) {
    for (auto& page : writer_->takePages(destination)) {
      const auto numRows = page->numRows();
      const auto bytes = page->numBytes(writer_->layout());
      queues_->enqueue(
          taskId_, destination, QueuedPage{std::move(page), numRows, bytes});
    }
  }
}

exec::BlockingReason PartitionedOutputSink::isBlocked(ContinueFuture* future) {
  return queues_->checkBlocked(taskId_, future)
      ? exec::BlockingReason::kWaitForConsumer
      : exec::BlockingReason::kNotBlocked;
}

void PartitionedOutputSink::finish() {
  writer_->flush();
  enqueuePages();
  queues_->noMoreData(taskId_);
}

WavePartitionedOutput::WavePartitionedOutput(
    int32_t operatorId,
    exec::DriverCtx* ctx,
    const std::shared_ptr<const core::PartitionedOutputNode>& node,
    std::shared_ptr<OutputQueueManager> queues)
    : exec::Operator(
          ctx,
          node->outputType(),
          operatorId,
          node->id(),
          "WavePartitionedOutput"),
      node_(node),
      queues_(std::move(queues)) {}

std::unique_ptr<WaveOutputSink> WavePartitionedOutput::makeWaveSink() {
  if (!DevicePartitioner::isSupported(
          node_->partitionFunctionSpec(),
          node_->sources()[0]->outputType(),
          numPageDestinations(*node_))) {
    return nullptr;
  }
  return std::make_unique<PartitionedOutputSink>(
      operatorCtx_->taskId(),
      *node_,
      queues_,
      pool(),
      static_cast<int64_t>(operatorCtx_->driverCtx()
                               ->queryConfig()
                               .maxPartitionedOutputBufferSize()));
}

void WavePartitionedOutput::addInput(RowVectorPtr input) {
  VELOX_USER_CHECK_EQ(
      input->size(),
      0,
      "The input of a Wave UCX PartitionedOutput must come from a Wave "
      "pipeline: {}",
      planNodeId());
}

void WavePartitionedOutput::noMoreInput() {
  exec::Operator::noMoreInput();
  queues_->noMoreData(operatorCtx_->taskId());
}

ShuffleBatchSource::ShuffleBatchSource(
    std::shared_ptr<ExchangeClient> client,
    RowTypePtr type,
    std::shared_ptr<exec::Task> task,
    exec::DriverCtx* driverCtx,
    core::PlanNodeId planNodeId,
    bool processSplits)
    : client_(std::move(client)),
      type_(std::move(type)),
      task_(std::move(task)),
      driverCtx_(driverCtx),
      planNodeId_(std::move(planNodeId)),
      processSplits_(processSplits) {}

void ShuffleBatchSource::drainSplits() {
  if (!processSplits_ || noMoreSplits_) {
    return;
  }
  for (;;) {
    exec::Split split;
    ContinueFuture splitFuture;
    const auto reason = task_->getSplitOrFuture(
        driverCtx_->driverId,
        driverCtx_->splitGroupId,
        planNodeId_,
        /*maxPreloadSplits=*/0,
        /*preload=*/nullptr,
        split,
        splitFuture);
    if (reason != exec::BlockingReason::kNotBlocked) {
      return;
    }
    if (!split.hasConnectorSplit()) {
      noMoreSplits_ = true;
      return;
    }
  }
}

std::unique_ptr<WaveVector> ShuffleBatchSource::next(
    int32_t maxRows,
    GpuArena& arena,
    Stream& stream,
    bool& atEnd,
    ContinueFuture* future) {
  drainSplits();
  if (reader_ == nullptr) {
    reader_ = std::make_unique<PageReader>(type_, arena);
  }
  atEnd = false;
  bool queueAtEnd = false;
  ContinueFuture pageFuture;
  while (reader_->numRowsLeft() < maxRows) {
    auto page = client_->queue()->next(queueAtEnd, &pageFuture);
    if (!page.has_value()) {
      break;
    }
    reader_->addPage(std::move(page->page));
  }
  if (reader_->numRowsLeft() > 0) {
    return reader_->next(maxRows, stream);
  }
  if (queueAtEnd) {
    atEnd = true;
  } else {
    *future = std::move(pageFuture);
  }
  return nullptr;
}

WaveExchange::WaveExchange(
    int32_t operatorId,
    exec::DriverCtx* ctx,
    const std::shared_ptr<const core::ExchangeNode>& node,
    std::shared_ptr<ExchangeClient> client)
    : exec::SourceOperator(
          ctx,
          node->outputType(),
          operatorId,
          node->id(),
          "WaveExchange"),
      client_(std::move(client)) {}

std::unique_ptr<ShuffleBatchSource> WaveExchange::makeSource() {
  return std::make_unique<ShuffleBatchSource>(
      client_,
      outputType_,
      operatorCtx_->task(),
      operatorCtx_->driverCtx(),
      planNodeId(),
      operatorCtx_->driverCtx()->driverId == 0);
}

std::unique_ptr<WaveBatchSource> WaveExchange::makeWaveSource() {
  return makeSource();
}

exec::BlockingReason WaveExchange::isBlocked(ContinueFuture* future) {
  if (batch_ != nullptr || atEnd_) {
    return exec::BlockingReason::kNotBlocked;
  }
  if (source_ == nullptr) {
    source_ = makeSource();
    stream_ = std::make_unique<Stream>();
  }
  batch_ = source_->next(
      kCpuBatchRows, *ExchangeClient::pageArena(), *stream_, atEnd_, future);
  if (batch_ != nullptr || atEnd_) {
    return exec::BlockingReason::kNotBlocked;
  }
  return exec::BlockingReason::kWaitForProducer;
}

RowVectorPtr WaveExchange::getOutput() {
  if (batch_ == nullptr) {
    return nullptr;
  }
  auto result = std::dynamic_pointer_cast<RowVector>(batch_->toVelox(pool()));
  batch_.reset();
  VELOX_CHECK_NOT_NULL(result);
  return result;
}

void registerWaveUcxTransport(
    const std::string& listenAddress,
    uint16_t ucxPort) {
  auto communicator = Communicator::initAndGet(listenAddress, ucxPort);
  const auto& queues = OutputQueueManager::instance();
  communicator->setHandshakeHandler(
      [queues](
          const std::shared_ptr<Endpoint>& endpoint,
          const void* data,
          size_t size) {
        ExchangeServer::onHandshake(
            Communicator::instance(), queues, endpoint, data, size);
      });
  exec::OutputTransportRegistry::global().insert(
      std::string{kWaveUcxTransport},
      exec::OutputTransportEntry::make<OutputQueueManager>(
          queues,
          [](int32_t operatorId,
             exec::DriverCtx* ctx,
             const std::shared_ptr<const core::PartitionedOutputNode>& node,
             bool /*eagerFlush*/,
             const std::shared_ptr<OutputQueueManager>& manager)
              -> std::unique_ptr<exec::Operator> {
            return std::make_unique<WavePartitionedOutput>(
                operatorId, ctx, node, manager);
          }),
      /*overwrite=*/true);
  exec::ExchangeTransportRegistry::global().insert(
      std::string{kWaveUcxTransport},
      exec::ExchangeTransportEntry::make<ExchangeClient>(
          [](const exec::ExchangeClientContext& context) {
            return std::make_shared<ExchangeClient>(
                context.taskId,
                context.destination,
                static_cast<int64_t>(context.maxExchangeBufferSize));
          },
          [](int32_t operatorId,
             exec::DriverCtx* ctx,
             const std::shared_ptr<const core::ExchangeNode>& node,
             const std::shared_ptr<ExchangeClient>& client)
              -> std::unique_ptr<exec::Operator> {
            return std::make_unique<WaveExchange>(
                operatorId, ctx, node, client);
          }),
      /*overwrite=*/true);
}

void unregisterWaveUcxTransport() {
  exec::OutputTransportRegistry::global().erase(std::string{kWaveUcxTransport});
  exec::ExchangeTransportRegistry::global().erase(
      std::string{kWaveUcxTransport});
}

} // namespace facebook::velox::wave::exchange
