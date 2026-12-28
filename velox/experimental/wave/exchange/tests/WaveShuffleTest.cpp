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

#include <cuda_runtime.h> // @manual
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <set>

#include <folly/container/F14Map.h>
#include <folly/executors/CPUThreadPoolExecutor.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/exec/Exchange.h"
#include "velox/exec/HashPartitionFunction.h"
#include "velox/exec/Task.h"
#include "velox/exec/tests/utils/AssertQueryBuilder.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/exec/tests/utils/Ports.h"
#include "velox/exec/tests/utils/QueryAssertions.h"
#include "velox/exec/tests/utils/TaskMonitor.h"
#include "velox/experimental/wave/exchange/WaveShuffle.h"
#include "velox/experimental/wave/exec/ToWave.h"

namespace facebook::velox::wave::exchange {
namespace {

// Runs the tasks. Never destroyed: joining its threads at static destruction
// races with the communicator's shutdown.
folly::CPUThreadPoolExecutor* executor() {
  static auto* pool = new folly::CPUThreadPoolExecutor(8);
  return pool;
}

class WaveShuffleTest : public exec::test::OperatorTestBase {
 protected:
  void SetUp() override {
    OperatorTestBase::SetUp();
    if (int device; cudaGetDevice(&device) != cudaSuccess) {
      GTEST_SKIP() << "No CUDA detected, skipping GPU test";
    }
    registerWave();
    static const uint16_t ucxPort = [] {
      uint16_t port;
      do {
        port = exec::test::Ports::findFreePort();
      } while (port <= kUcxPortOffset);
      registerWaveUcxTransport("127.0.0.1", port);
      return port;
    }();
    httpPort_ = ucxPort - kUcxPortOffset;
  }

  exec::Split remoteSplit(const std::string& taskId, int32_t destination) {
    return exec::Split(
        std::make_shared<exec::RemoteConnectorSplit>(fmt::format(
            "http://127.0.0.1:{}/v1/task/{}/results/{}",
            httpPort_,
            taskId,
            destination)));
  }

  std::shared_ptr<exec::Task> makeTask(
      const std::string& taskId,
      core::PlanFragment fragment,
      exec::Consumer consumer) {
    auto queryCtx = core::QueryCtx::create(
        executor(),
        core::QueryConfig(std::unordered_map<std::string, std::string>{}));
    return exec::Task::create(
        taskId,
        std::move(fragment),
        /*destination=*/0,
        std::move(queryCtx),
        exec::Task::ExecutionMode::kParallel,
        std::move(consumer));
  }

  static core::ShuffleOptions shuffleOptions() {
    return {.transportKind = std::string{kWaveUcxTransport}};
  }

  // Operator types of the first pipeline of 'task'.
  static std::vector<std::string> operatorTypes(exec::Task& task) {
    std::vector<std::string> types;
    const auto stats = task.taskStats();
    for (const auto& op : stats.pipelineStats[0].operatorStats) {
      types.push_back(op.operatorType);
    }
    return types;
  }

  std::vector<RowVectorPtr> makeBatches(int32_t numBatches, int32_t batchSize) {
    std::vector<RowVectorPtr> batches;
    for (int32_t i = 0; i < numBatches; ++i) {
      const int64_t base = i * batchSize;
      batches.push_back(makeRowVector(
          {"c0", "c1", "c2"},
          {makeFlatVector<int64_t>(
               batchSize, [&](auto row) { return base + row; }),
           makeFlatVector<std::string>(
               batchSize,
               [&](auto row) {
                 return fmt::format(
                     "string {} with some bytes", (base + row) * 3);
               }),
           makeFlatVector<double>(
               batchSize,
               [&](auto row) { return (base + row) * 0.5; },
               [](auto row) { return row % 11 == 0; })}));
    }
    return batches;
  }

  // The tasks of a shuffle and what each consumer received.
  struct ShuffleRun {
    std::shared_ptr<exec::Task> producer;
    std::vector<std::shared_ptr<exec::Task>> consumers;
    std::vector<std::vector<RowVectorPtr>> results;
  };

  // Runs 'producerPlan' and 'numConsumers' consumers that each read one
  // destination of it over UCX and filter on c0 >= 0. 'numBroadcast' > 0
  // tells a broadcast producer its number of destinations.
  ShuffleRun runShuffle(
      const std::string& name,
      const core::PlanFragment& producerPlan,
      const RowTypePtr& type,
      int32_t numConsumers,
      int32_t numBroadcast = 0) {
    ShuffleRun run;
    const auto producerId = fmt::format("{}_producer", name);
    run.producer = makeTask(producerId, producerPlan, nullptr);
    run.producer->start(1);
    if (numBroadcast > 0) {
      run.producer->updateOutputBuffers(numBroadcast, /*noMoreBuffers=*/true);
    }
    run.results.resize(numConsumers);
    auto resultsMutex = std::make_shared<std::mutex>();
    for (int32_t destination = 0; destination < numConsumers; ++destination) {
      core::PlanNodeId exchangeId;
      auto plan = exec::test::PlanBuilder()
                      .exchange(type, shuffleOptions())
                      .capturePlanNodeId(exchangeId)
                      .filter("c0 >= 0")
                      .planFragment();
      auto consumer = makeTask(
          fmt::format("{}_consumer_{}", name, destination),
          plan,
          [this, &run, resultsMutex, destination](
              RowVectorPtr batch, bool, ContinueFuture*) {
            if (batch != nullptr) {
              std::lock_guard<std::mutex> l(*resultsMutex);
              run.results[destination].push_back(
                  std::dynamic_pointer_cast<RowVector>(
                      BaseVector::copy(*batch, pool())));
            }
            return exec::BlockingReason::kNotBlocked;
          });
      consumer->start(1);
      consumer->addSplit(exchangeId, remoteSplit(producerId, destination));
      consumer->noMoreSplits(exchangeId);
      run.consumers.push_back(std::move(consumer));
    }
    for (auto& consumer : run.consumers) {
      EXPECT_TRUE(
          exec::test::TaskMonitor::waitForCompletion(*consumer, 60'000'000));
    }
    EXPECT_TRUE(
        exec::test::TaskMonitor::waitForCompletion(*run.producer, 60'000'000));
    return run;
  }

  // Checks that each consumer of 'run' got exactly the rows of 'expected'
  // that 'function' puts in its partition.
  void checkPartitions(
      const ShuffleRun& run,
      const RowVectorPtr& expected,
      core::PartitionFunction& function) {
    const auto numPartitions = static_cast<int32_t>(run.results.size());
    std::vector<uint32_t> partitions(expected->size());
    function.partition(*expected, partitions);
    std::vector<std::vector<vector_size_t>> rowsOf(numPartitions);
    for (vector_size_t row = 0; row < expected->size(); ++row) {
      rowsOf[partitions[row]].push_back(row);
    }
    checkRows(run, expected, rowsOf);
  }

  // Checks that consumer i of 'run' got exactly the rows 'rowsOf[i]' of
  // 'expected'.
  void checkRows(
      const ShuffleRun& run,
      const RowVectorPtr& expected,
      const std::vector<std::vector<vector_size_t>>& rowsOf) {
    for (int32_t partition = 0; partition < rowsOf.size(); ++partition) {
      SCOPED_TRACE(fmt::format("partition {}", partition));
      EXPECT_FALSE(rowsOf[partition].empty());
      auto indices = makeIndices(rowsOf[partition]);
      std::vector<VectorPtr> columns;
      for (const auto& column : expected->children()) {
        columns.push_back(
            BaseVector::wrapInDictionary(
                nullptr,
                indices,
                static_cast<vector_size_t>(rowsOf[partition].size()),
                column));
      }
      auto expectedPartition =
          makeRowVector(asRowType(expected->type())->names(), columns);
      EXPECT_TRUE(
          exec::test::assertEqualResults(
              {expectedPartition}, run.results[partition]));
    }
  }

  // The rows of 'batches' with c0 % 7 <> 3, computed on the CPU.
  RowVectorPtr filtered(const std::vector<RowVectorPtr>& batches) {
    return exec::test::AssertQueryBuilder(
               exec::test::PlanBuilder()
                   .values(batches)
                   .filter("c0 % 7 <> 3")
                   .planNode())
        .copyResults(pool());
  }

  uint16_t httpPort_{0};
};

// Rows go from a Wave producer to Wave consumers over UCX. Each consumer gets
// exactly the rows the CPU hash function puts in its partition.
TEST_F(WaveShuffleTest, hashShuffle) {
  constexpr int32_t kNumPartitions = 3;
  const auto batches = makeBatches(10, 1'000);
  const auto type = asRowType(batches[0]->type());
  auto producerPlan =
      exec::test::PlanBuilder()
          .values(batches)
          .filter("c0 % 7 <> 3")
          .partitionedOutput({"c0"}, kNumPartitions, {}, shuffleOptions())
          .planFragment();
  const auto run = runShuffle("wave_hash", producerPlan, type, kNumPartitions);
  exec::HashPartitionFunction function(false, kNumPartitions, type, {0});
  checkPartitions(run, filtered(batches), function);

  // Both ends ran on Wave: the Velox operators of the transport were replaced.
  EXPECT_THAT(operatorTypes(*run.producer), testing::ElementsAre("Wave"));
  EXPECT_THAT(
      operatorTypes(*run.consumers[0]),
      testing::ElementsAre("Wave", "CallbackSink"));
}

// Hive bucketing on a bigint and a varchar key, with buckets mapped to
// partitions, gives the partitions of the CPU's HivePartitionFunction, so
// that the output matches existing bucketed tables.
TEST_F(WaveShuffleTest, hiveBucketShuffle) {
  constexpr int32_t kNumPartitions = 3;
  const auto batches = makeBatches(10, 1'000);
  const auto type = asRowType(batches[0]->type());
  auto spec = std::make_shared<connector::hive::HivePartitionFunctionSpec>(
      8,
      std::vector<int>{0, 1, 2, 2, 1, 0, 0, 1},
      std::vector<column_index_t>{0, 1},
      std::vector<VectorPtr>{});
  auto producerPlan =
      exec::test::PlanBuilder()
          .values(batches)
          .filter("c0 % 7 <> 3")
          .partitionedOutput(
              {"c0", "c1"}, kNumPartitions, false, spec, {}, shuffleOptions())
          .planFragment();
  const auto run = runShuffle("wave_hive", producerPlan, type, kNumPartitions);
  auto function = spec->create(kNumPartitions, /*localExchange=*/false);
  checkPartitions(run, filtered(batches), *function);
  EXPECT_THAT(operatorTypes(*run.producer), testing::ElementsAre("Wave"));
}

// With replicateNullsAndAny, the rows with a null key and one other row go to
// every consumer, as from the CPU PartitionedOutput.
TEST_F(WaveShuffleTest, replicateNullsAndAny) {
  constexpr int32_t kNumPartitions = 13;
  const auto batches = makeBatches(10, 1'000);
  const auto type = asRowType(batches[0]->type());
  // Every 11th c2 is null, the first row of each batch among them. The filter
  // drops these first rows, so that the replicated row has a non-null key.
  const std::string filter = "c0 % 7 <> 3 AND c0 % 1000 <> 0";
  auto spec = std::make_shared<exec::HashPartitionFunctionSpec>(
      type, std::vector<column_index_t>{2});
  auto producerPlan =
      exec::test::PlanBuilder()
          .values(batches)
          .filter(filter)
          .partitionedOutput(
              {"c2"}, kNumPartitions, true, spec, {}, shuffleOptions())
          .planFragment();
  const auto run =
      runShuffle("wave_replicate", producerPlan, type, kNumPartitions);
  EXPECT_THAT(operatorTypes(*run.producer), testing::ElementsAre("Wave"));

  const auto expected =
      exec::test::AssertQueryBuilder(
          exec::test::PlanBuilder().values(batches).filter(filter).planNode())
          .copyResults(pool());
  std::vector<uint32_t> partitions(expected->size());
  spec->create(kNumPartitions, /*localExchange=*/false)
      ->partition(*expected, partitions);
  const auto& keys = expected->childAt(2);
  folly::F14FastMap<int64_t, vector_size_t> rowOfC0;
  const auto* c0 = expected->childAt(0)->as<SimpleVector<int64_t>>();
  for (vector_size_t row = 0; row < expected->size(); ++row) {
    rowOfC0[c0->valueAt(row)] = row;
  }
  // Which row the producer replicates depends on which batch reaches it
  // first. It is the row with a non-null key that a consumer outside its
  // partition got.
  std::set<vector_size_t> replicatedAny;
  for (int32_t partition = 0; partition < kNumPartitions; ++partition) {
    for (const auto& batch : run.results[partition]) {
      const auto* received = batch->childAt(0)->as<SimpleVector<int64_t>>();
      for (vector_size_t i = 0; i < batch->size(); ++i) {
        const auto row = rowOfC0.at(received->valueAt(i));
        if (!keys->isNullAt(row) && partitions[row] != partition) {
          replicatedAny.insert(row);
        }
      }
    }
  }
  ASSERT_EQ(replicatedAny.size(), 1);
  std::vector<std::vector<vector_size_t>> rowsOf(kNumPartitions);
  for (vector_size_t row = 0; row < expected->size(); ++row) {
    for (int32_t partition = 0; partition < kNumPartitions; ++partition) {
      if (replicatedAny.count(row) > 0 || keys->isNullAt(row) ||
          partitions[row] == partition) {
        rowsOf[partition].push_back(row);
      }
    }
  }
  checkRows(run, expected, rowsOf);
}

// If all keys are null, every consumer gets all rows. The copies of a batch do
// not fit in one append.
TEST_F(WaveShuffleTest, replicateAllRows) {
  constexpr int32_t kNumPartitions = 5;
  auto batches = makeBatches(3, 1'000);
  for (auto& batch : batches) {
    batch->childAt(2) = makeNullConstant(TypeKind::DOUBLE, batch->size());
  }
  const auto type = asRowType(batches[0]->type());
  auto spec = std::make_shared<exec::HashPartitionFunctionSpec>(
      type, std::vector<column_index_t>{2});
  auto producerPlan =
      exec::test::PlanBuilder()
          .values(batches)
          .filter("c0 % 7 <> 3")
          .partitionedOutput(
              {"c2"}, kNumPartitions, true, spec, {}, shuffleOptions())
          .planFragment();
  const auto run =
      runShuffle("wave_replicate_all", producerPlan, type, kNumPartitions);
  EXPECT_THAT(operatorTypes(*run.producer), testing::ElementsAre("Wave"));
  const auto expected = filtered(batches);
  for (int32_t partition = 0; partition < kNumPartitions; ++partition) {
    SCOPED_TRACE(fmt::format("partition {}", partition));
    EXPECT_TRUE(
        exec::test::assertEqualResults({expected}, run.results[partition]));
  }
}

// Constant columns of the producer's pipeline, also as a partitioning key,
// go to the consumers.
TEST_F(WaveShuffleTest, constantColumns) {
  constexpr int32_t kNumPartitions = 3;
  const auto batches = makeBatches(4, 1'000);
  const std::vector<std::string> projections = {
      "c0",
      "17::bigint as number",
      "c1",
      "'a string that is not inline' as string",
      "null::double as none"};
  const auto plan = [&] {
    return exec::test::PlanBuilder()
        .values(batches)
        .filter("c0 % 7 <> 3")
        .project(projections);
  };
  const auto type = plan().planNode()->outputType();
  auto producerPlan =
      plan()
          .partitionedOutput(
              {"number", "c0"}, kNumPartitions, {}, shuffleOptions())
          .planFragment();
  const auto run =
      runShuffle("wave_constant", producerPlan, type, kNumPartitions);
  EXPECT_THAT(operatorTypes(*run.producer), testing::ElementsAre("Wave"));
  const auto expected =
      exec::test::AssertQueryBuilder(plan().planNode()).copyResults(pool());
  exec::HashPartitionFunction function(false, kNumPartitions, type, {1, 0});
  checkPartitions(run, expected, function);
}

// Every consumer of a broadcast gets all rows.
TEST_F(WaveShuffleTest, broadcastShuffle) {
  constexpr int32_t kNumConsumers = 3;
  const auto batches = makeBatches(5, 1'000);
  const auto type = asRowType(batches[0]->type());
  auto producerPlan = exec::test::PlanBuilder()
                          .values(batches)
                          .filter("c0 % 7 <> 3")
                          .partitionedOutputBroadcast({}, shuffleOptions())
                          .planFragment();
  const auto run = runShuffle(
      "wave_broadcast", producerPlan, type, kNumConsumers, kNumConsumers);
  const auto expected = filtered(batches);
  for (int32_t consumer = 0; consumer < kNumConsumers; ++consumer) {
    SCOPED_TRACE(fmt::format("consumer {}", consumer));
    EXPECT_TRUE(
        exec::test::assertEqualResults({expected}, run.results[consumer]));
  }
  EXPECT_THAT(operatorTypes(*run.producer), testing::ElementsAre("Wave"));
}

// A consumer that cannot reach its producer fails instead of seeing the end
// of the data.
TEST_F(WaveShuffleTest, unreachableProducerFails) {
  uint16_t port;
  do {
    port = exec::test::Ports::findFreePort();
  } while (port <= kUcxPortOffset);
  ExchangeClient client("consumer", 0, 1 << 20);
  client.addRemoteTaskId(
      fmt::format(
          "http://127.0.0.1:{}/v1/task/missing/results/0",
          port - kUcxPortOffset));
  client.noMoreRemoteTasks();
  const auto drain = [&]() {
    for (;;) {
      bool atEnd = false;
      ContinueFuture future = ContinueFuture::makeEmpty();
      const auto page = client.queue()->next(atEnd, &future);
      if (atEnd) {
        return;
      }
      if (!page.has_value()) {
        ASSERT_TRUE(std::move(future).wait(std::chrono::seconds(30)));
      }
    }
  };
  VELOX_ASSERT_THROW(drain(), "Wave exchange");
}

TEST_F(WaveShuffleTest, metadataRoundTrip) {
  PageMetadata metadata;
  metadata.numRows = 123;
  metadata.bufferBytes = {4096, 100, 7};
  metadata.remainingBytes = {1 << 20};
  const auto bytes = metadata.serialize();
  const auto copy = PageMetadata::deserialize(bytes.data(), bytes.size());
  EXPECT_EQ(copy.numRows, 123);
  EXPECT_FALSE(copy.atEnd);
  EXPECT_EQ(copy.bufferBytes, metadata.bufferBytes);
  EXPECT_EQ(copy.remainingBytes, metadata.remainingBytes);
  VELOX_ASSERT_THROW(
      PageMetadata::deserialize(bytes.data(), bytes.size() - 1),
      "Wave exchange metadata size mismatch");
}

} // namespace
} // namespace facebook::velox::wave::exchange
