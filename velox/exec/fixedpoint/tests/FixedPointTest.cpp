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
#include <folly/String.h>
#include <folly/Synchronized.h>
#include <folly/container/F14Map.h>
#include <folly/coro/Sleep.h>
#include <folly/coro/Task.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/QueuedImmediateExecutor.h>
#include <folly/futures/SharedPromise.h>
#include <folly/json/json.h>
#include <folly/synchronization/Baton.h>
#include <gmock/gmock.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <thread>
#include <tuple>
#include <unordered_map>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/testutil/TempDirectoryPath.h"
#include "velox/common/testutil/TestValue.h"
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/core/FixedPointPlanNodes.h"
#include "velox/core/PlanFragment.h"
#include "velox/core/QueryCtx.h"
#include "velox/exec/Cursor.h"
#include "velox/exec/Exchange.h"
#include "velox/exec/ExchangeTransportRegistry.h"
#include "velox/exec/FileExchange.h"
#include "velox/exec/FileExchangeFormat.h"
#include "velox/exec/FileExchangeSink.h"
#include "velox/exec/FileExchangeSource.h"
#include "velox/exec/InMemoryExchangeClient.h"
#include "velox/exec/MaterializedOutputBufferManager.h"
#include "velox/exec/MemoryReclaimer.h"
#include "velox/exec/Operator.h"
#include "velox/exec/OperatorType.h"
#include "velox/exec/OutputTransportRegistry.h"
#include "velox/exec/PartitionFunction.h"
#include "velox/exec/PlanNodeStats.h"
#include "velox/exec/Split.h"
#include "velox/exec/Task.h"
#include "velox/exec/fixedpoint/FixedPointLoop.h"
#include "velox/exec/fixedpoint/FixedPointStatNames.h"
#include "velox/exec/fixedpoint/FixedPointVerdicts.h"
#include "velox/exec/tests/utils/AssertQueryBuilder.h"
#include "velox/exec/tests/utils/HiveConnectorTestBase.h"
#include "velox/exec/tests/utils/LocalExchangeSource.h"
#include "velox/exec/tests/utils/LocalFixedPoint.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/exec/tests/utils/TaskMonitor.h"
#include "velox/exec/tests/utils/TestIndexStorageConnector.h"
#include "velox/type/Filter.h"

namespace facebook::velox::exec {
namespace {

using core::ConvergenceConfig;
using core::FixedPointNode;
using core::HashTableStateDeclaration;
using core::PlanNodePtr;
using core::StateDeclarationPtr;
using core::VectorStateDeclaration;
using exec::test::AssertQueryBuilder;
using exec::test::LocalFixedPoint;
using exec::test::PlanBuilder;

// Appends the rows of 'result' to 'rows' as (col0, col1) BIGINT pairs.
void appendRows(
    const RowVector& result,
    std::vector<std::pair<int64_t, int64_t>>& rows) {
  auto first = result.childAt(0)->as<SimpleVector<int64_t>>();
  auto second = result.childAt(1)->as<SimpleVector<int64_t>>();
  for (vector_size_t i = 0; i < result.size(); ++i) {
    rows.emplace_back(first->valueAt(i), second->valueAt(i));
  }
}

std::vector<std::pair<int64_t, int64_t>> readRows(TaskCursor& cursor) {
  std::vector<std::pair<int64_t, int64_t>> rows;
  while (cursor.moveNext()) {
    appendRows(*cursor.current(), rows);
  }
  return rows;
}

// Partitions rows by the first (BIGINT) column modulo the partition count.
// Unlike hash partitioning, this pins a key to a known partition, so a test can
// guarantee balanced, non-empty shards (key k -> worker k % numWorkers).
class ModuloPartitionFunction : public core::PartitionFunction {
 public:
  explicit ModuloPartitionFunction(int numPartitions)
      : numPartitions_{numPartitions} {}

  std::optional<uint32_t> partition(
      const RowVector& input,
      std::vector<uint32_t>& partitions) override {
    auto keys = input.childAt(0)->as<SimpleVector<int64_t>>();
    partitions.resize(input.size());
    for (vector_size_t i = 0; i < input.size(); ++i) {
      const auto key = keys->valueAt(i);
      partitions[i] = static_cast<uint32_t>(
          ((key % numPartitions_) + numPartitions_) % numPartitions_);
    }
    return std::nullopt;
  }

 private:
  const int numPartitions_;
};

class ModuloPartitionFunctionSpec : public core::PartitionFunctionSpec {
 public:
  std::unique_ptr<core::PartitionFunction> create(
      int numPartitions,
      bool /*localExchange*/) const override {
    return std::make_unique<ModuloPartitionFunction>(numPartitions);
  }

  std::string toString() const override {
    return "modulo";
  }

  folly::dynamic serialize() const override {
    folly::dynamic obj = folly::dynamic::object;
    obj["name"] = "ModuloPartitionFunctionSpec";
    return obj;
  }

  static core::PartitionFunctionSpecPtr deserialize(
      const folly::dynamic& /*obj*/,
      void* /*context*/) {
    return std::make_shared<ModuloPartitionFunctionSpec>();
  }
};

// Returns the id of the Exchange through which an initial plan of the fixed
// point 'node' reads its upstream.
core::PlanNodeId initialExchangeId(const core::PlanNodePtr& node) {
  for (const auto& declaration :
       node->as<FixedPointNode>()->stateDeclarations()) {
    if (declaration->initialPlan() == nullptr) {
      continue;
    }
    if (const auto* exchange = core::PlanNode::findFirstNode(
            declaration->initialPlan().get(),
            [](const core::PlanNode* planNode) {
              return planNode->is<core::ExchangeNode>();
            })) {
      return exchange->id();
    }
  }
  VELOX_FAIL("No initial plan of the fixed point reads through an Exchange");
}

// Polls 'done' until it returns true, and fails with 'timeoutMessage' after 10
// seconds.
void waitUntil(
    const std::function<bool()>& done,
    std::string_view timeoutMessage) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (!done()) {
    VELOX_CHECK(
        std::chrono::steady_clock::now() < deadline, "{}", timeoutMessage);
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
}

// How a fixed point's shuffles move data.  Every test runs with each, except
// where a test returns early for a transport it does not apply to.
enum class Shuffle {
  // Consumers read live producer tasks.
  kStreaming,
  // Producers write their partitions to files, which consumers read once the
  // producer has committed them.
  kMaterialized,
};

// The file exchanges of a test's materialized shuffles. Stands in for the
// coordinator, which owns each exchange as a shuffle service requires: it
// creates the exchange and hands its output transport options to every
// producer, then collects every producer's commit, finishes the exchange and
// hands each consumer its partition's splits. Callers name an exchange by its
// directory.
class MaterializedExchanges {
 public:
  // Returns the output transport options of the exchange at 'directory', which
  // the first call creates.
  std::string outputOptions(
      const std::string& directory,
      int32_t numPartitions) {
    auto locked = exchanges_.wlock();
    auto& owned = (*locked)[directory];
    if (!owned.exchange) {
      owned.exchange = std::make_unique<FileExchange>(
          directory, numPartitions, /*sorted=*/false);
    }
    return owned.exchange->outputOptions();
  }

  // Returns the splits of 'partition' of the exchange at 'directory', which
  // the first call finishes with 'commits'.
  std::vector<std::string> finish(
      const std::string& directory,
      const std::vector<CommittedExchangeOutput>& commits,
      int32_t partition) {
    auto locked = exchanges_.wlock();
    auto& owned = locked->at(directory);
    if (!owned.splits) {
      owned.splits = owned.exchange->finish(commits);
    }
    return owned.splits->at(partition);
  }

  // Where a stage of a step writes: the directory of its exchange, and the
  // number of partitions of its output.
  struct Exchange {
    std::string directory;
    int32_t numPartitions;
  };

  // Resolves to 'producers', each with the output transport options of the
  // exchange of its stage in 'exchanges'.
  folly::coro::Task<folly::F14FastMap<int32_t, FixedPointOptions::Producer>>
  producers(
      folly::SemiFuture<folly::F14FastMap<int32_t, FixedPointOptions::Producer>>
          producers,
      folly::F14FastMap<int32_t, Exchange> exchanges) {
    auto named = co_await std::move(producers);
    for (auto& [id, producer] : named) {
      const auto& exchange = exchanges.at(id);
      producer.outputTransportOptions =
          outputOptions(exchange.directory, exchange.numPartitions);
    }
    co_return named;
  }

  // Returns the splits through which a consumer reads 'partition' of the
  // exchange at 'directory', which the tasks 'taskIds' write. Waits for every
  // task to commit. Fails once 'cancel' is requested.
  folly::coro::Task<FixedPointOptions::InputSplits> splits(
      std::shared_ptr<MaterializedOutputBufferManager> outputs,
      std::string directory,
      std::vector<std::string> taskIds,
      int32_t partition,
      folly::CancellationToken cancel) {
    std::vector<CommittedExchangeOutput> commits;
    for (const auto& taskId : taskIds) {
      while (true) {
        if (auto locations = outputs->outputLocations(taskId)) {
          commits.push_back({std::move(*locations)});
          break;
        }
        VELOX_CHECK(
            !cancel.isCancellationRequested(),
            "Stopped waiting for the output of task: {}",
            taskId);
        co_await folly::coro::sleep(std::chrono::milliseconds(1));
      }
    }
    FixedPointOptions::InputSplits splits;
    for (const auto& split : finish(directory, commits, partition)) {
      splits.push_back(std::make_shared<exec::RemoteConnectorSplit>(split));
    }
    co_return splits;
  }

 private:
  // An exchange and, once it is finished, the splits of each partition.
  struct Owned {
    std::unique_ptr<FileExchange> exchange;
    std::optional<std::vector<std::vector<std::string>>> splits;
  };

  // The exchanges, by directory.
  folly::Synchronized<folly::F14FastMap<std::string, Owned>> exchanges_;
};

class FixedPointTest : public exec::test::HiveConnectorTestBase,
                       public testing::WithParamInterface<Shuffle> {
 protected:
  void SetUp() override {
    HiveConnectorTestBase::SetUp();
    // runWorkers gives each worker its own copy of the plan, through serde.
    Type::registerSerDe();
    common::Filter::registerSerDe();
    connector::hive::HiveConnector::registerSerDe();
    core::PlanNode::registerSerDe();
    core::ITypedExpr::registerSerDe();
    exec::registerPartitionFunctionSerDe();
    DeserializationWithContextRegistryForSharedPtr().Register(
        "ModuloPartitionFunctionSpec",
        ModuloPartitionFunctionSpec::deserialize);
    // Route local:// task ids to the in-process exchange source so
    // PartitionedOutput -> Exchange works without networking.
    exec::ExchangeSource::factories().clear();
    exec::ExchangeSource::registerFactory(
        exec::test::createLocalExchangeSource);
    exec::ExchangeSource::registerFactory(
        FileExchangeSourceFactory::toFactory());
    if (isMaterializedShuffle()) {
      // Each test registers its own output buffers: task ids repeat across
      // tests, and a consumer must find only this test's output.
      // Materialized output is read through the generic exchange client.
      materializedOutputs_ = std::make_shared<MaterializedOutputBufferManager>(
          FileExchangeSink::create, 64L << 20);
      OutputTransportRegistry::global().insert(
          std::string(core::TransportKind::kMaterialized),
          materializedOutputs_->transportEntry(),
          /*overwrite=*/true);
      ExchangeTransportRegistry::global().insert(
          std::string(core::TransportKind::kMaterialized),
          InMemoryExchangeClient::makeDefaultTransportEntry(),
          /*overwrite=*/true);
    }
    options_ = makeLocalOptions(
        LocalFixedPoint::singleWorker(),
        [](int32_t worker) { return fmt::format("local://w{}", worker); });
  }

  bool isStreamingShuffle() const {
    return GetParam() == Shuffle::kStreaming;
  }

  bool isMaterializedShuffle() const {
    return GetParam() == Shuffle::kMaterialized;
  }

  // Returns the output transport options of a task that runs 'plan': an
  // exchange of its own when its output is materialized.
  std::string outputTransportOptions(const core::PlanNode& plan) {
    const auto* output = plan.as<core::PartitionedOutputNode>();
    if (output == nullptr ||
        output->transportKind() != core::TransportKind::kMaterialized) {
      return "";
    }
    auto directory = fmt::format(
        "{}/output-{}", exchangeDir_->getPath(), outputDirectories_.size());
    auto options = materializedExchanges_->outputOptions(
        directory, output->numPartitions());
    outputDirectories_.emplace(options, std::move(directory));
    return options;
  }

  // Returns a PlanBuilder whose shuffles use this test's transport.
  PlanBuilder planBuilder() const {
    PlanBuilder builder;
    if (isMaterializedShuffle()) {
      builder.setShuffleOptions({
          .transportKind = std::string(core::TransportKind::kMaterialized),
          // Materialized output is CompactRow row groups.
          .serdeKind = "CompactRow",
      });
    }
    return builder;
  }

  // Returns the directory of the exchange of 'planNodeId' in 'iteration' of a
  // loop at 'nesting', as a coordinator creates one per step: under
  // 'directory', named after worker 0's task id, then the loop's nesting and
  // the iteration.
  static std::string stepExchangeDirectory(
      const std::string& directory,
      const std::string& workerZeroTaskId,
      const std::vector<FixedPointOptions::NestingStep>& nesting,
      int32_t iteration,
      const std::string& planNodeId) {
    return fmt::format(
        "{}/{}{}/it{}/{}",
        directory,
        folly::uriEscape<std::string>(workerZeroTaskId),
        LocalFixedPoint::nestingSuffix(nesting),
        iteration,
        planNodeId);
  }

  // Returns the splits through which a consumer reads 'partition' of 'task's
  // output: the live task, or the files it committed. Waits for a
  // materialized output's task to finish, rethrows its error, and finishes its
  // exchange the first time.
  std::vector<exec::Split> outputSplits(
      const exec::TaskPtr& task,
      int32_t partition) {
    if (isStreamingShuffle()) {
      return {remoteSplit(task)};
    }
    task->taskCompletionFuture().wait();
    if (auto error = task->error()) {
      std::rethrow_exception(error);
    }
    auto locations = materializedOutputs_->outputLocations(task->taskId());
    VELOX_CHECK(
        locations.has_value(), "Task did not commit: {}", task->taskId());
    std::vector<exec::Split> splits;
    for (const auto& split : materializedExchanges_->finish(
             outputDirectories_.at(task->planFragment().outputTransportOptions),
             {{std::move(*locations)}},
             partition)) {
      splits.emplace_back(std::make_shared<exec::RemoteConnectorSplit>(split));
    }
    return splits;
  }

  // FixedPointOptions naming sub-tasks in the in-process "local://" scheme,
  // whose worker d has the task id 'workerTaskId(d)' and whose loops run on as
  // many workers as 'loopWorkers' gives, and whose producers write and
  // consumers read through this test's transport.
  FixedPointOptions makeLocalOptions(
      const LocalFixedPoint::LoopWorkers& loopWorkers,
      std::function<std::string(int32_t worker)> workerTaskId) {
    auto options = LocalFixedPoint::options(loopWorkers, workerTaskId);
    if (isStreamingShuffle()) {
      return options;
    }
    // Each output of each iteration writes into an exchange of its own. The
    // bodies of these tests merge no shuffle, so no exchange is sorted.
    options.prepareStep = [prepareStep = options.prepareStep,
                           workerTaskId,
                           exchanges = materializedExchanges_,
                           executor = pollExecutor_,
                           directory = exchangeDir_->getPath()](
                              const FixedPointOptions::LoopAddress& self,
                              int32_t iteration,
                              const core::MultiStagePlan& plan,
                              const std::vector<int32_t>& producerStageIds,
                              folly::CancellationToken cancel) {
      folly::F14FastMap<int32_t, MaterializedExchanges::Exchange> stepExchanges;
      for (const auto id : producerStageIds) {
        const auto& output =
            *plan.stage(id).plan->as<core::PartitionedOutputNode>();
        stepExchanges[id] = {
            .directory = stepExchangeDirectory(
                directory,
                workerTaskId(0),
                self.nesting,
                iteration,
                output.id()),
            .numPartitions = output.numPartitions(),
        };
      }
      return folly::coro::co_withExecutor(
                 executor.get(),
                 exchanges->producers(
                     prepareStep(
                         self, iteration, plan, producerStageIds, cancel),
                     std::move(stepExchanges)))
          .start();
    };
    options.inputSplits = [loopWorkers,
                           workerTaskId,
                           exchanges = materializedExchanges_,
                           outputs = materializedOutputs_,
                           executor = pollExecutor_,
                           directory = exchangeDir_->getPath()](
                              const FixedPointOptions::LoopAddress& self,
                              int32_t iteration,
                              const core::Stage& producer,
                              folly::CancellationToken cancel) {
      const auto& output = *producer.plan->as<core::PartitionedOutputNode>();
      std::vector<std::string> taskIds;
      const auto numProducers = producer.numTasks(loopWorkers(self));
      for (int32_t worker = 0; worker < numProducers; ++worker) {
        taskIds.push_back(
            LocalFixedPoint::producerTaskId(
                workerTaskId(worker),
                {{worker, self.nesting}, iteration, output.id()}));
      }
      return folly::coro::co_withExecutor(
                 executor.get(),
                 exchanges->splits(
                     outputs,
                     stepExchangeDirectory(
                         directory,
                         workerTaskId(0),
                         self.nesting,
                         iteration,
                         output.id()),
                     std::move(taskIds),
                     MaterializedOutputBufferManager::consumerPartition(
                         output, self.worker),
                     std::move(cancel)))
          .start();
    };
    return options;
  }

  // The base TearDown drains the executor it owns before checking for leaked
  // memory; drain the one the tasks here run on as well, since exchange and
  // scan work queued on it can still hold task memory after the tasks are gone.
  void TearDown() override {
    exec::test::TaskMonitor::waitForAllTasksDeleted();
    cpuExecutor_->join();
    HiveConnectorTestBase::TearDown();
  }

  // Number of top-level worker tasks for the fixed point in 'node': the
  // partition count of the first plan of whichever chain shuffles -- the body,
  // or the convergence sequence when the body stays local -- or 1 when neither
  // does.
  static int32_t numWorkersOf(const core::PlanNodePtr& node) {
    return core::PlanNode::findFirstNode<FixedPointNode>(node.get())
        ->numWorkers();
  }

  // FixedPointOptions naming sub-tasks in the in-process "local://" scheme;
  // see makeLocalOptions().
  const FixedPointOptions& localOptions() const {
    return options_;
  }

  // A publishVerdict hook that drops the verdict.
  static auto noOpPublishVerdict() {
    return [](const FixedPointOptions::LoopAddress& /*workerZero*/,
              int32_t /*iteration*/,
              bool /*converged*/) {};
  }

  // An awaitVerdict hook that always receives "converged".
  static auto alwaysTrueAwaitVerdict() {
    return [](const FixedPointOptions::LoopAddress& /*workerZero*/,
              int32_t /*iteration*/,
              const folly::CancellationToken& /*cancel*/) {
      return folly::makeSemiFuture(true);
    };
  }

  // A one-row vector of two BIGINT columns, (key, val) unless 'names' says
  // otherwise.
  RowVectorPtr makeKeyValueRow(
      int64_t key,
      int64_t val,
      const std::vector<std::string>& names = {"key", "val"}) {
    return makeRowVector(
        names,
        {
            makeFlatVector<int64_t>({key}),
            makeFlatVector<int64_t>({val}),
        });
  }

  // A recursive CTE: the vertices reachable from vertex 1 over the edges 1->2,
  // 2->3, 2->5, 3->4 and 4->6, with their depths, (id, depth). The state
  // 'result' accumulates every iteration's frontier and is also the frontier
  // the next iteration reads. 'convergence' decides when it stops.
  core::PlanNodePtr reachableFromOne(
      PlanBuilder& builder,
      ConvergenceConfig convergence) {
    auto schema = ROW({"id", "depth"}, BIGINT());
    auto edges = makeRowVector(
        {"src", "dst"},
        {makeFlatVector<int64_t>({1, 2, 2, 3, 4}),
         makeFlatVector<int64_t>({2, 3, 5, 4, 6})});
    return builder.newPlan()
        .fixedPoint(
            std::make_shared<VectorStateDeclaration>(
                "result",
                schema,
                builder.newPlan()
                    .values(makeKeyValueRow(1, 0, schema->names()))
                    .planNode(),
                /*append=*/true),
            builder.newPlan()
                .stateSource("result", schema)
                .hashJoin(
                    "id = src",
                    builder.newPlan().values(edges).planNode(),
                    {"dst", "depth"})
                .project({"dst AS id", "depth + 1 AS depth"}),
            std::move(convergence),
            /*outputStateEntry=*/"result")
        .planNode();
  }

  // Convergence with one verdict for every worker: each driver of each worker
  // aggregates its share of state "values", and worker 0 sums the results as
  // 'total' and stops the loop when 'condition' holds.
  //
  // @param builder Builder whose newPlan() builds the plans, so their node ids
  // are unique within the enclosing plan.
  // @param schema The schema of state "values".
  // @param partial An aggregate over a driver's rows of "values" that produces
  // one BIGINT, e.g. "sum(val)" or "count(*)".
  // @param condition A boolean expression over 'total', e.g. "total >= 16".
  static ConvergenceConfig sumVerdict(
      const PlanBuilder& builder,
      const RowTypePtr& schema,
      std::string_view partial,
      std::string_view condition) {
    return ConvergenceConfig::globalVerdict(
        {builder.newPlan()
             .stateSource("values", schema)
             .singleAggregation({}, {std::string(partial)})
             .gather()
             .planNode()},
        builder.newPlan()
            .exchange(ROW("a0", BIGINT()))
            .singleAggregation({}, {"sum(a0) AS total"})
            .project({std::string(condition)})
            .planNode(),
        /*maxIterations=*/100);
  }

  // A single-worker, non-shuffling fixed point: seed val=0, increment each
  // iteration, converge at val=3.  For tests about the Task contract rather
  // than about a particular plan shape.
  core::PlanNodePtr countingNode() {
    return countingNodeTo(/*target=*/3, /*maxIterations=*/100);
  }

  // Same, but converges at val='target', after 'target' iterations, unless
  // 'maxIterations' runs out first.
  core::PlanNodePtr countingNodeTo(int64_t target, int32_t maxIterations) {
    return countingNodeWith(
        "val + 1", fmt::format("val >= {}", target), maxIterations);
  }

  // Same, but each iteration sets val to 'nextVal', and the loop converges once
  // 'converged' holds; both are expressions over key and val.
  core::PlanNodePtr countingNodeWith(
      std::string_view nextVal,
      std::string_view converged,
      int32_t maxIterations) {
    auto schema = ROW({"key", "val"}, BIGINT());
    auto builder = planBuilder();
    auto seed = makeKeyValueRow(0, 0);

    return builder.newPlan()
        .fixedPoint(
            std::make_shared<VectorStateDeclaration>(
                "values", schema, builder.newPlan().values(seed).planNode()),
            builder.newPlan()
                .stateSource("values", schema)
                .project(
                    {"key AS next_key",
                     fmt::format("{} AS next_val", nextVal)}),
            ConvergenceConfig::converging(
                builder.newPlan()
                    .stateSource("values", schema)
                    .project({fmt::format("{} AS converged", converged)})
                    .planNode(),
                maxIterations),
            /*outputStateEntry=*/"values")
        .planNode();
  }

  // A fixed point whose initial plan reads state "values" through an Exchange,
  // and whose body passes the state through for one iteration.  Stores the
  // Exchange's id in 'exchangeId', for the test to add remote splits to.
  static core::PlanNodePtr exchangeSeededNode(core::PlanNodeId& exchangeId) {
    auto schema = ROW({"key", "val"}, BIGINT());
    PlanBuilder builder;
    return builder.newPlan()
        .fixedPoint(
            std::make_shared<VectorStateDeclaration>(
                "values",
                schema,
                builder.newPlan()
                    .exchange(schema)
                    .capturePlanNodeId(exchangeId)
                    .planNode()),
            builder.newPlan().stateSource("values", schema),
            ConvergenceConfig::withMaxIterations(1))
        .planNode();
  }

  // A single-worker fixed point to nest in a plan built with 'builder'.  It
  // counts ival up to 3 in three iterations and emits {(0, 3)} as (ikey, ival).
  core::PlanNodePtr innerCountingNode(const PlanBuilder& builder) {
    auto schema = ROW({"ikey", "ival"}, BIGINT());
    auto seed = makeKeyValueRow(0, 0, schema->names());
    return builder.newPlan()
        .fixedPoint(
            std::make_shared<VectorStateDeclaration>(
                "inner", schema, builder.newPlan().values(seed).planNode()),
            builder.newPlan()
                .stateSource("inner", schema)
                .project({"ikey", "ival + 1 AS ival"}),
            ConvergenceConfig::converging(
                builder.newPlan()
                    .stateSource("inner", schema)
                    .project({"ival >= 3 AS converged"})
                    .planNode(),
                100),
            /*outputStateEntry=*/"inner")
        .planNode();
  }

  // A single-worker fixed point whose body runs innerCountingNode() on the
  // build side of its join.  Each outer iteration adds the inner loop's 3 to
  // val, reaching 3 then 6 in two iterations, and emits {(0, 6)}.
  core::PlanNodePtr nestedCountingNode() {
    auto schema = ROW({"key", "val"}, BIGINT());
    auto builder = planBuilder();
    auto seed = makeKeyValueRow(0, 0);
    return builder.newPlan()
        .fixedPoint(
            std::make_shared<VectorStateDeclaration>(
                "outer", schema, builder.newPlan().values(seed).planNode()),
            builder.newPlan()
                .stateSource("outer", schema)
                .hashJoin(
                    "key = ikey",
                    innerCountingNode(builder),
                    {"key", "val", "ival"})
                .project({"key", "val + ival AS val"}),
            ConvergenceConfig::converging(
                builder.newPlan()
                    .stateSource("outer", schema)
                    .project({"val >= 6 AS converged"})
                    .planNode(),
                100),
            /*outputStateEntry=*/"outer")
        .planNode();
  }

  // Creates the task 'node' runs as, named after 'label'.  'options' defaults
  // to the in-process coordinator hooks, and 'executor', the query executor, to
  // cpuExecutor_.
  exec::TaskPtr makeTask(
      const core::PlanNodePtr& node,
      exec::Task::ExecutionMode mode,
      const std::string& label,
      const FixedPointOptions* options = nullptr,
      folly::Executor* executor = nullptr) {
    auto queryCtx = core::QueryCtx::create(
        executor != nullptr ? executor : cpuExecutor_.get());
    core::PlanFragment fragment{node};
    fragment.outputTransportOptions = outputTransportOptions(*node);
    return exec::Task::create(
        fmt::format("local://fixedpoint-{}-{}", label, queryCtx->queryId()),
        std::move(fragment),
        /*destination=*/0,
        queryCtx,
        mode,
        // A parallel task delivers its rows to a consumer; these tests read
        // the task's state and statistics instead.
        mode == exec::Task::ExecutionMode::kParallel
            ? exec::Consumer{[](RowVectorPtr, bool, ContinueFuture*) {
                return exec::BlockingReason::kNotBlocked;
              }}
            : exec::Consumer{},
        /*memoryArbitrationPriority=*/0,
        /*spillDiskOpts=*/std::nullopt,
        /*onError=*/nullptr,
        /*onObserved=*/nullptr,
        options != nullptr ? options : &localOptions());
  }

  // Wraps an executor and hands each function added to it, with the wrapped
  // executor, to a callback, which decides how to run it.
  class InterceptingExecutor : public folly::Executor {
   public:
    InterceptingExecutor(
        folly::Executor* executor,
        std::function<void(folly::Func, folly::Executor&)> onAdd)
        : executor_(executor), onAdd_(std::move(onAdd)) {}

    void add(folly::Func func) override {
      onAdd_(std::move(func), *executor_);
    }

   private:
    folly::Executor* const executor_;
    const std::function<void(folly::Func, folly::Executor&)> onAdd_;
  };

  // Runs 'task' until it ends: drains it in serial mode, or starts it and waits
  // for it in parallel mode.
  // Runs 'task' to completion. Throws the task's error if it fails. Checks
  // the contract a coordinator depends on: the task reaches a terminal state
  // when the loop is done. Nothing else moves a fixed point off kRunning -- it
  // has no drivers -- so without it taskCompletionFuture() would never resolve.
  static void runToEnd(exec::Task& task) {
    if (task.executionMode() == exec::Task::ExecutionMode::kSerial) {
      while (task.next() != nullptr) {
      }
      EXPECT_TRUE(task.taskCompletionFuture().isReady());
    } else {
      task.start(/*maxDrivers=*/1);
      task.taskCompletionFuture().wait();
      if (auto error = task.error()) {
        std::rethrow_exception(error);
      }
    }
    EXPECT_EQ(task.state(), exec::TaskState::kFinished);
  }

  // Starts a task running 'plan', a producer whose partitioned output a fixed
  // point's initial plan reads through an Exchange.
  exec::TaskPtr startUpstreamTask(
      const PlanBuilder& plan,
      const std::shared_ptr<core::QueryCtx>& queryCtx) {
    core::PlanFragment fragment{plan.planNode()};
    fragment.outputTransportOptions = outputTransportOptions(*plan.planNode());
    auto task = exec::Task::create(
        fmt::format(
            "local://fixedpoint-upstream-{}-{}",
            queryCtx->queryId(),
            numUpstreamTasks_++),
        std::move(fragment),
        /*destination=*/0,
        queryCtx,
        exec::Task::ExecutionMode::kParallel);
    task->start(/*maxDrivers=*/1);
    return task;
  }

  // Starts an upstream task of one row, in a query of its own.
  exec::TaskPtr startOneRowUpstream() {
    return startUpstreamTask(
        PlanBuilder().values({makeKeyValueRow(0, 0)}).gather(),
        core::QueryCtx::create(cpuExecutor_.get()));
  }

  // One worker's result: its shard rows, the number of iterations its loop
  // ran (read from the worker's FixedPointLoop) and its task's stats.
  struct WorkerRun {
    std::vector<std::pair<int64_t, int64_t>> rows;
    int64_t iterations;
    TaskStats taskStats;
  };

  // Drives a fixed point as N peer top-level worker tasks, the way a
  // coordinator launches shuffle fragments.  As in a distributed run, every
  // worker gets its own copy of 'plan', through serde, and reads its own input
  // from its splits.  N is taken from the plan's first shuffle.  Every worker
  // reads every worker, including itself.  If 'upstreamPlan' is set, the
  // coordinator also launches an upstream producer task and adds a remote split
  // for it to each worker's initial-plan Exchange, so the worker's initial plan
  // receives its shard via shuffle.  If 'initSplitsFor' is set, the coordinator
  // assigns worker d the source splits it returns (e.g. a TableScan's file
  // split) — its initial plan reads its shard from them.  Workers run
  // concurrently (each on its own thread) and rendezvous through the shuffle.
  // Returns each worker's shard rows and iteration count.
  //
  // 'workers' overrides the worker count the plan implies, for a loop that no
  // body shuffle gives a width.  'customize', if set, changes the run's
  // options, which name each worker by its task id, before the run adds
  // verdict hooks where none are set.  'queryConfig' configures the query the
  // workers run in.
  std::vector<WorkerRun> runWorkers(
      const core::PlanNodePtr& plan,
      exec::Task::ExecutionMode mode,
      const PlanBuilder* upstreamPlan = nullptr,
      const std::function<std::vector<std::pair<core::PlanNodeId, exec::Split>>(
          int32_t)>& initSplitsFor = nullptr,
      std::optional<int32_t> workers = std::nullopt,
      const std::function<void(FixedPointOptions&)>& customize = nullptr,
      std::unordered_map<std::string, std::string> queryConfig = {}) {
    const int32_t numWorkers = workers.value_or(numWorkersOf(plan));
    // A query id of its own keeps each run's task ids, and so its files,
    // apart from an earlier run's in the same test.
    auto queryCtx = core::QueryCtx::Builder()
                        .executor(cpuExecutor_.get())
                        .queryId(fmt::format("run{}", numWorkerRuns_++))
                        .queryConfig(core::QueryConfig{std::move(queryConfig)})
                        .build();

    // Upstream producer task feeding the workers' initial plans.  Its
    // partitioned output is read (by partition = worker destination) by each
    // worker's initial-plan Exchange.  The coordinator names the upstream task
    // (the operator cannot); workers learn it from the remote splits added
    // below.  "local://" routes it to the in-process exchange source.
    exec::TaskPtr upstream;
    if (upstreamPlan != nullptr) {
      upstream = startUpstreamTask(*upstreamPlan, queryCtx);
    }

    auto runOptions = makeLocalOptions(
        LocalFixedPoint::loopWorkers(numWorkers, plan),
        [queryId = queryCtx->queryId()](int32_t worker) {
          return workerTaskId(queryId, worker);
        });
    if (customize != nullptr) {
      customize(runOptions);
    }
    const auto options = withVerdictHooks(runOptions);

    std::vector<Worker> workerList;
    workerList.reserve(numWorkers);
    const auto serializedPlan = plan->serialize();
    for (int32_t d = 0; d < numWorkers; ++d) {
      workerList.push_back(
          makeWorker(serializedPlan, d, mode, queryCtx, options));
    }
    startWorkers(plan, workerList, mode, upstream, initSplitsFor);
    auto perWorker = readWorkers(workerList);

    // All workers have finished Phase 1, so the upstream's partitions are
    // drained; let it complete and surface any error.
    if (upstream != nullptr) {
      auto future = upstream->taskCompletionFuture();
      std::move(future).wait();
      if (auto error = upstream->error()) {
        std::rethrow_exception(error);
      }
    }

    std::vector<WorkerRun> results;
    results.reserve(numWorkers);
    for (int32_t d = 0; d < numWorkers; ++d) {
      auto* fixedPoint = workerList[d].task->fixedPoint();
      VELOX_CHECK_NOT_NULL(fixedPoint, "Worker task has no FixedPointLoop");
      results.push_back(
          {std::move(perWorker[d]),
           fixedPoint->iterations(),
           workerList[d].task->taskStats()});
    }
    return results;
  }

  // Returns 'baseOptions' with verdict hooks, where it has none, that carry
  // each loop's verdict from worker 0 to its peers, keyed by worker 0's
  // address.
  static FixedPointOptions withVerdictHooks(
      const FixedPointOptions& baseOptions) {
    auto options = baseOptions;
    auto verdicts = std::make_shared<folly::Synchronized<
        folly::F14NodeMap<std::string, folly::SharedPromise<bool>>>>();
    auto verdictKey = [](const FixedPointOptions::LoopAddress& workerZero,
                         int32_t iteration) {
      return fmt::format(
          "{}{}#{}",
          workerZero.worker,
          LocalFixedPoint::nestingSuffix(workerZero.nesting),
          iteration);
    };
    if (!options.publishVerdict) {
      options.publishVerdict =
          [verdicts, verdictKey](
              const FixedPointOptions::LoopAddress& workerZero,
              int32_t iteration,
              bool converged) {
            (*verdicts->wlock())[verdictKey(workerZero, iteration)].setValue(
                converged);
          };
    }
    if (!options.awaitVerdict) {
      options.awaitVerdict =
          [verdicts, verdictKey](
              const FixedPointOptions::LoopAddress& workerZero,
              int32_t iteration,
              const folly::CancellationToken& /*cancel*/) {
            return (*verdicts->wlock())[verdictKey(workerZero, iteration)]
                .getSemiFuture();
          };
    }
    return options;
  }

  // One worker of runWorkers(): its task, and the cursor that reads its rows.
  struct Worker {
    exec::TaskPtr task;
    std::unique_ptr<exec::TaskCursor> reader;
  };

  // Creates worker 'destination' from its copy of the plan. A parallel worker
  // ends in a PartitionedOutput, as a distributed worker does, and a cursor
  // over an Exchange reads its rows. A serial loop has no peer reads, so a
  // cursor drives the worker itself. Each worker's task has its own unique id,
  // its destination, as tasks of one stage do in a distributed query.
  Worker makeWorker(
      const folly::dynamic& serializedPlan,
      int32_t destination,
      exec::Task::ExecutionMode mode,
      const std::shared_ptr<core::QueryCtx>& queryCtx,
      const FixedPointOptions& options) {
    auto node =
        ISerializable::deserialize<core::PlanNode>(serializedPlan, pool());
    if (mode == exec::Task::ExecutionMode::kSerial) {
      auto reader = TaskCursor::create({
          .planNode = std::move(node),
          .destination = destination,
          .copyResult = true,
          .serialExecution = true,
          .taskUniqueId = destination,
          .fixedPointOptions = &options,
      });
      auto task = reader->task();
      return {std::move(task), std::move(reader)};
    }
    const auto outputType = node->outputType();
    core::PlanFragment fragment{core::PartitionedOutputNode::single(
        "worker-output",
        outputType,
        core::ShuffleOptions{.serdeKind = "Presto"},
        std::move(node))};
    fragment.taskUniqueId = destination;
    auto task = exec::Task::create(
        workerTaskId(queryCtx->queryId(), destination),
        std::move(fragment),
        destination,
        queryCtx,
        exec::Task::ExecutionMode::kParallel,
        exec::Consumer{},
        /*memoryArbitrationPriority=*/0,
        /*spillDiskOpts=*/std::nullopt,
        /*onError=*/nullptr,
        /*onObserved=*/nullptr,
        &options);
    core::PlanNodeId exchangeId;
    auto reader = TaskCursor::create({
        .planNode = PlanBuilder()
                        .exchange(outputType)
                        .capturePlanNodeId(exchangeId)
                        .planNode(),
        .queryCtx = queryCtx,
        .copyResult = true,
    });
    reader->task()->addSplit(exchangeId, remoteSplit(task));
    reader->task()->noMoreSplits(exchangeId);
    return {std::move(task), std::move(reader)};
  }

  // Returns the task id of parallel worker 'destination' of query 'queryId'.
  static std::string workerTaskId(
      std::string_view queryId,
      int32_t destination) {
    return fmt::format("local://fixedpoint-{}-worker-{}", queryId, destination);
  }

  // Gives each worker its initial-plan splits and starts the parallel workers.
  // 'initSplitsFor(d)' splits are worker d's initial-plan source splits (e.g.
  // a TableScan file split), forwarded verbatim; an initial-plan Exchange gets
  // a remote split naming 'upstream'.
  void startWorkers(
      const core::PlanNodePtr& plan,
      const std::vector<Worker>& workerList,
      exec::Task::ExecutionMode mode,
      const exec::TaskPtr& upstream,
      const std::function<std::vector<std::pair<core::PlanNodeId, exec::Split>>(
          int32_t)>& initSplitsFor) {
    for (int32_t d = 0; d < static_cast<int32_t>(workerList.size()); ++d) {
      const auto& task = workerList[d].task;
      if (upstream != nullptr) {
        const auto exchangeId = initialExchangeId(plan);
        for (auto& split : outputSplits(upstream, d)) {
          task->addSplit(exchangeId, std::move(split));
        }
        task->noMoreSplits(exchangeId);
      }
      if (initSplitsFor != nullptr) {
        // Addressed to the node that reads them, not to the fixed point: that
        // is how a fixed point with several scanned initial plans keeps each
        // one's splits apart.
        for (auto& [sourceId, split] : initSplitsFor(d)) {
          task->addSplit(sourceId, std::move(split));
          task->noMoreSplits(sourceId);
        }
      }
    }

    if (mode == exec::Task::ExecutionMode::kParallel) {
      for (const auto& worker : workerList) {
        worker.task->start(/*maxDrivers=*/1);
      }
    }
  }

  // Reads each worker's rows on its own thread so peer workers can rendezvous
  // through the shuffle in both serial and parallel execution.  As a
  // coordinator does, the first failure, of a worker or of a read, fails the
  // run and aborts every worker, so none waits on the failed one.  Workers
  // still running after a minute fail the run too, so a hang fails the test.
  static std::vector<std::vector<std::pair<int64_t, int64_t>>> readWorkers(
      const std::vector<Worker>& workerList) {
    struct Failure {
      folly::Synchronized<std::exception_ptr> firstError;
      std::vector<exec::TaskPtr> tasks;

      void fail(std::exception_ptr error) {
        firstError.withWLock([&](auto& first) {
          if (first == nullptr) {
            first = std::move(error);
          }
        });
        for (const auto& task : tasks) {
          task->requestAbort();
        }
      }
    };
    // Shared with the completion callbacks, which can outlive this call.
    auto failure = std::make_shared<Failure>();
    for (const auto& worker : workerList) {
      failure->tasks.push_back(worker.task);
      failure->tasks.push_back(worker.reader->task());
    }
    for (const auto& worker : workerList) {
      worker.task->taskCompletionFuture()
          .via(&folly::QueuedImmediateExecutor::instance())
          .thenValue([failure, task = worker.task](auto&&) {
            if (auto error = task->error()) {
              failure->fail(error);
            }
          });
    }

    std::vector<std::vector<std::pair<int64_t, int64_t>>> perWorker(
        workerList.size());
    std::atomic<size_t> numRunning{workerList.size()};
    folly::Baton<> finished;
    std::vector<std::thread> threads;
    threads.reserve(workerList.size());
    for (size_t d = 0; d < workerList.size(); ++d) {
      threads.emplace_back([&, d]() {
        try {
          perWorker[d] = readRows(*workerList[d].reader);
        } catch (...) {
          failure->fail(std::current_exception());
        }
        if (--numRunning == 0) {
          finished.post();
        }
      });
    }
    if (!finished.try_wait_for(std::chrono::minutes(1))) {
      try {
        VELOX_FAIL("Workers did not finish within a minute");
      } catch (const VeloxException&) {
        failure->fail(std::current_exception());
      }
    }
    for (auto& thread : threads) {
      thread.join();
    }
    if (auto error = *failure->firstError.rlock()) {
      std::rethrow_exception(error);
    }
    return perWorker;
  }

  // Waits until the loop of 'task' has run its initial plans, which its task's
  // stats then include, or fails after 10 seconds.
  static void waitForInitialization(exec::Task& task) {
    const auto& node = *core::PlanNode::findFirstNode<FixedPointNode>(
        task.planFragment().planNode.get());
    auto initialized = [&] {
      const auto planStats = toPlanStats(task.taskStats());
      for (const auto& declaration : node.stateDeclarations()) {
        if (declaration->initialPlan() != nullptr &&
            !planStats.contains(declaration->initialPlan()->id())) {
          return false;
        }
      }
      return true;
    };
    const auto notInitialized =
        fmt::format("Fixed point did not initialize: {}", task.taskId());
    waitUntil(
        [&] {
          if (initialized()) {
            return true;
          }
          VELOX_CHECK(task.isRunning(), "{}", notInitialized);
          return false;
        },
        notInitialized);
  }

  // Unions every worker's shard rows into (col0, col1) BIGINT pairs.
  static std::vector<std::pair<int64_t, int64_t>> unionRows(
      const std::vector<WorkerRun>& runs) {
    std::vector<std::pair<int64_t, int64_t>> pairs;
    for (const auto& worker : runs) {
      pairs.insert(pairs.end(), worker.rows.begin(), worker.rows.end());
    }
    return pairs;
  }

  // Runs the workers in 'mode' and returns the union of their shard rows as
  // (col0, col1) BIGINT pairs.
  std::vector<std::pair<int64_t, int64_t>> runViaTask(
      const core::PlanNodePtr& plan,
      exec::Task::ExecutionMode mode) {
    return unionRows(runWorkers(plan, mode));
  }

  // Same, but with an upstream producer task feeding the workers' initial plans
  // through shuffle.
  std::vector<std::pair<int64_t, int64_t>> runViaTask(
      const core::PlanNodePtr& plan,
      const PlanBuilder& upstreamPlan,
      exec::Task::ExecutionMode mode) {
    return unionRows(runWorkers(plan, mode, &upstreamPlan));
  }

  // Runs a non-shuffling fixed point under BOTH parent modes and asserts each
  // yields 'expected'.  Sub-tasks inherit the parent's mode, so this exercises
  // both the serial (next()) and parallel (start()) sub-task drives.
  void expectBothModes(
      const core::PlanNodePtr& node,
      const std::vector<std::pair<int64_t, int64_t>>& expected) {
    EXPECT_THAT(
        runViaTask(node, exec::Task::ExecutionMode::kSerial),
        testing::UnorderedElementsAreArray(expected))
        << "serial parent";
    EXPECT_THAT(
        runViaTask(node, exec::Task::ExecutionMode::kParallel),
        testing::UnorderedElementsAreArray(expected))
        << "parallel parent";
  }

  // Runs 'plan' in parallel on one worker per entry of 'data'.  The plan's
  // state starts from its one TableScan, in an initial plan; worker d scans
  // 'data[d]'.
  std::vector<WorkerRun> runOnWorkers(
      const core::PlanNodePtr& plan,
      const std::vector<RowVectorPtr>& data,
      const std::function<void(FixedPointOptions&)>& customize = nullptr) {
    const auto numWorkers = static_cast<int32_t>(data.size());
    // A plan that shuffles is built for a number of workers; peers that never
    // start would hang the rest.
    const auto width = numWorkersOf(plan);
    VELOX_CHECK(
        width == 1 || width == numWorkers,
        "The plan shuffles across {} workers, but there is data for {}",
        width,
        numWorkers);
    const auto* scan = findInitialPlanScan(*plan->as<FixedPointNode>());
    auto files = writeToFiles(data);
    return runWorkers(
        plan,
        exec::Task::ExecutionMode::kParallel,
        /*upstreamPlan=*/nullptr,
        [&](int32_t worker)
            -> std::vector<std::pair<core::PlanNodeId, exec::Split>> {
          return {{scan->id(), hiveSplit(files[worker])}};
        },
        numWorkers,
        customize);
  }

  // The one TableScan in 'fixedPoint's initial plans.
  static const core::PlanNode* findInitialPlanScan(
      const FixedPointNode& fixedPoint) {
    const core::PlanNode* scan{nullptr};
    for (const auto& declaration : fixedPoint.stateDeclarations()) {
      if (declaration->initialPlan() == nullptr) {
        continue;
      }
      const auto* found = core::PlanNode::findFirstNode(
          declaration->initialPlan().get(), [](const core::PlanNode* node) {
            return node->is<core::TableScanNode>();
          });
      if (found != nullptr) {
        VELOX_CHECK_NULL(scan, "Expected one TableScan in the initial plans");
        scan = found;
      }
    }
    VELOX_CHECK_NOT_NULL(scan, "Expected a TableScan in an initial plan");
    return scan;
  }

  // Tags each worker's rows with its iteration count, as (col0, col1,
  // iterations).
  static std::vector<std::tuple<int64_t, int64_t, int64_t>> withIterations(
      const std::vector<WorkerRun>& runs) {
    std::vector<std::tuple<int64_t, int64_t, int64_t>> rows;
    for (const auto& worker : runs) {
      for (const auto& [key, value] : worker.rows) {
        rows.emplace_back(key, value, worker.iterations);
      }
    }
    return rows;
  }

  // Returns a split that reads 'file' through the Hive connector.
  exec::Split hiveSplit(const std::shared_ptr<test::TempFilePath>& file) {
    return exec::Split(makeHiveConnectorSplit(file->getPath()));
  }

  exec::Split remoteSplit(const std::string& taskId) {
    return exec::Split(std::make_shared<exec::RemoteConnectorSplit>(taskId));
  }

  exec::Split remoteSplit(const exec::TaskPtr& task) {
    return remoteSplit(task->taskId());
  }

  // Runs 'plan' in parallel with up to 'maxDrivers' drivers per pipeline and
  // FixedPointOptions::iterationMaxDrivers set to 'iterationMaxDrivers'.  A
  // shuffling fixed point at the root runs as one worker.  Returns the rows as
  // (col0, col1) BIGINT pairs.
  std::vector<std::pair<int64_t, int64_t>> runWithDrivers(
      const core::PlanNodePtr& plan,
      int32_t maxDrivers,
      uint32_t iterationMaxDrivers) {
    auto options = localOptions();
    options.iterationMaxDrivers = iterationMaxDrivers;
    AssertQueryBuilder builder(plan);
    builder.maxDrivers(maxDrivers).fixedPointOptions(&options);
    const auto result = builder.copyResults(pool());
    std::vector<std::pair<int64_t, int64_t>> rows;
    appendRows(*result, rows);
    return rows;
  }

  // Returns 'numBatches' single-row (key, val) batches with key 0 and val
  // 0..numBatches-1.
  std::vector<RowVectorPtr> makeOneRowBatches(int32_t numBatches) {
    std::vector<RowVectorPtr> batches;
    batches.reserve(numBatches);
    for (int32_t i = 0; i < numBatches; ++i) {
      batches.push_back(makeKeyValueRow(0, i));
    }
    return batches;
  }

  // Runs the workers' sub-tasks.  A shuffling fixed point keeps up to
  // numWorkers * numPlans sub-task drivers live at once (producers stay up
  // while peers' consumers drain them), so this must comfortably exceed that.
  // The run() loops that block on these sub-tasks run on a separate executor
  // (see LocalFixedPoint::orchestrationExecutor()).
  std::shared_ptr<folly::CPUThreadPoolExecutor> cpuExecutor_{
      std::make_shared<folly::CPUThreadPoolExecutor>(16)};

  // Makes each upstream task id unique within a query.
  int32_t numUpstreamTasks_{0};

  // The directories of the exchanges of the materialized outputs of tasks, by
  // output transport options.
  folly::F14FastMap<std::string, std::string> outputDirectories_;

  // The exchanges of the materialized shuffles.
  const std::shared_ptr<MaterializedExchanges> materializedExchanges_{
      std::make_shared<MaterializedExchanges>()};

  // Gives each runWorkers() call a query id of its own.
  int32_t numWorkerRuns_{0};

  // Holds the files of materialized shuffles.
  const std::shared_ptr<common::testutil::TempDirectoryPath> exchangeDir_{
      common::testutil::TempDirectoryPath::create()};

  // The output buffers of the materialized transport.
  std::shared_ptr<MaterializedOutputBufferManager> materializedOutputs_;

  // Waits for materialized output to commit.
  const std::shared_ptr<folly::CPUThreadPoolExecutor> pollExecutor_{
      std::make_shared<folly::CPUThreadPoolExecutor>(1)};

  // See localOptions().
  FixedPointOptions options_;
};

INSTANTIATE_TEST_SUITE_P(
    FixedPointTest,
    FixedPointTest,
    testing::Values(Shuffle::kStreaming, Shuffle::kMaterialized),
    [](const testing::TestParamInfo<Shuffle>& info) {
      return info.param == Shuffle::kStreaming ? "streaming" : "materialized";
    });

// Transitive reachability over an acyclic graph, modeled as a recursive CTE:
//
//   WITH RECURSIVE reach(id, depth) AS (
//     SELECT 1, 0
//     UNION ALL
//     SELECT e.dst, r.depth + 1 FROM reach r JOIN edges e ON r.id = e.src)
//
// The single body plan runs serially each iteration (no exchange): it reads the
// frontier (the rows the append-mode result entry accumulated last iteration),
// joins it with the static edges, and appends the next frontier back to result.
// The FixedPointNode is driven through TaskCursor and emits result --
// the union of every iteration's frontier.
TEST_P(FixedPointTest, recursiveCte) {
  auto builder = planBuilder();
  // The exact 6-row union both verifies reachability and proves the iteration
  // terminated at the empty frontier (a wrong convergence would diverge or
  // hit maxIterations).
  std::vector<std::pair<int64_t, int64_t>> expected{
      {1, 0},
      {2, 1},
      {3, 2},
      {5, 2},
      {4, 3},
      {6, 4},
  };
  expectBothModes(
      reachableFromOne(
          builder,
          ConvergenceConfig::converging(
              // Converged when the last iteration appended no rows (the
              // frontier is empty).
              builder.newPlan()
                  .stateSource("result", ROW({"id", "depth"}, BIGINT()))
                  .singleAggregation({}, {"count(1)"})
                  .project({"a0 = 0 AS converged"})
                  .planNode(),
              100)),
      expected);
}

// A StateSource reads any of its entry's columns, in any order, under names of
// its own. Each case stops the recursive CTE with a convergence plan that reads
// some of the columns of (id, depth).
TEST_P(FixedPointTest, stateSourceReadsSomeColumns) {
  auto builder = planBuilder();
  // Converged once 'condition' holds for a row of the last iteration's
  // frontier, read as 'columns' named as in 'outputType'.
  const auto stopWhen = [&](std::vector<std::string> columns,
                            const RowTypePtr& outputType,
                            const std::string& condition) {
    return ConvergenceConfig::converging(
        builder.newPlan()
            .stateSource(
                "result", std::move(columns), outputType, /*delta=*/true)
            .project({condition + " AS stop"})
            .singleAggregation({}, {"count_if(stop)"})
            .project({"a0 > 0 AS converged"})
            .planNode(),
        100);
  };
  using Rows = std::vector<std::pair<int64_t, int64_t>>;
  const Rows upToDepth2{{1, 0}, {2, 1}, {3, 2}, {5, 2}};

  {
    SCOPED_TRACE("one column, renamed");
    expectBothModes(
        reachableFromOne(
            builder, stopWhen({"depth"}, ROW("d", BIGINT()), "d >= 2")),
        upToDepth2);
  }
  {
    // Stops at the first frontier with a vertex of id 3 or more at depth 2 or
    // more. With the columns swapped it would stop at depth 3.
    SCOPED_TRACE("two columns, reordered");
    expectBothModes(
        reachableFromOne(
            builder,
            stopWhen(
                {"depth", "id"},
                ROW({"d", "i"}, BIGINT()),
                "d >= 2 AND i >= 3")),
        upToDepth2);
  }
  {
    SCOPED_TRACE("no columns");
    expectBothModes(
        reachableFromOne(
            builder,
            ConvergenceConfig::converging(
                builder.newPlan()
                    .stateSource("result", {}, ROW({}, {}), /*delta=*/true)
                    .singleAggregation({}, {"count(1)"})
                    .project({"a0 = 0 AS converged"})
                    .planNode(),
                100)),
        Rows{{1, 0}, {2, 1}, {3, 2}, {5, 2}, {4, 3}, {6, 4}});
  }
}

// The same recursive CTE, terminated by whenDeltaEmpty instead of a
// count(1) == 0 convergence plan.  Producing the identical 6-row result proves
// the delta row count is an equivalent verdict, reached without running a
// convergence sub-task per iteration.
TEST_P(FixedPointTest, whenDeltaEmptyRecursiveCte) {
  auto builder = planBuilder();
  std::vector<std::pair<int64_t, int64_t>> expected{
      {1, 0},
      {2, 1},
      {3, 2},
      {5, 2},
      {4, 3},
      {6, 4},
  };
  expectBothModes(
      reachableFromOne(builder, ConvergenceConfig::whenDeltaEmpty(100)),
      expected);
}

// A body that never runs dry hits maxIterations, and whenDeltaEmpty sets
// errorWhenMaxIterationReached, so the loop fails rather than returning a
// non-terminal result.
TEST_P(FixedPointTest, whenDeltaEmptyFailsWithoutEmptyDelta) {
  auto schema = ROW({"id", "val"}, BIGINT());
  auto builder = planBuilder();
  auto seed = makeKeyValueRow(1, 1, schema->names());

  VELOX_ASSERT_THROW(
      runViaTask(
          builder.newPlan()
              .fixedPoint(
                  std::make_shared<VectorStateDeclaration>(
                      "result",
                      schema,
                      builder.newPlan().values(seed).planNode()),
                  // Every iteration rewrites the single row, so the delta is
                  // never empty.
                  builder.newPlan()
                      .stateSource("result", schema)
                      .project({"id + 1 AS id", "val AS val"}),
                  ConvergenceConfig::whenDeltaEmpty(5),
                  /*outputStateEntry=*/"result")
              .planNode(),
          exec::Task::ExecutionMode::kSerial),
      "did not converge within");
}

// Same recursive CTE, but the edges are a HashTable state entry built once and
// probed by a StateHashJoin every iteration (hash-table reuse, ask #7) instead
// of a HashJoin that rebuilds the edges table each iteration.  Produces the
// same result, demonstrating the reuse path is correct.
TEST_P(FixedPointTest, recursiveCteHashTableReuse) {
  auto schema = ROW({"id", "depth"}, BIGINT());
  auto edgesSchema = ROW({"src", "dst"}, BIGINT());
  auto builder = planBuilder();

  auto seed = makeKeyValueRow(1, 0, schema->names());

  // Static edges: 1->2, 2->3, 2->5, 3->4, 4->6.
  auto edges = makeRowVector(
      edgesSchema->names(),
      {
          makeFlatVector<int64_t>({1, 2, 2, 3, 4}),
          makeFlatVector<int64_t>({2, 3, 5, 4, 6}),
      });

  // A single body plan: probe the prebuilt edges table with the frontier id (an
  // in-loop StateSource over the append-mode result entry returns the rows
  // appended last iteration), emit the next depth, and append it back to
  // result. StateHashJoin output is the probe columns (id, depth) plus the
  // table's dependent column (dst).
  auto joinOutput = ROW({"id", "depth", "dst"}, BIGINT());
  auto bodyBuilder = builder.newPlan().stateSource("result", schema);
  bodyBuilder.stateHashJoin("edges_ht", {"id"}, joinOutput)
      .project({"dst AS id", "depth + 1 AS depth"});
  auto body = bodyBuilder.planNode();

  std::vector<std::pair<int64_t, int64_t>> expected{
      {1, 0},
      {2, 1},
      {3, 2},
      {5, 2},
      {4, 3},
      {6, 4},
  };
  expectBothModes(
      builder.newPlan()
          .fixedPoint(
              {std::make_shared<HashTableStateDeclaration>(
                   "edges_ht",
                   edgesSchema,
                   std::vector<std::string>{"src"},
                   builder.newPlan().values(edges).planNode()),
               std::make_shared<VectorStateDeclaration>(
                   "result",
                   schema,
                   builder.newPlan().values(seed).planNode(),
                   /*append=*/true)},
              {body},
              ConvergenceConfig::converging(
                  builder.newPlan()
                      .stateSource("result", schema)
                      .singleAggregation({}, {"count(1)"})
                      .project({"a0 = 0 AS converged"})
                      .planNode(),
                  100),
              /*outputStateEntry=*/"result")
          .planNode(),
      expected);
}

// Each output driver of a hash-table state's initial plan fills its own table,
// and the tables are merged.
TEST_P(FixedPointTest, hashTableStateIsBuiltPerDriver) {
  auto lookupSchema = ROW({"key", "payload"}, BIGINT());
  auto probeSchema = ROW({"key", "tag"}, BIGINT());
  auto builder = planBuilder();
  std::vector<RowVectorPtr> lookupBatches;
  for (int64_t batch = 0; batch < 4; ++batch) {
    lookupBatches.push_back(makeRowVector(
        lookupSchema->names(),
        {
            makeFlatVector<int64_t>(
                1'024, [batch](auto row) { return batch * 1'024 + row; }),
            makeFlatVector<int64_t>(
                1'024,
                [batch](auto row) { return (batch * 1'024 + row) * 10; }),
        }));
  }

  auto plan = builder.newPlan()
                  .fixedPoint(
                      std::vector<StateDeclarationPtr>{
                          std::make_shared<HashTableStateDeclaration>(
                              "lookup",
                              lookupSchema,
                              std::vector<std::string>{"key"},
                              builder.newPlan()
                                  .values(lookupBatches)
                                  .localPartitionRoundRobin()
                                  .planNode()),
                          std::make_shared<VectorStateDeclaration>(
                              "probe",
                              probeSchema,
                              builder.newPlan()
                                  .values({makeRowVector(
                                      probeSchema->names(),
                                      {
                                          makeFlatVector<int64_t>({5, 4'000}),
                                          makeFlatVector<int64_t>({-1, -1}),
                                      })})
                                  .planNode())},
                      builder.newPlan()
                          .stateSource("probe", probeSchema)
                          .stateHashJoin(
                              "lookup",
                              {"key"},
                              ROW({"key", "tag", "payload"}, BIGINT()))
                          .project({"key", "payload AS tag"}),
                      ConvergenceConfig::withMaxIterations(1),
                      /*outputStateEntry=*/"probe")
                  .planNode();

  auto expected = makeRowVector({
      makeFlatVector<int64_t>({5, 4'000}),
      makeFlatVector<int64_t>({50, 40'000}),
  });
  auto task = AssertQueryBuilder(plan)
                  .maxDrivers(4)
                  .fixedPointOptions(&localOptions())
                  .assertResults(expected);
  auto entry = task->fixedPoint()->state()->getHashTable("lookup");
  ASSERT_TRUE(entry.has_value());
  EXPECT_THAT(entry->table->allRows(), testing::SizeIs(4));
}

// Keys that cannot map to value ids leave the merged table in hash mode, which
// merges the per-driver tables in parallel on the query executor.
TEST_P(FixedPointTest, hashTableStateMergesInParallel) {
  constexpr int32_t kRowsPerBatch{4'096};
  auto lookupSchema = ROW({{"key", DOUBLE()}, {"payload", BIGINT()}});
  auto probeSchema = ROW({{"key", DOUBLE()}, {"id", BIGINT()}});
  auto outputSchema = ROW({"id", "payload"}, BIGINT());
  auto builder = planBuilder();
  std::vector<RowVectorPtr> lookupBatches;
  for (int64_t batch = 0; batch < 4; ++batch) {
    const auto offset = batch * kRowsPerBatch;
    lookupBatches.push_back(makeRowVector(
        {"key", "payload"},
        {makeFlatVector<double>(
             kRowsPerBatch, [offset](auto row) { return offset + row + 0.5; }),
         makeFlatVector<int64_t>(
             kRowsPerBatch, [offset](auto row) { return offset + row; })}));
  }

  auto plan = builder.newPlan()
                  .fixedPoint(
                      std::vector<StateDeclarationPtr>{
                          std::make_shared<HashTableStateDeclaration>(
                              "lookup",
                              lookupSchema,
                              std::vector<std::string>{"key"},
                              builder.newPlan()
                                  .values(lookupBatches)
                                  .localPartitionRoundRobin()
                                  .planNode()),
                          std::make_shared<VectorStateDeclaration>(
                              "probe",
                              probeSchema,
                              builder.newPlan()
                                  .values({makeRowVector(
                                      {"key", "id"},
                                      {makeFlatVector<double>({7.5, 16'000.5}),
                                       makeFlatVector<int64_t>({1, 2})})})
                                  .planNode()),
                          std::make_shared<VectorStateDeclaration>(
                              "out", outputSchema)},
                      builder.newPlan()
                          .stateSource("probe", probeSchema)
                          .stateHashJoin(
                              "lookup",
                              {"key"},
                              ROW(
                                  {{"key", DOUBLE()},
                                   {"id", BIGINT()},
                                   {"payload", BIGINT()}}))
                          .project({"id", "payload"}),
                      ConvergenceConfig::withMaxIterations(1),
                      /*outputStateEntry=*/"out")
                  .planNode();

  auto expected = makeRowVector({
      makeFlatVector<int64_t>({1, 2}),
      makeFlatVector<int64_t>({7, 16'000}),
  });
  auto task = AssertQueryBuilder(plan)
                  .maxDrivers(4)
                  .fixedPointOptions(&localOptions())
                  .assertResults(expected);
  auto entry = task->fixedPoint()->state()->getHashTable("lookup");
  ASSERT_TRUE(entry.has_value());
  EXPECT_EQ(entry->table->hashMode(), BaseHashTable::HashMode::kHash);
  EXPECT_THAT(
      entry->table->parallelJoinBuildStats().buildTimings,
      testing::Not(testing::IsEmpty()));
}

// HashTable merges at most 255 tables in parallel, so a hash-table state built
// by more output drivers than that must still build.
TEST_P(FixedPointTest, hashTableStateCapsBuildDrivers) {
  constexpr int32_t kNumDrivers{300};
  constexpr int32_t kRowsPerBatch{4'096};
  auto lookupSchema = ROW({{"key", DOUBLE()}, {"payload", BIGINT()}});
  auto probeSchema = ROW({{"key", DOUBLE()}, {"id", BIGINT()}});
  auto outputSchema = ROW({"id", "payload"}, BIGINT());
  auto builder = planBuilder();
  std::vector<RowVectorPtr> lookupBatches;
  for (int64_t batch = 0; batch < 100; ++batch) {
    const auto offset = batch * kRowsPerBatch;
    lookupBatches.push_back(makeRowVector(
        {"key", "payload"},
        {makeFlatVector<double>(
             kRowsPerBatch, [offset](auto row) { return offset + row + 0.5; }),
         makeFlatVector<int64_t>(
             kRowsPerBatch, [offset](auto row) { return offset + row; })}));
  }

  auto plan = builder.newPlan()
                  .fixedPoint(
                      std::vector<StateDeclarationPtr>{
                          std::make_shared<HashTableStateDeclaration>(
                              "lookup",
                              lookupSchema,
                              std::vector<std::string>{"key"},
                              builder.newPlan()
                                  .values(lookupBatches)
                                  .localPartitionRoundRobin()
                                  .planNode()),
                          std::make_shared<VectorStateDeclaration>(
                              "probe",
                              probeSchema,
                              builder.newPlan()
                                  .values({makeRowVector(
                                      {"key", "id"},
                                      {makeFlatVector<double>({7.5}),
                                       makeFlatVector<int64_t>({1})})})
                                  .planNode()),
                          std::make_shared<VectorStateDeclaration>(
                              "out", outputSchema)},
                      builder.newPlan()
                          .stateSource("probe", probeSchema)
                          .stateHashJoin(
                              "lookup",
                              {"key"},
                              ROW(
                                  {{"key", DOUBLE()},
                                   {"id", BIGINT()},
                                   {"payload", BIGINT()}}))
                          .project({"id", "payload"}),
                      ConvergenceConfig::withMaxIterations(1),
                      /*outputStateEntry=*/"out")
                  .planNode();

  auto expected = makeRowVector({
      makeFlatVector<int64_t>({1}),
      makeFlatVector<int64_t>({7}),
  });
  auto task = AssertQueryBuilder(plan)
                  .maxDrivers(kNumDrivers)
                  .fixedPointOptions(&localOptions())
                  .assertResults(expected);
  auto entry = task->fixedPoint()->state()->getHashTable("lookup");
  ASSERT_TRUE(entry.has_value());
  EXPECT_THAT(entry->table->allRows(), testing::SizeIs(255));
}

// A NULL build key matches nothing, as in a hash join.  The NULL row's key slot
// holds 0, so storing it would let a probe key of 0 match.
TEST_P(FixedPointTest, hashTableStateDropsNullKeys) {
  auto lookupSchema = ROW({"key", "payload"}, BIGINT());
  auto probeSchema = ROW({"key", "tag"}, BIGINT());
  auto builder = planBuilder();

  const std::vector<std::pair<int64_t, int64_t>> expected{
      {1, 10},
  };
  expectBothModes(
      builder.newPlan()
          .fixedPoint(
              std::vector<StateDeclarationPtr>{
                  std::make_shared<HashTableStateDeclaration>(
                      "lookup",
                      lookupSchema,
                      std::vector<std::string>{"key"},
                      builder.newPlan()
                          .values({makeRowVector(
                              lookupSchema->names(),
                              {
                                  makeNullableFlatVector<int64_t>(
                                      {std::nullopt, 1}),
                                  makeFlatVector<int64_t>({99, 10}),
                              })})
                          .planNode()),
                  std::make_shared<VectorStateDeclaration>(
                      "probe",
                      probeSchema,
                      builder.newPlan()
                          .values({makeRowVector(
                              probeSchema->names(),
                              {
                                  makeFlatVector<int64_t>({0, 1}),
                                  makeFlatVector<int64_t>({-1, -1}),
                              })})
                          .planNode())},
              builder.newPlan()
                  .stateSource("probe", probeSchema)
                  .stateHashJoin(
                      "lookup",
                      {"key"},
                      ROW({"key", "tag", "payload"}, BIGINT()))
                  .project({"key", "payload AS tag"}),
              ConvergenceConfig::withMaxIterations(1),
              /*outputStateEntry=*/"probe")
          .planNode(),
      expected);
}

// Strict mode inheritance: a serial fixed point runs every sub-task on the
// calling thread, so it cannot drive a shuffling body (PartitionedOutput /
// Exchange require parallel mode).  The constructor rejects that combination.
TEST_P(FixedPointTest, serialModeRejectsShuffle) {
  auto schema = ROW({"id", "val"}, BIGINT());
  auto builder = planBuilder();
  auto seed = makeKeyValueRow(0, 1, schema->names());

  // Creating this shuffling body as a serial FixedPointLoop is rejected.
  auto queryCtx = core::QueryCtx::create(cpuExecutor_.get());
  VELOX_ASSERT_THROW(
      exec::Task::create(
          "local://fixedpoint-serial-shuffle",
          core::PlanFragment{
              builder.newPlan()
                  .fixedPoint(
                      {std::make_shared<VectorStateDeclaration>(
                          "frontier",
                          schema,
                          builder.newPlan().values(seed).planNode())},
                      {builder.newPlan()
                           .stateSource("frontier", schema)
                           .gather()
                           .planNode(),
                       builder.newPlan().exchange(schema).planNode()},
                      ConvergenceConfig::withMaxIterations(3),
                      /*outputStateEntry=*/"frontier")
                  .planNode()},
          /*destination=*/0,
          queryCtx,
          exec::Task::ExecutionMode::kSerial,
          exec::Consumer{},
          /*memoryArbitrationPriority=*/0,
          /*spillDiskOpts=*/std::nullopt,
          /*onError=*/nullptr,
          /*onObserved=*/nullptr,
          &localOptions()),
      "A serial fixed point cannot run a shuffling body");
}

// Two-plan iteration that shuffles between sub-plans: plan 0 reads the frontier
// and gathers it through a PartitionedOutput; plan 1 receives it via an
// Exchange (a separate parallel task), halves each value, and writes the
// frontier back. Converges when the values reach zero. TaskCursor emits the
// final frontier.
TEST_P(FixedPointTest, shuffleBetweenSubplans) {
  auto schema = ROW({"id", "val"}, BIGINT());
  auto builder = planBuilder();

  auto seed = makeRowVector(
      schema->names(),
      {
          makeFlatVector<int64_t>({0, 1}),
          makeFlatVector<int64_t>({8, 5}),
      });

  // 8 -> 4 -> 2 -> 1 -> 0 halvings converge to all-zero values.
  std::vector<std::pair<int64_t, int64_t>> expected{
      {0, 0},
      {1, 0},
  };
  EXPECT_THAT(
      runViaTask(
          builder.newPlan()
              .fixedPoint(
                  {std::make_shared<VectorStateDeclaration>(
                      "frontier",
                      schema,
                      builder.newPlan().values(seed).planNode())},
                  {// Plan 0: gather the frontier to a single destination
                   // (producer task).
                   builder.newPlan()
                       .stateSource("frontier", schema)
                       .gather()
                       .planNode(),
                   // Plan 1: receive via exchange, halve values, write back
                   // (consumer task).
                   builder.newPlan()
                       .exchange(schema)
                       .project({"id", "val / 2 AS val"})
                       .planNode()},
                  ConvergenceConfig::converging(
                      builder.newPlan()
                          .stateSource("frontier", schema)
                          .singleAggregation({}, {"sum(val)"})
                          .project({"a0 = 0 AS converged"})
                          .planNode(),
                      100),
                  /*outputStateEntry=*/"frontier")
              .planNode(),
          exec::Task::ExecutionMode::kParallel),
      testing::UnorderedElementsAreArray(expected));
}

// Two shuffles per iteration (a three-plan chain): the body gathers, halves,
// gathers again, and halves again before writing the frontier back, so every
// iteration crosses two PartitionedOutput -> Exchange hops.  Exercises the
// multi-hop parallel chain (the middle plan is both an Exchange consumer and a
// PartitionedOutput producer) recurring across iterations.
TEST_P(FixedPointTest, shuffleDuringIteration) {
  auto schema = ROW({"id", "val"}, BIGINT());
  auto builder = planBuilder();

  auto seed = makeRowVector(
      schema->names(),
      {
          makeFlatVector<int64_t>({0, 1}),
          makeFlatVector<int64_t>({8, 12}),
      });

  // Each iteration divides by four (two halvings):
  //   (8, 12) -> (2, 3) -> (0, 0).
  std::vector<std::pair<int64_t, int64_t>> expected{
      {0, 0},
      {1, 0},
  };
  EXPECT_THAT(
      runViaTask(
          builder.newPlan()
              .fixedPoint(
                  {std::make_shared<VectorStateDeclaration>(
                      "frontier",
                      schema,
                      builder.newPlan().values(seed).planNode())},
                  {// Plan 0: gather the frontier (producer).
                   builder.newPlan()
                       .stateSource("frontier", schema)
                       .gather()
                       .planNode(),
                   // Plan 1: receive, halve, gather again (consumer +
                   // producer).
                   builder.newPlan()
                       .exchange(schema)
                       .project({"id", "val / 2 AS val"})
                       .gather()
                       .planNode(),
                   // Plan 2: receive, halve again, write the frontier back
                   // (consumer).
                   builder.newPlan()
                       .exchange(schema)
                       .project({"id", "val / 2 AS val"})
                       .planNode()},
                  ConvergenceConfig::converging(
                      builder.newPlan()
                          .stateSource("frontier", schema)
                          .singleAggregation({}, {"sum(val)"})
                          .project({"a0 = 0 AS converged"})
                          .planNode(),
                      100),
                  /*outputStateEntry=*/"frontier")
              .planNode(),
          exec::Task::ExecutionMode::kParallel),
      testing::UnorderedElementsAreArray(expected));
}

// A real by-key shuffle across two peer top-level tasks.  The fixed point runs
// as two workers (destinations 0 and 1), which shuffle directly with each
// other.
//
// The coordinator pre-partitions the input across the workers (modeling a
// partitioned source): worker 0 gets {(0,1),(1,10)}, worker 1 gets
// {(0,2),(1,20)} -- each key's rows start split across both workers.  Every
// iteration each worker partitions its shard by `key` into two partitions and
// reads its partition from BOTH workers, so a key's rows co-locate on one
// worker before that key is summed.  This is a genuine redistribution -- the
// per-key sum is correct only if the shuffle co-located each key -- not a
// single-task scatter.  After the first iteration each key is owned by a single
// worker, so the per-key sums are stable; the loop is bounded by maxIterations
// (no convergence plan) and the union of the workers' shards gives the final
// sums.
TEST_P(FixedPointTest, shuffleByKey) {
  auto schema = ROW({"key", "val"}, BIGINT());

  // key=0 sums to 3 ({1, 2}); key=1 sums to 30 ({10, 20}).  Each worker's shard
  // holds some rows of each key, so neither can aggregate a key alone.
  std::vector<RowVectorPtr> shards{
      makeRowVector(
          schema->names(),
          {
              makeFlatVector<int64_t>({0, 1}),
              makeFlatVector<int64_t>({1, 10}),
          }),
      makeRowVector(
          schema->names(),
          {
              makeFlatVector<int64_t>({0, 1}),
              makeFlatVector<int64_t>({2, 20}),
          })};

  // Plan 0 partitions this worker's shard by key into two partitions (the
  // partition count, 2, is the worker count); plan 1 reads this worker's
  // partition from the wired peers, sums each key, and writes this worker's
  // shard back.
  auto builder = planBuilder();
  // No convergence plan: the loop runs exactly maxIterations times.
  auto plan = builder.newPlan()
                  .fixedPoint(
                      {std::make_shared<VectorStateDeclaration>(
                          "values",
                          schema,
                          builder.newPlan().tableScan(schema).planNode())},
                      {builder.newPlan()
                           .stateSource("values", schema)
                           .partitionedOutput({"key"}, 2)
                           .planNode(),
                       builder.newPlan()
                           .exchange(schema)
                           .singleAggregation({"key"}, {"sum(val)"})
                           .project({"key", "a0 AS val"})
                           .planNode()},
                      ConvergenceConfig::withMaxIterations(3),
                      /*outputStateEntry=*/"values")
                  .planNode();

  // After every iteration the by-key sums are stable: key 0 -> 3, key 1 -> 30.
  std::vector<std::pair<int64_t, int64_t>> expected{
      {0, 3},
      {1, 30},
  };
  // The task ids of each iteration's producers, recorded as they are named.
  folly::Synchronized<std::map<int32_t, std::set<std::string>>> producers;
  folly::Synchronized<std::vector<std::pair<int32_t, int32_t>>> finished;
  auto customize = [&](FixedPointOptions& options) {
    options.prepareStep = [&producers, prepareStep = options.prepareStep](
                              const FixedPointOptions::LoopAddress& self,
                              int32_t iteration,
                              const core::MultiStagePlan& plan,
                              const std::vector<int32_t>& producerStageIds,
                              folly::CancellationToken cancel) {
      return prepareStep(
                 self, iteration, plan, producerStageIds, std::move(cancel))
          .deferValue([&producers, iteration](auto&& named) {
            for (const auto& [unused, producer] : named) {
              (*producers.wlock())[iteration].insert(producer.taskId);
            }
            return std::move(named);
          });
    };
    options.iterationFinished = [&](const FixedPointOptions::LoopAddress& self,
                                    int32_t iteration) {
      auto lockedFinished = finished.wlock();
      lockedFinished->emplace_back(self.worker, iteration);
      const auto numFinished = std::ranges::count_if(
          *lockedFinished,
          [&](const auto& entry) { return entry.second == iteration; });
      // Once every worker has finished the iteration, no peer reads its output.
      if (materializedOutputs_ != nullptr &&
          numFinished == static_cast<int64_t>(shards.size())) {
        for (const auto& taskId : producers.rlock()->at(iteration)) {
          materializedOutputs_->removeOutputs(taskId);
        }
      }
    };
  };
  EXPECT_THAT(
      unionRows(runOnWorkers(plan, shards, customize)),
      testing::UnorderedElementsAreArray(expected));
  // Each of the 2 workers reported each of the 3 iterations once.
  EXPECT_THAT(
      *finished.rlock(),
      testing::UnorderedElementsAre(
          testing::Pair(0, 0),
          testing::Pair(0, 1),
          testing::Pair(0, 2),
          testing::Pair(1, 0),
          testing::Pair(1, 1),
          testing::Pair(1, 2)));
  // Every iteration's output was released.
  if (materializedOutputs_ != nullptr) {
    for (const auto& [iteration, taskIds] : *producers.rlock()) {
      for (const auto& taskId : taskIds) {
        EXPECT_FALSE(materializedOutputs_->outputLocations(taskId).has_value())
            << "Iteration " << iteration << ", task " << taskId;
      }
    }
  }
}

// A loop that runs on one worker leaves no output for a peer to read, so it
// reports no finished iterations.
TEST_P(FixedPointTest, iterationFinishedWithoutPeers) {
  int32_t numReported{0};
  EXPECT_THAT(
      unionRows(runWorkers(
          countingNode(),
          exec::Task::ExecutionMode::kParallel,
          /*upstreamPlan=*/nullptr,
          /*initSplitsFor=*/nullptr,
          /*workers=*/std::nullopt,
          [&](FixedPointOptions& options) {
            options.iterationFinished =
                [&](const FixedPointOptions::LoopAddress&, int32_t) {
                  ++numReported;
                };
          })),
      testing::ElementsAre(std::pair<int64_t, int64_t>{0, 3}));
  EXPECT_EQ(numReported, 0);
}

// An inputSplits call that fails fails the consumer's loop with its error.
TEST_P(FixedPointTest, inputSplitsFailure) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  auto plan = builder.newPlan()
                  .fixedPoint(
                      {std::make_shared<VectorStateDeclaration>(
                          "values",
                          schema,
                          builder.newPlan().tableScan(schema).planNode())},
                      {builder.newPlan()
                           .stateSource("values", schema)
                           .partitionedOutput({"key"}, 2)
                           .planNode(),
                       builder.newPlan().exchange(schema).planNode()},
                      ConvergenceConfig::withMaxIterations(3),
                      /*outputStateEntry=*/"values")
                  .planNode();

  auto options = localOptions();
  options.inputSplits = [](const FixedPointOptions::LoopAddress&,
                           int32_t,
                           const core::Stage&,
                           const folly::CancellationToken&) {
    return folly::makeSemiFutureWith([]() -> FixedPointOptions::InputSplits {
      VELOX_FAIL("Injected inputSplits failure");
    });
  };
  VELOX_ASSERT_THROW(
      runOnWorkers(
          plan,
          {makeKeyValueRow(0, 0), makeKeyValueRow(1, 10)},
          [&](FixedPointOptions& run) {
            run.inputSplits = options.inputSplits;
          }),
      "Injected inputSplits failure");

  // A hook that throws, instead of returning a failed future, fails the loop
  // with its error.
  options.inputSplits = [](const FixedPointOptions::LoopAddress&,
                           int32_t,
                           const core::Stage&,
                           const folly::CancellationToken&)
      -> folly::SemiFuture<FixedPointOptions::InputSplits> {
    VELOX_FAIL("Injected inputSplits throw");
  };
  VELOX_ASSERT_THROW(
      runOnWorkers(
          plan,
          {makeKeyValueRow(0, 0), makeKeyValueRow(1, 10)},
          [&](FixedPointOptions& run) {
            run.inputSplits = options.inputSplits;
          }),
      "Injected inputSplits throw");
}

// A loop reports each producer it runs once the producer finishes, with the
// producer's address, and never the root. Here consumers learn of producers
// only through these reports, as from a coordinator: a report that came only
// once the iteration ended would leave them waiting. A producer that fails is
// not reported.
TEST_P(FixedPointTest, producerFinished) {
  // A streaming producer finishes only after its consumers drain it, so they
  // cannot wait for its report.
  if (isStreamingShuffle()) {
    return;
  }
  auto schema = ROW({"key", "val"}, BIGINT());
  core::PlanNodeId producerId;
  auto makePlan = [&](const std::string& projection) {
    auto builder = planBuilder();
    return builder.newPlan()
        .fixedPoint(
            {std::make_shared<VectorStateDeclaration>(
                "values",
                schema,
                builder.newPlan().tableScan(schema).planNode())},
            {builder.newPlan()
                 .stateSource("values", schema)
                 .project({"key", projection})
                 .partitionedOutput({"key"}, 2)
                 .capturePlanNodeId(producerId)
                 .planNode(),
             builder.newPlan().exchange(schema).planNode()},
            ConvergenceConfig::withMaxIterations(3),
            /*outputStateEntry=*/"values")
        .planNode();
  };

  // Each producer's task id from prepareStep, and how many times each was
  // reported finished, by worker, iteration and plan node id; and the
  // directory of each output's exchange, by iteration and plan node id.
  using Key = std::tuple<int32_t, int32_t, std::string>;
  struct Producers {
    std::map<Key, std::string> taskIds;
    std::map<Key, int32_t> numReports;
    std::map<std::pair<int32_t, std::string>, std::string> directories;
  };

  // Resolves to a consumer's splits once every producer of 'output' has been
  // reported finished, reading the outputs they committed.
  auto reportedSplits =
      [](std::shared_ptr<folly::Synchronized<Producers>> producers,
         std::shared_ptr<MaterializedExchanges> exchanges,
         std::shared_ptr<MaterializedOutputBufferManager> outputs,
         int32_t consumer,
         int32_t iteration,
         std::string outputId,
         int32_t partition,
         int32_t numProducers,
         folly::CancellationToken cancel)
      -> folly::coro::Task<FixedPointOptions::InputSplits> {
    while (true) {
      std::vector<std::string> taskIds;
      {
        auto locked = producers->rlock();
        for (int32_t worker = 0; worker < numProducers; ++worker) {
          const Key key{worker, iteration, outputId};
          if (locked->numReports.contains(key)) {
            taskIds.push_back(locked->taskIds.at(key));
          }
        }
      }
      if (static_cast<int32_t>(taskIds.size()) == numProducers) {
        co_return co_await exchanges->splits(
            std::move(outputs),
            producers->rlock()->directories.at({iteration, outputId}),
            std::move(taskIds),
            partition,
            std::move(cancel));
      }
      VELOX_CHECK(
          !cancel.isCancellationRequested(),
          "Worker {} stopped waiting for producer reports",
          consumer);
      co_await folly::coro::sleep(std::chrono::milliseconds(1));
    }
  };

  auto run = [&](const std::string& projection,
                 std::shared_ptr<folly::Synchronized<Producers>> producers) {
    return runOnWorkers(
        makePlan(projection),
        {makeKeyValueRow(0, 0), makeKeyValueRow(1, 10)},
        [&](FixedPointOptions& options) {
          options.prepareStep =
              [producers, prepareStep = options.prepareStep](
                  const FixedPointOptions::LoopAddress& self,
                  int32_t iteration,
                  const core::MultiStagePlan& plan,
                  const std::vector<int32_t>& producerStageIds,
                  folly::CancellationToken cancel) {
                folly::F14FastMap<int32_t, std::string> outputIds;
                for (const auto id : producerStageIds) {
                  outputIds[id] = plan.stage(id).plan->id();
                }
                return prepareStep(
                           self,
                           iteration,
                           plan,
                           producerStageIds,
                           std::move(cancel))
                    .deferValue([producers, self, iteration, outputIds](
                                    auto&& named) {
                      auto locked = producers->wlock();
                      for (const auto& [id, producer] : named) {
                        const auto& outputId = outputIds.at(id);
                        locked->taskIds[{self.worker, iteration, outputId}] =
                            producer.taskId;
                        locked->directories[{iteration, outputId}] =
                            folly::parseJson(
                                producer.outputTransportOptions)["rootDir"]
                                .asString();
                      }
                      return std::move(named);
                    });
              };
          options
              .producerFinished = [producers](
                                      const FixedPointOptions::ProducerAddress&
                                          producer) {
            ++producers->wlock()->numReports[{
                producer.loop.worker, producer.iteration, producer.planNodeId}];
          };
          options.inputSplits = [producers,
                                 reportedSplits,
                                 exchanges = materializedExchanges_,
                                 outputs = materializedOutputs_,
                                 executor = pollExecutor_](
                                    const FixedPointOptions::LoopAddress& self,
                                    int32_t iteration,
                                    const core::Stage& producer,
                                    folly::CancellationToken cancel) {
            const auto& output =
                *producer.plan->as<core::PartitionedOutputNode>();
            return folly::coro::co_withExecutor(
                       executor.get(),
                       reportedSplits(
                           producers,
                           exchanges,
                           outputs,
                           self.worker,
                           iteration,
                           output.id(),
                           MaterializedOutputBufferManager::consumerPartition(
                               output, self.worker),
                           producer.numTasks(/*numSourceTasks=*/2),
                           std::move(cancel)))
                .start();
          };
        });
  };

  {
    SCOPED_TRACE("Every producer of every iteration");
    auto producers = std::make_shared<folly::Synchronized<Producers>>();
    EXPECT_THAT(
        unionRows(run("val", producers)),
        testing::UnorderedElementsAre(
            std::pair<int64_t, int64_t>{0, 0},
            std::pair<int64_t, int64_t>{1, 10}));
    std::map<Key, int32_t> expected;
    for (int32_t worker = 0; worker < 2; ++worker) {
      for (int32_t iteration = 0; iteration < 3; ++iteration) {
        expected[{worker, iteration, producerId}] = 1;
      }
    }
    EXPECT_EQ(producers->rlock()->numReports, expected);
  }

  {
    SCOPED_TRACE("A failed producer");
    // Worker 1's producer divides by zero on its row, key 1.
    auto producers = std::make_shared<folly::Synchronized<Producers>>();
    VELOX_ASSERT_THROW(
        run("val / (key - 1) AS val", producers), "division by zero");
    for (const auto& [key, numReports] : producers->rlock()->numReports) {
      EXPECT_NE(std::get<0>(key), 1);
    }
  }
}

// A producerFinished call that throws fails the loop with its error.
TEST_P(FixedPointTest, producerFinishedFailure) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  auto plan = builder.newPlan()
                  .fixedPoint(
                      {std::make_shared<VectorStateDeclaration>(
                          "values",
                          schema,
                          builder.newPlan().tableScan(schema).planNode())},
                      {builder.newPlan()
                           .stateSource("values", schema)
                           .partitionedOutput({"key"}, 2)
                           .planNode(),
                       builder.newPlan().exchange(schema).planNode()},
                      ConvergenceConfig::withMaxIterations(3),
                      /*outputStateEntry=*/"values")
                  .planNode();

  VELOX_ASSERT_THROW(
      runOnWorkers(
          plan,
          {makeKeyValueRow(0, 0), makeKeyValueRow(1, 10)},
          [](FixedPointOptions& options) {
            options.producerFinished =
                [](const FixedPointOptions::ProducerAddress&) {
                  VELOX_FAIL("Injected producerFinished failure");
                };
          }),
      "Injected producerFinished failure");
}

// A split that reads a missing file fails the consumer's loop with the file's
// error.
TEST_P(FixedPointTest, inputSplitReadingMissingFile) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  auto plan = builder.newPlan()
                  .fixedPoint(
                      {std::make_shared<VectorStateDeclaration>(
                          "values",
                          schema,
                          builder.newPlan().tableScan(schema).planNode())},
                      {builder.newPlan()
                           .stateSource("values", schema)
                           .partitionedOutput({"key"}, 2)
                           .planNode(),
                       builder.newPlan().exchange(schema).planNode()},
                      ConvergenceConfig::withMaxIterations(3),
                      /*outputStateEntry=*/"values")
                  .planNode();

  const auto location = file_exchange::ExchangeSplit{
      {{
          .path = fmt::format("{}/missing.bin", exchangeDir_->getPath()),
          .size = 1,
          .checksum = 0,
      }}}.serialize();
  auto options = localOptions();
  options.inputSplits = [location](
                            const FixedPointOptions::LoopAddress&,
                            int32_t,
                            const core::Stage&,
                            const folly::CancellationToken&) {
    return folly::makeSemiFuture(
        FixedPointOptions::InputSplits{
            std::make_shared<RemoteConnectorSplit>(location)});
  };
  VELOX_ASSERT_THROW(
      runOnWorkers(
          plan,
          {makeKeyValueRow(0, 0), makeKeyValueRow(1, 10)},
          [&](FixedPointOptions& run) {
            run.inputSplits = options.inputSplits;
          }),
      "No such file or directory");
}

// Convergence with two workers (N=2).  A convergence plan reads only the local
// shard, so the verdict must be globally consistent or lockstep breaks; the
// framework adds no cross-worker reduction, so the plan must synchronize it.
// Here synchronization is achieved by construction: a modulo(key, 2) shuffle
// pins key k to worker k % 2, so both shards stay non-empty, and both keys
// start at the same value and halve identically -- so every worker's local sum
// crosses the threshold on the SAME iteration and the verdicts always agree. If
// the verdicts ever disagreed (e.g. an empty shard converging early), the
// shuffle would deadlock; reaching the result instead proves the workers stayed
// in lockstep.
TEST_P(FixedPointTest, convergenceTwoWorkers) {
  auto schema = ROW({"key", "val"}, BIGINT());

  auto builder = planBuilder();
  auto plan =
      builder.newPlan()
          .fixedPoint(
              {std::make_shared<VectorStateDeclaration>(
                  "values",
                  schema,
                  builder.newPlan().tableScan(schema).planNode())},
              {// Plan 0 (produce): partition by key % 2 (stable: each key stays
               // on its worker).  Plan 1 (consume): sum each key and halve it.
               builder.newPlan()
                   .stateSource("values", schema)
                   .partitionedOutput(
                       {"key"},
                       2,
                       /*replicateNullsAndAny=*/false,
                       std::make_shared<ModuloPartitionFunctionSpec>())
                   .planNode(),
               builder.newPlan()
                   .exchange(schema)
                   .singleAggregation({"key"}, {"sum(val)"})
                   .project({"key", "a0 / 2 AS val"})
                   .planNode()},
              ConvergenceConfig::converging(
                  // Converge when this worker's shard has decayed to <= 1.
                  // Globally consistent here because both keys decay in
                  // lockstep. The threshold is 1 (not 0) so the converged
                  // result (value 1) differs from the max-iterations result
                  // (value 0), proving the loop actually stopped on
                  // convergence.
                  builder.newPlan()
                      .stateSource("values", schema)
                      .singleAggregation({}, {"sum(val)"})
                      .project({"a0 <= 1 AS converged"})
                      .planNode(),
                  100),
              /*outputStateEntry=*/"values")
          .planNode();

  // 8 -> 4 -> 2 -> 1: converges at value 1 after exactly three iterations.  The
  // third column is each worker's actual loop-iteration count; both must be 3.
  // Had convergence not fired, the loop would run to maxIterations (100) and
  // decay to 0 -- so value 1 and iteration count 3 (not 0 and 100) confirm the
  // loop stopped on the synchronized convergence verdict.
  std::vector<std::tuple<int64_t, int64_t, int64_t>> expected{
      {0, 1, 3},
      {1, 1, 3},
  };
  EXPECT_THAT(
      // Pre-partitioned, balanced: worker 0 owns key 0, worker 1 owns key 1
      // (matching key % 2).  Both start at 8.
      withIterations(
          runOnWorkers(plan, {makeKeyValueRow(0, 8), makeKeyValueRow(1, 8)})),
      testing::UnorderedElementsAreArray(expected));
}

// An all-reduce built from existing nodes, with REPLICATED (not sharded) state.
// Every worker holds the same one-row entry.  Each iteration a worker
// broadcasts its local contribution, so every worker receives every peer's
// contribution and aggregates them into the identical new value -- reduce +
// broadcast, i.e. an all-reduce, from PartitionedOutput + Exchange +
// Aggregation alone, with no dedicated reduction node.
//
// Because the resulting state is identical on every worker, convergence is a
// purely local test on it and is globally consistent by construction; no
// cross-worker reduction is needed for the verdict either.
TEST_P(FixedPointTest, allReduceOverReplicatedState) {
  auto schema = ROW({"key", "val"}, BIGINT());

  auto builder = planBuilder();
  auto plan = builder.newPlan()
                  .fixedPoint(
                      {std::make_shared<VectorStateDeclaration>(
                          "total",
                          schema,
                          builder.newPlan().tableScan(schema).planNode())},
                      {builder.newPlan()
                           .stateSource("total", schema)
                           .partitionedOutputBroadcast()
                           .planNode(),
                       // Sums every peer's contribution: the same total on
                       // every worker.
                       builder.newPlan()
                           .exchange(schema)
                           .singleAggregation({}, {"sum(val)"})
                           .project({"CAST(0 AS BIGINT) AS key", "a0 AS val"})
                           .planNode()},
                      ConvergenceConfig::converging(
                          builder.newPlan()
                              .stateSource("total", schema)
                              .project({"val >= 8 AS converged"})
                              .planNode(),
                          100),
                      /*outputStateEntry=*/"total")
                  .planNode();

  // Each iteration sums both workers' equal values, doubling the replicated
  // total: 1 -> 2 -> 4 -> 8, converging after exactly three iterations.  Both
  // workers must report the same value and the same iteration count -- the
  // property that keeps a replicated fixed point in lockstep.
  std::vector<std::tuple<int64_t, int64_t, int64_t>> expected{
      {0, 8, 3},
      {0, 8, 3},
  };
  EXPECT_THAT(
      // Every worker starts from the same replicated row.
      withIterations(
          runOnWorkers(plan, {makeKeyValueRow(0, 1), makeKeyValueRow(0, 1)})),
      testing::UnorderedElementsAreArray(expected));
}

// A reduce-scatter followed by an all-gather, over REPLICATED state.  Every
// worker holds the same row per key.  Each iteration a worker shuffles its rows
// to each key's owner, the owner combines them, and broadcasts the result, so
// every worker ends the iteration with the same rows.  Each key is combined
// once, by its owner, and every worker receives the owner's rows, which keeps
// the copies identical.  The body mixes a shuffle across the workers with a
// broadcast, which reaches every worker the loop runs on.
TEST_P(FixedPointTest, shuffleThenBroadcast) {
  constexpr int32_t kNumWorkers{2};
  auto schema = ROW({"key", "val"}, BIGINT());

  auto builder = planBuilder();
  auto plan =
      builder.newPlan()
          .fixedPoint(
              {std::make_shared<VectorStateDeclaration>(
                  "totals",
                  schema,
                  builder.newPlan().tableScan(schema).planNode())},
              {builder.newPlan()
                   .stateSource("totals", schema)
                   .partitionedOutput(
                       {"key"},
                       kNumWorkers,
                       /*replicateNullsAndAny=*/false,
                       std::make_shared<ModuloPartitionFunctionSpec>())
                   .planNode(),
               // On each key's owner: sums every worker's row for the key.
               builder.newPlan()
                   .exchange(schema)
                   .singleAggregation({"key"}, {"sum(val) AS val"})
                   .partitionedOutputBroadcast()
                   .planNode(),
               builder.newPlan().exchange(schema).planNode()},
              ConvergenceConfig::converging(
                  builder.newPlan()
                      .stateSource("totals", schema)
                      .singleAggregation({}, {"min(val) AS val"})
                      .project({"val >= 8 AS converged"})
                      .planNode(),
                  100),
              /*outputStateEntry=*/"totals")
          .planNode();

  // Each iteration sums both workers' equal rows for a key, doubling every
  // total: 1 -> 2 -> 4 -> 8, converging after exactly three iterations.  Every
  // worker must hold both keys with the same value and report the same
  // iteration count.
  std::vector<std::tuple<int64_t, int64_t, int64_t>> expected{
      {0, 8, 3},
      {1, 8, 3},
      {0, 8, 3},
      {1, 8, 3},
  };
  auto start = makeRowVector(
      {"key", "val"},
      {makeFlatVector<int64_t>({0, 1}), makeFlatVector<int64_t>({1, 1})});
  EXPECT_THAT(
      // Every worker starts from the same replicated rows.
      withIterations(runOnWorkers(plan, {start, start})),
      testing::UnorderedElementsAreArray(expected));
}

// A kFixed stage narrower than the loop: worker 2 runs the first and last
// stages but not the middle one, which runs on workers 0 and 1.  The middle
// stage reads all three workers, and the last stage reads the two that run
// the middle one.  Every worker starts with the same row per key, the middle
// stage sums each key over the workers, and the last stage holds key k on
// worker k.
TEST_P(FixedPointTest, fixedStageOnSomeWorkers) {
  constexpr int32_t kNumWorkers{3};
  auto schema = ROW({"key", "val"}, BIGINT());

  auto builder = planBuilder();
  auto plan = builder.newPlan()
                  .fixedPoint(
                      {std::make_shared<VectorStateDeclaration>(
                          "values",
                          schema,
                          builder.newPlan().tableScan(schema).planNode())},
                      {builder.newPlan()
                           .stateSource("values", schema)
                           .partitionedOutput({"key"}, 2)
                           .planNode(),
                       builder.newPlan()
                           .exchange(schema)
                           .singleAggregation({"key"}, {"sum(val) AS val"})
                           .partitionedOutput(
                               {"key"},
                               kNumWorkers,
                               /*replicateNullsAndAny=*/false,
                               std::make_shared<ModuloPartitionFunctionSpec>())
                           .planNode(),
                       builder.newPlan().exchange(schema).planNode()},
                      ConvergenceConfig::withMaxIterations(1),
                      /*outputStateEntry=*/"values")
                  .planNode();
  ASSERT_EQ(
      plan->as<FixedPointNode>()->body().stage(2).type,
      core::StageType::kFixed);
  ASSERT_EQ(plan->as<FixedPointNode>()->body().stage(2).numRemotePartitions, 2);

  auto start = makeRowVector(
      {"key", "val"},
      {makeFlatVector<int64_t>({0, 1, 2}), makeFlatVector<int64_t>({1, 1, 1})});
  const auto runs = runOnWorkers(plan, {start, start, start});

  ASSERT_EQ(runs.size(), kNumWorkers);
  for (int32_t worker = 0; worker < kNumWorkers; ++worker) {
    SCOPED_TRACE(fmt::format("worker {}", worker));
    EXPECT_THAT(
        runs[worker].rows,
        testing::ElementsAre(std::pair<int64_t, int64_t>{worker, 3}));
    const auto planStats = toPlanStats(runs[worker].taskStats);
    const auto& stages = plan->as<FixedPointNode>()->body().stages();
    std::vector<size_t> bodyPlans;
    for (size_t i = 0; i < stages.size(); ++i) {
      if (planStats.contains(stages[i].plan->id())) {
        bodyPlans.push_back(i);
      }
    }
    if (worker < 2) {
      EXPECT_THAT(bodyPlans, testing::ElementsAre(0, 1, 2));
    } else {
      EXPECT_THAT(bodyPlans, testing::ElementsAre(0, 2));
    }
  }
}

// An AssignUniqueId in a loop body takes its ids from the worker's task, so
// they do not repeat across stages, iterations or workers.  Each iteration,
// both stages number every row of the last iteration's delta: the first
// writes its id as the key, the second as the value.
TEST_P(FixedPointTest, assignUniqueIdInBody) {
  constexpr int32_t kNumWorkers{2};
  constexpr int32_t kNumIterations{3};
  auto schema = ROW({"key", "val"}, BIGINT());

  auto builder = planBuilder();
  auto plan =
      builder.newPlan()
          .fixedPoint(
              {core::VectorState("rows", schema, /*append=*/true)
                   .initial(builder.newPlan().tableScan(schema).planNode())},
              {builder.newPlan()
                   .stateSource("rows", schema, /*delta=*/true)
                   .assignUniqueId("id")
                   .project({"id AS key", "val"})
                   .partitionedOutput({"key"}, kNumWorkers)
                   .planNode(),
               builder.newPlan()
                   .exchange(schema)
                   .assignUniqueId("id")
                   .project({"key", "id AS val"})
                   .planNode()},
              ConvergenceConfig::withMaxIterations(kNumIterations),
              /*outputStateEntry=*/"rows")
          .planNode();

  // Each worker starts with one row, so each iteration numbers two rows in
  // each stage.
  constexpr int64_t kSeed{-1};
  std::vector<int64_t> ids;
  for (const auto& run : runOnWorkers(
           plan,
           {makeKeyValueRow(kSeed, kSeed), makeKeyValueRow(kSeed, kSeed)})) {
    for (const auto& [key, val] : run.rows) {
      if (val != kSeed) {
        ids.push_back(key);
        ids.push_back(val);
      }
    }
  }
  ASSERT_THAT(ids, testing::SizeIs(2 * kNumWorkers * kNumIterations));
  EXPECT_EQ(std::set<int64_t>(ids.begin(), ids.end()).size(), ids.size());
}

// A step that needs a global value: each key takes its neighbor's value through
// a shuffle by key, plus the total over every worker.  Every worker reduces its
// part, worker 0 alone combines the parts, and broadcasts the total to the
// root, which reads both shuffles -- the general form of PageRank's dangling
// total.
TEST_P(FixedPointTest, bodyFragments) {
  constexpr int32_t kNumWorkers{2};
  auto schema = ROW({"key", "val"}, BIGINT());

  auto builder = planBuilder();
  // Sends each key's value to its neighbor's owner.
  auto neighbors = builder.newPlan()
                       .stateSource("values", schema)
                       .project({"(key + 1) % 2 AS key", "val"})
                       .partitionedOutput(
                           {"key"},
                           kNumWorkers,
                           /*replicateNullsAndAny=*/false,
                           std::make_shared<ModuloPartitionFunctionSpec>())
                       .planNode();
  // Gathers each worker's partial total to worker 0.
  auto partialTotals = builder.newPlan()
                           .stateSource("values", schema)
                           .singleAggregation({}, {"sum(val) AS total"})
                           .gather()
                           .planNode();
  core::PlanNodeId partialsExchange;
  auto total = builder.newPlan()
                   .exchange(ROW("total", BIGINT()))
                   .capturePlanNodeId(partialsExchange)
                   .singleAggregation({}, {"sum(total) AS total"})
                   .partitionedOutputBroadcast()
                   .planNode();
  core::PlanNodeId neighborsExchange;
  core::PlanNodeId totalExchange;
  auto newValues = builder.newPlan()
                       .exchange(schema)
                       .capturePlanNodeId(neighborsExchange)
                       .nestedLoopJoin(
                           builder.newPlan()
                               .exchange(ROW("total", BIGINT()))
                               .capturePlanNodeId(totalExchange)
                               .planNode(),
                           {"key", "val", "total"})
                       .project({"key", "val + total AS val"})
                       .planNode();
  auto plan =
      builder.newPlan()
          .fixedPoint(
              {std::make_shared<VectorStateDeclaration>(
                  "values",
                  schema,
                  builder.newPlan().tableScan(schema).planNode())},
              core::MultiStagePlan({
                  {.id = 1, .plan = neighbors},
                  {.id = 2, .plan = partialTotals},
                  {.id = 3,
                   .type = core::StageType::kSingle,
                   .plan = total,
                   .inputs = {{partialsExchange, 2}}},
                  {.id = 4,
                   .type = core::StageType::kFixed,
                   .numRemotePartitions = kNumWorkers,
                   .plan = newValues,
                   .inputs = {{neighborsExchange, 1}, {totalExchange, 3}}},
              }),
              sumVerdict(builder, schema, "sum(val)", "total >= 81"),
              /*outputStateEntry=*/"values")
          .planNode();

  // Each key becomes its neighbor's value plus the total, so the total triples
  // every iteration: 1 + 2 = 3 -> 5 + 4 = 9 -> 13 + 14 = 27 -> 41 + 40 = 81,
  // converging after exactly three iterations.
  std::vector<std::tuple<int64_t, int64_t, int64_t>> expected{
      {0, 41, 3},
      {1, 40, 3},
  };
  EXPECT_THAT(
      withIterations(
          runOnWorkers(plan, {makeKeyValueRow(0, 1), makeKeyValueRow(1, 2)})),
      testing::UnorderedElementsAreArray(expected));
}

// A convergence criterion that shuffles.  The body here needs no exchange, so
// each worker's shard stays private and the two workers hold different values;
// the criterion is a global sum, which neither can evaluate alone.  This is the
// shape PageRank's post-update RMSE needs: a statistic of the state the
// iteration just committed, reduced across workers.  It cannot be folded into
// the body, because the last body plan's output *is* the committed state, so a
// reducing stage placed after it would replace the state with the scalar.  The
// convergence sequence therefore gathers every worker's partial to worker 0,
// which sums them and shares its verdict, so both workers stop on the same
// iteration.  No body shuffle gives this loop a width, so the test names it.
TEST_P(FixedPointTest, convergenceShuffle) {
  auto schema = ROW({"key", "val"}, BIGINT());

  auto builder = planBuilder();
  auto plan = builder.newPlan()
                  .fixedPoint(
                      std::make_shared<VectorStateDeclaration>(
                          "values",
                          schema,
                          builder.newPlan().tableScan(schema).planNode()),
                      builder.newPlan()
                          .stateSource("values", schema)
                          .project({"key", "val + 1 AS val"}),
                      sumVerdict(builder, schema, "sum(val)", "total >= 16"),
                      /*outputStateEntry=*/"values")
                  .planNode();
  // Worker 0 starts at 0 and worker 1 at 10, so no local value ever equals the
  // global sum and a local-only criterion could not agree across workers.
  // Values move 0,10 -> 1,11 -> 2,12 -> 3,13; the global sum reaches 16 on the
  // third iteration.  Both workers stop there, on values (3 and 13) that differ
  // from each other and from the total.
  std::vector<std::tuple<int64_t, int64_t, int64_t>> expected{
      {0, 3, 3},
      {1, 13, 3},
  };
  const auto runs =
      runOnWorkers(plan, {makeKeyValueRow(0, 0), makeKeyValueRow(1, 10)});
  EXPECT_THAT(
      withIterations(runs), testing::UnorderedElementsAreArray(expected));
}

// A verdict plan can finish before it reads every worker's rows: here a limit
// ends it after worker 0's row, before worker 1 creates the producer it would
// read next. Worker 1's producer does not wait for that reader, so the loop
// finishes. Worker 1 creates its producer only once worker 0 has published the
// verdict.
TEST_P(FixedPointTest, verdictEndsBeforePeerProducer) {
  // A materialized consumer reads only once every producer has committed, so
  // its verdict cannot come before a peer's producer exists.
  if (isMaterializedShuffle()) {
    return;
  }
  auto schema = ROW({"key", "val"}, BIGINT());

  core::PlanNodeId gatherId;

  auto builder = planBuilder();
  auto plan = builder
                  .fixedPoint(
                      std::make_shared<VectorStateDeclaration>(
                          "values",
                          schema,
                          builder.newPlan().tableScan(schema).planNode()),
                      builder.newPlan()
                          .stateSource("values", schema)
                          .project({"key", "val + 1 AS val"}),
                      ConvergenceConfig::globalVerdict(
                          {
                              builder.newPlan()
                                  .stateSource("values", schema)
                                  .gather()
                                  .capturePlanNodeId(gatherId)
                                  .planNode(),
                          },
                          builder.newPlan()
                              .exchange(schema)
                              .limit(0, 1, false)
                              .project({"true AS converged"})
                              .planNode(),
                          /*maxIterations=*/10),
                      /*outputStateEntry=*/"values")
                  .planNode();

  auto options = withVerdictHooks(localOptions());

  // Worker 1 waits on the loop's thread, so worker 0 needs a thread of its
  // own.
  folly::CPUThreadPoolExecutor orchestrationExecutor(2);
  options.orchestrationExecutor = &orchestrationExecutor;

  auto published = std::make_shared<folly::Baton<>>();
  options.publishVerdict = [published,
                            basePublishVerdict = options.publishVerdict](
                               const FixedPointOptions::LoopAddress& workerZero,
                               int32_t iteration,
                               bool converged) {
    basePublishVerdict(workerZero, iteration, converged);
    published->post();
  };

  auto customize = [&](FixedPointOptions& run) {
    run.orchestrationExecutor = options.orchestrationExecutor;
    run.publishVerdict = options.publishVerdict;
    run.awaitVerdict = options.awaitVerdict;
    run.prepareStep = [published, basePrepareStep = run.prepareStep, gatherId](
                          const FixedPointOptions::LoopAddress& self,
                          int32_t iteration,
                          const core::MultiStagePlan& plan,
                          const std::vector<int32_t>& producerStageIds,
                          folly::CancellationToken cancel) {
      if (self.worker == 1 &&
          std::ranges::any_of(producerStageIds, [&](int32_t id) {
            return plan.stage(id).plan->id() == gatherId;
          })) {
        EXPECT_TRUE(published->try_wait_for(std::chrono::seconds(10)));
      }
      return basePrepareStep(
          self, iteration, plan, producerStageIds, std::move(cancel));
    };
  };

  std::vector<std::tuple<int64_t, int64_t, int64_t>> expected{
      {0, 1, 1},
      {1, 11, 1},
  };
  EXPECT_THAT(
      withIterations(runOnWorkers(
          plan, {makeKeyValueRow(0, 0), makeKeyValueRow(1, 10)}, customize)),
      testing::UnorderedElementsAreArray(expected));
}

// A body that does not shuffle keeps no worker waiting for its peers between
// verdicts, so one worker can ask for the next iteration's verdict while
// another has yet to ask for the current one. Here the second request for the
// first verdict waits until a worker asks for the next, and FixedPointVerdicts
// answers it "not converged".
TEST_P(FixedPointTest, verdictRequestOrder) {
  auto schema = ROW({"key", "val"}, BIGINT());

  auto builder = planBuilder();
  auto plan = builder
                  .fixedPoint(
                      std::make_shared<VectorStateDeclaration>(
                          "values",
                          schema,
                          builder.newPlan().tableScan(schema).planNode()),
                      builder.newPlan()
                          .stateSource("values", schema)
                          .project({"key", "val + 1 AS val"}),
                      ConvergenceConfig::globalVerdict(
                          {
                              builder.newPlan()
                                  .stateSource("values", schema)
                                  .gather()
                                  .planNode(),
                          },
                          builder.newPlan()
                              .exchange(schema)
                              .singleAggregation({}, {"max(val) AS m"})
                              .project({"m >= 2 AS converged"})
                              .planNode(),
                          /*maxIterations=*/10),
                      /*outputStateEntry=*/"values")
                  .planNode();

  auto verdicts = std::make_shared<FixedPointVerdicts>();
  auto options = localOptions();
  options.publishVerdict = [verdicts](
                               const FixedPointOptions::LoopAddress& workerZero,
                               int32_t iteration,
                               bool converged) {
    verdicts->publish("w0", workerZero.nesting, iteration, converged);
  };

  // The first verdict's iteration, how many workers have asked for it, and
  // the promise that releases the held request.
  struct Requests {
    std::optional<int32_t> first;
    int32_t numFirst{0};
    folly::SharedPromise<folly::Unit> next;
  };
  auto requests = std::make_shared<folly::Synchronized<Requests>>();
  auto reordered = std::make_shared<std::atomic<bool>>(false);
  options.awaitVerdict = [verdicts, requests, reordered](
                             const FixedPointOptions::LoopAddress& workerZero,
                             int32_t iteration,
                             const folly::CancellationToken& /*cancel*/)
      -> folly::SemiFuture<bool> {
    bool hold{false};
    bool release{false};
    auto next = folly::SemiFuture<folly::Unit>::makeEmpty();
    {
      auto locked = requests->wlock();
      if (!locked->first.has_value()) {
        locked->first = iteration;
      }
      if (iteration == *locked->first && ++locked->numFirst == 2) {
        hold = true;
        next = locked->next.getSemiFuture();
      }
      release = iteration == *locked->first + 1 && !locked->next.isFulfilled();
    }
    if (hold) {
      return std::move(next)
          .within(std::chrono::seconds(30))
          .defer([verdicts, workerZero, iteration](folly::Try<folly::Unit>&&) {
            return verdicts->get("w0", workerZero.nesting, iteration);
          });
    }
    auto verdict = verdicts->get("w0", workerZero.nesting, iteration);
    if (release) {
      reordered->store(true);
      auto locked = requests->wlock();
      if (!locked->next.isFulfilled()) {
        locked->next.setValue();
      }
    }
    return verdict;
  };

  std::vector<std::tuple<int64_t, int64_t, int64_t>> expected{
      {0, 2, 2},
      {1, 2, 2},
      {2, 2, 2},
  };
  EXPECT_THAT(
      withIterations(runOnWorkers(
          plan,
          {makeKeyValueRow(0, 0), makeKeyValueRow(1, 0), makeKeyValueRow(2, 0)},
          [&](FixedPointOptions& run) {
            run.orchestrationExecutor = options.orchestrationExecutor;
            run.publishVerdict = options.publishVerdict;
            run.awaitVerdict = options.awaitVerdict;
          })),
      testing::UnorderedElementsAreArray(expected));
  EXPECT_TRUE(reordered->load());
}

// A loop whose verdict plan stops at the first row with val < 5. The body adds
// 1 to each val and moves no rows between workers. 'builder' sets the shuffle
// transport.
core::PlanNodePtr firstUnconvergedRowPlan(PlanBuilder builder) {
  auto schema = ROW({"key", "val"}, BIGINT());
  return builder
      .fixedPoint(
          std::make_shared<VectorStateDeclaration>(
              "values", schema, builder.newPlan().tableScan(schema).planNode()),
          builder.newPlan()
              .stateSource("values", schema)
              .project({"key", "val + 1 AS val"}),
          ConvergenceConfig::globalVerdict(
              {
                  builder.newPlan()
                      .stateSource("values", schema)
                      .filter("val < 5")
                      .limit(0, 1, /*isPartial=*/true)
                      .gather()
                      .planNode(),
              },
              builder.newPlan()
                  .exchange(schema)
                  .limit(0, 1, /*isPartial=*/false)
                  .singleAggregation({}, {"count(1) AS n"})
                  .project({"n = 0 AS converged"})
                  .planNode(),
              /*maxIterations=*/10),
          /*outputStateEntry=*/"values")
      .planNode();
}

// Worker 0 decides each early verdict from its own unconverged row, without
// waiting for its peers' rows, so it runs ahead: here it publishes the third
// verdict while a peer has yet to receive the second, and FixedPointVerdicts
// answers that peer "not converged".
TEST_P(FixedPointTest, verdictRunAhead) {
  auto verdicts = std::make_shared<FixedPointVerdicts>();
  // Releases the first request for iteration 1 once iteration 2 is published.
  auto published = std::make_shared<folly::SharedPromise<folly::Unit>>();
  auto held = std::make_shared<std::atomic<bool>>(false);
  auto ranAhead = std::make_shared<std::atomic<bool>>(false);

  auto options = localOptions();
  options.publishVerdict = [verdicts, published, held, ranAhead](
                               const FixedPointOptions::LoopAddress& workerZero,
                               int32_t iteration,
                               bool converged) {
    verdicts->publish("w0", workerZero.nesting, iteration, converged);
    if (iteration == 2) {
      ranAhead->store(held->load());
      published->setValue();
    }
  };
  options.awaitVerdict = [verdicts, published, held](
                             const FixedPointOptions::LoopAddress& workerZero,
                             int32_t iteration,
                             const folly::CancellationToken& /*cancel*/)
      -> folly::SemiFuture<bool> {
    if (iteration == 1 && !held->exchange(true)) {
      return published->getSemiFuture()
          .within(std::chrono::seconds(30))
          .defer([verdicts, workerZero](folly::Try<folly::Unit>&&) {
            return verdicts->get("w0", workerZero.nesting, 1);
          });
    }
    return verdicts->get("w0", workerZero.nesting, iteration);
  };

  std::vector<std::tuple<int64_t, int64_t, int64_t>> expected{
      {0, 5, 5},
      {1, 5, 5},
      {2, 5, 5},
  };
  EXPECT_THAT(
      withIterations(runOnWorkers(
          firstUnconvergedRowPlan(planBuilder()),
          {makeKeyValueRow(0, 0), makeKeyValueRow(1, 0), makeKeyValueRow(2, 0)},
          [&](FixedPointOptions& run) {
            run.orchestrationExecutor = options.orchestrationExecutor;
            run.publishVerdict = options.publishVerdict;
            run.awaitVerdict = options.awaitVerdict;
          })),
      testing::UnorderedElementsAreArray(expected));
  EXPECT_TRUE(ranAhead->load());
}

// A verdict that combines two statistics gathered by separate fragments: a sum
// and a count of every worker's values.  Worker 0 alone reads both gathers and
// shares its verdict.
TEST_P(FixedPointTest, convergenceFragments) {
  auto schema = ROW({"key", "val"}, BIGINT());

  auto builder = planBuilder();
  auto totals = builder.newPlan()
                    .stateSource("values", schema)
                    .singleAggregation({}, {"sum(val) AS total"})
                    .gather()
                    .planNode();
  auto counts = builder.newPlan()
                    .stateSource("values", schema)
                    .singleAggregation({}, {"count(1) AS n"})
                    .gather()
                    .planNode();
  core::PlanNodeId totalsExchange;
  core::PlanNodeId countsExchange;
  auto verdict = builder.newPlan()
                     .exchange(ROW("total", BIGINT()))
                     .capturePlanNodeId(totalsExchange)
                     .singleAggregation({}, {"sum(total) AS total"})
                     .nestedLoopJoin(
                         builder.newPlan()
                             .exchange(ROW("n", BIGINT()))
                             .capturePlanNodeId(countsExchange)
                             .singleAggregation({}, {"sum(n) AS n"})
                             .planNode(),
                         {"total", "n"})
                     .project({"total >= 8 * n AS converged"})
                     .planNode();
  auto plan =
      builder.newPlan()
          .fixedPoint(
              std::make_shared<VectorStateDeclaration>(
                  "values",
                  schema,
                  builder.newPlan().tableScan(schema).planNode()),
              builder.newPlan()
                  .stateSource("values", schema)
                  .project({"key", "val + 1 AS val"}),
              ConvergenceConfig::converging(
                  core::MultiStagePlan({
                      {.id = 1, .plan = totals},
                      {.id = 2, .plan = counts},
                      {.id = 3,
                       .type = core::StageType::kSingle,
                       .plan = verdict,
                       .inputs = {{totalsExchange, 1}, {countsExchange, 2}}},
                  }),
                  /*maxIterations=*/100),
              /*outputStateEntry=*/"values")
          .planNode();
  // Values move 0,10 -> 1,11 -> 2,12 -> 3,13, so the mean of the two reaches 8
  // on the third iteration.  A count of one worker's rows alone would stop the
  // loop on the first.
  std::vector<std::tuple<int64_t, int64_t, int64_t>> expected{
      {0, 3, 3},
      {1, 13, 3},
  };
  const auto runs =
      runOnWorkers(plan, {makeKeyValueRow(0, 0), makeKeyValueRow(1, 10)});
  EXPECT_THAT(
      withIterations(runs), testing::UnorderedElementsAreArray(expected));
}

// Only worker 0 runs the verdict plan, so a fixed point nested in it runs on
// worker 0 alone. The nested loop here gathers its own verdict, which it
// decides without waiting for copies on the other workers.
TEST_P(FixedPointTest, nestedInVerdict) {
  auto schema = ROW({"key", "val"}, BIGINT());

  auto builder = planBuilder();
  // Counts val up to 3.
  auto inner = builder.newPlan()
                   .fixedPoint(
                       core::VectorState("inner", schema)
                           .initial(builder.newPlan()
                                        .values({makeKeyValueRow(0, 0)})
                                        .planNode()),
                       builder.newPlan()
                           .stateSource("inner", schema)
                           .project({"key", "val + 1 AS val"}),
                       ConvergenceConfig::globalVerdict(
                           {builder.newPlan()
                                .stateSource("inner", schema)
                                .gather()
                                .planNode()},
                           builder.newPlan()
                               .exchange(schema)
                               .project({"val >= 3 AS converged"})
                               .planNode(),
                           /*maxIterations=*/100))
                   .planNode();

  auto plan =
      builder.newPlan()
          .fixedPoint(
              core::VectorState("values", schema)
                  .initial(builder.newPlan().tableScan(schema).planNode()),
              builder.newPlan()
                  .stateSource("values", schema)
                  .project({"key", "val + 1 AS val"}),
              ConvergenceConfig::globalVerdict(
                  {builder.newPlan()
                       .stateSource("values", schema)
                       .singleAggregation({}, {"sum(val)"})
                       .gather()
                       .planNode()},
                  builder.newPlan()
                      .exchange(ROW("a0", BIGINT()))
                      .singleAggregation({}, {"sum(a0) AS total"})
                      .nestedLoopJoin(inner, {"total", "val"})
                      .project({"total >= 16 AND val = 3"})
                      .planNode(),
                  /*maxIterations=*/100))
          .planNode();

  // Same values as convergenceShuffle: the global sum reaches 16 on the third
  // iteration.
  std::vector<std::tuple<int64_t, int64_t, int64_t>> expected{
      {0, 3, 3},
      {1, 13, 3},
  };
  EXPECT_THAT(
      withIterations(
          runOnWorkers(plan, {makeKeyValueRow(0, 0), makeKeyValueRow(1, 10)})),
      testing::UnorderedElementsAreArray(expected));
}

// One worker cannot host a shuffle across several, so a verdict plan rejects a
// nested fixed point that shuffles.
TEST_P(FixedPointTest, nestedShuffleInVerdict) {
  auto schema = ROW({"key", "val"}, BIGINT());

  auto builder = planBuilder();
  auto inner = builder.newPlan()
                   .fixedPoint(
                       {std::make_shared<VectorStateDeclaration>(
                           "inner",
                           schema,
                           builder.newPlan()
                               .values({makeKeyValueRow(0, 0)})
                               .planNode())},
                       {builder.newPlan()
                            .stateSource("inner", schema)
                            .partitionedOutput({"key"}, 2)
                            .planNode(),
                        builder.newPlan().exchange(schema).planNode()},
                       ConvergenceConfig::withMaxIterations(3),
                       /*outputStateEntry=*/"inner")
                   .planNode();

  VELOX_ASSERT_THROW(
      builder.newPlan().fixedPoint(
          core::VectorState("values", schema)
              .initial(builder.newPlan().tableScan(schema).planNode()),
          builder.newPlan().stateSource("values", schema),
          ConvergenceConfig::globalVerdict(
              {builder.newPlan()
                   .stateSource("values", schema)
                   .singleAggregation({}, {"sum(val)"})
                   .gather()
                   .planNode()},
              builder.newPlan()
                  .exchange(ROW("a0", BIGINT()))
                  .nestedLoopJoin(inner, {"a0", "val"})
                  .project({"a0 >= val"})
                  .planNode(),
              /*maxIterations=*/100)),
      "a fixed point nested in convergence plan 1 runs on the 1 worker(s) "
      "that run it, so it cannot shuffle across 2");
}

// Both chains shuffle: the body re-partitions each iteration and the
// convergence criterion runs its own reduction on top of the state that body
// just committed.  The two chains address their per-iteration producers out of
// the same coordinator hook, so this is what proves their plan indices do not
// collide -- a collision would have one chain's Exchange find the other's
// producer and hang.
TEST_P(FixedPointTest, shuffleInBodyAndConvergence) {
  constexpr int32_t kNumWorkers{2};
  auto schema = ROW({"key", "val"}, BIGINT());

  auto builder = planBuilder();
  auto plan =
      builder.newPlan()
          .fixedPoint(
              {
                  std::make_shared<VectorStateDeclaration>(
                      "values",
                      schema,
                      builder.newPlan().tableScan(schema).planNode()),
              },
              {
                  // Body: re-partition by key % 2 (each key stays on
                  // its worker), then halve.
                  builder.newPlan()
                      .stateSource("values", schema)
                      .partitionedOutput(
                          {"key"},
                          kNumWorkers,
                          /*replicateNullsAndAny=*/false,
                          std::make_shared<ModuloPartitionFunctionSpec>())
                      .planNode(),
                  builder.newPlan()
                      .exchange(schema)
                      .singleAggregation({"key"}, {"sum(val)"})
                      .project({"key", "a0 / 2 AS val"})
                      .planNode(),
              },
              sumVerdict(builder, schema, "sum(val)", "total <= 2"),
              /*outputStateEntry=*/"values")
          .planNode();
  // Worker 0 owns key 0, worker 1 owns key 1; both start at 8.
  // 8 -> 4 -> 2 -> 1 per worker; the global sum reaches 2 after three
  // iterations, and both workers stop on the same one.
  std::vector<std::tuple<int64_t, int64_t, int64_t>> expected{
      {0, 1, 3},
      {1, 1, 3},
  };
  EXPECT_THAT(
      withIterations(
          runOnWorkers(plan, {makeKeyValueRow(0, 8), makeKeyValueRow(1, 8)})),
      testing::UnorderedElementsAreArray(expected));
}

// One row moves to the other worker every iteration, so each worker's delta is
// empty every other iteration. The loop stops only when neither worker has new
// rows.
TEST_P(FixedPointTest, walkAcrossWorkers) {
  constexpr int32_t kNumWorkers{2};
  auto schema = ROW({"key", "val"}, BIGINT());

  auto builder = planBuilder();
  auto plan =
      builder.newPlan()
          .fixedPoint(
              {
                  std::make_shared<VectorStateDeclaration>(
                      "values",
                      schema,
                      builder.newPlan().tableScan(schema).planNode(),
                      /*append=*/true),
              },
              {
                  builder.newPlan()
                      .stateSource("values", schema)
                      .filter("val > 0")
                      .project({"key + 1 AS key", "val - 1 AS val"})
                      .partitionedOutput(
                          {"key"},
                          kNumWorkers,
                          /*replicateNullsAndAny=*/false,
                          std::make_shared<ModuloPartitionFunctionSpec>())
                      .planNode(),
                  builder.newPlan().exchange(schema).planNode(),
              },
              sumVerdict(builder, schema, "count(*)", "total = 0"),
              /*outputStateEntry=*/"values")
          .planNode();
  // Worker 0 starts the walk at key 0 with a budget of 3.  Worker 1's row has
  // no budget, so it stays.
  // (0, 3) on worker 0 -> (1, 2) on worker 1 -> (2, 1) on worker 0 -> (3, 0)
  // on worker 1; the fourth iteration adds no row, and both workers stop
  // there.
  std::vector<std::tuple<int64_t, int64_t, int64_t>> expected{
      {0, 3, 4},
      {2, 1, 4},
      {1, 0, 4},
      {1, 2, 4},
      {3, 0, 4},
  };
  EXPECT_THAT(
      withIterations(
          runOnWorkers(plan, {makeKeyValueRow(0, 3), makeKeyValueRow(1, 0)})),
      testing::UnorderedElementsAreArray(expected));
}

// A failure on either side of the verdict fails the loop rather than leaving
// any worker waiting: worker 0 failing to compute or publish the verdict, or a
// worker that cannot receive it.
TEST_P(FixedPointTest, verdictFailures) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  auto run = [&](ConvergenceConfig convergence,
                 const FixedPointOptions* options = nullptr) {
    std::function<void(FixedPointOptions&)> customize;
    if (options != nullptr) {
      customize = [options](FixedPointOptions& runOptions) {
        if (options->publishVerdict) {
          runOptions.publishVerdict = options->publishVerdict;
        }
        if (options->awaitVerdict) {
          runOptions.awaitVerdict = options->awaitVerdict;
        }
      };
    }
    auto plan =
        builder.newPlan()
            .fixedPoint(
                core::VectorState("values", schema)
                    .initial(builder.newPlan().tableScan(schema).planNode()),
                builder.newPlan()
                    .stateSource("values", schema)
                    .project({"key", "val + 1 AS val"}),
                std::move(convergence))
            .planNode();
    return runOnWorkers(
        plan, {makeKeyValueRow(0, 0), makeKeyValueRow(1, 0)}, customize);
  };

  VELOX_ASSERT_THROW(
      run(sumVerdict(builder, schema, "sum(val)", "total / 0 >= 0")),
      "division by zero");

  VELOX_ASSERT_THROW(
      run(ConvergenceConfig::globalVerdict(
          {builder.newPlan()
               .stateSource("values", schema)
               .singleAggregation({}, {"sum(val)"})
               .gather()
               .planNode()},
          builder.newPlan()
              .exchange(ROW("a0", BIGINT()))
              .filter("a0 < 0")
              .project({"a0 >= 0"})
              .planNode(),
          /*maxIterations=*/100)),
      "The convergence sequence must produce exactly one row");

  FixedPointOptions options;
  options.publishVerdict =
      [](const FixedPointOptions::LoopAddress& /*workerZero*/,
         int32_t /*iteration*/,
         bool /*converged*/) { VELOX_FAIL("Injected publish failure"); };
  VELOX_ASSERT_THROW(
      run(sumVerdict(builder, schema, "sum(val)", "total >= 100"), &options),
      "Injected publish failure");

  options = FixedPointOptions{};
  options.awaitVerdict =
      [](const FixedPointOptions::LoopAddress& /*workerZero*/,
         int32_t /*iteration*/,
         const folly::CancellationToken& /*cancel*/) {
        return folly::makeSemiFutureWith(
            []() -> bool { VELOX_FAIL("Worker 0 is unreachable"); });
      };
  VELOX_ASSERT_THROW(
      run(sumVerdict(builder, schema, "sum(val)", "total >= 100"), &options),
      "Worker 0 is unreachable");
}

// A complete KMeans, expressed with ordinary relational nodes -- no imperative
// operator and no dedicated reduction node.  Six points form two obvious
// clusters; from deliberately off-centre seeds the loop converges to their
// means.  One iteration:
//
//   assign  -- cross join points x centroids, keep each point's nearest slot;
//   update  -- sum and count per slot, then RIGHT join the old centroids so a
//              slot that drew no points keeps its previous position;
//   measure -- record each slot's squared movement, which drives convergence.
//
// The trailing Project scales the coordinates to integers so the exact fixed
// point is asserted rather than a float tolerance.
TEST_P(FixedPointTest, kMeans) {
  auto pointsType =
      ROW({{"point_id", BIGINT()}, {"x", DOUBLE()}, {"y", DOUBLE()}});
  auto centroidsType = ROW(
      {{"slot", BIGINT()},
       {"cx", DOUBLE()},
       {"cy", DOUBLE()},
       {"movement", DOUBLE()}});
  auto builder = planBuilder();

  // Two tight clusters around (1.33, 1.33) and (8.33, 8.33).
  auto pointRows = makeRowVector(
      {"point_id", "x", "y"},
      {makeFlatVector<int64_t>({0, 1, 2, 3, 4, 5}),
       makeFlatVector<double>({1.0, 2.0, 1.0, 8.0, 9.0, 8.0}),
       makeFlatVector<double>({1.0, 1.0, 2.0, 8.0, 8.0, 9.0})});
  // Seeds sit off-centre so the centroids have to move.  Slot 2 is far from
  // every point and so draws none, exercising the empty-cluster path: it must
  // keep its seeded position instead of becoming null.  The seed movement is
  // never read: convergence runs only after an iteration has overwritten it.
  auto centroidRows = makeRowVector(
      {"slot", "cx", "cy", "movement"},
      {makeFlatVector<int64_t>({0, 1, 2}),
       makeFlatVector<double>({2.0, 8.0, 100.0}),
       makeFlatVector<double>({1.0, 8.0, 100.0}),
       makeFlatVector<double>({0.0, 0.0, 0.0})});

  auto plan =
      builder.newPlan()
          .fixedPoint(
              {std::make_shared<VectorStateDeclaration>(
                   "points",
                   pointsType,
                   builder.newPlan().values(pointRows).planNode()),
               std::make_shared<VectorStateDeclaration>(
                   "centroids",
                   centroidsType,
                   builder.newPlan().values(centroidRows).planNode())},
              builder.newPlan()
                  .stateSource("points", pointsType)
                  .nestedLoopJoin(
                      builder.newPlan()
                          .stateSource("centroids", centroidsType)
                          .planNode(),
                      {"point_id", "x", "y", "slot", "cx", "cy"})
                  .project(
                      {"point_id",
                       "x",
                       "y",
                       "slot",
                       "(x - cx) * (x - cx) + (y - cy) * (y - cy) AS d2"})
                  // Nearest slot per point; x and y are constant within
                  // a point_id.
                  .singleAggregation(
                      {"point_id"},
                      {"min_by(slot, d2) AS slot",
                       "min(x) AS x",
                       "min(y) AS y"})
                  .singleAggregation(
                      {"slot"},
                      {"sum(x) AS sx", "sum(y) AS sy", "count(1) AS cnt"})
                  // RIGHT join keeps every declared slot: an empty
                  // cluster has a null count, and the coalesce below
                  // then retains its old centroid.
                  .hashJoin(
                      "slot = old_slot",
                      // Old centroids, renamed so the RIGHT join below
                      // can carry both sides.
                      builder.newPlan()
                          .stateSource("centroids", centroidsType)
                          .project(
                              {"slot AS old_slot",
                               "cx AS old_cx",
                               "cy AS old_cy"})
                          .planNode(),
                      {"old_slot", "old_cx", "old_cy", "sx", "sy", "cnt"},
                      core::JoinType::kRight)
                  // Velox has no divide(DOUBLE, BIGINT); cast the count
                  // once.
                  .project(
                      {"old_slot",
                       "old_cx",
                       "old_cy",
                       "sx",
                       "sy",
                       "CAST(cnt AS DOUBLE) AS n"})
                  .project(
                      {"old_slot AS slot",
                       "coalesce(sx / n, old_cx) AS cx",
                       "coalesce(sy / n, old_cy) AS cy",
                       "coalesce("
                       "(sx / n - old_cx) * (sx / n - old_cx) + "
                       "(sy / n - old_cy) * (sy / n - old_cy), 0.0) AS movement"}),
              ConvergenceConfig::converging(
                  // Converged once no centroid moved.
                  builder.newPlan()
                      .stateSource("centroids", centroidsType)
                      .singleAggregation({}, {"max(movement)"})
                      .project({"a0 <= 1e-9 AS converged"})
                      .planNode(),
                  20),
              /*outputStateEntry=*/"centroids")
          .project(
              {"CAST(round(cx * 100.0) AS BIGINT) AS cx100",
               "CAST(round(cy * 100.0) AS BIGINT) AS cy100"})
          .planNode();

  // Means of the two clusters: (4/3, 4/3) and (25/3, 25/3), scaled by 100; the
  // point-less slot keeps its seed.  errorWhenMaxIterationReached defaults to
  // true, so a loop that never converged would throw rather than reach these.
  auto expected = makeRowVector({
      makeFlatVector<int64_t>({133, 833, 10000}),
      makeFlatVector<int64_t>({133, 833, 10000}),
  });
  for (const bool serial : {true, false}) {
    SCOPED_TRACE(serial ? "serial" : "parallel");
    AssertQueryBuilder(plan)
        .serialExecution(serial)
        .fixedPointOptions(&localOptions())
        .assertResults(expected);
  }
}

// The same KMeans across two workers: the points are sharded, the centroids are
// replicated, and each iteration reduces the per-slot statistics across workers
// so that every worker installs the next centroid set.  The reduction is an
// all-reduce assembled from existing nodes -- each worker replicates its local
// statistics once per destination and shuffles them, so plan 1 sees every
// worker's contribution and aggregates them globally (see
// allReduceOverReplicatedState for the mechanism on its own).  Worker 0 decides
// when to stop over its own centroids and alone emits them, so every worker
// stops on the same iteration and the output holds each centroid once.
TEST_P(FixedPointTest, kMeansTwoWorkers) {
  constexpr int32_t kNumWorkers{2};
  auto pointsType = ROW({"point_id", "x", "y"}, BIGINT());
  // Coordinates first, so the harness (which reads the first two BIGINT
  // columns) collects the centroid positions.
  auto centroidsType = ROW({"cx", "cy", "slot", "movement"}, BIGINT());
  auto shuffleType = ROW({"destination", "slot", "sx", "sy", "cnt"}, BIGINT());

  // The coordinator pre-shards the points: worker 0 owns the cluster near
  // (100, 100), worker 1 the cluster near (800, 800).  Coordinates are scaled
  // by 100, so the means below land on exact integers.
  std::vector<RowVectorPtr> pointShards{
      makeRowVector(
          pointsType->names(),
          {
              makeFlatVector<int64_t>({0, 1, 2}),
              makeFlatVector<int64_t>({100, 200, 100}),
              makeFlatVector<int64_t>({100, 100, 200}),
          }),
      makeRowVector(
          pointsType->names(),
          {
              makeFlatVector<int64_t>({3, 4, 5}),
              makeFlatVector<int64_t>({800, 900, 800}),
              makeFlatVector<int64_t>({800, 800, 900}),
          })};

  auto builder = planBuilder();
  // Replicated seeds, identical on every worker; slot 2 again draws no
  // points.
  auto centroidRows = makeRowVector(
      centroidsType->names(),
      {
          makeFlatVector<int64_t>({200, 800, 10000}),
          makeFlatVector<int64_t>({100, 800, 10000}),
          makeFlatVector<int64_t>({0, 1, 2}),
          makeFlatVector<int64_t>({0, 0, 0}),
      });
  auto destinations =
      makeNamedRowVector("destination", makeFlatVector<int64_t>({0, 1}));

  auto plan =
      builder.newPlan()
          .fixedPoint(
              {std::make_shared<VectorStateDeclaration>(
                   "points",
                   pointsType,
                   builder.newPlan().tableScan(pointsType).planNode()),
               std::make_shared<VectorStateDeclaration>(
                   "centroids",
                   centroidsType,
                   builder.newPlan().values(centroidRows).planNode())},
              std::vector<core::PlanNodePtr>{
                  // Plan 0: assign this worker's points, reduce to per-slot
                  // local
                  // statistics, then replicate them once per destination so
                  // every
                  // peer receives them.
                  builder.newPlan()
                      .stateSource("points", pointsType)
                      .nestedLoopJoin(
                          builder.newPlan()
                              .stateSource("centroids", centroidsType)
                              .planNode(),
                          {"point_id", "x", "y", "slot", "cx", "cy"})
                      .project(
                          {"point_id",
                           "x",
                           "y",
                           "slot",
                           "(x - cx) * (x - cx) + (y - cy) * (y - cy) AS d2"})
                      .singleAggregation(
                          {"point_id"},
                          {"min_by(slot, d2) AS slot",
                           "min(x) AS x",
                           "min(y) AS y"})
                      .singleAggregation(
                          {"slot"},
                          {"sum(x) AS sx", "sum(y) AS sy", "count(1) AS cnt"})
                      .nestedLoopJoin(
                          builder.newPlan().values(destinations).planNode(),
                          {"destination", "slot", "sx", "sy", "cnt"})
                      .partitionedOutput(
                          {"destination"},
                          kNumWorkers,
                          /*replicateNullsAndAny=*/false,
                          std::make_shared<ModuloPartitionFunctionSpec>())
                      .planNode(),
                  // Plan 1: sum every worker's statistics -- the same totals on
                  // each worker -- then install the new centroids, keeping the
                  // old one where a slot drew no points anywhere.
                  builder.newPlan()
                      .exchange(shuffleType)
                      .singleAggregation(
                          {"slot"},
                          {"sum(sx) AS gsx",
                           "sum(sy) AS gsy",
                           "sum(cnt) AS gcnt"})
                      .hashJoin(
                          "slot = old_slot",
                          builder.newPlan()
                              .stateSource("centroids", centroidsType)
                              .project(
                                  {"slot AS old_slot",
                                   "cx AS old_cx",
                                   "cy AS old_cy"})
                              .planNode(),
                          {"old_slot",
                           "old_cx",
                           "old_cy",
                           "gsx",
                           "gsy",
                           "gcnt"},
                          core::JoinType::kRight)
                      .project(
                          {"coalesce(gsx / gcnt, old_cx) AS cx",
                           "coalesce(gsy / gcnt, old_cy) AS cy",
                           "old_slot AS slot",
                           "coalesce("
                           "(gsx / gcnt - old_cx) * (gsx / gcnt - old_cx) + "
                           "(gsy / gcnt - old_cy) * (gsy / gcnt - old_cy), 0) AS "
                           "movement"})
                      .planNode()},
              ConvergenceConfig::workerZeroVerdict(
                  // No centroid moved.
                  builder.newPlan()
                      .stateSource("centroids", centroidsType)
                      .singleAggregation({}, {"max(movement)"})
                      .project({"a0 = 0 AS converged"})
                      .planNode(),
                  20),
              /*outputStateEntry=*/"centroids",
              /*outputOnWorkerZero=*/true)
          .planNode();

  // Neither worker can reach these alone: worker 0 holds no point near
  // (833, 833) and worker 1 none near (133, 133), so each centroid proves the
  // cross-worker reduction ran.
  std::vector<std::tuple<int64_t, int64_t, int64_t>> expected{
      {133, 133, 2},
      {833, 833, 2},
      {10000, 10000, 2},
  };
  // FixedPointVerdicts holds only each loop's latest verdict.
  auto verdicts = std::make_shared<FixedPointVerdicts>();
  auto options = localOptions();
  options.publishVerdict = [verdicts](
                               const FixedPointOptions::LoopAddress& workerZero,
                               int32_t iteration,
                               bool converged) {
    verdicts->publish("w0", workerZero.nesting, iteration, converged);
  };
  options.awaitVerdict = [verdicts](
                             const FixedPointOptions::LoopAddress& workerZero,
                             int32_t iteration,
                             const folly::CancellationToken& /*cancel*/) {
    return verdicts->get("w0", workerZero.nesting, iteration);
  };
  EXPECT_THAT(
      withIterations(runOnWorkers(
          plan,
          pointShards,
          [&](FixedPointOptions& run) {
            run.publishVerdict = options.publishVerdict;
            run.awaitVerdict = options.awaitVerdict;
          })),
      testing::UnorderedElementsAreArray(expected));
}

// Initial plan that receives its shard through a shuffle from an UPSTREAM task,
// then iterates while shuffling among peers.  The coordinator launches an
// upstream producer task that emits the full seed and partitions it by key;
// each worker's initial plan is an Exchange that reads its partition (Phase 1
// shuffle, fed by a remote split the coordinator adds).
// The workers then iterate, shuffling by key with each other (Phase 2).  This
// exercises the full path: receive data via shuffle from an upstream task, then
// iterate while shuffling with each other.
TEST_P(FixedPointTest, initialPlanReceivesShuffle) {
  auto schema = ROW({"key", "val"}, BIGINT());

  auto seed = makeRowVector(
      schema->names(),
      {
          makeFlatVector<int64_t>({0, 0, 1, 1}),
          makeFlatVector<int64_t>({1, 2, 10, 20}),
      });

  // Every worker runs the same node; its shard arrives from the upstream, not a
  // local seed.
  auto builder = planBuilder();
  // No convergence plan: the loop runs a few iterations of peer shuffle.
  auto plan = builder.newPlan()
                  .fixedPoint(
                      {std::make_shared<VectorStateDeclaration>(
                          "values",
                          schema,
                          // Initial plan: receive this worker's shard via
                          // shuffle from the upstream.
                          builder.newPlan().exchange(schema).planNode())},
                      {// Body: shuffle by key among peers and sum each key (as
                       // in shuffleByKey).
                       builder.newPlan()
                           .stateSource("values", schema)
                           .partitionedOutput({"key"}, 2)
                           .planNode(),
                       builder.newPlan()
                           .exchange(schema)
                           .singleAggregation({"key"}, {"sum(val)"})
                           .project({"key", "a0 AS val"})
                           .planNode()},
                      ConvergenceConfig::withMaxIterations(3),
                      /*outputStateEntry=*/"values")
                  .planNode();

  // The upstream delivers the seed; the by-key peer shuffle sums each key:
  // key 0 -> 1+2 = 3, key 1 -> 10+20 = 30, regardless of the upstream's split.
  std::vector<std::pair<int64_t, int64_t>> expected{
      {0, 3},
      {1, 30},
  };
  EXPECT_THAT(
      runViaTask(
          plan,
          // Upstream producer: the full seed, partitioned by key across the
          // workers.
          planBuilder().values(seed).partitionedOutput({"key"}, 2),
          exec::Task::ExecutionMode::kParallel),
      testing::UnorderedElementsAreArray(expected));
}

// Initial plan whose Exchange reads several upstream tasks.  The coordinator
// adds one remote split per upstream task to the Exchange, as it would outside
// a fixed point.
TEST_P(FixedPointTest, upstreamSplits) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto queryCtx = core::QueryCtx::create(cpuExecutor_.get());

  std::vector<exec::TaskPtr> upstreams;
  for (int64_t i = 0; i < 2; ++i) {
    auto part = makeRowVector(
        schema->names(),
        {
            makeFlatVector<int64_t>({i}),
            makeFlatVector<int64_t>({10 * i}),
        });
    upstreams.push_back(
        startUpstreamTask(PlanBuilder().values(part).gather(), queryCtx));
  }

  core::PlanNodeId exchangeId;
  auto plan = exchangeSeededNode(exchangeId);

  auto expected = makeRowVector(
      schema->names(),
      {
          makeFlatVector<int64_t>({0, 1}),
          makeFlatVector<int64_t>({0, 10}),
      });

  AssertQueryBuilder(plan)
      .queryCtx(queryCtx)
      .fixedPointOptions(&localOptions())
      .splits(
          exchangeId, {remoteSplit(upstreams[0]), remoteSplit(upstreams[1])})
      .assertResults(expected);
}

// A fixed point whose fragment ends in a PartitionedOutput: consumers read the
// owning task, which finishes once they have consumed its output.
TEST_P(FixedPointTest, partitionedOutputAboveLoop) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto seed = makeRowVector(
      schema->names(),
      {
          makeFlatVector<int64_t>({0, 1}),
          makeFlatVector<int64_t>({0, 10}),
      });

  auto builder = planBuilder();
  auto plan =
      builder.newPlan()
          .fixedPoint(
              std::make_shared<VectorStateDeclaration>(
                  "values", schema, builder.newPlan().values(seed).planNode()),
              builder.newPlan()
                  .stateSource("values", schema)
                  .project({"key", "val + 1 AS val"}),
              ConvergenceConfig::withMaxIterations(2))
          .gather()
          .planNode();

  auto task = makeTask(plan, exec::Task::ExecutionMode::kParallel, "output");
  task->start(/*maxDrivers=*/1);

  auto expected = makeRowVector(
      schema->names(),
      {
          makeFlatVector<int64_t>({0, 1}),
          makeFlatVector<int64_t>({2, 12}),
      });
  AssertQueryBuilder(planBuilder().exchange(schema).planNode())
      .splits(outputSplits(task, 0))
      .assertResults(expected);

  task->taskCompletionFuture().wait();
  EXPECT_EQ(task->state(), exec::TaskState::kFinished);
}

// Waits until the task with id 'workerTaskId', if it is worker 0, has finished
// its probe and build pipelines, on one driver each, or has ended.
void waitForWorkerZeroProbe(const std::string& workerTaskId) {
  exec::TaskPtr task;
  for (auto& running : exec::Task::getRunningTasks()) {
    if (running->taskId() == workerTaskId) {
      task = std::move(running);
      break;
    }
  }
  VELOX_CHECK_NOT_NULL(task, "No such task: {}", workerTaskId);
  if (task->destination() != 0) {
    return;
  }
  waitUntil(
      [&] { return !task->isRunning() || task->numFinishedDrivers() >= 2; },
      fmt::format("The probe of worker 0 did not finish: {}", workerTaskId));
}

// Peers read a loop until it ends, so the task that runs it outlives it even
// when the task's pipeline ends first.  Here a right join over the loop's
// output has no build row on worker 0, whose probe finishes at once, while
// worker 1 waits for worker 0's verdicts.  The probe reads the loop's output
// directly, which ends the loop's driver too, or through a local exchange,
// which leaves that driver outside the task's output pipeline.
TEST_P(FixedPointTest, taskOutlivesLoopPastEmptyProbe) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto buildType = ROW({"bkey"}, BIGINT());
  // Worker 0's build row fails the scan's filter, and worker 1's passes it.
  const auto buildFiles = writeToFiles({
      makeRowVector({"bkey"}, {makeFlatVector<int64_t>({-1})}),
      makeRowVector({"bkey"}, {makeFlatVector<int64_t>({0})}),
  });

  // Worker 0's loop starts its first sub-task only once its probe is done.
  auto customize = [](FixedPointOptions& run) {
    run.subTaskId = [subTaskId = run.subTaskId](
                        const std::string& workerTaskId, int64_t counter) {
      if (counter == 0) {
        waitForWorkerZeroProbe(workerTaskId);
      }
      return subTaskId(workerTaskId, counter);
    };
  };

  for (const bool localExchange : {false, true}) {
    SCOPED_TRACE(localExchange ? "local exchange" : "direct");
    auto builder = planBuilder();
    builder.fixedPoint(
        std::make_shared<VectorStateDeclaration>(
            "values",
            schema,
            builder.newPlan().values(makeKeyValueRow(0, 0)).planNode()),
        builder.newPlan()
            .stateSource("values", schema)
            .project({"key", "val + 1 AS val"}),
        // Each worker's val reaches 3 on the third iteration.
        sumVerdict(builder, schema, "sum(val)", "total >= 6"),
        /*outputStateEntry=*/"values");
    if (localExchange) {
      builder.localPartition({"key"});
    }
    core::PlanNodeId scanId;
    auto plan = builder
                    .hashJoin(
                        "key = bkey",
                        builder.newPlan()
                            .tableScan(buildType, {"bkey >= 0"})
                            .capturePlanNodeId(scanId)
                            .planNode(),
                        {"key", "val"},
                        core::JoinType::kRight)
                    .planNode();

    const auto runs = runWorkers(
        plan,
        exec::Task::ExecutionMode::kParallel,
        /*upstreamPlan=*/nullptr,
        [&](int32_t worker)
            -> std::vector<std::pair<core::PlanNodeId, exec::Split>> {
          return {{scanId, hiveSplit(buildFiles[worker])}};
        },
        /*workers=*/2,
        customize,
        {{core::QueryConfig::kHashProbeFinishEarlyOnEmptyBuild, "true"}});
    EXPECT_THAT(
        runs,
        testing::ElementsAre(
            testing::Field(&WorkerRun::iterations, 3),
            testing::Field(&WorkerRun::iterations, 3)));
    const std::vector<std::pair<int64_t, int64_t>> expected{{0, 3}};
    EXPECT_EQ(unionRows(runs), expected);
  }
}

// A fixed point that does not shuffle runs as several independent tasks, each
// a loop over the partition its initial plan reads for its destination.
TEST_P(FixedPointTest, independentTasks) {
  auto queryCtx = core::QueryCtx::create(cpuExecutor_.get());

  auto schema = ROW({"key", "val"}, BIGINT());
  auto seed = makeRowVector(
      schema->names(),
      {
          makeFlatVector<int64_t>({0, 1, 2, 3}),
          makeFlatVector<int64_t>({0, 10, 20, 30}),
      });

  auto upstream = startUpstreamTask(
      planBuilder().values(seed).partitionedOutput({"key"}, 2), queryCtx);

  // Each loop adds one to 'val' twice.
  auto builder = planBuilder();
  core::PlanNodeId exchangeId;
  auto plan = builder.newPlan()
                  .fixedPoint(
                      std::make_shared<VectorStateDeclaration>(
                          "values",
                          schema,
                          builder.newPlan()
                              .exchange(schema)
                              .capturePlanNodeId(exchangeId)
                              .planNode()),
                      builder.newPlan()
                          .stateSource("values", schema)
                          .project({"key", "val + 1 AS val"}),
                      ConvergenceConfig::withMaxIterations(2))
                  .planNode();

  std::vector<RowVectorPtr> results;
  for (int32_t destination = 0; destination < 2; ++destination) {
    results.push_back(
        AssertQueryBuilder(plan)
            .destination(destination)
            .queryCtx(queryCtx)
            .fixedPointOptions(&localOptions())
            .splits(exchangeId, outputSplits(upstream, destination))
            .copyResults(pool()));
  }

  auto expected = makeRowVector(
      schema->names(),
      {
          makeFlatVector<int64_t>({0, 1, 2, 3}),
          makeFlatVector<int64_t>({2, 12, 22, 32}),
      });
  exec::test::assertEqualResults({expected}, results);
}

// Initial plan that reads its shard from a TABLE SCAN — the canonical
// partitioned source.  The coordinator pre-partitions the input across files
// (one per worker) and assigns each worker its file split; each worker's
// initial plan is a TableScan that reads its file (Phase 1).  The workers then
// iterate, shuffling by key with each other (Phase 2).  This exercises the
// realistic path: a partitioned source feeds the fixed point, then it iterates
// while shuffling with peers.
TEST_P(FixedPointTest, initialPlanTableScan) {
  auto schema = ROW({"key", "val"}, BIGINT());

  // Coordinator pre-partitions the input across two files (its split
  // assignment): worker 0 scans file 0, worker 1 scans file 1.  Each key's rows
  // are split across the files, so only the by-key peer shuffle co-locates
  // them.
  auto filePaths = makeFilePaths(2);
  writeToFile(
      filePaths[0]->getPath(),
      makeRowVector(
          schema->names(),
          {
              makeFlatVector<int64_t>({0, 1}),
              makeFlatVector<int64_t>({1, 10}),
          }));
  writeToFile(
      filePaths[1]->getPath(),
      makeRowVector(
          schema->names(),
          {
              makeFlatVector<int64_t>({0, 1}),
              makeFlatVector<int64_t>({2, 20}),
          }));

  // Every worker runs the same node; its shard comes from the table, not a
  // local seed.
  core::PlanNodeId scanId;
  auto builder = planBuilder();
  auto plan = builder.newPlan()
                  .fixedPoint(
                      {std::make_shared<VectorStateDeclaration>(
                          "values",
                          schema,
                          // Initial plan: read this worker's shard from its
                          // assigned file split.
                          builder.newPlan()
                              .tableScan(schema)
                              .capturePlanNodeId(scanId)
                              .planNode())},
                      {// Body: shuffle by key among peers and sum each key.
                       builder.newPlan()
                           .stateSource("values", schema)
                           .partitionedOutput({"key"}, 2)
                           .planNode(),
                       builder.newPlan()
                           .exchange(schema)
                           .singleAggregation({"key"}, {"sum(val)"})
                           .project({"key", "a0 AS val"})
                           .planNode()},
                      ConvergenceConfig::withMaxIterations(3),
                      /*outputStateEntry=*/"values")
                  .planNode();

  // Each worker scans its own file via TableScan; the by-key peer shuffle sums
  // each key: key 0 -> 1+2 = 3, key 1 -> 10+20 = 30.
  auto initSplitsFor = [&](int32_t worker)
      -> std::vector<std::pair<core::PlanNodeId, exec::Split>> {
    return {{scanId, hiveSplit(filePaths[worker])}};
  };

  std::vector<std::pair<int64_t, int64_t>> expected{
      {0, 3},
      {1, 30},
  };
  EXPECT_THAT(
      unionRows(runWorkers(
          plan,
          exec::Task::ExecutionMode::kParallel,
          /*upstreamPlan=*/nullptr,
          initSplitsFor)),
      testing::UnorderedElementsAreArray(expected));
}

// Two initial plans that each scan a table.  Splits are held under the id of
// the node that reads them, so each scan takes only its own file; pooling them
// on the fixed point would feed both files to both scans and seed each state
// with the other's rows.
TEST_P(FixedPointTest, twoScannedInitialPlans) {
  auto valuesSchema = ROW({"key", "val"}, BIGINT());
  auto stepsSchema = ROW({"skey", "delta"}, BIGINT());

  auto filePaths = makeFilePaths(2);
  writeToFile(filePaths[0]->getPath(), makeKeyValueRow(0, 1));
  writeToFile(
      filePaths[1]->getPath(), makeKeyValueRow(0, 10, stepsSchema->names()));

  core::PlanNodeId valuesScanId;
  core::PlanNodeId stepsScanId;
  auto builder = planBuilder();
  auto plan = builder.newPlan()
                  .fixedPoint(
                      {std::make_shared<VectorStateDeclaration>(
                           "values",
                           valuesSchema,
                           builder.newPlan()
                               .tableScan(valuesSchema)
                               .capturePlanNodeId(valuesScanId)
                               .planNode()),
                       std::make_shared<VectorStateDeclaration>(
                           "steps",
                           stepsSchema,
                           builder.newPlan()
                               .tableScan(stepsSchema)
                               .capturePlanNodeId(stepsScanId)
                               .planNode())},
                      // Each iteration adds the per-key step, which only exists
                      // if 'steps' was seeded from its own file.
                      builder.newPlan()
                          .stateSource("values", valuesSchema)
                          .hashJoin(
                              "key = skey",
                              builder.newPlan()
                                  .stateSource("steps", stepsSchema)
                                  .planNode(),
                              {"key", "val", "delta"})
                          .project({"key", "val + delta AS val"}),
                      ConvergenceConfig::converging(
                          builder.newPlan()
                              .stateSource("values", valuesSchema)
                              .project({"val >= 21 AS converged"})
                              .planNode(),
                          100),
                      /*outputStateEntry=*/"values")
                  .planNode();

  auto initSplitsFor = [&](int32_t /*worker*/)
      -> std::vector<std::pair<core::PlanNodeId, exec::Split>> {
    return {
        {valuesScanId, hiveSplit(filePaths[0])},
        {stepsScanId, hiveSplit(filePaths[1])}};
  };

  // val walks 1 -> 11 -> 21 in steps of delta=10, so both states were seeded
  // from the right file.
  std::vector<std::pair<int64_t, int64_t>> expected{
      {0, 21},
  };
  EXPECT_THAT(
      unionRows(runWorkers(
          plan,
          exec::Task::ExecutionMode::kParallel,
          /*upstreamPlan=*/nullptr,
          initSplitsFor)),
      testing::UnorderedElementsAreArray(expected));
}

// One initial state fed by Exchange, another by TableScan.  Splits are held
// per reading node, so the Exchange-fed plan must ignore the scan's splits:
// a task-wide "this plan takes no connector splits" check would see the scan's
// file and reject a legitimate plan.
TEST_P(FixedPointTest, initialPlanMixesExchangeAndScan) {
  auto valuesSchema = ROW({"key", "val"}, BIGINT());
  auto stepsSchema = ROW({"skey", "delta"}, BIGINT());

  // Each worker scans its own per-key step file.
  auto filePaths = makeFilePaths(2);
  writeToFile(
      filePaths[0]->getPath(), makeKeyValueRow(0, 100, stepsSchema->names()));
  writeToFile(
      filePaths[1]->getPath(), makeKeyValueRow(1, 200, stepsSchema->names()));

  // Modulo, not hash: key K must land on worker K, the one whose step file
  // holds skey=K, or the join finds no match.
  auto moduloSpec = std::make_shared<ModuloPartitionFunctionSpec>();

  core::PlanNodeId stepsScanId;
  auto builder = planBuilder();
  auto plan =
      builder.newPlan()
          .fixedPoint(
              {
                  std::make_shared<VectorStateDeclaration>(
                      "values",
                      valuesSchema,
                      builder.newPlan().exchange(valuesSchema).planNode()),
                  std::make_shared<VectorStateDeclaration>(
                      "steps",
                      stepsSchema,
                      builder.newPlan()
                          .tableScan(stepsSchema)
                          .capturePlanNodeId(stepsScanId)
                          .planNode()),
              },
              {
                  builder.newPlan()
                      .stateSource("values", valuesSchema)
                      .partitionedOutput(
                          {"key"},
                          2,
                          /*replicateNullsAndAny=*/false,
                          moduloSpec)
                      .planNode(),
                  builder.newPlan()
                      .exchange(valuesSchema)
                      .singleAggregation({"key"}, {"sum(val)"})
                      .project({"key", "a0 AS val"})
                      .hashJoin(
                          "key = skey",
                          builder.newPlan()
                              .stateSource("steps", stepsSchema)
                              .planNode(),
                          {"key", "val", "delta"})
                      .project({"key", "val + delta AS val"})
                      .planNode(),
              },
              ConvergenceConfig::withMaxIterations(1),
              /*outputStateEntry=*/"values")
          .planNode();

  // key 0: 1+2 = 3, plus its step 100 -> 103.  key 1: 10+20 = 30, plus 200.
  std::vector<std::pair<int64_t, int64_t>> expected{
      {0, 103},
      {1, 230},
  };

  // Upstream producer feeding the Exchange-backed state.
  auto seed = makeRowVector(
      valuesSchema->names(),
      {
          makeFlatVector<int64_t>({0, 0, 1, 1}),
          makeFlatVector<int64_t>({1, 2, 10, 20}),
      });
  auto upstreamPlan = planBuilder().values(seed).partitionedOutput(
      {"key"}, 2, /*replicateNullsAndAny=*/false, moduloSpec);

  EXPECT_THAT(
      unionRows(runWorkers(
          plan,
          exec::Task::ExecutionMode::kParallel,
          &upstreamPlan,
          [&](int32_t worker)
              -> std::vector<std::pair<core::PlanNodeId, exec::Split>> {
            return {{stepsScanId, hiveSplit(filePaths[worker])}};
          })),
      testing::UnorderedElementsAreArray(expected));
}

// Drives a fixed point through the PARALLEL Task::start() path instead of
// serial next(): the FixedPointLoop runs its loop asynchronously on the
// executor and delivers the final state to a consumer, completing via
// taskCompletionFuture(). A single-worker counting fixed point keeps the focus
// on the start()/consumer/ completion machinery: the state holds one row
// (key=0, val) and the body increments val each iteration until it reaches 3.
TEST_P(FixedPointTest, countingLoopBothModes) {
  // 0 -> 1 -> 2 -> 3: converges at val 3.
  std::vector<std::pair<int64_t, int64_t>> expected{
      {0, 3},
  };
  expectBothModes(countingNode(), expected);
}

// iterationMaxDrivers lets the body run several drivers, which split the state
// between them: four drivers each count one of the four batches.  The default
// keeps the body single-driver, which counts all four.
TEST_P(FixedPointTest, iterationMaxDriversScalesTheBody) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  auto plan = builder.newPlan()
                  .fixedPoint(
                      core::VectorState("values", schema)
                          .initial(builder.newPlan()
                                       .values(makeOneRowBatches(4))
                                       .planNode()),
                      builder.newPlan()
                          .stateSource("values", schema)
                          .partialAggregation({"key"}, {"count(1) AS val"}),
                      ConvergenceConfig::withMaxIterations(1))
                  .planNode();

  {
    const std::vector<std::pair<int64_t, int64_t>> expected{
        {0, 1},
        {0, 1},
        {0, 1},
        {0, 1},
    };
    EXPECT_THAT(
        runWithDrivers(plan, /*maxDrivers=*/4, /*iterationMaxDrivers=*/4),
        testing::UnorderedElementsAreArray(expected));
  }
  {
    const std::vector<std::pair<int64_t, int64_t>> expected{
        {0, 4},
    };
    EXPECT_THAT(
        runWithDrivers(plan, /*maxDrivers=*/4, /*iterationMaxDrivers=*/1),
        testing::UnorderedElementsAreArray(expected));
  }
}

// The plans of a chain run at the same time and share the driver budget: with
// five drivers the producer gets three and the consumer two.  Each producer
// driver counts the batches it read, so the counts show the split: one driver
// reads batches 0 and 3, the others one batch each.
TEST_P(FixedPointTest, chainSharesIterationDrivers) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();

  const std::vector<std::pair<int64_t, int64_t>> expected{
      {0, 1},
      {0, 1},
      {0, 2},
  };
  EXPECT_THAT(
      runWithDrivers(
          builder.newPlan()
              .fixedPoint(
                  std::vector<StateDeclarationPtr>{
                      std::make_shared<VectorStateDeclaration>(
                          "values",
                          schema,
                          builder.newPlan()
                              .values(makeOneRowBatches(4))
                              .planNode())},
                  std::vector<core::PlanNodePtr>{
                      builder.newPlan()
                          .stateSource("values", schema)
                          .partialAggregation({"key"}, {"count(1) AS val"})
                          .gather()
                          .planNode(),
                      builder.newPlan().exchange(schema).planNode()},
                  ConvergenceConfig::withMaxIterations(1),
                  /*outputStateEntry=*/"values")
              .planNode(),
          /*maxDrivers=*/5,
          /*iterationMaxDrivers=*/5),
      testing::UnorderedElementsAreArray(expected));
}

// The last convergence plan runs single-driver even when the other plans scale,
// so a global aggregation still produces one verdict.
TEST_P(FixedPointTest, convergenceVerdictStaysSingleDriver) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();

  const std::vector<std::pair<int64_t, int64_t>> expected{
      {0, 0},
      {0, 1},
      {0, 2},
      {0, 3},
  };
  EXPECT_THAT(
      runWithDrivers(
          builder.newPlan()
              .fixedPoint(
                  core::VectorState("values", schema)
                      .initial(builder.newPlan()
                                   .values(makeOneRowBatches(4))
                                   .planNode()),
                  builder.newPlan()
                      .stateSource("values", schema)
                      .project({"key", "val"}),
                  ConvergenceConfig::converging(
                      builder.newPlan()
                          .stateSource("values", schema)
                          .singleAggregation({}, {"count(1)"})
                          .project({"a0 = 4 AS converged"})
                          .planNode(),
                      /*maxIterations=*/3))
              .planNode(),
          /*maxDrivers=*/4,
          /*iterationMaxDrivers=*/4),
      testing::UnorderedElementsAreArray(expected));
}

// On worker 0, the verdict plan runs on one driver of its own, so the partials
// get the whole budget, as they do on every other worker.
TEST_P(FixedPointTest, verdictOwnDriver) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  auto node = builder.newPlan()
                  .fixedPoint(
                      core::VectorState("values", schema)
                          .initial(builder.newPlan()
                                       .values({makeKeyValueRow(0, 0)})
                                       .planNode()),
                      builder.newPlan().stateSource("values", schema),
                      sumVerdict(builder, schema, "sum(val)", "total >= 0"))
                  .planNode();

  auto options = localOptions();
  options.iterationMaxDrivers = 4;
  options.publishVerdict = noOpPublishVerdict();
  options.awaitVerdict = alwaysTrueAwaitVerdict();
  std::shared_ptr<exec::Task> task;
  AssertQueryBuilder(node)
      .maxDrivers(4)
      .fixedPointOptions(&options)
      .countResults(task);

  const auto planStats = toPlanStats(task->taskStats());
  const auto& stages =
      node->as<FixedPointNode>()->convergenceConfig().plan->stages();
  ASSERT_EQ(2, stages.size());
  EXPECT_EQ(4, planStats.at(stages[0].plan->id()).numDrivers);
  EXPECT_EQ(1, planStats.at(stages[1].plan->id()).numDrivers);
}

// The nodes above the fixed point run in the task's own pipeline, with the
// task's drivers, which split the output state.
TEST_P(FixedPointTest, trailingNodesUseTaskDrivers) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();

  const std::vector<std::pair<int64_t, int64_t>> expected{
      {0, 1},
      {0, 1},
      {0, 1},
      {0, 1},
  };
  EXPECT_THAT(
      runWithDrivers(
          builder.newPlan()
              .fixedPoint(
                  core::VectorState("values", schema)
                      .initial(builder.newPlan()
                                   .values(makeOneRowBatches(4))
                                   .planNode()),
                  builder.newPlan()
                      .stateSource("values", schema)
                      .project({"key", "val"}),
                  ConvergenceConfig::withMaxIterations(1))
              .partialAggregation({"key"}, {"count(1) AS val"})
              .planNode(),
          /*maxDrivers=*/4,
          /*iterationMaxDrivers=*/1),
      testing::UnorderedElementsAreArray(expected));
}

// Several drivers probe one hash-table state at once, each with its own
// hashers.
TEST_P(FixedPointTest, stateHashJoinAcrossDrivers) {
  constexpr int64_t kNumBatches{16};
  constexpr int64_t kRowsPerBatch{256};
  constexpr int64_t kNumKeys{kNumBatches * kRowsPerBatch};
  auto probeSchema = ROW({"key", "tag"}, BIGINT());
  auto lookupSchema = ROW({"key", "payload"}, BIGINT());
  auto builder = planBuilder();
  auto lookup = makeRowVector(
      lookupSchema->names(),
      {
          makeFlatVector<int64_t>(kNumKeys, [](auto row) { return row; }),
          makeFlatVector<int64_t>(kNumKeys, [](auto row) { return row * 10; }),
      });
  std::vector<RowVectorPtr> probeBatches;
  for (int64_t batch = 0; batch < kNumBatches; ++batch) {
    const auto offset = batch * kRowsPerBatch;
    probeBatches.push_back(makeRowVector(
        probeSchema->names(),
        {
            makeFlatVector<int64_t>(
                kRowsPerBatch, [offset](auto row) { return offset + row; }),
            makeFlatVector<int64_t>(
                kRowsPerBatch, [](auto /*row*/) { return -1; }),
        }));
  }

  auto node =
      builder.newPlan()
          .fixedPoint(
              std::vector<StateDeclarationPtr>{
                  std::make_shared<HashTableStateDeclaration>(
                      "lookup",
                      lookupSchema,
                      std::vector<std::string>{"key"},
                      builder.newPlan().values(lookup).planNode()),
                  std::make_shared<VectorStateDeclaration>(
                      "probe",
                      probeSchema,
                      builder.newPlan().values(probeBatches).planNode())},
              builder.newPlan()
                  .stateSource("probe", probeSchema)
                  .stateHashJoin(
                      "lookup",
                      {"key"},
                      ROW({"key", "tag", "payload"}, BIGINT()))
                  .project({"key", "payload AS tag"}),
              ConvergenceConfig::withMaxIterations(1),
              /*outputStateEntry=*/"probe")
          .planNode();

  std::vector<std::pair<int64_t, int64_t>> expected;
  expected.reserve(kNumKeys);
  for (int64_t key = 0; key < kNumKeys; ++key) {
    expected.emplace_back(key, key * 10);
  }
  for (uint32_t iterationMaxDrivers : {1, 4}) {
    EXPECT_THAT(
        runWithDrivers(node, /*maxDrivers=*/4, iterationMaxDrivers),
        testing::UnorderedElementsAreArray(expected))
        << iterationMaxDrivers;
  }
}

// A fixed point nested in a plan runs within that plan's share of the
// iteration driver budget. The last convergence plan always gets one driver,
// so a loop nested there runs its own iterations on one driver too.
TEST_P(FixedPointTest, nestedFixedPointRunsWithinItsPlansDrivers) {
  auto outerSchema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();

  // Outer fixed point: val grows by one per iteration, and the convergence
  // plan joins the inner loop's 3, so the loop stops once val reaches 3.
  auto outerSeed = makeKeyValueRow(0, 0);
  auto node = builder.newPlan()
                  .fixedPoint(
                      std::make_shared<VectorStateDeclaration>(
                          "outer",
                          outerSchema,
                          builder.newPlan().values(outerSeed).planNode()),
                      builder.newPlan()
                          .stateSource("outer", outerSchema)
                          .project({"key", "val + 1 AS val"}),
                      ConvergenceConfig::converging(
                          builder.newPlan()
                              .stateSource("outer", outerSchema)
                              .hashJoin(
                                  "key = ikey",
                                  innerCountingNode(builder),
                                  {"val", "ival"})
                              .project({"val + ival >= 6 AS converged"})
                              .planNode(),
                          100),
                      /*outputStateEntry=*/"outer")
                  .planNode();

  const std::vector<std::pair<int64_t, int64_t>> expected{
      {0, 3},
  };
  for (uint32_t iterationMaxDrivers : {1, 4}) {
    EXPECT_THAT(
        runWithDrivers(node, /*maxDrivers=*/4, iterationMaxDrivers),
        testing::UnorderedElementsAreArray(expected))
        << iterationMaxDrivers;
  }
}

// A StateHashJoin finds its probe keys by name, and outputs any of the probe
// columns and the table's payload columns, by name, in any order.  Here the key
// is the second probe column, after a column of the same type that must not be
// joined on.
TEST_P(FixedPointTest, stateHashJoinColumns) {
  auto probeSchema = ROW({"tag", "key"}, BIGINT());
  auto lookupSchema = ROW({"key", "payload"}, BIGINT());
  auto builder = planBuilder();

  // Joins the probe rows (-1, 1) and (-1, 2) with the table rows (0, 0),
  // (1, 10) and (2, 20), outputs 'joinOutput', and writes back 'projections'.
  const auto plan = [&](const RowTypePtr& joinOutput,
                        const std::vector<std::string>& projections) {
    return builder.newPlan()
        .fixedPoint(
            std::vector<StateDeclarationPtr>{
                std::make_shared<HashTableStateDeclaration>(
                    "lookup",
                    lookupSchema,
                    std::vector<std::string>{"key"},
                    builder.newPlan()
                        .values({makeRowVector(
                            lookupSchema->names(),
                            {
                                makeFlatVector<int64_t>({0, 1, 2}),
                                makeFlatVector<int64_t>({0, 10, 20}),
                            })})
                        .planNode()),
                std::make_shared<VectorStateDeclaration>(
                    "probe",
                    probeSchema,
                    builder.newPlan()
                        .values({makeRowVector(
                            probeSchema->names(),
                            {
                                makeFlatVector<int64_t>({-1, -1}),
                                makeFlatVector<int64_t>({1, 2}),
                            })})
                        .planNode())},
            builder.newPlan()
                .stateSource("probe", probeSchema)
                .stateHashJoin("lookup", {"key"}, joinOutput)
                .project(projections),
            ConvergenceConfig::withMaxIterations(1),
            /*outputStateEntry=*/"probe")
        .planNode();
  };

  expectBothModes(
      plan(ROW({"tag", "key", "payload"}, BIGINT()), {"payload AS tag", "key"}),
      {{10, 1}, {20, 2}});

  // A subset of the columns, in another order.
  expectBothModes(
      plan(ROW({"payload", "key"}, BIGINT()), {"payload AS tag", "key"}),
      {{10, 1}, {20, 2}});
}

TEST_P(FixedPointTest, groupedExecutionIsRejected) {
  auto queryCtx = core::QueryCtx::create(cpuExecutor_.get());
  VELOX_ASSERT_THROW(
      exec::Task::create(
          fmt::format("local://fixedpoint-grouped-{}", queryCtx->queryId()),
          core::PlanFragment{
              countingNode(),
              core::ExecutionStrategy::kGrouped,
              /*numberOfSplitGroups=*/1,
              /*groupedExecLeafNodeIds=*/{}},
          /*destination=*/0,
          queryCtx,
          exec::Task::ExecutionMode::kParallel,
          exec::Consumer{},
          /*memoryArbitrationPriority=*/0,
          /*spillDiskOpts=*/std::nullopt,
          /*onError=*/nullptr,
          /*onObserved=*/nullptr,
          &localOptions()),
      "A fixed point does not support grouped execution");
}

// Every FixedPointNode leaf reads its task's loop, and a task runs one loop.
TEST_P(FixedPointTest, twoFixedPoints) {
  auto plan = PlanBuilder()
                  .localPartitionRoundRobin({countingNode(), countingNode()})
                  .planNode();
  VELOX_ASSERT_THROW(
      makeTask(plan, exec::Task::ExecutionMode::kParallel, "two-loops"),
      "A plan fragment can run at most one FixedPointNode");
}

// The FixedPoint node's stats describe the loop, once per task: its
// iterations, their wall times and its initialization time. The owning task's
// stats also include the operators of the plans the loop runs, each summed over
// its runs.
TEST_P(FixedPointTest, stats) {
  for (auto mode :
       {exec::Task::ExecutionMode::kSerial,
        exec::Task::ExecutionMode::kParallel}) {
    SCOPED_TRACE(exec::Task::toName(mode));
    const auto plan = countingNode();
    auto task = makeTask(plan, mode, "stats");
    runToEnd(*task);

    const auto planStats = toPlanStats(task->taskStats());
    auto statsFor = [&](const core::PlanNodePtr& node) -> const auto& {
      // 'planStats' outlives the lambda.
      // NOLINTNEXTLINE(facebook-hte-ReturnedReference)
      return planStats.at(node->id());
    };

    const auto& loopStats = statsFor(plan);
    EXPECT_EQ(loopStats.customCount(FixedPointStatNames::kNumIterations), 1);
    EXPECT_EQ(loopStats.customSum(FixedPointStatNames::kNumIterations), 3);
    EXPECT_EQ(
        loopStats.customCount(FixedPointStatNames::kIterationWallNanos), 3);
    EXPECT_EQ(loopStats.customCount(FixedPointStatNames::kInitWallNanos), 1);
    EXPECT_FALSE(loopStats.customStats.contains(
        std::string{FixedPointStatNames::kMaxIterationsReached}));

    const auto nested = plan->as<FixedPointNode>()->nestedPlans();
    ASSERT_EQ(nested.size(), 3);
    // The initial plan runs once; the body and convergence once per
    // iteration.
    EXPECT_EQ(statsFor(nested[0]).outputRows, 1);
    EXPECT_EQ(statsFor(nested[1]).outputRows, 3);
    EXPECT_EQ(statsFor(nested[2]).outputRows, 3);
  }
}

// A loop that may stop at maxIterations without converging reports that it
// did.
TEST_P(FixedPointTest, maxIterationsReachedStat) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  auto convergence = ConvergenceConfig::converging(
      builder.newPlan()
          .stateSource("values", schema)
          .project({"val >= 10 AS converged"})
          .planNode(),
      /*maxIterations=*/2);
  convergence.errorWhenMaxIterationReached = false;
  const auto plan =
      builder.newPlan()
          .fixedPoint(
              std::make_shared<VectorStateDeclaration>(
                  "values",
                  schema,
                  builder.newPlan().values(makeKeyValueRow(0, 0)).planNode()),
              builder.newPlan()
                  .stateSource("values", schema)
                  .project({"key AS next_key", "val + 1 AS next_val"}),
              std::move(convergence),
              /*outputStateEntry=*/"values")
          .planNode();
  auto task = makeTask(plan, exec::Task::ExecutionMode::kSerial, "bounded");
  runToEnd(*task);

  const auto loopStats = PlanNodeStats::extract(task->taskStats(), plan->id());
  EXPECT_EQ(loopStats.customSum(FixedPointStatNames::kNumIterations), 2);
  EXPECT_EQ(loopStats.customSum(FixedPointStatNames::kMaxIterationsReached), 1);
}

// The task's stats keep the runs and the iterations the loop completed after
// it fails: when an iteration's body or convergence check fails, or when the
// loop does not converge.
TEST_P(FixedPointTest, statsSurviveFailure) {
  struct TestCase {
    std::string label;
    core::PlanNodePtr node;
    std::string error;
    int64_t numBodyRuns;
    int64_t numConvergenceRuns;
  };
  const std::vector<TestCase> testCases{
      {
          .label = "maxIterations",
          .node = countingNodeTo(/*target=*/100, /*maxIterations=*/2),
          .error = "Fixed point did not converge within 2 iterations",
          .numBodyRuns = 2,
          .numConvergenceRuns = 2,
      },
      // The body of iteration 2 divides by zero.
      {
          .label = "body",
          .node = countingNodeWith(
              "val + 1 + 0 / (2 - val)", "val >= 100", /*maxIterations=*/100),
          .error = "division by zero",
          .numBodyRuns = 2,
          .numConvergenceRuns = 2,
      },
      // The convergence check of iteration 2 divides by zero.
      {
          .label = "convergence",
          .node = countingNodeWith(
              "val + 1", "val / (3 - val) >= 100", /*maxIterations=*/100),
          .error = "division by zero",
          .numBodyRuns = 3,
          .numConvergenceRuns = 2,
      },
  };
  for (const auto& testCase : testCases) {
    SCOPED_TRACE(testCase.label);
    auto task = makeTask(
        testCase.node,
        exec::Task::ExecutionMode::kParallel,
        fmt::format("failed-{}", testCase.label));
    VELOX_ASSERT_THROW(runToEnd(*task), testCase.error);

    const auto planStats = toPlanStats(task->taskStats());
    const auto nested = testCase.node->as<FixedPointNode>()->nestedPlans();
    // Each run of the body and the convergence check produces one row.
    EXPECT_EQ(planStats.at(nested[1]->id()).outputRows, testCase.numBodyRuns);
    EXPECT_EQ(
        planStats.at(nested[2]->id()).outputRows, testCase.numConvergenceRuns);

    // An iteration completes with its body.
    const auto& loopStats = planStats.at(testCase.node->id());
    EXPECT_EQ(
        loopStats.customSum(FixedPointStatNames::kNumIterations),
        testCase.numBodyRuns);
    EXPECT_EQ(loopStats.customCount(FixedPointStatNames::kInitWallNanos), 1);
  }
}

// The stages of the body share the iteration's drivers.  The nodes above the
// fixed point run with the task's drivers.
TEST_P(FixedPointTest, stageDrivers) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  std::shared_ptr<const FixedPointNode> fixedPoint;
  auto plan =
      builder.newPlan()
          .fixedPoint(
              std::vector<
                  StateDeclarationPtr>{std::make_shared<VectorStateDeclaration>(
                  "values",
                  schema,
                  builder.newPlan().values(makeOneRowBatches(4)).planNode())},
              std::vector<core::PlanNodePtr>{
                  builder.newPlan()
                      .stateSource("values", schema)
                      .gather()
                      .planNode(),
                  builder.newPlan().exchange(schema).planNode()},
              ConvergenceConfig::withMaxIterations(1),
              /*outputStateEntry=*/"values")
          .capturePlanNode(fixedPoint)
          .project({"key", "val"})
          .planNode();

  auto options = localOptions();
  options.iterationMaxDrivers = 5;
  std::shared_ptr<exec::Task> task;
  EXPECT_EQ(
      AssertQueryBuilder(plan)
          .maxDrivers(5)
          .fixedPointOptions(&options)
          .countResults(task),
      4);

  const auto planStats = toPlanStats(task->taskStats());
  const auto& stages = fixedPoint->body().stages();
  ASSERT_EQ(stages.size(), 2);
  EXPECT_EQ(planStats.at(stages[0].plan->id()).numDrivers, 3);
  EXPECT_EQ(planStats.at(stages[1].plan->id()).numDrivers, 2);
  // The Project above the fixed point runs in the task's own pipeline.
  EXPECT_EQ(task->taskStats().numTotalDrivers, 5);
}

// The stats of a loop nested in the body reach the outer loop's task: the
// inner loop runs once per outer iteration.
TEST_P(FixedPointTest, nestedLoopStats) {
  const auto plan = nestedCountingNode();
  const auto& innerId =
      core::PlanNode::findFirstNode<FixedPointNode>(
          plan->as<FixedPointNode>()->body().stages().front().plan.get())
          ->id();
  for (auto mode :
       {exec::Task::ExecutionMode::kSerial,
        exec::Task::ExecutionMode::kParallel}) {
    SCOPED_TRACE(exec::Task::toName(mode));
    auto task = makeTask(plan, mode, "nested-stats");
    runToEnd(*task);

    const auto planStats = toPlanStats(task->taskStats());
    const auto& inner = planStats.at(innerId);
    EXPECT_EQ(inner.customCount(FixedPointStatNames::kNumIterations), 2);
    EXPECT_EQ(inner.customSum(FixedPointStatNames::kNumIterations), 6);
    EXPECT_EQ(
        planStats.at(plan->id()).customSum(FixedPointStatNames::kNumIterations),
        2);
  }
}

// A parallel fixed point needs an orchestration executor separate from the
// query executor.
TEST_P(FixedPointTest, missingOrchestrationExecutor) {
  FixedPointOptions options = localOptions();
  options.orchestrationExecutor = nullptr;
  VELOX_ASSERT_THROW(
      makeTask(
          countingNode(),
          exec::Task::ExecutionMode::kParallel,
          "no-orchestrator",
          &options),
      "Parallel FixedPointLoop requires "
      "FixedPointOptions::orchestrationExecutor, an executor separate from the "
      "query executor its sub-tasks run on");
}

// A parallel fixed point with a verdict plan needs both verdict hooks, with any
// number of workers: a loop that only gathers to worker 0 runs on as many
// workers as the application creates.
TEST_P(FixedPointTest, missingVerdictHooks) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  auto node = builder.newPlan()
                  .fixedPoint(
                      core::VectorState("values", schema)
                          .initial(builder.newPlan()
                                       .values({makeKeyValueRow(0, 0)})
                                       .planNode()),
                      builder.newPlan().stateSource("values", schema),
                      sumVerdict(builder, schema, "sum(val)", "total >= 0"))
                  .planNode();

  {
    auto options = localOptions();
    options.awaitVerdict = alwaysTrueAwaitVerdict();
    VELOX_ASSERT_THROW(
        makeTask(
            node, exec::Task::ExecutionMode::kParallel, "no-publish", &options),
        "A verdict plan requires FixedPointOptions::publishVerdict");
  }
  {
    auto options = localOptions();
    options.publishVerdict = noOpPublishVerdict();
    VELOX_ASSERT_THROW(
        makeTask(
            node, exec::Task::ExecutionMode::kParallel, "no-await", &options),
        "A verdict plan requires FixedPointOptions::awaitVerdict");
  }
}

// A failing loop reports through the task, not only to the caller.
TEST_P(FixedPointTest, loopFailureReachesTheTask) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  auto seed = makeKeyValueRow(0, 0);

  auto task = makeTask(
      builder.newPlan()
          .fixedPoint(
              std::make_shared<VectorStateDeclaration>(
                  "values", schema, builder.newPlan().values(seed).planNode()),
              builder.newPlan()
                  .stateSource("values", schema)
                  .project({"key", "val + 1 AS val"}),
              // Never reaches 100 within 2 iterations, so the loop fails the
              // query.
              ConvergenceConfig::converging(
                  builder.newPlan()
                      .stateSource("values", schema)
                      .project({"val >= 100 AS converged"})
                      .planNode(),
                  2),
              /*outputStateEntry=*/"values")
          .planNode(),
      exec::Task::ExecutionMode::kSerial,
      "loop-failure");
  VELOX_ASSERT_THROW(task->next(), "did not converge within");
  EXPECT_EQ(task->state(), exec::TaskState::kFailed);
  EXPECT_NE(task->error(), nullptr);
  // The state is half-written, so a retried next() must not re-seed it and
  // rebuild hash tables on top of a half-finished run.
  VELOX_ASSERT_THROW(task->next(), "cannot resume");
}

// A driver the test holds on its thread while another driver fails. Shared
// with the injection callback, which can outlive the test body when the loop
// stops the owning task too early.
struct HeldDriver {
  folly::Baton<> onThread;
  folly::Baton<> done;
  std::atomic_bool ownerStoppedFirst{false};
};

// Waits up to five seconds for 'baton' to be posted.
void waitFor(folly::Baton<>& baton) {
  if (!baton.try_wait_for(std::chrono::seconds(5))) {
    ADD_FAILURE() << "Timed out waiting for a held driver";
  }
}

// Aborts 'task', which does nothing if it has already ended, and expects its
// loop to end without succeeding and the task to be deleted once released.
// With 'numTasksAtAbort', the number of tasks created when the task ended, also
// expects the loop to have created no sub-task since.
void abortAndExpectReleased(
    exec::TaskPtr task,
    std::optional<size_t> numTasksAtAbort = std::nullopt) {
  task->requestAbort().wait();
  EXPECT_TRUE(
      task->fixedPoint()->finishedFuture().wait(std::chrono::seconds(10)));
  EXPECT_FALSE(task->fixedPoint()->succeeded());
  if (numTasksAtAbort.has_value()) {
    EXPECT_EQ(exec::Task::numCreatedTasks(), *numTasksAtAbort);
  }
  auto deleted = task->taskDeletionFuture();
  task.reset();
  EXPECT_TRUE(std::move(deleted).wait(std::chrono::seconds(10)));
}

// Expects 'producer' to finish, which it does only once every consumer has
// taken or released its output.
void expectProducerFinished(exec::Task& producer) {
  EXPECT_TRUE(producer.taskCompletionFuture().wait(std::chrono::seconds(10)));
  EXPECT_EQ(producer.state(), exec::TaskState::kFinished);
}

// Holds the calling driver on its thread until 'owner' stops running or a
// second passes, and records whether 'owner' stopped first.
void holdUntilStopped(exec::Task& owner, HeldDriver& held) {
  held.onThread.post();
  owner.taskCompletionFuture().wait(std::chrono::seconds(1));
  held.ownerStoppedFirst = !owner.isRunning();
  held.done.post();
}

// createAndStartDrivers requires an empty task pool, and the loop allocates
// from it, so the task starts the loop after its drivers. The loop schedules
// itself on the orchestration executor, which counts what it runs.
DEBUG_ONLY_TEST_P(FixedPointTest, loopStartsAfterDrivers) {
  std::atomic_int32_t count{0};
  InterceptingExecutor executor(
      LocalFixedPoint::orchestrationExecutor(),
      [&](folly::Func func, folly::Executor& wrapped) {
        ++count;
        wrapped.add(std::move(func));
      });
  FixedPointOptions options = localOptions();
  options.orchestrationExecutor = &executor;

  std::atomic_int32_t countAtDrivers{-1};
  SCOPED_TESTVALUE_SET(
      "facebook::velox::exec::Task::createAndStartDrivers",
      std::function<void(exec::Task*)>([&](exec::Task* task) {
        if (task->fixedPoint() != nullptr) {
          countAtDrivers = count.load();
        }
      }));
  AssertQueryBuilder(countingNode())
      .fixedPointOptions(&options)
      .copyResults(pool());
  EXPECT_EQ(countAtDrivers, 0);
}

// A task that ends while its start runs abandons the loop, which resolves its
// finishedFuture().  A driver of the FixedPointNode leaf can be waiting on that
// future, holding the task that owns the loop.  The task ends when it is
// aborted while it starts its drivers, and fails when an enqueue throws after a
// driver blocked on the loop.
DEBUG_ONLY_TEST_P(FixedPointTest, unstartedLoopIsAbandoned) {
  {
    SCOPED_TRACE("Aborted during start");
    SCOPED_TESTVALUE_SET(
        "facebook::velox::exec::Task::createAndStartDrivers",
        std::function<void(exec::Task*)>(
            [](exec::Task* startingTask) { startingTask->requestAbort(); }));
    auto task = makeTask(
        countingNode(),
        exec::Task::ExecutionMode::kParallel,
        "abort-during-start");
    task->start(/*maxDrivers=*/1);
    EXPECT_TRUE(task->fixedPoint()->finishedFuture().isReady());
    abortAndExpectReleased(std::move(task));
  }

  {
    SCOPED_TRACE("Enqueue failed after a driver blocked on the loop");
    // Runs the first driver and fails to enqueue the second.
    std::atomic_int32_t numAdded{0};
    folly::Baton<> firstRan;
    InterceptingExecutor executor(
        cpuExecutor_.get(), [&](folly::Func func, folly::Executor& wrapped) {
          const int32_t index = numAdded++;
          if (index == 1) {
            VELOX_FAIL("Injected enqueue failure");
          }
          if (index == 0) {
            wrapped.add([&firstRan, run = std::move(func)]() mutable {
              run();
              firstRan.post();
            });
            return;
          }
          wrapped.add(std::move(func));
        });
    // Fails the task only once the first driver has blocked on the loop.
    SCOPED_TESTVALUE_SET(
        "facebook::velox::exec::Task::setError",
        std::function<void(exec::Task*)>(
            [&](exec::Task*) { waitFor(firstRan); }));
    auto task = makeTask(
        countingNode(),
        exec::Task::ExecutionMode::kParallel,
        "failed-enqueue",
        /*options=*/nullptr,
        &executor);
    VELOX_ASSERT_THROW(
        task->start(/*maxDrivers=*/2), "Injected enqueue failure");
    EXPECT_TRUE(task->fixedPoint()->finishedFuture().isReady());
    abortAndExpectReleased(std::move(task));
  }
}

// A failed sub-task resolves its completion future while its other drivers can
// still be on thread, feeding a consumer that writes into the loop's buffers.
// The loop must wait for those drivers before it fails the owning task. Driver
// 0 of the initial plan fails once driver 1 is on thread, and driver 1 records
// whether the owning task stopped while it was there.
DEBUG_ONLY_TEST_P(FixedPointTest, failedInitialPlanStopsDriversFirst) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  auto seed = makeKeyValueRow(0, 0);

  auto task = makeTask(
      builder.newPlan()
          .fixedPoint(
              std::make_shared<VectorStateDeclaration>(
                  "values",
                  schema,
                  builder.newPlan()
                      .values({seed}, /*parallelizable=*/true)
                      .planNode()),
              builder.newPlan()
                  .stateSource("values", schema)
                  .project({"key", "val + 1 AS val"}),
              ConvergenceConfig::withMaxIterations(1),
              /*outputStateEntry=*/"values")
          .planNode(),
      exec::Task::ExecutionMode::kParallel,
      "stop-initial");
  auto held = std::make_shared<HeldDriver>();
  SCOPED_TESTVALUE_SET(
      "facebook::velox::exec::Driver::runInternal::getOutput",
      std::function<void(Operator*)>([task, held](Operator* op) {
        if (op->operatorType() != OperatorType::kValues) {
          return;
        }
        if (op->operatorCtx()->driverCtx()->driverId == 0) {
          waitFor(held->onThread);
          // Lets the loop start waiting on the sub-task before it fails.
          std::this_thread::sleep_for(std::chrono::milliseconds(100));
          VELOX_FAIL("Injected initial-plan failure");
        }
        holdUntilStopped(*task, *held);
        VELOX_FAIL("Injected failure of the held driver");
      }));
  task->start(/*maxDrivers=*/2);
  task->taskCompletionFuture().wait();
  waitFor(held->done);

  ASSERT_TRUE(held->done.ready());
  EXPECT_FALSE(held->ownerStoppedFirst);
  VELOX_ASSERT_THROW(
      std::rethrow_exception(task->error()), "Injected initial-plan failure");
}

// The same contract for a body chain: the producer plan fails while the
// consumer plan's driver is on thread with the batch the producer sent first.
DEBUG_ONLY_TEST_P(FixedPointTest, failedBodyPlanStopsChainFirst) {
  // A materialized consumer starts once its producer commits, so a producer
  // that fails has no consumer on thread.
  if (isMaterializedShuffle()) {
    return;
  }
  auto schema = ROW({"id", "val"}, BIGINT());
  auto builder = planBuilder();
  auto batch = makeKeyValueRow(0, 1, schema->names());
  auto node =
      builder.newPlan()
          .fixedPoint(
              std::vector<StateDeclarationPtr>{
                  std::make_shared<VectorStateDeclaration>(
                      "frontier",
                      schema,
                      builder.newPlan().values({batch, batch}).planNode())},
              std::vector<core::PlanNodePtr>{
                  builder.newPlan()
                      .stateSource("frontier", schema)
                      .gather()
                      .planNode(),
                  builder.newPlan()
                      .exchange(schema)
                      .project({"id", "val"})
                      .planNode()},
              ConvergenceConfig::withMaxIterations(1),
              /*outputStateEntry=*/"frontier")
          .planNode();

  // Eager flush sends the producer's first batch before it reads the second.
  auto queryCtx = core::QueryCtx::create(
      cpuExecutor_.get(),
      core::QueryConfig{
          {{core::QueryConfig::kPartitionedOutputEagerFlush, "true"}}});
  auto task = exec::Task::create(
      fmt::format("local://fixedpoint-stop-body-{}", queryCtx->queryId()),
      core::PlanFragment{node},
      /*destination=*/0,
      queryCtx,
      exec::Task::ExecutionMode::kParallel,
      exec::Consumer{},
      /*memoryArbitrationPriority=*/0,
      /*spillDiskOpts=*/std::nullopt,
      /*onError=*/nullptr,
      /*onObserved=*/nullptr,
      &localOptions());

  auto held = std::make_shared<HeldDriver>();
  auto numProducerBatches = std::make_shared<std::atomic_int>(0);
  SCOPED_TESTVALUE_SET(
      "facebook::velox::exec::Driver::runInternal::getOutput",
      std::function<void(Operator*)>(
          [task, held, numProducerBatches](Operator* op) {
            if (op->operatorType() == OperatorType::kFixedPointStateSource &&
                ++*numProducerBatches == 2) {
              waitFor(held->onThread);
              VELOX_FAIL("Injected producer failure");
            }
            if (op->operatorType() == OperatorType::kExchange) {
              holdUntilStopped(*task, *held);
              VELOX_FAIL("Injected failure of the held consumer");
            }
          }));
  task->start(/*maxDrivers=*/1);
  task->taskCompletionFuture().wait();
  waitFor(held->done);

  ASSERT_TRUE(held->done.ready());
  EXPECT_FALSE(held->ownerStoppedFirst);
  VELOX_ASSERT_THROW(
      std::rethrow_exception(task->error()), "Injected producer failure");
}

// A sub-task can outlive its loop's task, so the pool of the loop's state must
// outlive the sub-task.  The body reads two batches through a StateSource, a
// local exchange and a Limit of one row.  The StateSource is held on its thread
// before its second read, and the Limit takes its row only then.  A sub-task
// completes once its output pipeline finishes, so the sub-task, its loop and
// the loop's task finish while the StateSource still holds the batches.  The
// StateSource frees them when released, after the loop's task is destroyed.
// The loop's task reports its deletion only once the sub-task is deleted too.
DEBUG_ONLY_TEST_P(FixedPointTest, stateOutlivesSubTask) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  auto node =
      builder.newPlan()
          .fixedPoint(
              std::make_shared<VectorStateDeclaration>(
                  "values",
                  schema,
                  builder.newPlan().values(makeOneRowBatches(2)).planNode()),
              builder.newPlan()
                  .stateSource("values", schema)
                  .localGather()
                  .limit(0, 1, false),
              ConvergenceConfig::withMaxIterations(1),
              /*outputStateEntry=*/"values")
          .planNode();

  struct StateReader {
    folly::Baton<> held;
    folly::Baton<> released;
    folly::Baton<> loopTaskDestroyed;
    std::atomic_int32_t numReads{0};
  };
  // Shared with the injection callbacks, which can outlive this test.
  auto reader = std::make_shared<StateReader>();
  SCOPED_TESTVALUE_SET(
      "facebook::velox::exec::Driver::runInternal::getOutput",
      std::function<void(Operator*)>([reader](Operator* op) {
        // The loop's task reads its output through a StateSource too.
        if (op->operatorType() == OperatorType::kFixedPointStateSource &&
            op->operatorCtx()->task()->fixedPoint() == nullptr &&
            ++reader->numReads == 2) {
          reader->held.post();
          reader->released.try_wait_for(std::chrono::seconds(10));
        }
      }));
  SCOPED_TESTVALUE_SET(
      "facebook::velox::exec::Driver::runInternal::addInput",
      std::function<void(Operator*)>([reader](Operator* op) {
        if (op->operatorType() == OperatorType::kLimit) {
          waitFor(reader->held);
        }
      }));
  SCOPED_TESTVALUE_SET(
      "facebook::velox::exec::Task::~Task",
      std::function<void(exec::Task*)>([reader](exec::Task* task) {
        if (task->fixedPoint() != nullptr) {
          reader->loopTaskDestroyed.post();
        }
      }));

  // Without this query context, the cursor runs the query on an executor of
  // its own and joins it before returning, which releases the StateSource.
  auto task = AssertQueryBuilder(node)
                  .queryCtx(core::QueryCtx::create(cpuExecutor_.get()))
                  .maxDrivers(1)
                  .fixedPointOptions(&localOptions())
                  .assertResults(makeKeyValueRow(0, 0));
  auto deletedWhileHeld = task->taskDeletionFuture();
  auto deleted = task->taskDeletionFuture();
  task.reset();
  EXPECT_TRUE(reader->loopTaskDestroyed.try_wait_for(std::chrono::seconds(10)));
  EXPECT_FALSE(
      std::move(deletedWhileHeld).wait(std::chrono::milliseconds(100)));

  reader->released.post();
  EXPECT_TRUE(std::move(deleted).wait(std::chrono::seconds(10)));
}

// Drivers of the sub-tasks allocate from pools of the loop's task: the state's
// pool and each step's scratch pool.  Under a query pool with a reclaimer, a
// driver that waits for memory arbitration on one of them is suspended, so a
// reclaim of the query, which waits for the drivers of each task to pause, does
// not wait for it.  Each sub-task's StateSource enters arbitration on every
// pool of the loop's task that exists while it reads.
DEBUG_ONLY_TEST_P(FixedPointTest, subTaskDriverSuspendsInArbitration) {
  auto queryCtx =
      core::QueryCtx::Builder()
          .executor(cpuExecutor_.get())
          .pool(
              memory::memoryManager()->addRootPool(
                  "", memory::kMaxMemory, exec::MemoryReclaimer::create()))
          .build();

  // The pools entered, by name without the step: "fixedpoint.body.0" is
  // "fixedpoint.body".
  folly::Synchronized<std::set<std::string>> loopPools;
  SCOPED_TESTVALUE_SET(
      "facebook::velox::exec::Driver::runInternal::getOutput",
      std::function<void(Operator*)>([&](Operator* op) {
        const auto& task = op->operatorCtx()->task();
        // The loop's task reads its output through a StateSource too.
        if (op->operatorType() != OperatorType::kFixedPointStateSource ||
            task->fixedPoint() != nullptr) {
          return;
        }
        const auto& driverState =
            driverThreadContext()->driverCtx()->driver->state();
        constexpr std::string_view kPrefix{"fixedpoint."};
        task->queryCtx()->pool()->visitChildren(
            [&](memory::MemoryPool* taskPool) {
              taskPool->visitChildren([&](memory::MemoryPool* pool) {
                const auto& name = pool->name();
                if (name.starts_with(kPrefix)) {
                  memory::MemoryPoolArbitrationSection arbitration(pool);
                  EXPECT_TRUE(driverState.suspended()) << name;
                  loopPools.wlock()->insert(
                      name.substr(0, name.find('.', kPrefix.size())));
                }
                return true;
              });
              return true;
            });
      }));

  AssertQueryBuilder(countingNode())
      .queryCtx(queryCtx)
      .fixedPointOptions(&localOptions())
      .assertResults(makeKeyValueRow(0, 3));
  EXPECT_THAT(
      *loopPools.rlock(),
      testing::ElementsAre(
          "fixedpoint.body", "fixedpoint.convergence", "fixedpoint.state"));
}

// Aborting a task stops its loop, or abandons a loop that has not started, and
// the loop releases the task: before start(), before a serial next(), while
// start() schedules the loop, while the loop waits for its workers, after an
// iteration's verdict, and while it waits on an iteration's sub-tasks.  Where
// the abort comes between two steps, the loop creates no more sub-tasks, and
// it releases the producers of the remote splits it holds or receives later.
TEST_P(FixedPointTest, abortReleasesTask) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  auto node = builder.newPlan()
                  .fixedPoint(
                      {std::make_shared<VectorStateDeclaration>(
                          "values",
                          schema,
                          builder.newPlan()
                              .values({makeKeyValueRow(0, 1)})
                              .planNode())},
                      {builder.newPlan()
                           .stateSource("values", schema)
                           .partitionedOutput({"key"}, 2)
                           .planNode(),
                       builder.newPlan().exchange(schema).planNode()},
                      ConvergenceConfig::withMaxIterations(3),
                      /*outputStateEntry=*/"values")
                  .planNode();

  core::PlanNodeId exchangeId;
  auto exchangeNode = exchangeSeededNode(exchangeId);

  {
    SCOPED_TRACE("Before start");
    auto heldUpstream = startOneRowUpstream();
    auto lateUpstream = startOneRowUpstream();
    auto task = makeTask(
        exchangeNode,
        exec::Task::ExecutionMode::kParallel,
        "abort-before-start");
    task->addSplit(exchangeId, remoteSplit(heldUpstream));
    task->requestAbort().wait();
    const auto numTasksAtAbort = exec::Task::numCreatedTasks();
    task->addSplit(exchangeId, remoteSplit(lateUpstream));
    // The loop is abandoned, so start() does not run it.
    task->start(/*maxDrivers=*/1);
    abortAndExpectReleased(std::move(task), numTasksAtAbort);
    expectProducerFinished(*heldUpstream);
    expectProducerFinished(*lateUpstream);
  }

  {
    SCOPED_TRACE("Serial, before next()");
    auto task = makeTask(
        countingNode(),
        exec::Task::ExecutionMode::kSerial,
        "abort-before-next");
    task->requestAbort().wait();
    VELOX_ASSERT_THROW(
        task->next(), "The fixed point's task ended before the loop ran");
    abortAndExpectReleased(std::move(task));
  }

  {
    SCOPED_TRACE("While start() schedules the loop");
    auto upstream = startOneRowUpstream();
    // Aborts 'abortedTask' when the loop schedules its run.
    std::atomic<exec::Task*> abortedTask{nullptr};
    std::atomic_size_t numTasksAtAbort{0};
    InterceptingExecutor executor(
        LocalFixedPoint::orchestrationExecutor(),
        [&](folly::Func func, folly::Executor& wrapped) {
          if (auto* task = abortedTask.exchange(nullptr)) {
            task->requestAbort().wait();
            numTasksAtAbort = exec::Task::numCreatedTasks();
          }
          wrapped.add(std::move(func));
        });
    FixedPointOptions options = localOptions();
    options.orchestrationExecutor = &executor;
    auto task = makeTask(
        exchangeNode,
        exec::Task::ExecutionMode::kParallel,
        "abort-while-starting",
        &options);
    task->addSplit(exchangeId, remoteSplit(upstream));
    abortedTask = task.get();
    task->start(/*maxDrivers=*/1);
    EXPECT_EQ(task->state(), exec::TaskState::kAborted);
    abortAndExpectReleased(std::move(task), numTasksAtAbort.load());
    expectProducerFinished(*upstream);
  }

  {
    SCOPED_TRACE("After a verdict");
    auto verdictNode =
        builder.newPlan()
            .fixedPoint(
                core::VectorState("values", schema)
                    .initial(builder.newPlan()
                                 .values({makeKeyValueRow(0, 0)})
                                 .planNode()),
                builder.newPlan().stateSource("values", schema),
                sumVerdict(builder, schema, "count(*)", "total < 0"))
            .planNode();
    // Aborts the task from the loop's thread once worker 0 has computed the
    // first verdict, which runs another iteration.
    exec::Task* owner{nullptr};
    std::atomic_size_t numTasksAtAbort{0};
    auto options = localOptions();
    options.publishVerdict =
        [&](const FixedPointOptions::LoopAddress& /*workerZero*/,
            int32_t /*iteration*/,
            bool /*converged*/) {
          numTasksAtAbort = exec::Task::numCreatedTasks();
          owner->requestAbort();
        };
    options.awaitVerdict = alwaysTrueAwaitVerdict();
    auto task = makeTask(
        verdictNode,
        exec::Task::ExecutionMode::kParallel,
        "abort-after-verdict",
        &options);
    owner = task.get();
    task->start(/*maxDrivers=*/1);
    // The count is taken on the loop's thread.
    EXPECT_TRUE(
        task->fixedPoint()->finishedFuture().wait(std::chrono::seconds(10)));
    abortAndExpectReleased(std::move(task), numTasksAtAbort.load());
  }

  {
    SCOPED_TRACE("The second peer never starts");
    // The iteration's sub-tasks wait for the missing peer.
    auto task =
        makeTask(node, exec::Task::ExecutionMode::kParallel, "missing-peer");
    task->start(/*maxDrivers=*/1);
    waitForInitialization(*task);
    abortAndExpectReleased(std::move(task));
  }
}

// A loop that fails releases the producers of the remote splits it still
// holds: here that of the initial plan after the one that failed.
TEST_P(FixedPointTest, failedLoopReleasesProducer) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto upstream = startOneRowUpstream();

  auto builder = planBuilder();
  core::PlanNodeId exchangeId;
  auto node =
      builder.newPlan()
          .fixedPoint(
              {std::make_shared<VectorStateDeclaration>(
                   "failed",
                   schema,
                   builder.newPlan()
                       .values({makeKeyValueRow(0, 0)})
                       .project({"key", "val / 0 AS val"})
                       .planNode()),
               std::make_shared<VectorStateDeclaration>(
                   "values",
                   schema,
                   builder.newPlan()
                       .exchange(schema)
                       .capturePlanNodeId(exchangeId)
                       .planNode())},
              {builder.newPlan().stateSource("values", schema).planNode()},
              ConvergenceConfig::withMaxIterations(1),
              /*outputStateEntry=*/"values")
          .planNode();

  auto task = makeTask(
      node, exec::Task::ExecutionMode::kParallel, "failed-with-producer");
  task->addSplit(exchangeId, remoteSplit(upstream));
  task->noMoreSplits(exchangeId);
  task->start(/*maxDrivers=*/1);
  EXPECT_TRUE(
      task->fixedPoint()->finishedFuture().wait(std::chrono::seconds(10)));
  EXPECT_FALSE(task->fixedPoint()->succeeded());
  expectProducerFinished(*upstream);
}

// A remote split whose producer the loop fails to release is logged and
// skipped, and the loop releases the producers of its other splits.  Here the
// release fails for a "bad://" task id, for which the test's exchange source
// factory throws.  Each failing split comes before a good one: one the loop
// holds when its task is aborted, and one that arrives later.
TEST_P(FixedPointTest, failedReleaseSkipsOnlyThatSplit) {
  auto heldUpstream = startOneRowUpstream();
  auto lateUpstream = startOneRowUpstream();

  core::PlanNodeId exchangeId;
  auto node = exchangeSeededNode(exchangeId);

  auto task =
      makeTask(node, exec::Task::ExecutionMode::kParallel, "failed-release");
  task->addSplit(exchangeId, remoteSplit("bad://held"));
  task->addSplit(exchangeId, remoteSplit(heldUpstream));
  EXPECT_NO_THROW(task->requestAbort().wait());
  EXPECT_NO_THROW(task->addSplit(exchangeId, remoteSplit("bad://late")));
  task->addSplit(exchangeId, remoteSplit(lateUpstream));
  abortAndExpectReleased(std::move(task));
  expectProducerFinished(*heldUpstream);
  expectProducerFinished(*lateUpstream);
}

// The loop releases a remote split that arrives while it runs, after the
// sub-task that read the split's Exchange is deleted.  The initial plan's
// Limit ends that sub-task after one row, while its Exchange still takes
// splits.  The late split is added on the loop's thread as the loop names the
// body's sub-task, once the initial plan's sub-task is deleted.
DEBUG_ONLY_TEST_P(FixedPointTest, splitForEndedConsumerReleasesProducer) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto heldUpstream = startOneRowUpstream();
  auto lateUpstream = startOneRowUpstream();

  PlanBuilder builder;
  core::PlanNodeId exchangeId;
  auto node = builder.newPlan()
                  .fixedPoint(
                      std::make_shared<VectorStateDeclaration>(
                          "values",
                          schema,
                          builder.newPlan()
                              .exchange(schema)
                              .capturePlanNodeId(exchangeId)
                              .limit(0, 1, false)
                              .planNode()),
                      builder.newPlan().stateSource("values", schema),
                      ConvergenceConfig::withMaxIterations(1))
                  .planNode();

  struct InitialSubTask {
    folly::Synchronized<std::string> taskId;
    folly::Baton<> deleted;
  };
  // Shared with the injection callback, which can outlive this test.
  auto initial = std::make_shared<InitialSubTask>();
  SCOPED_TESTVALUE_SET(
      "facebook::velox::exec::Task::~Task",
      std::function<void(exec::Task*)>([initial](exec::Task* task) {
        if (task->taskId() == *initial->taskId.rlock()) {
          initial->deleted.post();
        }
      }));

  exec::Task* owner{nullptr};
  auto options = localOptions();
  // The loop names the initial plan's sub-task, then the body's.
  options.subTaskId = [&](const std::string& workerTaskId, int64_t counter) {
    auto taskId = localOptions().subTaskId(workerTaskId, counter);
    if (counter == 0) {
      *initial->taskId.wlock() = taskId;
    } else if (counter == 1) {
      EXPECT_TRUE(initial->deleted.try_wait_for(std::chrono::seconds(10)));
      owner->addSplit(exchangeId, remoteSplit(lateUpstream));
    }
    return taskId;
  };
  auto task = makeTask(
      node,
      exec::Task::ExecutionMode::kParallel,
      "split-for-ended-consumer",
      &options);
  owner = task.get();
  task->addSplit(exchangeId, remoteSplit(heldUpstream));
  task->start(/*maxDrivers=*/1);
  EXPECT_TRUE(
      task->fixedPoint()->finishedFuture().wait(std::chrono::seconds(10)));
  EXPECT_TRUE(task->fixedPoint()->succeeded());
  expectProducerFinished(*heldUpstream);
  expectProducerFinished(*lateUpstream);
}

// A loop whose worker 0 alone writes every worker's state runs as one worker:
// here the body gathers before its last plan.  Any other worker is refused.
TEST_P(FixedPointTest, singleWorkerRefusesPeers) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  auto gathering = builder.newPlan()
                       .fixedPoint(
                           std::vector<StateDeclarationPtr>{
                               core::VectorState("values", schema)
                                   .initial(builder.newPlan()
                                                .values({makeKeyValueRow(0, 1)})
                                                .planNode())},
                           std::vector<core::PlanNodePtr>{
                               builder.newPlan()
                                   .stateSource("values", schema)
                                   .gather()
                                   .planNode(),
                               builder.newPlan().exchange(schema).planNode()},
                           ConvergenceConfig::withMaxIterations(1),
                           /*outputStateEntry=*/"values")
                       .planNode();
  VELOX_ASSERT_THROW(
      AssertQueryBuilder(gathering)
          .fixedPointOptions(&localOptions())
          .destination(1)
          .copyResults(pool()),
      "Fixed point runs on one worker, but this is worker 1");
}

// A split addressed to a node that reads none is a coordinator bug, rejected as
// in any task rather than filed where nothing reads it.
TEST_P(FixedPointTest, addSplitRejectsPlanNodeThatTakesNoSplits) {
  auto node = countingNode();
  auto task = makeTask(node, exec::Task::ExecutionMode::kSerial, "bad-split");
  VELOX_ASSERT_THROW(
      task->addSplit("no-such-node", remoteSplit("peer")),
      "Splits can be associated only with leaf plan nodes which require "
      "splits");
  task->requestCancel().wait();
}

// The loop feeds splits only to its initial plans and to the Exchange linking a
// plan to its predecessor, so a body or convergence plan that reads a table is
// rejected rather than left waiting for splits.
TEST_P(FixedPointTest, stepTableScan) {
  auto schema = ROW("x", BIGINT());
  auto tableSchema = ROW("y", BIGINT());
  auto builder = planBuilder();
  auto declaration = std::make_shared<VectorStateDeclaration>(
      "n", schema, /*initialPlan=*/nullptr, /*append=*/true);
  const auto noConvergence = ConvergenceConfig::withMaxIterations(3);

  // A body that joins a table.
  {
    auto scan = builder.newPlan().tableScan(tableSchema).planNode();
    VELOX_ASSERT_USER_THROW(
        builder.newPlan().fixedPoint(
            declaration,
            builder.newPlan()
                .stateSource("n", schema)
                .hashJoin("x = y", scan, {"x"}),
            noConvergence),
        fmt::format(
            "FixedPointNode: only an initial plan can read splits; other "
            "plans must read their rows from state: plan 0, TableScan {}",
            scan->id()));
  }

  // A convergence plan that joins a table.
  {
    auto scan = builder.newPlan().tableScan(tableSchema).planNode();
    VELOX_ASSERT_USER_THROW(
        builder.newPlan().fixedPoint(
            declaration,
            builder.newPlan().stateSource("n", schema),
            ConvergenceConfig::converging(
                builder.newPlan()
                    .stateSource("n", schema, /*delta=*/false)
                    .hashJoin("x = y", scan, {"x"})
                    .singleAggregation({}, {"count(1)"})
                    .project({"a0 = 0"})
                    .planNode(),
                3)),
        fmt::format(
            "FixedPointNode: only an initial plan can read splits; other "
            "plans must read their rows from state: convergence plan 0, "
            "TableScan {}",
            scan->id()));
  }

  // An index lookup reads splits for its lookup side only if the connector
  // asks for them.
  auto lookupTable = [&](bool needsIndexSplit) {
    auto lookup = std::static_pointer_cast<const core::TableScanNode>(
        builder.newPlan()
            .startTableScan()
            .tableHandle(
                std::make_shared<test::TestIndexTableHandle>(
                    "test-index",
                    /*indexTable=*/nullptr,
                    /*asyncLookup=*/false,
                    needsIndexSplit))
            .outputType(tableSchema)
            .endTableScan()
            .planNode());
    return builder.newPlan()
        .stateSource("n", schema)
        .indexLookupJoin(
            {"x"},
            {"y"},
            lookup,
            /*joinConditions=*/{},
            /*filter=*/"",
            /*hasMarker=*/false,
            {"x"});
  };

  {
    ASSERT_NO_THROW(builder.newPlan().fixedPoint(
        declaration, lookupTable(/*needsIndexSplit=*/false), noConvergence));
  }

  {
    auto body = lookupTable(/*needsIndexSplit=*/true);
    VELOX_ASSERT_USER_THROW(
        builder.newPlan().fixedPoint(declaration, body, noConvergence),
        fmt::format(
            "FixedPointNode: only an initial plan can read splits; other "
            "plans must read their rows from state: plan 0, IndexLookupJoin {}",
            body.planNode()->id()));
  }

  // A loop nested in the body gets no splits for its initial plans.
  {
    auto scan = builder.newPlan().tableScan(tableSchema).planNode();
    VELOX_ASSERT_USER_THROW(
        builder.newPlan().fixedPoint(
            declaration,
            builder.newPlan()
                .stateSource("n", schema)
                .hashJoin(
                    "x = y",
                    builder.newPlan()
                        .fixedPoint(
                            std::make_shared<VectorStateDeclaration>(
                                "m", tableSchema, scan, /*append=*/true),
                            builder.newPlan().stateSource("m", tableSchema),
                            noConvergence)
                        .planNode(),
                    {"x"}),
            noConvergence),
        fmt::format(
            "FixedPointNode: only an initial plan can read splits; other "
            "plans must read their rows from state: plan 0, TableScan {}",
            scan->id()));
  }
}

// A NULL verdict is a malformed criterion, not a "no".  Read as "not
// converged" it would burn the whole iteration budget and then surface as a
// non-convergence failure, pointing at the wrong thing.
TEST_P(FixedPointTest, convergenceVerdictMustNotBeNull) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  auto seed = makeKeyValueRow(0, 0);

  VELOX_ASSERT_THROW(
      runViaTask(
          builder.newPlan()
              .fixedPoint(
                  std::make_shared<VectorStateDeclaration>(
                      "values",
                      schema,
                      builder.newPlan().values(seed).planNode()),
                  builder.newPlan()
                      .stateSource("values", schema)
                      .project({"key", "val + 1 AS val"}),
                  ConvergenceConfig::converging(
                      builder.newPlan()
                          .stateSource("values", schema)
                          .project({"CAST(NULL AS BOOLEAN) AS converged"})
                          .planNode(),
                      10),
                  /*outputStateEntry=*/"values")
              .planNode(),
          exec::Task::ExecutionMode::kSerial),
      "produced a NULL verdict");
}

// A plan with trailing (non-fixed-point) nodes above the FixedPointNode: a
// Project over a counting fixed point.  The task runs the Project in its own
// pipeline over the loop's output state.
TEST_P(FixedPointTest, trailingNodes) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();

  auto seed = makeKeyValueRow(0, 0);

  auto plan =
      builder.newPlan()
          .fixedPoint(
              std::make_shared<VectorStateDeclaration>(
                  "values", schema, builder.newPlan().values(seed).planNode()),
              builder.newPlan()
                  .stateSource("values", schema)
                  .project({"key", "val + 1 AS val"}),
              ConvergenceConfig::converging(
                  builder.newPlan()
                      .stateSource("values", schema)
                      .project({"val >= 3 AS converged"})
                      .planNode(),
                  100),
              /*outputStateEntry=*/"values")
          // Trailing Project on top of the fixed point: scale val by 10.
          .project({"key", "val * 10 AS val"})
          .planNode();

  // Counting fixed point converges at val 3; the trailing Project scales to 30.
  auto expected = makeRowVector({
      makeFlatVector<int64_t>({0}),
      makeFlatVector<int64_t>({30}),
  });
  for (const bool serial : {true, false}) {
    SCOPED_TRACE(serial ? "serial" : "parallel");
    AssertQueryBuilder(plan)
        .serialExecution(serial)
        .fixedPointOptions(&localOptions())
        .assertResults(expected);
  }
}

// Nodes above the fixed point that read a table: the task's own pipeline reads
// the scan's splits.
TEST_P(FixedPointTest, trailingTableScan) {
  auto schema = ROW({"k", "v"}, BIGINT());

  auto filePaths = makeFilePaths(1);
  writeToFile(
      filePaths[0]->getPath(),
      makeRowVector(
          {"tk", "w"},
          {makeFlatVector<int64_t>({0, 1}), makeFlatVector<int64_t>({7, 8})}));

  core::PlanNodeId scanId;
  auto builder = planBuilder();
  auto plan = builder.newPlan()
                  .fixedPoint(
                      std::make_shared<VectorStateDeclaration>(
                          "values",
                          schema,
                          builder.newPlan()
                              .values({makeKeyValueRow(0, 0, schema->names())})
                              .planNode(),
                          /*append=*/true),
                      builder.newPlan()
                          .stateSource("values", schema)
                          .project({"k", "v + 1 AS v"})
                          .filter("v < 3"),
                      ConvergenceConfig::whenDeltaEmpty(10))
                  .hashJoin(
                      "k = tk",
                      builder.newPlan()
                          .tableScan(ROW({"tk", "w"}, BIGINT()))
                          .capturePlanNodeId(scanId)
                          .planNode(),
                      {"w", "v"})
                  .planNode();

  // The loop outputs the seed (0, 0) and one row per iteration, (0, 1) and
  // (0, 2). The table maps k = 0 to w = 7.
  auto expected = makeRowVector({
      makeFlatVector<int64_t>({7, 7, 7}),
      makeFlatVector<int64_t>({0, 1, 2}),
  });

  for (const bool serial : {true, false}) {
    SCOPED_TRACE(serial ? "serial" : "parallel");
    AssertQueryBuilder(plan)
        .serialExecution(serial)
        .fixedPointOptions(&localOptions())
        .split(scanId, hiveSplit(filePaths[0]))
        .assertResults(expected);
  }
}

// A fixed point whose body and convergence plans are one plan each shuffles
// nothing, so it runs in parallel without FixedPointOptions::prepareStep and
// inputSplits.
TEST_P(FixedPointTest, parallelWithoutProducerHooks) {
  FixedPointOptions options = localOptions();
  options.prepareStep = nullptr;
  options.inputSplits = nullptr;

  // 0 -> 1 -> 2 -> 3: converges at val 3.
  auto expected = makeRowVector({
      makeFlatVector<int64_t>({0}),
      makeFlatVector<int64_t>({3}),
  });
  AssertQueryBuilder(countingNode())
      .fixedPointOptions(&options)
      .assertResults(expected);
}

// A split sent again with the sequence id it had is ignored, as for any scan,
// when the scan is in a fixed point's initial plan.
TEST_P(FixedPointTest, resentInitialPlanSplit) {
  auto schema = ROW({"k", "v"}, BIGINT());
  auto data = makeRowVector(
      schema->names(),
      {
          makeFlatVector<int64_t>({0, 1}),
          makeFlatVector<int64_t>({7, 8}),
      });
  auto filePaths = makeFilePaths(1);
  writeToFile(filePaths[0]->getPath(), data);

  core::PlanNodeId scanId;
  auto builder = planBuilder();
  auto plan = builder.newPlan()
                  .fixedPoint(
                      std::make_shared<VectorStateDeclaration>(
                          "values",
                          schema,
                          builder.newPlan()
                              .tableScan(schema)
                              .capturePlanNodeId(scanId)
                              .planNode()),
                      builder.newPlan()
                          .stateSource("values", schema)
                          .project({"k", "v"}),
                      ConvergenceConfig::withMaxIterations(1))
                  .planNode();

  auto task = makeTask(plan, exec::Task::ExecutionMode::kSerial, "resent");
  EXPECT_TRUE(task->addSplitWithSequence(
      scanId, hiveSplit(filePaths[0]), /*sequenceId=*/1));
  task->setMaxSplitSequenceId(scanId, /*maxSequenceId=*/1);
  EXPECT_FALSE(task->addSplitWithSequence(
      scanId, hiveSplit(filePaths[0]), /*sequenceId=*/1));
  task->noMoreSplits(scanId);

  std::vector<RowVectorPtr> results;
  while (auto batch = task->next()) {
    results.push_back(batch);
  }
  test::assertEqualResults({data}, results);
}

// A fixed point whose initial plan joins another fixed point with a table, and
// the inner fixed point reads a table too: the outer loop passes both scans'
// splits to the task running the inner one.
TEST_P(FixedPointTest, nestedInitialPlanTableScan) {
  auto schema = ROW({"k", "v"}, BIGINT());

  auto filePaths = makeFilePaths(2);
  writeToFile(filePaths[0]->getPath(), makeKeyValueRow(0, 0, schema->names()));
  writeToFile(
      filePaths[1]->getPath(),
      makeNamedRowVector("tk", makeFlatVector<int64_t>({0})));

  core::PlanNodeId scanId;
  core::PlanNodeId joinScanId;
  auto builder = planBuilder();
  auto plan = builder.newPlan()
                  .fixedPoint(
                      std::make_shared<VectorStateDeclaration>(
                          "outer",
                          schema,
                          builder.newPlan()
                              .fixedPoint(
                                  std::make_shared<VectorStateDeclaration>(
                                      "inner",
                                      schema,
                                      builder.newPlan()
                                          .tableScan(schema)
                                          .capturePlanNodeId(scanId)
                                          .planNode(),
                                      /*append=*/true),
                                  builder.newPlan()
                                      .stateSource("inner", schema)
                                      .project({"k", "v + 1 AS v"})
                                      .filter("v < 3"),
                                  ConvergenceConfig::whenDeltaEmpty(10))
                              .hashJoin(
                                  "k = tk",
                                  builder.newPlan()
                                      .tableScan(ROW("tk", BIGINT()))
                                      .capturePlanNodeId(joinScanId)
                                      .planNode(),
                                  {"k", "v"})
                              .planNode(),
                          /*append=*/true),
                      builder.newPlan()
                          .stateSource("outer", schema)
                          .project({"k", "v + 10 AS v"})
                          .filter("v < 20"),
                      ConvergenceConfig::whenDeltaEmpty(10))
                  .planNode();

  // The inner loop counts the table's v = 0 up to 2; the outer loop adds 10 to
  // each once.
  auto expected = makeRowVector({
      makeFlatVector<int64_t>({0, 0, 0, 0, 0, 0}),
      makeFlatVector<int64_t>({0, 1, 2, 10, 11, 12}),
  });

  for (const bool serial : {true, false}) {
    SCOPED_TRACE(serial ? "serial" : "parallel");
    AssertQueryBuilder(plan)
        .serialExecution(serial)
        .fixedPointOptions(&localOptions())
        .split(scanId, hiveSplit(filePaths[0]))
        .split(joinScanId, hiveSplit(filePaths[1]))
        .assertResults(expected);
  }
}

// An initial plan over a table with no splits seeds an empty state. A serial
// loop runs only once each source's splits are complete.
TEST_P(FixedPointTest, initialPlanSplitsComplete) {
  auto schema = ROW({"k", "v"}, BIGINT());

  core::PlanNodeId scanId;
  auto builder = planBuilder();
  auto plan = builder.newPlan()
                  .fixedPoint(
                      std::make_shared<VectorStateDeclaration>(
                          "values",
                          schema,
                          builder.newPlan()
                              .tableScan(schema)
                              .capturePlanNodeId(scanId)
                              .planNode()),
                      builder.newPlan()
                          .stateSource("values", schema)
                          .project({"k", "v + 1 AS v"})
                          .filter("v < 3"),
                      ConvergenceConfig::whenDeltaEmpty(10))
                  .planNode();

  for (const bool serial : {true, false}) {
    SCOPED_TRACE(serial ? "serial" : "parallel");
    AssertQueryBuilder(plan)
        .serialExecution(serial)
        .fixedPointOptions(&localOptions())
        .splits(scanId, std::vector<exec::Split>{})
        .assertEmptyResults();
  }

  auto cursor = TaskCursor::create({
      .planNode = plan,
      .serialExecution = true,
      .fixedPointOptions = &localOptions(),
  });
  VELOX_ASSERT_USER_THROW(
      cursor->moveNext(),
      fmt::format(
          "A serial fixed point runs only once each source's splits are "
          "complete; call noMoreSplits before next(): {}",
          scanId));
}

// A fixed point nested inside another one's body: the shape Hierarchical
// Affinity clustering needs, where each outer level runs an inner clustering
// loop to convergence.  A body plan's primary leaf must be a StateSource, so
// the nested FixedPointNode sits on a non-primary branch -- here the build side
// of the outer body's join.
TEST_P(FixedPointTest, nestedFixedPoint) {
  expectBothModes(nestedCountingNode(), {{0, 6}});
}

// Nesting where the inner loop shuffles but the outer does not.  Each outer
// worker hosts one inner task, and those inner tasks are each other's shuffle
// peers, so the fixed point is two-worker even though nothing in the outer
// node's own chains says so.
TEST_P(FixedPointTest, nestedInnerShuffle) {
  constexpr int32_t kNumWorkers{2};
  auto outerSchema = ROW({"key", "val"}, BIGINT());
  auto innerSchema = ROW({"ikey", "ival"}, BIGINT());

  auto builder = planBuilder();
  // Inner loop: shuffles by ikey each iteration, counting ival up to 3.
  core::PlanNodePtr innerFixedPoint =
      builder.newPlan()
          .fixedPoint(
              {std::make_shared<VectorStateDeclaration>(
                  "inner",
                  innerSchema,
                  // Every worker seeds both keys with 0.  The first shuffle
                  // sends each key to the worker that owns it, where the zeros
                  // add up to 0.
                  builder.newPlan()
                      .values({makeRowVector(
                          innerSchema->names(),
                          {
                              makeFlatVector<int64_t>({0, 1}),
                              makeFlatVector<int64_t>({0, 0}),
                          })})
                      .planNode())},
              {builder.newPlan()
                   .stateSource("inner", innerSchema)
                   .partitionedOutput(
                       {"ikey"},
                       kNumWorkers,
                       /*replicateNullsAndAny=*/false,
                       std::make_shared<ModuloPartitionFunctionSpec>())
                   .planNode(),
               builder.newPlan()
                   .exchange(innerSchema)
                   .singleAggregation({"ikey"}, {"sum(ival)"})
                   .project({"ikey", "a0 + 1 AS ival"})
                   .planNode()},
              ConvergenceConfig::converging(
                  builder.newPlan()
                      .stateSource("inner", innerSchema)
                      .project({"ival >= 3 AS converged"})
                      .planNode(),
                  100),
              /*outputStateEntry=*/"inner")
          .planNode();

  // Outer loop: local, adds the inner result to its own value each round.
  auto plan =
      builder.newPlan()
          .fixedPoint(
              std::make_shared<VectorStateDeclaration>(
                  "outer",
                  outerSchema,
                  builder.newPlan().tableScan(outerSchema).planNode()),
              builder.newPlan()
                  .stateSource("outer", outerSchema)
                  .hashJoin(
                      "key = ikey", innerFixedPoint, {"key", "val", "ival"})
                  .project({"key", "val + ival AS val"}),
              ConvergenceConfig::converging(
                  builder.newPlan()
                      .stateSource("outer", outerSchema)
                      .project({"val >= 6 AS converged"})
                      .planNode(),
                  100),
              /*outputStateEntry=*/"outer")
          .planNode();

  std::vector<std::pair<int64_t, int64_t>> expected{
      {0, 6},
      {1, 6},
  };
  EXPECT_THAT(
      unionRows(
          runOnWorkers(plan, {makeKeyValueRow(0, 0), makeKeyValueRow(1, 0)})),
      testing::UnorderedElementsAreArray(expected));
}

// A loop nested in an initial plan that shuffles runs on the enclosing loop's
// workers, which the enclosing loop waits for before it runs that plan, for a
// vector state and a hash table state alike.  The inner loop leaves each worker
// the key it owns, counted up to 3.
TEST_P(FixedPointTest, nestedShuffleInInitialPlan) {
  constexpr int32_t kNumWorkers{2};
  auto schema = ROW({"key", "val"}, BIGINT());

  auto builder = planBuilder();
  // Every worker seeds both keys with 0.  The first shuffle sends each key to
  // the worker that owns it.
  auto makeInnerFixedPoint = [&]() {
    return builder.newPlan()
        .fixedPoint(
            {std::make_shared<VectorStateDeclaration>(
                "inner",
                schema,
                builder.newPlan()
                    .values({makeRowVector(
                        schema->names(),
                        {
                            makeFlatVector<int64_t>({0, 1}),
                            makeFlatVector<int64_t>({0, 0}),
                        })})
                    .planNode())},
            {builder.newPlan()
                 .stateSource("inner", schema)
                 .partitionedOutput(
                     {"key"},
                     kNumWorkers,
                     /*replicateNullsAndAny=*/false,
                     std::make_shared<ModuloPartitionFunctionSpec>())
                 .planNode(),
             builder.newPlan()
                 .exchange(schema)
                 .singleAggregation({"key"}, {"sum(val)"})
                 .project({"key", "a0 + 1 AS val"})
                 .planNode()},
            ConvergenceConfig::converging(
                builder.newPlan()
                    .stateSource("inner", schema)
                    .project({"val >= 3 AS converged"})
                    .planNode(),
                100),
            /*outputStateEntry=*/"inner")
        .planNode();
  };

  {
    SCOPED_TRACE("Vector state");
    // The outer loop, local, counts on from 3 to 5.
    auto plan = builder.newPlan()
                    .fixedPoint(
                        std::make_shared<VectorStateDeclaration>(
                            "outer", schema, makeInnerFixedPoint()),
                        builder.newPlan()
                            .stateSource("outer", schema)
                            .project({"key", "val + 1 AS val"}),
                        ConvergenceConfig::converging(
                            builder.newPlan()
                                .stateSource("outer", schema)
                                .project({"val >= 5 AS converged"})
                                .planNode(),
                            100),
                        /*outputStateEntry=*/"outer")
                    .planNode();
    ASSERT_TRUE(plan->as<FixedPointNode>()->readsPeers());

    std::vector<std::pair<int64_t, int64_t>> expected{
        {0, 5},
        {1, 5},
    };
    EXPECT_THAT(
        runViaTask(plan, exec::Task::ExecutionMode::kParallel),
        testing::UnorderedElementsAreArray(expected));
  }

  {
    SCOPED_TRACE("Hash table state");
    // Every worker probes both keys, and finds the one it owns.
    auto probeSchema = ROW({"key", "tag"}, BIGINT());
    auto plan =
        builder.newPlan()
            .fixedPoint(
                std::vector<StateDeclarationPtr>{
                    std::make_shared<HashTableStateDeclaration>(
                        "lookup",
                        schema,
                        std::vector<std::string>{"key"},
                        makeInnerFixedPoint()),
                    std::make_shared<VectorStateDeclaration>(
                        "probe",
                        probeSchema,
                        builder.newPlan()
                            .values({makeRowVector(
                                probeSchema->names(),
                                {
                                    makeFlatVector<int64_t>({0, 1}),
                                    makeFlatVector<int64_t>({-1, -1}),
                                })})
                            .planNode())},
                builder.newPlan()
                    .stateSource("probe", probeSchema)
                    .stateHashJoin(
                        "lookup", {"key"}, ROW({"key", "tag", "val"}, BIGINT()))
                    .project({"key", "val AS tag"}),
                ConvergenceConfig::withMaxIterations(1),
                /*outputStateEntry=*/"probe")
            .planNode();
    ASSERT_TRUE(plan->as<FixedPointNode>()->readsPeers());

    std::vector<std::pair<int64_t, int64_t>> expected{
        {0, 3},
        {1, 3},
    };
    EXPECT_THAT(
        runViaTask(plan, exec::Task::ExecutionMode::kParallel),
        testing::UnorderedElementsAreArray(expected));
  }
}

// Nesting where both loops shuffle.  The outer re-partitions its own state
// each round while the inner runs a full shuffling loop inside every outer
// iteration, so the two levels' producers coexist and must stay addressable
// apart: the inner's address carries the outer's (iteration, plan), which is
// what keeps round j of the inner under outer round i distinct from round j
// under outer round i+1.
TEST_P(FixedPointTest, nestedOuterAndInnerShuffle) {
  constexpr int32_t kNumWorkers{2};
  auto outerSchema = ROW({"key", "val"}, BIGINT());
  auto innerSchema = ROW({"ikey", "ival"}, BIGINT());
  auto moduloSpec = std::make_shared<ModuloPartitionFunctionSpec>();

  auto builder = planBuilder();
  // Inner loop: shuffles by ikey, counting ival up to 3.
  core::PlanNodePtr innerFixedPoint =
      builder.newPlan()
          .fixedPoint(
              {std::make_shared<VectorStateDeclaration>(
                  "inner",
                  innerSchema,
                  // Every worker seeds both keys with 0.  The first shuffle
                  // sends each key to the worker that owns it, where the zeros
                  // add up to 0.
                  builder.newPlan()
                      .values({makeRowVector(
                          innerSchema->names(),
                          {
                              makeFlatVector<int64_t>({0, 1}),
                              makeFlatVector<int64_t>({0, 0}),
                          })})
                      .planNode())},
              {builder.newPlan()
                   .stateSource("inner", innerSchema)
                   .partitionedOutput(
                       {"ikey"},
                       kNumWorkers,
                       /*replicateNullsAndAny=*/false,
                       moduloSpec)
                   .planNode(),
               builder.newPlan()
                   .exchange(innerSchema)
                   .singleAggregation({"ikey"}, {"sum(ival)"})
                   .project({"ikey", "a0 + 1 AS ival"})
                   .planNode()},
              ConvergenceConfig::converging(
                  builder.newPlan()
                      .stateSource("inner", innerSchema)
                      .project({"ival >= 3 AS converged"})
                      .planNode(),
                  100),
              /*outputStateEntry=*/"inner")
          .planNode();

  // Outer loop: adds the inner loop's result to its own value, then shuffles
  // by key (each key stays on its worker).  The nest sits in the *producing*
  // plan, so that plan's sub-task runs a FixedPointLoop, and its
  // PartitionedOutput runs in that sub-task's own pipeline, under the
  // producer id peers read.
  auto plan =
      builder.newPlan()
          .fixedPoint(
              {std::make_shared<VectorStateDeclaration>(
                  "outer",
                  outerSchema,
                  builder.newPlan().tableScan(outerSchema).planNode())},
              {builder.newPlan()
                   .stateSource("outer", outerSchema)
                   .hashJoin(
                       "key = ikey", innerFixedPoint, {"key", "val", "ival"})
                   .project({"key", "val + ival AS val"})
                   .partitionedOutput(
                       {"key"},
                       kNumWorkers,
                       /*replicateNullsAndAny=*/false,
                       moduloSpec)
                   .planNode(),
               builder.newPlan()
                   .exchange(outerSchema)
                   .singleAggregation({"key"}, {"sum(val)"})
                   .project({"key", "a0 AS val"})
                   .planNode()},
              ConvergenceConfig::converging(
                  builder.newPlan()
                      .stateSource("outer", outerSchema)
                      .project({"val >= 6 AS converged"})
                      .planNode(),
                  100),
              /*outputStateEntry=*/"outer")
          .planNode();

  // The inner loop yields 3 every outer round, so each worker goes 0 -> 3 -> 6
  // and stops on the second.
  std::vector<std::pair<int64_t, int64_t>> expected{
      {0, 6},
      {1, 6},
  };
  EXPECT_THAT(
      unionRows(
          runOnWorkers(plan, {makeKeyValueRow(0, 0), makeKeyValueRow(1, 0)})),
      testing::UnorderedElementsAreArray(expected));
}

// The other placement: both loops shuffle, but the nest sits in the outer's
// *consuming* plan rather than its producing one.  That plan's sub-task is a
// FixedPointLoop, and the enclosing loop wires its Exchange splits to that
// task -- so this covers the split-routing side, where the producer-plan test
// covers the output-buffer side.
TEST_P(FixedPointTest, nestedInConsumerPlan) {
  constexpr int32_t kNumWorkers{2};
  auto outerSchema = ROW({"key", "val"}, BIGINT());
  auto innerSchema = ROW({"ikey", "ival"}, BIGINT());
  auto moduloSpec = std::make_shared<ModuloPartitionFunctionSpec>();

  auto builder = planBuilder();
  // Inner loop: shuffles by ikey, counting ival up to 3.
  core::PlanNodePtr innerFixedPoint =
      builder.newPlan()
          .fixedPoint(
              {std::make_shared<VectorStateDeclaration>(
                  "inner",
                  innerSchema,
                  // Every worker seeds both keys with 0.  The first shuffle
                  // sends each key to the worker that owns it, where the zeros
                  // add up to 0.
                  builder.newPlan()
                      .values({makeRowVector(
                          innerSchema->names(),
                          {
                              makeFlatVector<int64_t>({0, 1}),
                              makeFlatVector<int64_t>({0, 0}),
                          })})
                      .planNode())},
              {builder.newPlan()
                   .stateSource("inner", innerSchema)
                   .partitionedOutput(
                       {"ikey"},
                       kNumWorkers,
                       /*replicateNullsAndAny=*/false,
                       moduloSpec)
                   .planNode(),
               builder.newPlan()
                   .exchange(innerSchema)
                   .singleAggregation({"ikey"}, {"sum(ival)"})
                   .project({"ikey", "a0 + 1 AS ival"})
                   .planNode()},
              ConvergenceConfig::converging(
                  builder.newPlan()
                      .stateSource("inner", innerSchema)
                      .project({"ival >= 3 AS converged"})
                      .planNode(),
                  100),
              /*outputStateEntry=*/"inner")
          .planNode();

  // Outer loop: shuffles by key first, then adds the inner loop's result in
  // the consuming plan.
  auto plan =
      builder.newPlan()
          .fixedPoint(
              {std::make_shared<VectorStateDeclaration>(
                  "outer",
                  outerSchema,
                  builder.newPlan().tableScan(outerSchema).planNode())},
              {builder.newPlan()
                   .stateSource("outer", outerSchema)
                   .partitionedOutput(
                       {"key"},
                       kNumWorkers,
                       /*replicateNullsAndAny=*/false,
                       moduloSpec)
                   .planNode(),
               builder.newPlan()
                   .exchange(outerSchema)
                   .singleAggregation({"key"}, {"sum(val)"})
                   .project({"key", "a0 AS val"})
                   .hashJoin(
                       "key = ikey", innerFixedPoint, {"key", "val", "ival"})
                   .project({"key", "val + ival AS val"})
                   .planNode()},
              ConvergenceConfig::converging(
                  builder.newPlan()
                      .stateSource("outer", outerSchema)
                      .project({"val >= 6 AS converged"})
                      .planNode(),
                  100),
              /*outputStateEntry=*/"outer")
          .planNode();

  // The inner loop yields 3 every outer round, so each worker goes 0 -> 3 -> 6
  // and stops on the second.
  std::vector<std::pair<int64_t, int64_t>> expected{
      {0, 6},
      {1, 6},
  };
  EXPECT_THAT(
      unionRows(
          runOnWorkers(plan, {makeKeyValueRow(0, 0), makeKeyValueRow(1, 0)})),
      testing::UnorderedElementsAreArray(expected));
}

// FixedPointNode validates the sub-plan chaining convention in its constructor:
// the first plan starts with StateSource, the last produces the rows written
// back (so it must not end with PartitionedOutput), and adjacent plans are
// linked only by PartitionedOutput -> Exchange (plans are chained by shuffle,
// never through shared state).
TEST_P(FixedPointTest, validatesPlanStructure) {
  auto schema = ROW({"id", "val"}, BIGINT());
  auto builder = planBuilder();
  auto seed = makeKeyValueRow(0, 0, schema->names());

  auto makeNode = [&](std::vector<core::PlanNodePtr> plans) {
    return builder.newPlan()
        .fixedPoint(
            {std::make_shared<VectorStateDeclaration>("s", schema)},
            std::move(plans),
            ConvergenceConfig::withMaxIterations(10),
            /*outputStateEntry=*/"s")
        .planNode();
  };

  // Valid: a single plan reading the state and projecting the rows written
  // back (the framework performs the write).
  {
    EXPECT_NO_THROW(makeNode({builder.newPlan()
                                  .stateSource("s", schema)
                                  .project({"id", "val"})
                                  .planNode()}));
  }

  // At least one plan is required.
  VELOX_ASSERT_THROW(makeNode({}), "requires at least one plan");

  // outputStateEntry must name a declared vector entry (here it names none).
  {
    VELOX_ASSERT_THROW(
        builder.newPlan()
            .fixedPoint(
                std::make_shared<VectorStateDeclaration>("s", schema),
                builder.newPlan()
                    .stateSource("s", schema)
                    .project({"id", "val"}),
                ConvergenceConfig::withMaxIterations(10),
                /*outputStateEntry=*/"missing")
            .planNode(),
        "outputStateEntry must name a declared vector state entry");
  }

  // First plan must start with StateSource (here it starts with Values).
  {
    VELOX_ASSERT_THROW(
        makeNode({builder.newPlan().values(seed).planNode()}),
        "must start with a StateSourceNode");
  }

  // Last plan must not end with PartitionedOutput (it produces the rows written
  // back, it does not shuffle).
  {
    VELOX_ASSERT_THROW(
        makeNode(
            {builder.newPlan().stateSource("s", schema).gather().planNode()}),
        "not shuffle through a PartitionedOutput");
  }

  // A non-last plan must end with PartitionedOutput: here plan 0 ends with a
  // Project (state-chaining, not a shuffle) -- the bug the validation forbids.
  {
    VELOX_ASSERT_THROW(
        makeNode(
            {builder.newPlan()
                 .stateSource("s", schema)
                 .project({"id", "val"})
                 .planNode(),
             builder.newPlan().exchange(schema).planNode()}),
        "Expected PartitionedOutputNode at root of producer stage: 1");
  }

  // A non-first plan reads its predecessor's shuffle: here plan 1 reads a
  // StateSource instead of plan 0's shuffle.
  {
    VELOX_ASSERT_THROW(
        makeNode(
            {builder.newPlan().stateSource("s", schema).gather().planNode(),
             builder.newPlan()
                 .stateSource("s", schema)
                 .project({"id", "val"})
                 .planNode()}),
        "every chained plan after the first must read exactly one shuffle, "
        "the link to its predecessor");
  }
}

// errorWhenMaxIterationReached (default true) requires a convergence plan: a
// null plan never converges, so combining it with the default flag would always
// fail -- the FixedPointNode constructor rejects that combination up front.
TEST_P(FixedPointTest, errorWhenMaxIterationReachedRequiresPlan) {
  auto schema = ROW({"id", "val"}, BIGINT());
  auto builder = planBuilder();
  std::vector<core::PlanNodePtr> plans{builder.newPlan()
                                           .stateSource("s", schema)
                                           .project({"id", "val"})
                                           .planNode()};
  // Null convergence plan + the default errorWhenMaxIterationReached=true.
  VELOX_ASSERT_THROW(
      builder.newPlan()
          .fixedPoint(
              {std::make_shared<VectorStateDeclaration>("s", schema)},
              std::move(plans),
              ConvergenceConfig{.maxIterations = 10},
              /*outputStateEntry=*/"s")
          .planNode(),
      "errorWhenMaxIterationReached requires a convergence criterion");
}

// The delta row count is already the verdict, so pairing it with a convergence
// sequence is a contradiction rather than a refinement.
TEST_P(FixedPointTest, whenDeltaEmptyRejectsConvergencePlan) {
  auto schema = ROW({"id", "val"}, BIGINT());
  auto builder = planBuilder();

  std::vector<core::PlanNodePtr> plans{builder.newPlan()
                                           .stateSource("s", schema)
                                           .project({"id", "val"})
                                           .planNode()};
  auto convergence = ConvergenceConfig::whenDeltaEmpty(10);
  convergence.plan = ConvergenceConfig::converging(
                         builder.newPlan()
                             .stateSource("s", schema)
                             .singleAggregation({}, {"count(1)"})
                             .project({"a0 = 0 AS converged"})
                             .planNode(),
                         10)
                         .plan;
  VELOX_ASSERT_THROW(
      builder.newPlan()
          .fixedPoint(
              {std::make_shared<VectorStateDeclaration>("s", schema)},
              std::move(plans),
              std::move(convergence),
              /*outputStateEntry=*/"s")
          .planNode(),
      "stopWhenDeltaEmpty and a convergence sequence are mutually exclusive");
}

// The delta is a worker's local row count, so with peers one worker's frontier
// can empty while others still read its output.  The node rejects the
// combination rather than letting the loop strand its peers.
TEST_P(FixedPointTest, whenDeltaEmptyRejectsShuffle) {
  auto schema = ROW({"id", "val"}, BIGINT());
  auto builder = planBuilder();
  auto seed = makeRowVector(
      schema->names(),
      {
          makeFlatVector<int64_t>({0, 1}),
          makeFlatVector<int64_t>({8, 5}),
      });

  VELOX_ASSERT_THROW(
      builder.newPlan()
          .fixedPoint(
              {std::make_shared<VectorStateDeclaration>(
                  "frontier",
                  schema,
                  builder.newPlan().values(seed).planNode())},
              {builder.newPlan()
                   .stateSource("frontier", schema)
                   .partitionedOutput({"id"}, 2)
                   .planNode(),
               builder.newPlan()
                   .exchange(schema)
                   .project({"id", "val / 2 AS val"})
                   .planNode()},
              ConvergenceConfig::whenDeltaEmpty(10),
              /*outputStateEntry=*/"frontier")
          .planNode(),
      "stopWhenDeltaEmpty requires a non-shuffling fixed point");
}

// With errorWhenMaxIterationReached (default true), running all maxIterations
// without the convergence plan firing fails the loop.
// start() is the parallel entry point; a serial fixed point is driven by
// next().  Task enforces that before delegating to the executor -- the same
// check, and the same error, as for a driver-based task -- so serial-mode
// misuse cannot silently launch the loop on the orchestration executor.
TEST_P(FixedPointTest, startRequiresParallelMode) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  auto seed = makeKeyValueRow(0, 0);

  auto task = makeTask(
      builder.newPlan()
          .fixedPoint(
              std::make_shared<VectorStateDeclaration>(
                  "values", schema, builder.newPlan().values(seed).planNode()),
              builder.newPlan()
                  .stateSource("values", schema)
                  .project({"key", "val + 1 AS val"}),
              ConvergenceConfig::converging(
                  builder.newPlan()
                      .stateSource("values", schema)
                      .project({"val >= 3 AS converged"})
                      .planNode(),
                  100),
              /*outputStateEntry=*/"values")
          .planNode(),
      exec::Task::ExecutionMode::kSerial,
      "serialstart");
  VELOX_ASSERT_THROW(
      task->start(/*maxDrivers=*/1), "Inconsistent task execution mode");
  task->requestCancel().wait();
}

// The node validates that the convergence sequence emits one BOOLEAN *column*,
// but the row count is a runtime property it cannot see, so the task rejects a
// sequence that emits several rows or none.
TEST_P(FixedPointTest, convergenceMustProduceOneRow) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  auto seed = makeRowVector(
      schema->names(),
      {
          makeFlatVector<int64_t>({0, 1}),
          makeFlatVector<int64_t>({0, 0}),
      });

  auto run = [&](const std::string& filter) {
    return runViaTask(
        builder.newPlan()
            .fixedPoint(
                std::make_shared<VectorStateDeclaration>(
                    "values",
                    schema,
                    builder.newPlan().values(seed).planNode()),
                builder.newPlan()
                    .stateSource("values", schema)
                    .project({"key", "val + 1 AS val"}),
                ConvergenceConfig::converging(
                    builder.newPlan()
                        .stateSource("values", schema)
                        .filter(filter)
                        .project({"val >= 3 AS converged"})
                        .planNode(),
                    100),
                /*outputStateEntry=*/"values")
            .planNode(),
        exec::Task::ExecutionMode::kSerial);
  };

  // A row per state row: two verdicts for one loop.
  VELOX_ASSERT_THROW(
      run("true"),
      "The convergence sequence must produce exactly one row; aggregate it "
      "to a single verdict");

  // No row: no verdict.
  VELOX_ASSERT_THROW(
      run("val < 0"),
      "The convergence sequence must produce exactly one row; aggregate it "
      "to a single verdict");
}

TEST_P(FixedPointTest, errorWhenMaxIterationReachedThrows) {
  auto schema = ROW({"key", "val"}, BIGINT());
  auto builder = planBuilder();
  auto seed = makeKeyValueRow(0, 0);

  auto node =
      builder.newPlan()
          .fixedPoint(
              std::make_shared<VectorStateDeclaration>(
                  "values", schema, builder.newPlan().values(seed).planNode()),
              // Body increments val; convergence wants val >= 1000,
              // never reached in 3.
              builder.newPlan()
                  .stateSource("values", schema)
                  .project({"key", "val + 1 AS val"}),
              ConvergenceConfig::converging(
                  builder.newPlan()
                      .stateSource("values", schema)
                      .project({"val >= 1000 AS converged"})
                      .planNode(),
                  3),
              /*outputStateEntry=*/"values")
          .planNode();

  // val reaches 3 after maxIterations, below the threshold -> the loop fails in
  // both execution modes.
  VELOX_ASSERT_THROW(
      runViaTask(node, exec::Task::ExecutionMode::kSerial),
      "did not converge within");
  VELOX_ASSERT_THROW(
      runViaTask(node, exec::Task::ExecutionMode::kParallel),
      "did not converge within");
}

} // namespace
} // namespace facebook::velox::exec
