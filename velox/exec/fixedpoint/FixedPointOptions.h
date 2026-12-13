/*
 * Copyright (c) Meta Platforms, Inc. and its affiliates.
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

#include <folly/CancellationToken.h>
#include <folly/Executor.h>
#include <folly/container/F14Map.h>
#include <folly/futures/Future.h>

#include <compare>
#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace facebook::velox::connector {
struct ConnectorSplit;
} // namespace facebook::velox::connector

namespace facebook::velox::core {
class FixedPointNode;
class MultiStagePlan;
struct Stage;
} // namespace facebook::velox::core

namespace facebook::velox::exec {

/// Hooks an application passes to Task::create for a plan containing a
/// FixedPointNode.  The application creates a loop's workers, one task each,
/// and supplies through these hooks the task ids, locations and splits the
/// loop uses.  The loop names a worker only by its index, its task's
/// destination; turning an index into something the application can reach is
/// the application's job.  The application creates a task for each worker
/// the plan's stages run on, destinations 0 through n - 1, where n is at
/// least FixedPointNode::numWorkers(): the loop cannot tell that a worker is
/// missing, and its consumers would wait for that worker's producers.
struct FixedPointOptions {
  /// One level of nesting: the id of the nested FixedPointNode, and the
  /// iteration of the enclosing loop that runs it.  The iteration is 0 for a
  /// loop nested in an initial plan, which runs once.
  struct NestingStep {
    std::string planNodeId;
    int32_t iteration;

    auto operator<=>(const NestingStep& other) const = default;
  };

  /// Identifies one loop of one worker.  'worker' is the worker's index, its
  /// task's destination.  'nesting' locates the loop within the worker: empty
  /// for a top-level fixed point, one step per enclosing loop, outermost
  /// first.  Every worker runs a copy of the same plan, so the loops of one
  /// worker and of its peers that run in lockstep have equal nesting.
  struct LoopAddress {
    int32_t worker;
    std::vector<NestingStep> nesting;

    /// Returns the number of workers this loop runs on when 'fixedPoint', the
    /// top-level fixed point, runs on 'numTopLevelWorkers' (see
    /// core::FixedPointNode::numWorkersAt()).
    int32_t numWorkers(
        const core::FixedPointNode& fixedPoint,
        int32_t numTopLevelWorkers) const;
  };

  /// Identifies one producer of a loop: the stage whose root is the
  /// PartitionedOutput 'planNodeId', run by the worker at 'loop' in
  /// 'iteration'.  A producer is created anew every iteration.
  struct ProducerAddress {
    LoopAddress loop;
    int32_t iteration;
    std::string planNodeId;
  };

  /// What the loop creates a producer sub-task with.
  struct Producer {
    /// The sub-task's id.  MUST encode the iteration: an id reused across
    /// iterations lets a consumer read a stale producer.
    std::string taskId;

    /// The sub-task's output transport options (see
    /// core::PlanFragment::outputTransportOptions), which describe the
    /// producer's output to its transport: where a durable producer writes,
    /// or, for a streaming broadcast or arbitrary output, how many tasks read
    /// it (see DefaultOutputBufferManager::initializeTask).  Empty for a
    /// transport that needs none.
    std::string outputTransportOptions;
  };

  /// Resolves to the producers this worker runs in 'iteration' of the loop at
  /// 'self', keyed by stage id: one entry for each of 'producerStageIds', the
  /// stages of 'plan' whose root is a PartitionedOutput.  plan.consumer(id) is
  /// the stage that reads a producer.  Called before the loop creates the
  /// sub-tasks of a step whose plan shuffles -- the body, the convergence, or
  /// both -- when this worker runs a producer in it; the loop creates them,
  /// all together, once the future resolves.  The loop does not copy its own
  /// task's options into a sub-task: the application names where each
  /// producer writes, so a step's output never shares storage with another
  /// step's or with the loop task's own output.  Required for a fixed point
  /// whose stages are joined by shuffle.  A failed future fails the caller's
  /// loop.  Runs on the orchestration executor, so it may not block.
  std::function<folly::SemiFuture<folly::F14FastMap<int32_t, Producer>>(
      const LoopAddress& self,
      int32_t iteration,
      const core::MultiStagePlan& plan,
      const std::vector<int32_t>& producerStageIds,
      folly::CancellationToken cancel)>
      prepareStep;

  /// The splits through which a consumer reads its partition of an output.
  using InputSplits = std::vector<std::shared_ptr<connector::ConnectorSplit>>;

  /// Resolves to the splits through which the worker at 'self' reads its
  /// partition of the output of stage 'producer' -- its index, or 0 for a
  /// broadcast -- in 'iteration' of the loop: the output of every worker that
  /// runs the stage.  The stage's root is its PartitionedOutput, and
  /// producer.numTasks(self.numWorkers(...)), for the number of workers this
  /// loop runs on, gives the workers that run it, from worker 0.  Called once
  /// for each input of each consumer this worker runs.  The splits need not
  /// map one to one to producers.  The splits are added to the consumer's
  /// Exchange, so the application returns whatever splits the ExchangeSource
  /// of the plan's transport expects, and resolves the future once they can be
  /// read.  The loop starts a consumer when the first of its futures resolves
  /// with splits, or once all of them have resolved with none.  For example:
  ///  - A streaming transport resolves at once, with one split per producer
  ///    that reads the live producer task.
  ///  - A durable transport resolves once every producer has committed, with
  ///    the splits the transport makes of their committed output, or none
  ///    when the partition has no rows.
  /// Required with 'prepareStep'.  The splits must read the tasks the
  /// producers' workers created under the ids 'prepareStep' gave them.  A
  /// failed future fails the caller's loop.  Once a producer or any worker of
  /// the query fails, the application must, within bounded time, fail a
  /// pending future or end the caller's task, as for awaitVerdict.  The loop
  /// stops waiting, and requests 'cancel', once the caller's tasks for the
  /// iteration have finished or its own task ends.  Runs on the orchestration
  /// executor, so it may not block.
  std::function<folly::SemiFuture<InputSplits>(
      const LoopAddress& self,
      int32_t iteration,
      const core::Stage& producer,
      folly::CancellationToken cancel)>
      inputSplits;

  /// Called when 'producer', which this worker runs, has finished: a durable
  /// producer has then committed its output.  An application whose consumers
  /// learn of producers through a third party, such as a coordinator, reports
  /// the producer's committed output here; waiting for 'iterationFinished'
  /// would deadlock, since a worker finishes an iteration only after its
  /// consumers have read every peer's producers.  Not called for a producer
  /// that fails.  A call that throws fails the caller's loop.  Optional.  Runs
  /// on the orchestration executor, so it may not block.
  std::function<void(const ProducerAddress& producer)> producerFinished;

  /// Called when this worker has finished 'iteration' of the loop at 'self':
  /// every stage it runs in that iteration has finished.  A producer whose
  /// output outlives it, such as one that commits durable files, may still be
  /// read by a slower peer at that point, so an application with such a
  /// transport frees an iteration's output once every worker of the loop has
  /// reported that iteration.  A failed iteration is not reported; the
  /// application frees its output with the query's.  Only a loop whose
  /// workers read each other's output reports; a loop that runs on one worker
  /// leaves nothing for a peer to read.  Optional.  Runs on the
  /// orchestration executor, so it may not block.
  std::function<void(const LoopAddress& self, int32_t iteration)>
      iterationFinished;

  /// Returns the task id for a sub-task this worker creates that no peer reads
  /// -- an initial plan, a serial body, or the root of the body's or the
  /// convergence's stages -- from
  /// the worker's task id and a per-worker counter (for uniqueness).
  /// Required: the fixed point creates no task ids itself.
  std::function<std::string(const std::string& workerTaskId, int64_t counter)>
      subTaskId;

  /// A convergence root that runs on worker 0 alone (see
  /// ConvergenceConfig::verdictOnWorkerZero()), the verdict plan, runs on the
  /// task whose destination is 0.  Worker 0 reports each iteration's verdict
  /// through 'publishVerdict', and every other worker of the loop receives it
  /// through 'awaitVerdict', so all of them stop on the same iteration.
  ///
  /// The application carries the verdict between workers; the fixed point has
  /// no transport of its own.  The transport the application's shuffles already
  /// use between workers can carry it: worker 0 already reaches every worker
  /// through it, and a worker's failure surfaces there as it does for the
  /// shuffles.  Both are required for a verdict plan in parallel mode.
  ///
  /// Both hooks receive worker 0's address, {0, nesting}, which every query
  /// in the process shares, so an application keys verdicts on the nesting
  /// together with its own name for worker 0, such as worker 0's task id.  An
  /// application can rely on:
  ///  - Worker 0 publishes each iteration's verdict once, in order.
  ///  - Worker 0 starts iteration t+1 only when the verdict for t is "not
  ///    converged".  It can publish later verdicts before every worker has
  ///    received t, when its own rows decide them, so holding the latest
  ///    verdict of each loop is enough only if a request for an earlier
  ///    iteration is answered "not converged" (see FixedPointVerdicts).
  ///  - Both hooks run on the orchestration executor, which serves every loop,
  ///    so neither may block.
  std::function<
      void(const LoopAddress& workerZero, int32_t iteration, bool converged)>
      publishVerdict;

  /// Resolves to the verdict worker 0 published for 'iteration'.  Worker 0
  /// publishes nothing when it fails, so once any worker of the query fails,
  /// the application must, within bounded time, fail a pending or later call
  /// or end the caller's task, as aborting the query's tasks does.  A failed
  /// call fails the caller's loop.  The loop stops waiting once its own task
  /// ends; 'cancel' is then requested, so an implementation that polls for the
  /// verdict stops.
  std::function<folly::SemiFuture<bool>(
      const LoopAddress& workerZero,
      int32_t iteration,
      folly::CancellationToken cancel)>
      awaitVerdict;

  /// Runs the iteration loop of a fixed point in a parallel task.
  /// Required in parallel mode; unused in serial mode, which runs the loop on
  /// the caller's thread inside the owning task's first next().  A loop
  /// suspends while its sub-tasks run, so one thread serves any number of
  /// loops, nested or peers.  It MUST NOT be the query executor: on failure, a
  /// loop blocks until the sub-tasks it aborts finish, and their drivers run on
  /// the query executor.
  folly::Executor* orchestrationExecutor{nullptr};

  /// Drivers that the stages a worker runs share in each iteration of a
  /// parallel loop: the body's, or the convergence's.  They run at the same
  /// time, and each gets at least one driver, so a worker running more
  /// stages than this uses more.  Must not exceed the parent task's
  /// maxDrivers.  A loop nested in a plan gets that plan's share as its own
  /// iterationMaxDrivers.  With more than one driver these plans follow
  /// ordinary Velox multi-driver semantics, so an aggregation that must see
  /// every row needs a local exchange in front of it.  The convergence root
  /// runs on one driver of its own, outside this budget, because it must
  /// produce a single verdict row.  The default of 1 runs all of them
  /// single-driver.
  uint32_t iterationMaxDrivers{1};
};

} // namespace facebook::velox::exec
