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
class PartitionedOutputNode;
} // namespace facebook::velox::core

namespace facebook::velox::exec {

/// Hooks an application passes to Task::create for a plan containing a
/// FixedPointNode.  The fixed point generates no task ids and reaches no
/// worker by itself: the application names the workers of a loop with a
/// FixedPointSplit and supplies the rest through these hooks.
struct FixedPointOptions {
  /// One level of nesting: the id of the nested FixedPointNode, and the
  /// iteration of the enclosing loop that runs it.  The iteration is 0 for a
  /// loop nested in an initial plan, which runs once.
  struct NestingStep {
    std::string planNodeId;
    int32_t iteration;

    auto operator<=>(const NestingStep& other) const = default;
  };

  /// Identifies one loop of one worker.  'worker' is the application's name
  /// for the worker, from the top-level loop's FixedPointSplit.  'nesting'
  /// locates the loop within the worker: empty for a top-level fixed point, one
  /// step per enclosing loop, outermost first.  Every worker runs a copy of the
  /// same plan, so the loops of one worker and of its peers that run in
  /// lockstep have equal nesting.
  struct LoopAddress {
    std::string worker;
    std::vector<NestingStep> nesting;
  };

  /// Identifies one producer of a loop: the stage whose root is the
  /// PartitionedOutput 'planNodeId', run by the worker at 'loop' in
  /// 'iteration'.  A producer is created anew every iteration.
  struct ProducerAddress {
    LoopAddress loop;
    int32_t iteration;
    std::string planNodeId;
  };

  /// The splits through which a consumer reads a producer.
  using ProducerSplits =
      std::vector<std::shared_ptr<connector::ConnectorSplit>>;

  /// Returns the task id under which this worker creates 'producer', whose
  /// 'loop' is this worker's.  Required for a fixed point whose stages are
  /// joined by shuffle.  The id MUST encode the iteration: an id reused across
  /// iterations lets a consumer read a stale producer.
  std::function<std::string(const ProducerAddress& producer)> producerTaskId;

  /// Resolves to the splits through which worker 'consumer' reads 'producer',
  /// which a peer created; 'output' is the producer's root.  Which partition
  /// of the output the consumer reads depends on the transport: a streaming
  /// broadcast keeps a buffer per consumer, a durable one writes one copy.
  /// The splits are added to the consumer's Exchange, so the application
  /// returns whatever splits the ExchangeSource of the plan's transport
  /// expects, and resolves the future once they can be read.  The loop starts
  /// a consumer when its first split arrives, or once every future it waits on
  /// has resolved with no splits.  For example:
  ///  - A streaming transport resolves at once, with one split that reads the
  ///    live producer task; the consumer's Exchange asks that task for its
  ///    partition.
  ///  - A durable transport resolves once the producer has committed, with
  ///    one split per committed location of the consumer's partition --
  ///    'consumer', or 0 for a broadcast -- or none when the partition has
  ///    no rows.
  /// Required with 'producerTaskId'.  The two hooks must agree: the splits
  /// for 'producer' read the task the peer created under
  /// producerTaskId(producer).  A failed future fails the caller's loop.
  /// Once the producer or any worker of the query fails, the application must,
  /// within bounded time, fail a pending future or end the caller's task, as
  /// for awaitVerdict.  The loop stops waiting, and requests 'cancel', once
  /// the caller's tasks for the iteration have finished or its own task ends.
  /// Runs on the orchestration executor, so it may not block.
  std::function<folly::SemiFuture<ProducerSplits>(
      const ProducerAddress& producer,
      const core::PartitionedOutputNode& output,
      int32_t consumer,
      folly::CancellationToken cancel)>
      producerSplits;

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
  /// Both hooks receive worker 0's address, so an application keys verdicts on
  /// it directly.  An application can rely on:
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
