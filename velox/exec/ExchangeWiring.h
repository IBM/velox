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

#include <folly/futures/Future.h>

#include <functional>
#include <memory>
#include <vector>

#include "velox/core/MultiStagePlan.h"
#include "velox/exec/Split.h"

namespace facebook::velox::exec {

class Task;

/// Wires the exchanges between the tasks running the stages of a
/// core::MultiStagePlan.  Every runtime wires them the same way -- a query
/// runner running the stages of a query, or a fixed point running the stages of
/// its body on its workers each iteration; only the splits through which a
/// consumer reads a producer, and when they can be read, differ.
///
/// For each consumer task, the runtime calls addInputSplits(); for each task of
/// a producer, updateOutputBuffers() with the number of tasks of its consumer.
class ExchangeWiring {
 public:
  /// Tells 'producer' how many tasks read its output when that output, rooted
  /// at 'producerRoot', broadcasts or partitions arbitrarily: such an output
  /// cannot learn the number from the plan, and it finishes only once every
  /// destination has drained it.  Does nothing for any other output.
  static void updateOutputBuffers(
      Task& producer,
      const core::PlanNode& producerRoot,
      int32_t numConsumerTasks);

  /// Adds the splits of 'task', a task of stage 'consumer', for every
  /// exchange 'consumer' reads, then marks each exchange complete.  For each
  /// producer task, 'split' returns the split through which 'task' reads it.
  /// 'numProducerTasks' returns the number of tasks of a producer stage.
  static void addInputSplits(
      Task& task,
      const core::Stage& consumer,
      const std::function<int32_t(int32_t producerStageId)>& numProducerTasks,
      const std::function<Split(int32_t producerStageId, int32_t producer)>&
          split);

  /// Same as above, but the splits arrive asynchronously, for producers whose
  /// output can be read only later, e.g. once committed to durable storage.
  ///
  /// For each exchange 'consumer' reads, 'splits' returns a future of the
  /// splits through which 'task' reads its partition of the producer stage's
  /// output: of every task of that stage, and not necessarily one per task.
  /// The future resolves once they can be read, and may resolve with none.
  ///
  /// Calls 'start' as soon as 'task' can run: when the first split arrives;
  /// if no exchange has splits for 'task', once every future has resolved;
  /// at once if 'consumer' reads no exchange.  Adds the splits and calls
  /// 'start' on 'executor', not on the thread that resolves a future.
  ///
  /// Returns a future that completes once every exchange is complete, or
  /// fails with the first failure.  The caller aborts 'task' on failure.
  static folly::SemiFuture<folly::Unit> addInputSplits(
      std::shared_ptr<Task> task,
      const core::Stage& consumer,
      const std::function<folly::SemiFuture<std::vector<Split>>(
          int32_t producerStageId)>& splits,
      std::function<void()> start,
      folly::Executor::KeepAlive<> executor);
};

} // namespace facebook::velox::exec
