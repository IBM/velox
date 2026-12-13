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

#include <folly/Executor.h>

#include <functional>
#include <string>

#include "velox/core/PlanNode.h"
#include "velox/exec/fixedpoint/FixedPointOptions.h"

namespace facebook::velox::exec::test {

/// Runs fixed point loops in one process, with producers named in the
/// "local://" scheme that LocalExchangeSource reads.
class LocalFixedPoint {
 public:
  /// Returns the number of workers of the loop at an address.
  using LoopWorkers =
      std::function<int32_t(const FixedPointOptions::LoopAddress& loop)>;

  /// Returns the options to pass to queries with FixedPointNodes, whose worker
  /// d has the task id 'workerTaskId(d)', and whose loops run on as many
  /// workers as 'loopWorkers' gives.  Producers' ids extend their worker's, so
  /// they are as unique as the workers' ids are.
  static FixedPointOptions options(
      LoopWorkers loopWorkers,
      std::function<std::string(int32_t worker)> workerTaskId);

  /// Returns options() for one worker named "local://w0", for a query whose
  /// worker task the caller does not name, such as one run by a cursor.
  static const FixedPointOptions& options();

  /// Returns the number of workers of each loop when 'numWorkers' workers run
  /// 'plan' (see FixedPointOptions::LoopAddress::numWorkers()).
  static LoopWorkers loopWorkers(int32_t numWorkers, core::PlanNodePtr plan);

  /// Returns 1 for every loop: one worker runs them all.
  static LoopWorkers singleWorker();

  /// Returns the task id of 'producer', which the worker with task id
  /// 'workerTaskId' runs.
  static std::string producerTaskId(
      std::string_view workerTaskId,
      const FixedPointOptions::ProducerAddress& producer);

  /// Runs the iteration loops, kept off the query executor the sub-tasks'
  /// drivers run on. One thread serves every loop, nested or peer: a loop
  /// suspends while its sub-tasks run.
  static folly::Executor* orchestrationExecutor();

  /// Formats 'nesting', one "/{planNodeId}.{iteration}" per step.
  static std::string nestingSuffix(
      const std::vector<FixedPointOptions::NestingStep>& nesting);
};

} // namespace facebook::velox::exec::test
