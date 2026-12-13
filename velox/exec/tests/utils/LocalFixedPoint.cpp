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

#include "velox/exec/tests/utils/LocalFixedPoint.h"

#include <fmt/format.h>
#include <folly/executors/CPUThreadPoolExecutor.h>

#include "velox/core/FixedPointPlanNodes.h"
#include "velox/core/MultiStagePlan.h"
#include "velox/exec/DefaultOutputBufferManager.h"
#include "velox/exec/Exchange.h"
#include "velox/exec/tests/utils/LocalExchangeSource.h"

namespace facebook::velox::exec::test {

// static
std::string LocalFixedPoint::producerTaskId(
    std::string_view workerTaskId,
    const FixedPointOptions::ProducerAddress& producer) {
  return fmt::format(
      "{}{}.it{}.{}",
      workerTaskId,
      nestingSuffix(producer.loop.nesting),
      producer.iteration,
      producer.planNodeId);
}

// static
LocalFixedPoint::LoopWorkers LocalFixedPoint::loopWorkers(
    int32_t numWorkers,
    core::PlanNodePtr plan) {
  VELOX_CHECK_NOT_NULL(plan);
  // A hook asks only for a loop, so the plan has a fixed point then.
  return [numWorkers,
          plan = std::move(plan)](const FixedPointOptions::LoopAddress& loop) {
    const auto* fixedPoint =
        core::PlanNode::findFirstNode<core::FixedPointNode>(plan.get());
    VELOX_CHECK_NOT_NULL(fixedPoint, "Plan runs no fixed point");
    return loop.numWorkers(*fixedPoint, numWorkers);
  };
}

// static
LocalFixedPoint::LoopWorkers LocalFixedPoint::singleWorker() {
  return [](const FixedPointOptions::LoopAddress& /*loop*/) { return 1; };
}

// static
FixedPointOptions LocalFixedPoint::options(
    LoopWorkers loopWorkers,
    std::function<std::string(int32_t worker)> workerTaskId) {
  FixedPointOptions options;
  options.orchestrationExecutor = orchestrationExecutor();
  options.prepareStep = [loopWorkers, workerTaskId](
                            const FixedPointOptions::LoopAddress& self,
                            int32_t iteration,
                            const core::MultiStagePlan& plan,
                            const std::vector<int32_t>& producerStageIds,
                            const folly::CancellationToken& /*cancel*/) {
    const auto numLoopWorkers = loopWorkers(self);
    folly::F14FastMap<int32_t, FixedPointOptions::Producer> producers;
    for (const auto id : producerStageIds) {
      const auto& output =
          *plan.stage(id).plan->as<core::PartitionedOutputNode>();
      producers[id] = {
          .taskId = producerTaskId(
              workerTaskId(self.worker), {self, iteration, output.id()}),
          .outputTransportOptions =
              DefaultOutputBufferManager::transportOptions(
                  output, plan.consumer(id)->numTasks(numLoopWorkers)),
      };
    }
    return folly::makeSemiFuture(std::move(producers));
  };
  options.inputSplits = [loopWorkers, workerTaskId](
                            const FixedPointOptions::LoopAddress& self,
                            int32_t iteration,
                            const core::Stage& producer,
                            const folly::CancellationToken& /*cancel*/) {
    FixedPointOptions::InputSplits splits;
    const auto numProducers = producer.numTasks(loopWorkers(self));
    for (int32_t worker = 0; worker < numProducers; ++worker) {
      const auto parent = workerTaskId(worker);
      splits.push_back(
          std::make_shared<RemoteConnectorSplit>(
              LocalExchangeSource::subTaskLocation(
                  producerTaskId(
                      parent,
                      {{worker, self.nesting}, iteration, producer.plan->id()}),
                  parent)));
    }
    return folly::makeSemiFuture(std::move(splits));
  };
  options.subTaskId = [](const std::string& workerTaskId, int64_t counter) {
    return fmt::format("{}.sub{}", workerTaskId, counter);
  };
  return options;
}

// static
const FixedPointOptions& LocalFixedPoint::options() {
  static const FixedPointOptions kOptions = options(
      singleWorker(),
      [](int32_t worker) { return fmt::format("local://w{}", worker); });
  return kOptions;
}

// static
folly::Executor* LocalFixedPoint::orchestrationExecutor() {
  static const auto kExecutor =
      std::make_shared<folly::CPUThreadPoolExecutor>(1);
  return kExecutor.get();
}

// static
std::string LocalFixedPoint::nestingSuffix(
    const std::vector<FixedPointOptions::NestingStep>& nesting) {
  std::string suffix;
  for (const auto& step : nesting) {
    suffix += fmt::format("/{}.{}", step.planNodeId, step.iteration);
  }
  return suffix;
}

} // namespace facebook::velox::exec::test
