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

#include "velox/exec/ExchangeWiring.h"

#include <folly/container/F14Set.h>
#include <folly/executors/InlineExecutor.h>

#include <mutex>

#include "velox/exec/Task.h"

namespace facebook::velox::exec {

// static
void ExchangeWiring::updateOutputBuffers(
    Task& producer,
    const core::PlanNode& producerRoot,
    int32_t numConsumerTasks) {
  const auto* output = producerRoot.as<core::PartitionedOutputNode>();
  if (output != nullptr && (output->isBroadcast() || output->isArbitrary())) {
    producer.updateOutputBuffers(numConsumerTasks, /*noMoreBuffers=*/true);
  }
}

// static
void ExchangeWiring::addInputSplits(
    Task& task,
    const core::Stage& consumer,
    const std::function<int32_t(int32_t producerStageId)>& numProducerTasks,
    const std::function<Split(int32_t producerStageId, int32_t producer)>&
        split) {
  auto added = addInputSplits(
      task.shared_from_this(),
      consumer,
      numProducerTasks,
      [&](int32_t producerStageId, int32_t producer) {
        return folly::makeSemiFuture(
            std::vector<Split>{split(producerStageId, producer)});
      },
      /*start=*/[] {},
      // The splits are ready, so they are added before this returns.
      &folly::InlineExecutor::instance());
  VELOX_CHECK(added.isReady());
  std::move(added).get();
}

// static
folly::SemiFuture<folly::Unit> ExchangeWiring::addInputSplits(
    std::shared_ptr<Task> task,
    const core::Stage& consumer,
    const std::function<int32_t(int32_t producerStageId)>& numProducerTasks,
    const std::function<folly::SemiFuture<
        std::vector<Split>>(int32_t producerStageId, int32_t producer)>& splits,
    std::function<void()> start,
    folly::Executor::KeepAlive<> executor) {
  if (consumer.inputs.empty()) {
    return folly::makeSemiFutureWith(std::move(start));
  }

  // The splits reaching 'task' from one producer task go to 'exchangeId'.
  struct Pending {
    core::PlanNodeId exchangeId;
    folly::SemiFuture<std::vector<Split>> splits;
  };
  std::vector<Pending> pending;
  folly::F14FastSet<core::PlanNodeId> uniqueExchangeIds;
  for (const auto& input : consumer.inputs) {
    const auto numProducers = numProducerTasks(input.producerStageId);
    for (int32_t producer = 0; producer < numProducers; ++producer) {
      // A 'splits' that throws fails 'task' as a failed future does.
      pending.push_back({input.exchangeId, folly::makeSemiFutureWith([&] {
                           return splits(input.producerStageId, producer);
                         })});
    }
    uniqueExchangeIds.insert(input.exchangeId);
  }

  // Shared by the futures' callbacks, which run as each future resolves.
  struct State {
    std::mutex mutex;
    bool started{false};
    bool failed{false};
    size_t numPending{0};
    std::vector<core::PlanNodeId> exchangeIds;
    folly::Promise<folly::Unit> done;
  };
  auto state = std::make_shared<State>();
  state->numPending = pending.size();
  state->exchangeIds.assign(uniqueExchangeIds.begin(), uniqueExchangeIds.end());
  auto done = state->done.getSemiFuture();
  for (auto& [pendingExchangeId, future] : pending) {
    std::move(future).via(executor).thenTry(
        [state, task, start, exchangeId = pendingExchangeId](
            folly::Try<std::vector<Split>> resolved) {
          std::lock_guard<std::mutex> l(state->mutex);
          if (state->failed) {
            return;
          }
          try {
            auto& received = resolved.value();
            if (!received.empty() && !state->started) {
              state->started = true;
              start();
            }
            for (auto& split : received) {
              task->addSplit(exchangeId, std::move(split));
            }
            if (--state->numPending > 0) {
              return;
            }
            if (!state->started) {
              state->started = true;
              start();
            }
            for (const auto& id : state->exchangeIds) {
              task->noMoreSplits(id);
            }
            state->done.setValue();
          } catch (...) {
            state->failed = true;
            state->done.setException(
                folly::exception_wrapper(std::current_exception()));
          }
        });
  }
  return done;
}

} // namespace facebook::velox::exec
