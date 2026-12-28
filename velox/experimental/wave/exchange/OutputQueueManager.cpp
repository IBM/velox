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

#include "velox/experimental/wave/exchange/OutputQueueManager.h"

#include <fmt/format.h>
#include <limits>

#include "velox/exec/Task.h"

namespace facebook::velox::wave::exchange {

namespace {

// Producers resume when the queued bytes fall to this percentage of the
// limit, as with exec::OutputBuffer.
constexpr int64_t kContinuePct = 90;

// Limit the memory retained by consumers until a producer declares buffers.
constexpr size_t kMaxPendingRequests = 16'384;

std::function<void()> endRequest(PageCallback callback) {
  return [callback = std::move(callback)]() { callback(std::nullopt, 0); };
}

void runAll(std::vector<std::function<void()>>& notifications) {
  for (auto& notification : notifications) {
    notification();
  }
}

} // namespace

const std::shared_ptr<OutputQueueManager>& OutputQueueManager::instance() {
  static const auto manager = std::make_shared<OutputQueueManager>();
  return manager;
}

OutputQueueManager::TaskQueues* OutputQueueManager::findLocked(
    const std::string& taskId) {
  auto it = tasks_.find(taskId);
  return it == tasks_.end() ? nullptr : &it->second;
}

void OutputQueueManager::addDestinationsLocked(
    TaskQueues& queues,
    int32_t numDestinations) {
  const auto first = static_cast<int32_t>(queues.destinations.size());
  if (numDestinations <= first) {
    return;
  }
  queues.destinations.resize(numDestinations);
  if (queues.kind != core::PartitionedOutputNode::Kind::kBroadcast) {
    return;
  }
  // A late broadcast destination gets the pages sent so far.
  for (auto destination = first; destination < numDestinations; ++destination) {
    auto& added = queues.destinations[destination];
    for (const auto& page : queues.broadcastPages) {
      added.pages.push_back(page);
      added.queuedBytes += page->bytes;
    }
  }
}

void OutputQueueManager::promotePendingLocked(
    const std::string& taskId,
    TaskQueues* queues,
    std::vector<Notification>& notifications) {
  const auto pending = pendingRequests_.find(taskId);
  if (pending == pendingRequests_.end()) {
    return;
  }
  auto& requests = pending->second;
  for (auto request = requests.begin(); request != requests.end();) {
    const auto destination = request->first;
    if (queues != nullptr && destination < queues->destinations.size()) {
      queues->destinations[destination].pending = std::move(request->second);
    } else if (queues == nullptr || queues->noMoreBuffers) {
      notifications.emplace_back(endRequest(std::move(request->second)));
    } else {
      ++request;
      continue;
    }
    requests.erase(request++);
    --numPendingRequests_;
  }
  if (requests.empty()) {
    pendingRequests_.erase(pending);
  }
}

PageCallback OutputQueueManager::takePendingLocked(
    const std::string& taskId,
    uint32_t destination) {
  const auto pending = pendingRequests_.find(taskId);
  if (pending == pendingRequests_.end()) {
    return {};
  }
  auto& requests = pending->second;
  const auto request = requests.find(destination);
  if (request == requests.end()) {
    return {};
  }
  auto callback = std::move(request->second);
  requests.erase(request);
  --numPendingRequests_;
  if (requests.empty()) {
    pendingRequests_.erase(pending);
  }
  return callback;
}

void OutputQueueManager::initializeTask(
    std::shared_ptr<exec::Task> task,
    core::PartitionedOutputNode::Kind kind,
    int numDestinations,
    int numDrivers,
    const std::string& /*transportOptions*/) {
  std::vector<Notification> notifications;
  {
    std::lock_guard<std::mutex> l(mutex_);
    auto& queues = tasks_[task->taskId()];
    VELOX_CHECK_NULL(
        queues.task,
        "Wave output buffer initialized twice: {}",
        task->taskId());
    queues.kind = kind;
    queues.task = task;
    queues.numDrivers = numDrivers;
    queues.maxBytes = static_cast<int64_t>(
        task->queryCtx()->queryConfig().maxOutputBufferSize());
    queues.continueBytes =
        std::max<int64_t>(queues.maxBytes * kContinuePct / 100, 1);
    queues.noMoreBuffers =
        kind == core::PartitionedOutputNode::Kind::kPartitioned;
    addDestinationsLocked(queues, numDestinations);
    promotePendingLocked(task->taskId(), &queues, notifications);
    serveAllLocked(queues, notifications);
  }
  runAll(notifications);
}

bool OutputQueueManager::updateOutputBuffers(
    const std::string& taskId,
    int numDestinations,
    bool noMoreBuffers) {
  std::vector<Notification> notifications;
  {
    std::lock_guard<std::mutex> l(mutex_);
    auto* queues = findLocked(taskId);
    if (queues == nullptr || queues->task == nullptr) {
      return false;
    }
    if (queues->kind == core::PartitionedOutputNode::Kind::kPartitioned) {
      VELOX_CHECK_EQ(numDestinations, queues->destinations.size());
      return true;
    }
    VELOX_CHECK(
        !queues->noMoreBuffers ||
            numDestinations <= queues->destinations.size(),
        "Destinations added after no more buffers: {}",
        taskId);
    addDestinationsLocked(*queues, numDestinations);
    if (noMoreBuffers) {
      queues->noMoreBuffers = true;
      for (const auto& page : queues->broadcastPages) {
        releaseLocked(*queues, page);
      }
      queues->broadcastPages.clear();
      unblockProducersLocked(*queues, notifications);
    }
    promotePendingLocked(taskId, queues, notifications);
    serveAllLocked(*queues, notifications);
    checkConsumedLocked(*queues, notifications);
  }
  runAll(notifications);
  return true;
}

bool OutputQueueManager::updateNumDrivers(
    const std::string& taskId,
    uint32_t newNumDrivers) {
  std::vector<Notification> notifications;
  {
    std::lock_guard<std::mutex> l(mutex_);
    auto* queues = findLocked(taskId);
    if (queues == nullptr || queues->task == nullptr) {
      return false;
    }
    queues->numDrivers = static_cast<int32_t>(newNumDrivers);
    serveAllLocked(*queues, notifications);
    checkConsumedLocked(*queues, notifications);
  }
  runAll(notifications);
  return true;
}

void OutputQueueManager::removeTask(const std::string& taskId) {
  std::vector<Notification> notifications;
  {
    std::lock_guard<std::mutex> l(mutex_);
    promotePendingLocked(taskId, nullptr, notifications);
    if (auto* queues = findLocked(taskId)) {
      for (auto& destination : queues->destinations) {
        if (destination.pending) {
          notifications.emplace_back(
              endRequest(std::move(destination.pending)));
        }
      }
      queues->queuedBytes = 0;
      unblockProducersLocked(*queues, notifications);
      tasks_.erase(taskId);
    }
  }
  runAll(notifications);
}

void OutputQueueManager::enqueueLocked(
    TaskQueues& queues,
    int32_t destination,
    const PageHolder& page,
    std::vector<Notification>& notifications) {
  VELOX_CHECK_LT(destination, queues.destinations.size());
  auto& target = queues.destinations[destination];
  if (target.done) {
    return;
  }
  target.queuedBytes += page->bytes;
  target.pages.push_back(page);
  serveLocked(queues, destination, notifications);
}

void OutputQueueManager::releaseLocked(
    TaskQueues& queues,
    const PageHolder& page) {
  if (page.use_count() == 1) {
    queues.queuedBytes -= page->bytes;
  }
}

void OutputQueueManager::enqueue(
    const std::string& taskId,
    int32_t destination,
    QueuedPage page) {
  std::vector<Notification> notifications;
  {
    std::lock_guard<std::mutex> l(mutex_);
    auto* queues = findLocked(taskId);
    VELOX_CHECK_NOT_NULL(
        queues, "Wave output buffer not initialized: {}", taskId);
    VELOX_CHECK_NOT_NULL(
        queues->task, "Wave output buffer has no task: {}", taskId);
    const auto holder = std::make_shared<const QueuedPage>(std::move(page));
    queues->queuedBytes += holder->bytes;
    switch (queues->kind) {
      case core::PartitionedOutputNode::Kind::kBroadcast:
        if (!queues->noMoreBuffers) {
          queues->broadcastPages.push_back(holder);
        }
        for (int32_t i = 0; i < queues->destinations.size(); ++i) {
          enqueueLocked(*queues, i, holder, notifications);
        }
        break;
      case core::PartitionedOutputNode::Kind::kArbitrary: {
        int32_t least = 0;
        for (int32_t i = 1; i < queues->destinations.size(); ++i) {
          if (queues->destinations[i].queuedBytes <
              queues->destinations[least].queuedBytes) {
            least = i;
          }
        }
        enqueueLocked(*queues, least, holder, notifications);
        break;
      }
      case core::PartitionedOutputNode::Kind::kPartitioned:
        enqueueLocked(*queues, destination, holder, notifications);
        break;
    }
    // A page that no destination took, or that was sent at once, is freed.
    releaseLocked(*queues, holder);
    unblockProducersLocked(*queues, notifications);
  }
  runAll(notifications);
}

bool OutputQueueManager::checkBlocked(
    const std::string& taskId,
    ContinueFuture* future) {
  std::lock_guard<std::mutex> l(mutex_);
  auto* queues = findLocked(taskId);
  if (queues == nullptr || queues->queuedBytes < queues->maxBytes) {
    return false;
  }
  auto [promise, blockedFuture] =
      makeVeloxContinuePromiseContract("Wave OutputQueueManager::checkBlocked");
  queues->blockedProducers.push_back(std::move(promise));
  *future = std::move(blockedFuture);
  return true;
}

void OutputQueueManager::noMoreData(const std::string& taskId) {
  std::vector<Notification> notifications;
  {
    std::lock_guard<std::mutex> l(mutex_);
    auto* queues = findLocked(taskId);
    if (queues == nullptr) {
      return;
    }
    ++queues->numFinishedDrivers;
    VELOX_CHECK_LE(
        queues->numFinishedDrivers,
        queues->numDrivers,
        "Each driver should call noMoreData once");
    serveAllLocked(*queues, notifications);
    checkConsumedLocked(*queues, notifications);
  }
  runAll(notifications);
}

void OutputQueueManager::getData(
    const std::string& taskId,
    int32_t destination,
    PageCallback callback) {
  auto request = callback;
  if (destination < 0 ||
      !tryGetData(taskId, destination, true, std::move(request))) {
    callback(std::nullopt, 0);
  }
}

bool OutputQueueManager::tryGetData(
    const std::string& taskId,
    uint32_t destination,
    bool allowUninitializedTask,
    PageCallback&& callback) {
  // Destination counts use signed integers, so the highest index is smaller
  // than the largest representable count.
  if (taskId.empty() || destination >= std::numeric_limits<int32_t>::max()) {
    return false;
  }
  std::vector<Notification> notifications;
  {
    std::lock_guard<std::mutex> l(mutex_);
    auto* queues = findLocked(taskId);
    if (queues == nullptr || destination >= queues->destinations.size()) {
      if ((queues == nullptr && !allowUninitializedTask) ||
          (queues != nullptr && queues->noMoreBuffers) ||
          numPendingRequests_ >= kMaxPendingRequests) {
        return false;
      }
      const bool inserted = pendingRequests_[taskId]
                                .try_emplace(destination, std::move(callback))
                                .second;
      numPendingRequests_ += inserted;
      return inserted;
    }
    auto& target = queues->destinations[destination];
    if (target.pending) {
      return false;
    }
    target.pending = std::move(callback);
    serveLocked(*queues, static_cast<int32_t>(destination), notifications);
    checkConsumedLocked(*queues, notifications);
  }
  runAll(notifications);
  return true;
}

void OutputQueueManager::deleteResults(
    const std::string& taskId,
    int32_t destination) {
  if (destination < 0) {
    return;
  }
  std::vector<Notification> notifications;
  {
    std::lock_guard<std::mutex> l(mutex_);
    auto* queues = findLocked(taskId);
    if (queues == nullptr || queues->destinations.size() <= destination) {
      if (auto callback = takePendingLocked(taskId, destination)) {
        notifications.emplace_back(endRequest(std::move(callback)));
      }
    } else {
      auto& target = queues->destinations[destination];
      for (const auto& page : target.pages) {
        releaseLocked(*queues, page);
      }
      target.queuedBytes = 0;
      target.pages.clear();
      target.done = true;
      if (target.pending) {
        notifications.emplace_back(endRequest(std::move(target.pending)));
      }
      unblockProducersLocked(*queues, notifications);
      checkConsumedLocked(*queues, notifications);
    }
  }
  runAll(notifications);
}

void OutputQueueManager::serveLocked(
    TaskQueues& queues,
    int32_t destination,
    std::vector<Notification>& notifications) {
  VELOX_CHECK_LT(destination, queues.destinations.size());
  auto& target = queues.destinations[destination];
  if (!target.pending || queues.task == nullptr) {
    return;
  }
  if (!target.pages.empty()) {
    const auto page = std::move(target.pages.front());
    target.pages.pop_front();
    target.queuedBytes -= page->bytes;
    releaseLocked(queues, page);
    queues.totalBytesSent += page->bytes;
    queues.totalRowsSent += page->numRows;
    ++queues.totalPagesSent;
    notifications.emplace_back([callback = std::move(target.pending),
                                page = *page,
                                remaining = target.queuedBytes]() mutable {
      callback(std::move(page), remaining);
    });
    unblockProducersLocked(queues, notifications);
    return;
  }
  const bool broadcastOpen =
      queues.kind == core::PartitionedOutputNode::Kind::kBroadcast &&
      !queues.noMoreBuffers;
  if (target.done || (queues.atEnd() && !broadcastOpen)) {
    target.done = true;
    notifications.emplace_back([callback = std::move(target.pending)]() {
      callback(std::nullopt, 0);
    });
  }
}

void OutputQueueManager::serveAllLocked(
    TaskQueues& queues,
    std::vector<Notification>& notifications) {
  for (int32_t i = 0; i < queues.destinations.size(); ++i) {
    serveLocked(queues, i, notifications);
  }
}

void OutputQueueManager::unblockProducersLocked(
    TaskQueues& queues,
    std::vector<Notification>& notifications) {
  if (queues.queuedBytes > queues.continueBytes ||
      queues.blockedProducers.empty()) {
    return;
  }
  // Shared: a notification must be copyable and promises are not.
  auto promises = std::make_shared<std::vector<ContinuePromise>>(
      std::move(queues.blockedProducers));
  queues.blockedProducers.clear();
  notifications.emplace_back([promises]() {
    for (auto& promise : *promises) {
      promise.setValue();
    }
  });
}

void OutputQueueManager::checkConsumedLocked(
    TaskQueues& queues,
    std::vector<Notification>& notifications) {
  if (queues.consumedReported || !queues.atEnd() || !queues.noMoreBuffers) {
    return;
  }
  for (const auto& destination : queues.destinations) {
    if (!destination.done) {
      return;
    }
  }
  queues.consumedReported = true;
  notifications.emplace_back(
      [task = queues.task]() { task->setAllOutputConsumed(); });
}

std::optional<exec::OutputBufferStats> OutputQueueManager::stats(
    const std::string& taskId) {
  std::lock_guard<std::mutex> l(mutex_);
  auto* queues = findLocked(taskId);
  if (queues == nullptr || queues->task == nullptr) {
    return std::nullopt;
  }
  exec::OutputBufferStats stats;
  stats.kind = queues->kind;
  stats.noMoreBuffers = queues->noMoreBuffers;
  stats.noMoreData = queues->atEnd();
  stats.finished = queues->consumedReported;
  stats.bufferedBytes = queues->queuedBytes;
  for (const auto& destination : queues->destinations) {
    stats.bufferedPages += static_cast<int64_t>(destination.pages.size());
  }
  stats.totalBytesSent = queues->totalBytesSent;
  stats.totalRowsSent = queues->totalRowsSent;
  stats.totalPagesSent = queues->totalPagesSent;
  return stats;
}

std::optional<double> OutputQueueManager::getUtilization(
    const std::string& taskId) {
  std::lock_guard<std::mutex> l(mutex_);
  auto* queues = findLocked(taskId);
  if (queues == nullptr || queues->task == nullptr || queues->maxBytes == 0) {
    return std::nullopt;
  }
  return static_cast<double>(queues->queuedBytes) /
      static_cast<double>(queues->maxBytes);
}

std::optional<bool> OutputQueueManager::isOverutilized(
    const std::string& taskId) {
  std::lock_guard<std::mutex> l(mutex_);
  auto* queues = findLocked(taskId);
  if (queues == nullptr || queues->task == nullptr) {
    return std::nullopt;
  }
  return queues->queuedBytes > queues->continueBytes;
}

std::string OutputQueueManager::toString(const std::string& taskId) {
  std::lock_guard<std::mutex> l(mutex_);
  auto* queues = findLocked(taskId);
  if (queues == nullptr) {
    return fmt::format("[Wave output queues {} not found]", taskId);
  }
  return fmt::format(
      "[Wave output queues {}: {} destinations, {} bytes queued, {}/{} drivers "
      "done]",
      taskId,
      queues->destinations.size(),
      queues->queuedBytes,
      queues->numFinishedDrivers,
      queues->numDrivers);
}

} // namespace facebook::velox::wave::exchange
