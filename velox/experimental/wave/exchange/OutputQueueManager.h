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

#pragma once

#include <deque>
#include <functional>
#include <mutex>

#include <folly/container/F14Map.h>

#include "velox/exec/OutputBufferManager.h"
#include "velox/experimental/wave/serial/PageLayout.h"

namespace facebook::velox::wave::exchange {

/// A page for a destination with its rows and bytes.
struct QueuedPage {
  SerializedPagePtr page;
  int32_t numRows{0};
  int64_t bytes{0};
};

/// Receives the next page of a destination, or std::nullopt at the end of
/// its data. 'remainingBytes' is what stays queued for the destination.
using PageCallback =
    std::function<void(std::optional<QueuedPage> page, int64_t remainingBytes)>;

/// Output buffers of tasks whose PartitionedOutput runs on Wave: a queue of
/// device pages per destination, sent by the exchange servers of the UCX
/// communicator. Producers block when the queued bytes of a task reach the
/// query's max_output_buffer_size and resume at 90% of it, as with
/// exec::OutputBuffer. A page counts as queued until a server takes it. A
/// broadcast page counts once, until no destination holds it.
class OutputQueueManager : public exec::OutputBufferManager {
 public:
  /// Process-wide instance used by the Wave UCX transport.
  static const std::shared_ptr<OutputQueueManager>& instance();

  void initializeTask(
      std::shared_ptr<exec::Task> task,
      core::PartitionedOutputNode::Kind kind,
      int numDestinations,
      int numDrivers,
      const std::string& transportOptions) override;

  bool updateOutputBuffers(
      const std::string& taskId,
      int numDestinations,
      bool noMoreBuffers) override;

  bool updateNumDrivers(const std::string& taskId, uint32_t newNumDrivers)
      override;

  void removeTask(const std::string& taskId) override;

  std::optional<exec::OutputBufferStats> stats(
      const std::string& taskId) override;

  std::optional<double> getUtilization(const std::string& taskId) override;

  std::optional<bool> isOverutilized(const std::string& taskId) override;

  std::string toString(const std::string& taskId) override;

  /// Queues 'page' for 'destination' of 'taskId'. For a broadcast task, the
  /// page goes to every destination, and 'destination' is ignored. For an
  /// arbitrary task, the page goes to the destination with the fewest queued
  /// bytes.
  void enqueue(const std::string& taskId, int32_t destination, QueuedPage page);

  /// Returns true and sets 'future' if the queued bytes of 'taskId' are at the
  /// limit. The future is realized when they fall to 90% of it.
  bool checkBlocked(const std::string& taskId, ContinueFuture* future);

  /// Records that one producing driver of 'taskId' is done.
  void noMoreData(const std::string& taskId);

  /// Requests the next page, or delivers end of data if the request cannot
  /// be queued. The callback runs outside the queue lock.
  void getData(
      const std::string& taskId,
      int32_t destination,
      PageCallback callback);

  /// Queues one request per destination. If allowed, a request for a task
  /// not yet initialized can wait for the producer to declare the destination.
  /// Returns false without consuming the callback if the request is invalid,
  /// already pending, or there is no capacity for another early request.
  bool tryGetData(
      const std::string& taskId,
      uint32_t destination,
      bool allowUninitializedTask,
      PageCallback&& callback);

  /// Drops queued pages and pending requests after a consumer goes away.
  void deleteResults(const std::string& taskId, int32_t destination);

 private:
  // A queued page, shared by the destinations of a broadcast. It counts toward
  // the bytes of the task until the last holder drops it.
  using PageHolder = std::shared_ptr<const QueuedPage>;

  struct Destination {
    std::deque<PageHolder> pages;
    int64_t queuedBytes{0};
    PageCallback pending;
    // True once the end of the data was given to the consumer or the
    // results were deleted.
    bool done{false};
  };

  struct TaskQueues {
    std::shared_ptr<exec::Task> task;
    core::PartitionedOutputNode::Kind kind{
        core::PartitionedOutputNode::Kind::kPartitioned};
    std::vector<Destination> destinations;
    bool noMoreBuffers{false};
    int32_t numDrivers{0};
    int32_t numFinishedDrivers{0};
    int64_t queuedBytes{0};
    int64_t maxBytes{0};
    int64_t continueBytes{0};
    std::vector<ContinuePromise> blockedProducers;
    // Pages queued for destinations added later, for broadcast.
    std::vector<PageHolder> broadcastPages;
    bool consumedReported{false};
    int64_t totalBytesSent{0};
    int64_t totalRowsSent{0};
    int64_t totalPagesSent{0};

    bool atEnd() const {
      return task != nullptr && numFinishedDrivers == numDrivers;
    }
  };

  // A callback to run after the lock is released.
  using Notification = std::function<void()>;

  TaskQueues* findLocked(const std::string& taskId);

  void addDestinationsLocked(TaskQueues& queues, int32_t numDestinations);

  // Moves early requests into declared destinations. Ends requests that can
  // no longer be served, including all requests when the task is removed.
  void promotePendingLocked(
      const std::string& taskId,
      TaskQueues* queues,
      std::vector<Notification>& notifications);

  // Takes a single early request when its consumer disconnects.
  PageCallback takePendingLocked(
      const std::string& taskId,
      uint32_t destination);

  // Adds 'page' to 'destination'. The caller counts it toward the bytes of
  // the task.
  void enqueueLocked(
      TaskQueues& queues,
      int32_t destination,
      const PageHolder& page,
      std::vector<Notification>& notifications);

  // Subtracts the bytes of 'page' from the task if the caller holds the last
  // reference to it.
  void releaseLocked(TaskQueues& queues, const PageHolder& page);

  // Gives the next page or the end to the pending request of 'destination'.
  void serveLocked(
      TaskQueues& queues,
      int32_t destination,
      std::vector<Notification>& notifications);

  void serveAllLocked(
      TaskQueues& queues,
      std::vector<Notification>& notifications);

  void unblockProducersLocked(
      TaskQueues& queues,
      std::vector<Notification>& notifications);

  void checkConsumedLocked(
      TaskQueues& queues,
      std::vector<Notification>& notifications);

  std::mutex mutex_;
  // Node map: references to the queues stay valid while other tasks come and
  // go.
  folly::F14NodeMap<std::string, TaskQueues> tasks_;
  // Requests for undeclared destinations must not allocate producer buffers.
  folly::F14FastMap<std::string, folly::F14NodeMap<uint32_t, PageCallback>>
      pendingRequests_;
  // Bounds callbacks retained across all uninitialized tasks and destinations.
  size_t numPendingRequests_{0};
};

} // namespace facebook::velox::wave::exchange
