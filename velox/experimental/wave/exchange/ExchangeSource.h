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

#include <unordered_set>

#include "velox/exec/ExchangeClient.h"
#include "velox/experimental/wave/common/GpuArena.h"
#include "velox/experimental/wave/exchange/Communicator.h"
#include "velox/experimental/wave/exchange/ExchangeProtocol.h"
#include "velox/experimental/wave/exchange/OutputQueueManager.h"

namespace facebook::velox::wave::exchange {

/// Pages received by the sources of an exchange client, for its consumers.
/// Sources pause when the queued bytes reach 'maxBytes' and resume when the
/// consumers bring them down to half of it.
class ExchangeQueue {
 public:
  explicit ExchangeQueue(int64_t maxBytes) : maxBytes_(maxBytes) {}

  void addSource();

  void noMoreSources();

  /// Adds a page received by a source.
  void enqueue(QueuedPage page);

  /// Records that a source received the end of its data.
  void sourceDone();

  /// Records that a source failed. next() then throws 'message'. The first
  /// failure is kept.
  void setError(std::string message);

  /// Returns the next page. If there is none, returns std::nullopt and sets
  /// 'atEnd' if no more pages come, or sets 'future' to wait for one. Throws
  /// after a source failed.
  std::optional<QueuedPage> next(bool& atEnd, ContinueFuture* future);

  /// Returns true if the source calling should not receive more pages now.
  /// 'resume' is then called when it should.
  bool shouldPause(std::function<void()> resume);

  /// Drops the queued pages and wakes the waiting consumers.
  void close();

  int64_t queuedBytes() const;

 private:
  void wakeConsumersLocked(std::vector<ContinuePromise>& promises);

  const int64_t maxBytes_;
  mutable std::mutex mutex_;
  std::deque<QueuedPage> pages_;
  int64_t queuedBytes_{0};
  int32_t numSources_{0};
  int32_t numSourcesDone_{0};
  bool noMoreSources_{false};
  bool closed_{false};
  // The failure of a source. Empty if none failed.
  std::string error_;
  std::vector<ContinuePromise> consumers_;
  std::vector<std::function<void()>> paused_;
};

/// Receives the pages of one destination of one producing task over UCX and
/// puts them in an ExchangeQueue. Received buffers are allocated from
/// 'arena', which must be device accessible.
class ExchangeSource : public CommElement {
 public:
  /// 'url' is http://host:port/v1/task/<taskId>/results/<destination>. The
  /// producer's worker listens at port + kUcxPortOffset.
  ExchangeSource(
      std::shared_ptr<Communicator> communicator,
      const std::string& url,
      std::shared_ptr<ExchangeQueue> queue,
      std::shared_ptr<GpuArena> arena);

  void process() override;

  void close() override;

  /// Asks the communicator thread to stop the source. Thread safe.
  void requestClose();

 private:
  enum class State {
    kConnect,
    kWaitingForHandshake,
    kReady,
    kWaitingForMetadata,
    kWaitingForData,
    kPaused,
    kDone,
  };

  void connect();

  void onHandshake(ucs_status_t status);

  void receiveMetadata();

  void onMetadata(ucs_status_t status, size_t bytes);

  void onData(ucs_status_t status);

  // Ends the source. Delivers the end to the queue once.
  void finish();

  // Ends the source and fails the consumers of the queue with 'message'.
  void fail(const std::string& message);

  const std::shared_ptr<Communicator> communicator_;
  std::string host_;
  uint16_t port_{0};
  PartitionKey key_;
  // Id of this connection in the tags of its messages.
  uint32_t connectionId_{0};
  const std::shared_ptr<ExchangeQueue> queue_;
  const std::shared_ptr<GpuArena> arena_;
  State state_{State::kConnect};
  std::atomic<bool> closeRequested_{false};
  std::shared_ptr<Endpoint> endpoint_;
  uint32_t sequence_{0};

  HandshakeMsg handshake_{};
  HandshakeResponse handshakeResponse_{};
  std::vector<uint8_t> metadataBuffer_;
  // The page being received.
  int32_t numRows_{0};
  std::shared_ptr<SerializedPage> page_;
  int32_t numOutstanding_{0};
  bool receiveFailed_{false};
};

/// The exchange client of the Wave UCX transport: one ExchangeSource per
/// producing task, shared by the consumers of a pipeline.
class ExchangeClient : public exec::ExchangeClient {
 public:
  ExchangeClient(
      std::string taskId,
      int32_t destination,
      int64_t maxQueuedBytes);

  ~ExchangeClient() override;

  ExchangeClient(const ExchangeClient&) = delete;
  ExchangeClient& operator=(const ExchangeClient&) = delete;
  ExchangeClient(ExchangeClient&&) = delete;
  ExchangeClient& operator=(ExchangeClient&&) = delete;

  void addRemoteTaskId(std::string_view remoteTaskId) override;

  void noMoreRemoteTasks() override;

  void close() override;

  folly::F14FastMap<std::string, RuntimeMetric> stats() const override;

  std::string toString() const override;

  folly::dynamic toJson() const override;

  const std::shared_ptr<ExchangeQueue>& queue() const {
    return queue_;
  }

  /// Process-wide arena of the pages of Wave shuffles, sent and received.
  /// The pages outlive the drivers that make them.
  static std::shared_ptr<GpuArena> pageArena();

 private:
  const std::string taskId_;
  const int32_t destination_;
  const std::shared_ptr<ExchangeQueue> queue_;
  std::mutex mutex_;
  std::unordered_set<std::string> remoteTaskIds_;
  std::vector<std::shared_ptr<ExchangeSource>> sources_;
  bool closed_{false};
};

} // namespace facebook::velox::wave::exchange
