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

#include "velox/experimental/wave/exchange/Communicator.h"
#include "velox/experimental/wave/exchange/ExchangeProtocol.h"
#include "velox/experimental/wave/exchange/OutputQueueManager.h"

namespace facebook::velox::wave::exchange {

/// Sends the pages of one destination of a producing task to the consumer
/// that sent the handshake for it: per page, a metadata message and then
/// each buffer of the page, device memory to device memory. Takes the next
/// page from the OutputQueueManager when the previous one is sent, so that
/// the producer's queue, not UCX, holds the pages that wait.
class ExchangeServer : public CommElement {
 public:
  ExchangeServer(
      std::shared_ptr<Communicator> communicator,
      std::shared_ptr<Endpoint> endpoint,
      PartitionKey key,
      uint32_t connectionId,
      std::shared_ptr<OutputQueueManager> queues);

  ~ExchangeServer() override;

  ExchangeServer(const ExchangeServer&) = delete;
  ExchangeServer& operator=(const ExchangeServer&) = delete;
  ExchangeServer(ExchangeServer&&) = delete;
  ExchangeServer& operator=(ExchangeServer&&) = delete;

  /// Answers a handshake on the communicator thread. Accepts only if the
  /// destination has no server and the queue manager can admit its request.
  static void onHandshake(
      const std::shared_ptr<Communicator>& communicator,
      const std::shared_ptr<OutputQueueManager>& queues,
      const std::shared_ptr<Endpoint>& endpoint,
      const void* data,
      size_t size);

  void process() override;

  void close() override;

 private:
  enum class State {
    // Ready to ask for the next page.
    kIdle,
    // Asked the output queues for the next page.
    kWaitingForPage,
    // Sending a page.
    kSending,
    kDone,
  };

  // Asks for the next page. Only a first request may wait for a new task.
  bool requestPage(bool allowUninitializedTask);

  // Starts sending 'page', or the end of the data if it is std::nullopt.
  void send(std::optional<QueuedPage> page, int64_t remainingBytes);

  // Completion of each message of a page.
  void onSent(ucs_status_t status);

  void finish();

  const std::shared_ptr<Communicator> communicator_;
  const std::shared_ptr<Endpoint> endpoint_;
  const PartitionKey key_;
  // The consumer's id of the connection, in the tags of its messages.
  const uint32_t connectionId_;
  const std::shared_ptr<OutputQueueManager> queues_;
  State state_{State::kIdle};

  // A page or the end, given by the output queues on another thread.
  std::mutex mutex_;
  bool hasReady_{false};
  std::optional<QueuedPage> readyPage_;
  int64_t readyRemaining_{0};

  // The page being sent and its metadata message, kept until the sends
  // complete.
  std::optional<QueuedPage> inFlight_;
  std::vector<uint8_t> metadata_;
  bool atEnd_{false};
  int32_t numOutstanding_{0};
  bool sendFailed_{false};
  uint32_t sequence_{0};
};

} // namespace facebook::velox::wave::exchange
