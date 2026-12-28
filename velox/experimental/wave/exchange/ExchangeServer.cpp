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

#include "velox/experimental/wave/exchange/ExchangeServer.h"

#include <cstring>

#include <folly/Synchronized.h>
#include <glog/logging.h>

#include <set>

namespace facebook::velox::wave::exchange {

namespace {

// The destinations that have an ExchangeServer that is not done.
folly::Synchronized<std::set<PartitionKey>>& servedKeys() {
  static folly::Synchronized<std::set<PartitionKey>> keys;
  return keys;
}

} // namespace

ExchangeServer::ExchangeServer(
    std::shared_ptr<Communicator> communicator,
    std::shared_ptr<Endpoint> endpoint,
    PartitionKey key,
    uint32_t connectionId,
    std::shared_ptr<OutputQueueManager> queues)
    : communicator_(std::move(communicator)),
      endpoint_(std::move(endpoint)),
      key_(std::move(key)),
      connectionId_(connectionId),
      queues_(std::move(queues)) {}

ExchangeServer::~ExchangeServer() {
  if (state_ != State::kDone) {
    servedKeys().wlock()->erase(key_);
  }
}

void ExchangeServer::onHandshake(
    const std::shared_ptr<Communicator>& communicator,
    const std::shared_ptr<OutputQueueManager>& queues,
    const std::shared_ptr<Endpoint>& endpoint,
    const void* data,
    size_t size) {
  if (size != sizeof(HandshakeMsg)) {
    LOG(ERROR) << "Wave exchange handshake of wrong size " << size;
    return;
  }
  HandshakeMsg message;
  std::memcpy(&message, data, sizeof(message));
  const auto* end = static_cast<const char*>(
      std::memchr(message.taskId, '\0', sizeof(message.taskId)));
  const PartitionKey key{
      std::string(
          message.taskId,
          end == nullptr ? sizeof(message.taskId) : end - message.taskId),
      message.destination};
  auto response = std::make_shared<HandshakeResponse>();
  std::weak_ptr<ExchangeServer> acceptedServer;
  if (end != nullptr && !key.taskId.empty() && !endpoint->failed() &&
      servedKeys().wlock()->insert(key).second) {
    auto server = std::make_shared<ExchangeServer>(
        communicator, endpoint, key, message.connectionId, queues);
    response->accepted = server->requestPage(/*allowUninitializedTask=*/true);
    if (response->accepted) {
      acceptedServer = server;
      endpoint->addElement(server);
      communicator->registerElement(std::move(server));
    }
  }
  endpoint->tagSend(
      response.get(),
      sizeof(HandshakeResponse),
      handshakeResponseTag(message.connectionId),
      [response, acceptedServer](ucs_status_t status, size_t) {
        if (status != UCS_OK) {
          LOG(WARNING) << "Wave exchange handshake response failed: "
                       << ucs_status_string(status);
          if (auto server = acceptedServer.lock()) {
            server->close();
          }
        }
      });
}

bool ExchangeServer::requestPage(bool allowUninitializedTask) {
  state_ = State::kWaitingForPage;
  std::weak_ptr<CommElement> weak = shared_from_this();
  return queues_->tryGetData(
      key_.taskId,
      key_.destination,
      allowUninitializedTask,
      [this, weak, communicator = communicator_](
          std::optional<QueuedPage> page, int64_t remainingBytes) {
        auto self = weak.lock();
        if (self == nullptr) {
          return;
        }
        {
          std::lock_guard<std::mutex> l(mutex_);
          hasReady_ = true;
          readyPage_ = std::move(page);
          readyRemaining_ = remainingBytes;
        }
        communicator->addToWorkQueue(std::move(self));
      });
}

void ExchangeServer::process() {
  switch (state_) {
    case State::kIdle:
      if (!requestPage(/*allowUninitializedTask=*/false)) {
        send(std::nullopt, 0);
      }
      break;
    case State::kWaitingForPage: {
      std::optional<QueuedPage> page;
      int64_t remaining;
      {
        std::lock_guard<std::mutex> l(mutex_);
        if (!hasReady_) {
          return;
        }
        hasReady_ = false;
        page = std::move(readyPage_);
        remaining = readyRemaining_;
      }
      send(std::move(page), remaining);
      break;
    }
    case State::kSending:
    case State::kDone:
      break;
  }
}

void ExchangeServer::send(
    std::optional<QueuedPage> page,
    int64_t remainingBytes) {
  PageMetadata metadata;
  metadata.atEnd = !page.has_value();
  metadata.remainingBytes.push_back(remainingBytes);
  std::vector<std::pair<const void*, int64_t>> buffers;
  if (page.has_value()) {
    const auto& serialized = *page->page;
    metadata.numRows = page->numRows;
    buffers.emplace_back(
        serialized.fixed->as<char>(), serialized.fixed->size());
    for (int32_t i = 0; i < serialized.chunks.size(); ++i) {
      buffers.emplace_back(
          serialized.chunks[i]->as<char>(), serialized.chunkFill(i));
    }
    for (const auto& [_, bytes] : buffers) {
      metadata.bufferBytes.push_back(bytes);
    }
  }
  metadata_ = metadata.serialize();
  inFlight_ = std::move(page);
  atEnd_ = metadata.atEnd;
  state_ = State::kSending;
  numOutstanding_ = 1 + static_cast<int32_t>(buffers.size());
  sendFailed_ = false;
  auto self = shared_from_this();
  auto done = [this, self](ucs_status_t status, size_t) { onSent(status); };
  endpoint_->tagSend(
      metadata_.data(),
      metadata_.size(),
      metadataTag(connectionId_, sequence_++),
      done);
  for (const auto& [data, bytes] : buffers) {
    endpoint_->tagSend(data, bytes, dataTag(connectionId_, sequence_++), done);
  }
}

void ExchangeServer::onSent(ucs_status_t status) {
  if (status != UCS_OK) {
    sendFailed_ = true;
  }
  if (--numOutstanding_ > 0) {
    return;
  }
  // UCX is done with the page's memory.
  inFlight_.reset();
  if (sendFailed_) {
    LOG(WARNING) << "Wave exchange send failed for " << key_.toString();
    close();
    return;
  }
  if (atEnd_) {
    finish();
    return;
  }
  state_ = State::kIdle;
  communicator_->addToWorkQueue(shared_from_this());
}

void ExchangeServer::finish() {
  state_ = State::kDone;
  servedKeys().wlock()->erase(key_);
  endpoint_->removeElement(this);
  communicator_->unregisterElement(this);
}

void ExchangeServer::close() {
  if (state_ == State::kDone) {
    return;
  }
  // The consumer is gone: its queued pages are not needed.
  queues_->deleteResults(key_.taskId, static_cast<int32_t>(key_.destination));
  if (state_ == State::kSending && numOutstanding_ > 0) {
    // The pending sends complete with an error and call onSent(), which
    // ends here again with nothing outstanding.
    return;
  }
  finish();
}

} // namespace facebook::velox::wave::exchange
