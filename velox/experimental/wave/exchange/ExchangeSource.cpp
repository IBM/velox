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

#include "velox/experimental/wave/exchange/ExchangeSource.h"

#include <cstring>
#include <limits>

#include <fmt/format.h>
#include <folly/String.h>
#include <folly/Uri.h>
#include <glog/logging.h>

namespace facebook::velox::wave::exchange {

void ExchangeQueue::addSource() {
  std::lock_guard<std::mutex> l(mutex_);
  ++numSources_;
}

void ExchangeQueue::noMoreSources() {
  std::vector<ContinuePromise> promises;
  {
    std::lock_guard<std::mutex> l(mutex_);
    noMoreSources_ = true;
    wakeConsumersLocked(promises);
  }
  for (auto& promise : promises) {
    promise.setValue();
  }
}

void ExchangeQueue::enqueue(QueuedPage page) {
  std::vector<ContinuePromise> promises;
  {
    std::lock_guard<std::mutex> l(mutex_);
    if (closed_) {
      return;
    }
    queuedBytes_ += page.bytes;
    pages_.push_back(std::move(page));
    wakeConsumersLocked(promises);
  }
  for (auto& promise : promises) {
    promise.setValue();
  }
}

void ExchangeQueue::sourceDone() {
  std::vector<ContinuePromise> promises;
  {
    std::lock_guard<std::mutex> l(mutex_);
    ++numSourcesDone_;
    wakeConsumersLocked(promises);
  }
  for (auto& promise : promises) {
    promise.setValue();
  }
}

void ExchangeQueue::setError(std::string message) {
  std::vector<ContinuePromise> promises;
  {
    std::lock_guard<std::mutex> l(mutex_);
    if (error_.empty()) {
      error_ = std::move(message);
    }
    wakeConsumersLocked(promises);
  }
  for (auto& promise : promises) {
    promise.setValue();
  }
}

void ExchangeQueue::wakeConsumersLocked(
    std::vector<ContinuePromise>& promises) {
  promises.insert(
      promises.end(),
      std::make_move_iterator(consumers_.begin()),
      std::make_move_iterator(consumers_.end()));
  consumers_.clear();
}

std::optional<QueuedPage> ExchangeQueue::next(
    bool& atEnd,
    ContinueFuture* future) {
  std::vector<std::function<void()>> resumed;
  std::optional<QueuedPage> result;
  {
    std::lock_guard<std::mutex> l(mutex_);
    atEnd = false;
    if (!error_.empty()) {
      VELOX_FAIL("{}", error_);
    }
    if (!pages_.empty()) {
      result = std::move(pages_.front());
      pages_.pop_front();
      queuedBytes_ -= result->bytes;
      if (queuedBytes_ <= maxBytes_ / 2) {
        resumed.swap(paused_);
      }
    } else if (closed_ || (noMoreSources_ && numSourcesDone_ == numSources_)) {
      atEnd = true;
    } else {
      auto [promise, waitFuture] =
          makeVeloxContinuePromiseContract("Wave ExchangeQueue::next");
      consumers_.push_back(std::move(promise));
      *future = std::move(waitFuture);
    }
  }
  for (auto& resume : resumed) {
    resume();
  }
  return result;
}

bool ExchangeQueue::shouldPause(std::function<void()> resume) {
  std::lock_guard<std::mutex> l(mutex_);
  if (closed_ || queuedBytes_ < maxBytes_) {
    return false;
  }
  paused_.push_back(std::move(resume));
  return true;
}

void ExchangeQueue::close() {
  std::vector<ContinuePromise> promises;
  std::vector<std::function<void()>> resumed;
  {
    std::lock_guard<std::mutex> l(mutex_);
    closed_ = true;
    pages_.clear();
    queuedBytes_ = 0;
    wakeConsumersLocked(promises);
    resumed.swap(paused_);
  }
  for (auto& promise : promises) {
    promise.setValue();
  }
  for (auto& resume : resumed) {
    resume();
  }
}

int64_t ExchangeQueue::queuedBytes() const {
  std::lock_guard<std::mutex> l(mutex_);
  return queuedBytes_;
}

namespace {

// The task and destination in the path of a task results URL,
// /v1/task/<taskId>/results/<destination>.
PartitionKey partitionKey(std::string_view path) {
  std::vector<folly::StringPiece> parts;
  folly::split('/', path, parts, true);
  VELOX_USER_CHECK_EQ(
      parts.size(),
      5,
      "Wave exchange URL must name a task's results: {}",
      path);
  VELOX_USER_CHECK_EQ(
      parts[0], "v1", "Wave exchange URL must name a task's results: {}", path);
  VELOX_USER_CHECK_EQ(
      parts[1],
      "task",
      "Wave exchange URL must name a task's results: {}",
      path);
  VELOX_USER_CHECK_EQ(
      parts[3],
      "results",
      "Wave exchange URL must name a task's results: {}",
      path);
  return PartitionKey{
      parts[2].str(), static_cast<uint32_t>(folly::to<uint32_t>(parts[4]))};
}

} // namespace

ExchangeSource::ExchangeSource(
    std::shared_ptr<Communicator> communicator,
    const std::string& url,
    std::shared_ptr<ExchangeQueue> queue,
    std::shared_ptr<GpuArena> arena)
    : communicator_(std::move(communicator)),
      queue_(std::move(queue)),
      arena_(std::move(arena)) {
  folly::Uri uri(url);
  host_ = uri.host();
  VELOX_USER_CHECK_GT(
      uri.port(), 0, "Wave exchange URL must have a port: {}", url);
  VELOX_USER_CHECK_LE(
      uri.port(),
      std::numeric_limits<uint16_t>::max() - kUcxPortOffset,
      "No UCX port for the port of the Wave exchange URL: {}",
      url);
  port_ = static_cast<uint16_t>(uri.port() + kUcxPortOffset);
  key_ = partitionKey(uri.path());
  connectionId_ = communicator_->nextConnectionId();
  metadataBuffer_.resize(kMaxMetadataBytes);
}

void ExchangeSource::requestClose() {
  closeRequested_ = true;
  communicator_->addToWorkQueue(shared_from_this());
}

void ExchangeSource::process() {
  if (closeRequested_) {
    close();
    return;
  }
  switch (state_) {
    case State::kConnect:
      connect();
      break;
    case State::kReady:
    case State::kPaused:
      receiveMetadata();
      break;
    case State::kWaitingForHandshake:
    case State::kWaitingForMetadata:
    case State::kWaitingForData:
    case State::kDone:
      break;
  }
}

void ExchangeSource::connect() {
  endpoint_ = communicator_->connect(host_, port_);
  if (endpoint_ == nullptr) {
    fail(fmt::format("Wave exchange cannot connect to {}:{}", host_, port_));
    return;
  }
  endpoint_->addElement(shared_from_this());
  VELOX_CHECK_LT(key_.taskId.size(), sizeof(handshake_.taskId));
  handshake_ = HandshakeMsg{};
  std::memcpy(handshake_.taskId, key_.taskId.data(), key_.taskId.size());
  handshake_.destination = key_.destination;
  handshake_.connectionId = connectionId_;
  handshake_.workerId = communicator_->workerId();
  state_ = State::kWaitingForHandshake;
  auto self = shared_from_this();
  communicator_->tagReceive(
      &handshakeResponse_,
      sizeof(handshakeResponse_),
      handshakeResponseTag(connectionId_),
      [this, self](ucs_status_t status, size_t) { onHandshake(status); });
  endpoint_->amSend(
      kHandshakeAmId,
      &handshake_,
      sizeof(handshake_),
      [this, self](ucs_status_t status, size_t) {
        if (status != UCS_OK) {
          fail(
              fmt::format(
                  "Wave exchange handshake failed for {}: {}",
                  key_.toString(),
                  ucs_status_string(status)));
        }
      });
}

void ExchangeSource::onHandshake(ucs_status_t status) {
  if (state_ == State::kDone) {
    return;
  }
  if (status != UCS_OK || !handshakeResponse_.accepted) {
    fail(
        fmt::format("Wave exchange handshake refused for {}", key_.toString()));
    return;
  }
  state_ = State::kReady;
  receiveMetadata();
}

void ExchangeSource::receiveMetadata() {
  if (state_ != State::kReady && state_ != State::kPaused) {
    return;
  }
  std::weak_ptr<CommElement> weak = shared_from_this();
  if (queue_->shouldPause([weak, communicator = communicator_]() {
        if (auto self = weak.lock()) {
          communicator->addToWorkQueue(std::move(self));
        }
      })) {
    state_ = State::kPaused;
    return;
  }
  state_ = State::kWaitingForMetadata;
  auto self = shared_from_this();
  communicator_->tagReceive(
      metadataBuffer_.data(),
      metadataBuffer_.size(),
      metadataTag(connectionId_, sequence_++),
      [this, self](ucs_status_t status, size_t bytes) {
        onMetadata(status, bytes);
      });
}

void ExchangeSource::onMetadata(ucs_status_t status, size_t bytes) {
  if (state_ == State::kDone) {
    return;
  }
  if (status != UCS_OK) {
    fail(
        fmt::format(
            "Wave exchange metadata receive failed for {}: {}",
            key_.toString(),
            ucs_status_string(status)));
    return;
  }
  // Runs in a UCX completion on the communicator thread, which must not
  // throw.
  PageMetadata metadata;
  try {
    metadata = PageMetadata::deserialize(metadataBuffer_.data(), bytes);
  } catch (const std::exception& e) {
    fail(
        fmt::format(
            "Wave exchange metadata is corrupt for {}: {}",
            key_.toString(),
            e.what()));
    return;
  }
  if (metadata.atEnd) {
    finish();
    return;
  }
  // Allocate all buffers before posting receives, so allocation failure
  // cannot leave requests referring to a partially constructed page.
  try {
    auto page = std::make_shared<SerializedPage>();
    page->fixed = arena_->allocateBytes(metadata.bufferBytes.front());
    page->chunks.reserve(metadata.bufferBytes.size() - 1);
    for (size_t i = 1; i < metadata.bufferBytes.size(); ++i) {
      page->chunks.push_back(
          arena_->allocateBytes(std::max<int64_t>(metadata.bufferBytes[i], 1)));
    }
    page_ = std::move(page);
  } catch (const std::exception& e) {
    fail(
        fmt::format(
            "Wave exchange page allocation failed for {}: {}",
            key_.toString(),
            e.what()));
    return;
  }
  numRows_ = metadata.numRows;
  state_ = State::kWaitingForData;
  numOutstanding_ = static_cast<int32_t>(metadata.bufferBytes.size());
  receiveFailed_ = false;
  auto self = shared_from_this();
  for (size_t i = 0; i < metadata.bufferBytes.size(); ++i) {
    const auto size = static_cast<size_t>(metadata.bufferBytes[i]);
    auto* data = (i == 0 ? page_->fixed : page_->chunks[i - 1])->as<char>();
    communicator_->tagReceive(
        data,
        size,
        dataTag(connectionId_, sequence_++),
        [this, self, size](ucs_status_t status, size_t receivedBytes) {
          onData(
              status == UCS_OK && receivedBytes != size
                  ? UCS_ERR_MESSAGE_TRUNCATED
                  : status);
        });
  }
}

void ExchangeSource::onData(ucs_status_t status) {
  if (status != UCS_OK) {
    receiveFailed_ = true;
  }
  if (--numOutstanding_ > 0) {
    return;
  }
  if (state_ == State::kDone) {
    page_.reset();
    return;
  }
  if (receiveFailed_) {
    page_.reset();
    fail(
        fmt::format(
            "Wave exchange data receive failed for {}", key_.toString()));
    return;
  }
  // The chunk pointers in the header are the producer's. The reader takes
  // the chunks from the page, but the header should not point elsewhere.
  auto* header = page_->fixed->as<PageHeader>();
  auto bytes = static_cast<int64_t>(page_->fixed->size());
  for (size_t i = 0; i < page_->chunks.size(); ++i) {
    header->chunks[i] = page_->chunks[i]->as<char>();
    bytes += static_cast<int64_t>(page_->chunks[i]->size());
  }
  queue_->enqueue(QueuedPage{std::move(page_), numRows_, bytes});
  state_ = State::kReady;
  receiveMetadata();
}

void ExchangeSource::finish() {
  if (state_ == State::kDone) {
    return;
  }
  state_ = State::kDone;
  queue_->sourceDone();
  if (endpoint_ != nullptr) {
    endpoint_->removeElement(this);
  }
  communicator_->unregisterElement(this);
}

void ExchangeSource::fail(const std::string& message) {
  if (state_ == State::kDone) {
    return;
  }
  LOG(ERROR) << message;
  queue_->setError(message);
  finish();
}

void ExchangeSource::close() {
  if (state_ == State::kDone) {
    return;
  }
  // Receives that are posted complete when the endpoint closes. Until then
  // the buffers stay with the receive requests.
  if (closeRequested_) {
    finish();
    return;
  }
  fail(
      fmt::format(
          "Wave exchange connection closed before the end of data for {}",
          key_.toString()));
}

ExchangeClient::ExchangeClient(
    std::string taskId,
    int32_t destination,
    int64_t maxQueuedBytes)
    : taskId_(std::move(taskId)),
      destination_(destination),
      queue_(std::make_shared<ExchangeQueue>(maxQueuedBytes)) {}

ExchangeClient::~ExchangeClient() {
  close();
}

std::shared_ptr<GpuArena> ExchangeClient::pageArena() {
  static const auto arena =
      std::make_shared<GpuArena>(1 << 28, getAllocator(getDevice()));
  return arena;
}

void ExchangeClient::addRemoteTaskId(std::string_view remoteTaskId) {
  std::shared_ptr<ExchangeSource> source;
  {
    std::lock_guard<std::mutex> l(mutex_);
    if (closed_ || !remoteTaskIds_.emplace(remoteTaskId).second) {
      return;
    }
    source = std::make_shared<ExchangeSource>(
        Communicator::instance(),
        std::string(remoteTaskId),
        queue_,
        pageArena());
    sources_.push_back(source);
    queue_->addSource();
  }
  Communicator::instance()->registerElement(std::move(source));
}

void ExchangeClient::noMoreRemoteTasks() {
  queue_->noMoreSources();
}

void ExchangeClient::close() {
  std::vector<std::shared_ptr<ExchangeSource>> sources;
  {
    std::lock_guard<std::mutex> l(mutex_);
    if (closed_) {
      return;
    }
    closed_ = true;
    sources.swap(sources_);
  }
  for (auto& source : sources) {
    source->requestClose();
  }
  queue_->close();
}

folly::F14FastMap<std::string, RuntimeMetric> ExchangeClient::stats() const {
  return {};
}

std::string ExchangeClient::toString() const {
  return fmt::format(
      "[Wave exchange client {} destination {}: {} bytes queued]",
      taskId_,
      destination_,
      queue_->queuedBytes());
}

folly::dynamic ExchangeClient::toJson() const {
  folly::dynamic object = folly::dynamic::object;
  object["taskId"] = taskId_;
  object["destination"] = destination_;
  object["queuedBytes"] = queue_->queuedBytes();
  return object;
}

} // namespace facebook::velox::wave::exchange
