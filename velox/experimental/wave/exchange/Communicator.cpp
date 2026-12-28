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

#include "velox/experimental/wave/exchange/Communicator.h"

#include <netdb.h>
#include <sys/epoll.h>
#include <unistd.h>

#include <chrono>
#include <cstring>
#include <future>
#include <random>
#include <utility>

#include <folly/IPAddress.h>
#include <folly/SocketAddress.h>
#include <folly/Synchronized.h>
#include <glog/logging.h>

#include "velox/common/base/Exceptions.h"
#include "velox/experimental/wave/common/Cuda.h"
#include "velox/experimental/wave/exchange/ExchangeProtocol.h"

namespace facebook::velox::wave::exchange {

namespace {

// Wait of the progress loop when there is nothing to do. A signal from
// another thread or network activity ends it early.
constexpr int32_t kIdleWaitMs = 100;

void checkUcs(ucs_status_t status, const char* what) {
  VELOX_CHECK(
      status == UCS_OK, "UCX error in {}: {}", what, ucs_status_string(status));
}

// The process's communicator, set by Communicator::initAndGet().
folly::Synchronized<std::shared_ptr<Communicator>>& communicatorInstance() {
  static folly::Synchronized<std::shared_ptr<Communicator>> instance;
  return instance;
}

// A started operation: the completion and the request to free.
struct Operation {
  Completion done;
};

void completeSend(void* request, ucs_status_t status, void* userData) {
  std::unique_ptr<Operation> operation(static_cast<Operation*>(userData));
  ucp_request_free(request);
  operation->done(status, 0);
}

void completeReceive(
    void* request,
    ucs_status_t status,
    const ucp_tag_recv_info_t* info,
    void* userData) {
  std::unique_ptr<Operation> operation(static_cast<Operation*>(userData));
  const size_t bytes = status == UCS_OK ? info->length : 0;
  ucp_request_free(request);
  operation->done(status, bytes);
}

// Calls the completion of an operation that did not start.
void startFailed(ucs_status_ptr_t result, Operation* operation) {
  if (UCS_PTR_IS_ERR(result)) {
    std::unique_ptr<Operation> owned(operation);
    owned->done(UCS_PTR_STATUS(result), 0);
  }
}

ucp_request_param_t sendParams(Operation* operation) {
  ucp_request_param_t params{};
  params.op_attr_mask = UCP_OP_ATTR_FIELD_CALLBACK |
      UCP_OP_ATTR_FIELD_USER_DATA | UCP_OP_ATTR_FLAG_NO_IMM_CMPL;
  params.cb.send = completeSend;
  params.user_data = operation;
  return params;
}

} // namespace

void Endpoint::addElement(const std::shared_ptr<CommElement>& element) {
  std::lock_guard<std::mutex> l(mutex_);
  elements_[element.get()] = element;
}

void Endpoint::removeElement(const CommElement* element) {
  std::lock_guard<std::mutex> l(mutex_);
  elements_.erase(element);
}

void Endpoint::fail() {
  std::map<const CommElement*, std::weak_ptr<CommElement>> elements;
  {
    std::lock_guard<std::mutex> l(mutex_);
    failed_ = true;
    elements.swap(elements_);
  }
  for (auto& [_, weak] : elements) {
    if (auto element = weak.lock()) {
      element->close();
    }
  }
}

void Endpoint::tagSend(
    const void* data,
    size_t size,
    uint64_t tag,
    Completion done) {
  if (failed_) {
    done(UCS_ERR_CONNECTION_RESET, 0);
    return;
  }
  auto* operation = new Operation{std::move(done)};
  auto params = sendParams(operation);
  startFailed(ucp_tag_send_nbx(handle_, data, size, tag, &params), operation);
}

void Endpoint::amSend(
    uint32_t id,
    const void* data,
    size_t size,
    Completion done) {
  if (failed_) {
    done(UCS_ERR_CONNECTION_RESET, 0);
    return;
  }
  auto* operation = new Operation{std::move(done)};
  auto params = sendParams(operation);
  params.op_attr_mask |= UCP_OP_ATTR_FIELD_FLAGS;
  params.flags = UCP_AM_SEND_FLAG_EAGER | UCP_AM_SEND_FLAG_REPLY;
  startFailed(
      ucp_am_send_nbx(handle_, id, nullptr, 0, data, size, &params), operation);
}

std::shared_ptr<Communicator> Communicator::initAndGet(
    const std::string& address,
    uint16_t port) {
  VELOX_USER_CHECK(
      folly::IPAddress::validate(address),
      "Wave exchange listen address must be a numeric IP address: '{}'",
      address);
  auto instance = communicatorInstance().wlock();
  if (*instance != nullptr) {
    VELOX_CHECK_EQ(
        (*instance)->address(),
        address,
        "Wave communicator started with another address");
    VELOX_CHECK_EQ(
        (*instance)->port(),
        port,
        "Wave communicator started with another port");
    return *instance;
  }
  // Published only once started, so that a failed start can be retried.
  auto communicator =
      std::shared_ptr<Communicator>(new Communicator(address, port));
  communicator->start();
  *instance = communicator;
  return communicator;
}

std::shared_ptr<Communicator> Communicator::instance() {
  auto instance = communicatorInstance().copy();
  VELOX_CHECK_NOT_NULL(
      instance, "Wave communicator not started, see initAndGet()");
  return instance;
}

Communicator::Communicator(std::string address, uint16_t port)
    : address_(std::move(address)),
      port_(port),
      workerId_(std::random_device{}() | 1) {}

Communicator::~Communicator() {
  stop();
}

void Communicator::start() {
  ucp_config_t* config;
  checkUcs(ucp_config_read(nullptr, nullptr, &config), "ucp_config_read");
  ucp_params_t params{};
  params.field_mask = UCP_PARAM_FIELD_FEATURES;
  params.features = UCP_FEATURE_TAG | UCP_FEATURE_AM | UCP_FEATURE_WAKEUP;
  const auto status = ucp_init(&params, config, &context_);
  ucp_config_release(config);
  checkUcs(status, "ucp_init");

  ucp_worker_params_t workerParams{};
  workerParams.field_mask = UCP_WORKER_PARAM_FIELD_THREAD_MODE;
  // Only the communicator thread calls UCX, except ucp_worker_signal(),
  // which is thread safe.
  workerParams.thread_mode = UCS_THREAD_MODE_SINGLE;
  checkUcs(
      ucp_worker_create(context_, &workerParams, &worker_),
      "ucp_worker_create");

  int eventFd;
  checkUcs(ucp_worker_get_efd(worker_, &eventFd), "ucp_worker_get_efd");
  epollFd_ = epoll_create1(0);
  VELOX_CHECK_GE(epollFd_, 0, "epoll_create1 failed");
  epoll_event event{};
  event.events = EPOLLIN;
  event.data.fd = eventFd;
  VELOX_CHECK_EQ(epoll_ctl(epollFd_, EPOLL_CTL_ADD, eventFd, &event), 0);

  ucp_am_handler_param_t handlerParams{};
  handlerParams.field_mask = UCP_AM_HANDLER_PARAM_FIELD_ID |
      UCP_AM_HANDLER_PARAM_FIELD_CB | UCP_AM_HANDLER_PARAM_FIELD_ARG;
  handlerParams.id = kHandshakeAmId;
  handlerParams.arg = this;
  handlerParams.cb = [](void* arg,
                        const void* /*header*/,
                        size_t /*headerLength*/,
                        void* data,
                        size_t length,
                        const ucp_am_recv_param_t* param) {
    return static_cast<Communicator*>(arg)->onHandshake(data, length, param);
  };
  checkUcs(
      ucp_worker_set_am_recv_handler(worker_, &handlerParams),
      "ucp_worker_set_am_recv_handler");

  sockaddr_storage address{};
  const auto addressSize =
      folly::SocketAddress(address_, port_).getAddress(&address);
  ucp_listener_params_t listenerParams{};
  listenerParams.field_mask = UCP_LISTENER_PARAM_FIELD_SOCK_ADDR |
      UCP_LISTENER_PARAM_FIELD_CONN_HANDLER;
  listenerParams.sockaddr.addr = reinterpret_cast<const sockaddr*>(&address);
  listenerParams.sockaddr.addrlen = addressSize;
  listenerParams.conn_handler.cb = [](ucp_conn_request_h request, void* arg) {
    static_cast<Communicator*>(arg)->onConnectionRequest(request);
  };
  listenerParams.conn_handler.arg = this;
  checkUcs(
      ucp_listener_create(worker_, &listenerParams, &listener_),
      "ucp_listener_create");

  running_ = true;
  // UCX's CUDA transports work in the CUDA context of the thread that
  // progresses the worker. The thread sets its device before the constructor
  // returns, while CUDA is known to be initialized.
  std::promise<void> started;
  auto startedFuture = started.get_future();
  thread_ = std::thread([this, device = getDevice(), &started]() {
    try {
      setDevice(device);
    } catch (...) {
      started.set_exception(std::current_exception());
      return;
    }
    started.set_value();
    run();
  });
  try {
    startedFuture.get();
  } catch (...) {
    running_ = false;
    thread_.join();
    throw;
  }
}

void Communicator::stop() {
  bool wasRunning;
  {
    // After this, addToWorkQueue() does not signal the worker, so it can be
    // destroyed.
    std::lock_guard<std::mutex> l(mutex_);
    wasRunning = running_.exchange(false);
    if (wasRunning) {
      ucp_worker_signal(worker_);
    }
  }
  if (wasRunning) {
    thread_.join();
  }
  // Releases what a start that failed part way made, too.
  if (listener_ != nullptr) {
    ucp_listener_destroy(std::exchange(listener_, nullptr));
  }
  if (worker_ != nullptr) {
    ucp_worker_destroy(std::exchange(worker_, nullptr));
  }
  if (context_ != nullptr) {
    ucp_cleanup(std::exchange(context_, nullptr));
  }
  if (epollFd_ >= 0) {
    close(std::exchange(epollFd_, -1));
  }
}

void Communicator::setHandshakeHandler(HandshakeHandler handler) {
  std::lock_guard<std::mutex> l(mutex_);
  handshakeHandler_ = std::move(handler);
}

void Communicator::registerElement(std::shared_ptr<CommElement> element) {
  {
    std::lock_guard<std::mutex> l(mutex_);
    elements_[element.get()] = element;
  }
  addToWorkQueue(std::move(element));
}

void Communicator::unregisterElement(const CommElement* element) {
  std::shared_ptr<CommElement> released;
  std::lock_guard<std::mutex> l(mutex_);
  auto it = elements_.find(element);
  if (it != elements_.end()) {
    // Destroyed after the lock is released.
    released = std::move(it->second);
    elements_.erase(it);
  }
}

void Communicator::addToWorkQueue(std::shared_ptr<CommElement> element) {
  // stop() destroys the worker only after it cleared 'running_' under the lock.
  std::lock_guard<std::mutex> l(mutex_);
  workQueue_.push_back(std::move(element));
  if (running_) {
    ucp_worker_signal(worker_);
  }
}

bool Communicator::processWorkQueue() {
  std::deque<std::shared_ptr<CommElement>> work;
  {
    std::lock_guard<std::mutex> l(mutex_);
    work.swap(workQueue_);
  }
  for (auto& element : work) {
    try {
      element->process();
    } catch (const std::exception& e) {
      LOG(ERROR) << "Wave exchange element failed: " << e.what();
      element->close();
    }
  }
  return !work.empty();
}

void Communicator::run() {
  while (running_) {
    const bool hadWork = processWorkQueue();
    while (ucp_worker_progress(worker_) != 0) {
    }
    closeFailedEndpoints();
    if (hadWork) {
      continue;
    }
    {
      std::lock_guard<std::mutex> l(mutex_);
      if (!workQueue_.empty()) {
        continue;
      }
    }
    const auto status = ucp_worker_arm(worker_);
    if (status == UCS_ERR_BUSY) {
      continue;
    }
    if (status != UCS_OK) {
      LOG_EVERY_N(ERROR, 100)
          << "ucp_worker_arm failed: " << ucs_status_string(status);
      // There is no event to wait for if the worker cannot be armed.
      // NOLINTNEXTLINE(facebook-hte-BadCall-sleep_for)
      std::this_thread::sleep_for(std::chrono::milliseconds(kIdleWaitMs));
      continue;
    }
    epoll_event event{};
    epoll_wait(epollFd_, &event, 1, kIdleWaitMs);
  }
  closeEndpoints();
}

std::shared_ptr<Endpoint> Communicator::makeEndpoint(
    const ucp_ep_params_t& baseParams) {
  ucp_ep_params_t params = baseParams;
  params.field_mask |=
      UCP_EP_PARAM_FIELD_ERR_HANDLING_MODE | UCP_EP_PARAM_FIELD_ERR_HANDLER;
  params.err_mode = UCP_ERR_HANDLING_MODE_PEER;
  params.err_handler.cb = onEndpointError;
  params.err_handler.arg = this;
  ucp_ep_h handle;
  const auto status = ucp_ep_create(worker_, &params, &handle);
  if (status != UCS_OK) {
    LOG(ERROR) << "ucp_ep_create failed: " << ucs_status_string(status);
    return nullptr;
  }
  auto endpoint = std::make_shared<Endpoint>(handle);
  byHandle_[handle] = endpoint;
  ++numEndpoints_;
  return endpoint;
}

void Communicator::onEndpointError(
    void* arg,
    ucp_ep_h handle,
    ucs_status_t status) {
  LOG(WARNING) << "Wave exchange endpoint failed: "
               << ucs_status_string(status);
  auto* communicator = static_cast<Communicator*>(arg);
  auto it = communicator->byHandle_.find(handle);
  if (it == communicator->byHandle_.end()) {
    return;
  }
  auto endpoint = std::move(it->second);
  communicator->byHandle_.erase(it);
  std::erase_if(communicator->connected_, [&](const auto& entry) {
    return entry.second == endpoint;
  });
  endpoint->fail();
  communicator->failedEndpoints_.push_back(std::move(endpoint));
}

void Communicator::onConnectionRequest(ucp_conn_request_h request) {
  if (!running_) {
    // closeEndpoints() progresses the worker and would not close the endpoint.
    ucp_listener_reject(listener_, request);
    return;
  }
  ucp_ep_params_t params{};
  params.field_mask = UCP_EP_PARAM_FIELD_CONN_REQUEST;
  params.conn_request = request;
  makeEndpoint(params);
}

std::shared_ptr<Endpoint> Communicator::connect(
    const std::string& host,
    uint16_t port) {
  const auto key = host + ":" + std::to_string(port);
  auto it = connected_.find(key);
  if (it != connected_.end() && !it->second->failed()) {
    return it->second;
  }
  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  addrinfo* addresses = nullptr;
  // The host of a task URL is normally a numeric address, which needs no
  // lookup.
  // patternlint-disable-next-line cpp-dns-deps
  if (getaddrinfo(
          host.c_str(), std::to_string(port).c_str(), &hints, &addresses) !=
          0 ||
      addresses == nullptr) {
    LOG(ERROR) << "Cannot resolve Wave exchange peer " << key;
    return nullptr;
  }
  ucp_ep_params_t params{};
  params.field_mask = UCP_EP_PARAM_FIELD_FLAGS | UCP_EP_PARAM_FIELD_SOCK_ADDR;
  params.flags = UCP_EP_PARAMS_FLAGS_CLIENT_SERVER;
  params.sockaddr.addr = addresses->ai_addr;
  params.sockaddr.addrlen = addresses->ai_addrlen;
  auto endpoint = makeEndpoint(params);
  freeaddrinfo(addresses);
  if (endpoint != nullptr) {
    connected_[key] = endpoint;
  }
  return endpoint;
}

void Communicator::tagReceive(
    void* data,
    size_t size,
    uint64_t tag,
    Completion done) {
  auto* operation = new Operation{std::move(done)};
  ucp_request_param_t params{};
  params.op_attr_mask = UCP_OP_ATTR_FIELD_CALLBACK |
      UCP_OP_ATTR_FIELD_USER_DATA | UCP_OP_ATTR_FLAG_NO_IMM_CMPL;
  params.cb.recv = completeReceive;
  params.user_data = operation;
  startFailed(
      ucp_tag_recv_nbx(worker_, data, size, tag, ~0ULL, &params), operation);
}

ucs_status_t Communicator::onHandshake(
    const void* data,
    size_t size,
    const ucp_am_recv_param_t* param) {
  if ((param->recv_attr & UCP_AM_RECV_ATTR_FLAG_RNDV) != 0 ||
      (param->recv_attr & UCP_AM_RECV_ATTR_FIELD_REPLY_EP) == 0) {
    LOG(ERROR) << "Malformed Wave exchange handshake";
    return UCS_OK;
  }
  auto it = byHandle_.find(param->reply_ep);
  if (it == byHandle_.end()) {
    LOG(ERROR) << "Wave exchange handshake from an unknown endpoint";
    return UCS_OK;
  }
  HandshakeHandler handler;
  {
    std::lock_guard<std::mutex> l(mutex_);
    handler = handshakeHandler_;
  }
  if (handler) {
    handler(it->second, data, size);
  }
  return UCS_OK;
}

void Communicator::closeEndpoint(Endpoint& endpoint) {
  endpoint.fail();
  ucp_request_param_t params{};
  params.op_attr_mask = UCP_OP_ATTR_FIELD_FLAGS;
  params.flags = UCP_EP_CLOSE_FLAG_FORCE;
  auto request = ucp_ep_close_nbx(endpoint.handle(), &params);
  if (UCS_PTR_IS_PTR(request)) {
    while (ucp_request_check_status(request) == UCS_INPROGRESS) {
      ucp_worker_progress(worker_);
    }
    ucp_request_free(request);
  }
  --numEndpoints_;
}

void Communicator::closeFailedEndpoints() {
  // The progress in closeEndpoint() can add endpoints.
  while (!failedEndpoints_.empty()) {
    for (const auto& endpoint : std::exchange(failedEndpoints_, {})) {
      closeEndpoint(*endpoint);
    }
  }
}

void Communicator::closeEndpoints() {
  closeFailedEndpoints();
  // The callbacks of the progress below look endpoints up in 'byHandle_'.
  const auto endpoints = std::exchange(byHandle_, {});
  for (const auto& [_, endpoint] : endpoints) {
    closeEndpoint(*endpoint);
  }
  connected_.clear();
}

} // namespace facebook::velox::wave::exchange
