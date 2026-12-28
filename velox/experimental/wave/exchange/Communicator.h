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

#include <ucp/api/ucp.h>

#include <atomic>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <folly/container/F14Map.h>

namespace facebook::velox::wave::exchange {

class Communicator;
class Endpoint;

/// An exchange server or source, driven by the communicator thread.
class CommElement : public std::enable_shared_from_this<CommElement> {
 public:
  virtual ~CommElement() = default;

  /// Advances the element's protocol. Runs on the communicator thread.
  virtual void process() = 0;

  /// Ends the element after its endpoint failed or the communicator stopped.
  /// Runs on the communicator thread.
  virtual void close() = 0;
};

/// Completion of a UCX operation, called on the communicator thread with the
/// status and, for a receive, the received bytes.
using Completion = std::function<void(ucs_status_t status, size_t bytes)>;

/// A UCX endpoint to a peer worker, shared by the elements that talk to that
/// peer. Calls close() on the elements when the peer fails.
class Endpoint : public std::enable_shared_from_this<Endpoint> {
 public:
  explicit Endpoint(ucp_ep_h handle) : handle_(handle) {}

  ucp_ep_h handle() const {
    return handle_;
  }

  /// True after the peer failed. Operations then complete with an error.
  bool failed() const {
    return failed_;
  }

  /// Adds an element to close when the endpoint fails.
  void addElement(const std::shared_ptr<CommElement>& element);

  void removeElement(const CommElement* element);

  /// Starts a tagged send of 'size' bytes at 'data', which must stay valid
  /// until 'done' is called. Communicator thread only.
  void tagSend(const void* data, size_t size, uint64_t tag, Completion done);

  /// Starts an active message of 'size' bytes at 'data' with handler 'id',
  /// sent eagerly, so the handler gets the bytes, with this endpoint as the
  /// reply endpoint. Communicator thread only.
  void amSend(uint32_t id, const void* data, size_t size, Completion done);

  /// Marks the endpoint failed and closes its elements. Communicator thread
  /// only.
  void fail();

 private:
  ucp_ep_h handle_;
  bool failed_{false};
  std::mutex mutex_;
  std::map<const CommElement*, std::weak_ptr<CommElement>> elements_;
};

/// Process-wide owner of the UCX context and worker. One thread makes every
/// UCX call: it runs the listener, the handshake handler and the elements in
/// its work queue, and progresses the worker. Other threads queue elements
/// with addToWorkQueue(), which wakes the thread.
class Communicator {
 public:
  /// Handles a handshake active message that arrived on 'endpoint'. Called on
  /// the communicator thread with the message bytes, valid for the call.
  using HandshakeHandler = std::function<void(
      const std::shared_ptr<Endpoint>& endpoint,
      const void* data,
      size_t size)>;

  /// Starts the communicator on first use, listening on 'port' of the
  /// interface with 'address', a numeric IPv4 or IPv6 address. "0.0.0.0" and
  /// "::" listen on all interfaces. Peers are not authenticated, so the
  /// address must be one that only trusted hosts can reach. Later calls must
  /// pass the same address and port.
  static std::shared_ptr<Communicator> initAndGet(
      const std::string& address,
      uint16_t port);

  /// The running communicator. Throws if there is none.
  static std::shared_ptr<Communicator> instance();

  ~Communicator();

  Communicator(const Communicator&) = delete;
  Communicator& operator=(const Communicator&) = delete;
  Communicator(Communicator&&) = delete;
  Communicator& operator=(Communicator&&) = delete;

  /// Sets the handler of handshake active messages. Call before peers
  /// connect.
  void setHandshakeHandler(HandshakeHandler handler);

  /// Keeps 'element' alive and queues it for process().
  void registerElement(std::shared_ptr<CommElement> element);

  /// Drops the reference taken by registerElement().
  void unregisterElement(const CommElement* element);

  /// Queues 'element' for a call of process(). Thread safe.
  void addToWorkQueue(std::shared_ptr<CommElement> element);

  /// Returns the endpoint to the worker listening at 'host':'port',
  /// connecting on first use. Communicator thread only. Returns nullptr if
  /// the address does not resolve.
  std::shared_ptr<Endpoint> connect(const std::string& host, uint16_t port);

  /// Starts a tagged receive of up to 'size' bytes into 'data'.
  /// Communicator thread only.
  void tagReceive(void* data, size_t size, uint64_t tag, Completion done);

  /// Returns a new id for a connection to a producer. Thread safe.
  uint32_t nextConnectionId() {
    return nextConnectionId_++;
  }

  /// Number of endpoints that are not closed. Thread safe.
  int32_t numEndpoints() const {
    return numEndpoints_;
  }

  /// Random id of this process's communicator.
  uint64_t workerId() const {
    return workerId_;
  }

  /// The address the listener is bound to.
  const std::string& address() const {
    return address_;
  }

  uint16_t port() const {
    return port_;
  }

  /// Stops the thread and closes the endpoints.
  void stop();

 private:
  Communicator(std::string address, uint16_t port);

  void start();

  void run();

  // Drains the work queue. Returns true if it had elements.
  bool processWorkQueue();

  // Called by UCX for a client connecting to the listener.
  void onConnectionRequest(ucp_conn_request_h request);

  // Called by UCX for a handshake active message.
  ucs_status_t
  onHandshake(const void* data, size_t size, const ucp_am_recv_param_t* param);

  std::shared_ptr<Endpoint> makeEndpoint(const ucp_ep_params_t& params);

  // Called by UCX on the communicator thread when the peer of an endpoint
  // fails. Closes the endpoint's elements.
  static void onEndpointError(void* arg, ucp_ep_h handle, ucs_status_t status);

  // Closes the endpoint and waits until UCX has completed its operations.
  // Not from a UCX callback.
  void closeEndpoint(Endpoint& endpoint);

  // Closes the endpoints in 'failedEndpoints_'.
  void closeFailedEndpoints();

  void closeEndpoints();

  // Numeric IP address the listener is bound to.
  const std::string address_;
  const uint16_t port_;
  const uint64_t workerId_;
  ucp_context_h context_{nullptr};
  ucp_worker_h worker_{nullptr};
  ucp_listener_h listener_{nullptr};
  int epollFd_{-1};
  std::thread thread_;
  std::atomic<bool> running_{false};
  HandshakeHandler handshakeHandler_;

  std::mutex mutex_;
  std::deque<std::shared_ptr<CommElement>> workQueue_;
  folly::F14FastMap<const CommElement*, std::shared_ptr<CommElement>> elements_;

  // Endpoints we connected, by host:port. Communicator thread only.
  std::map<std::string, std::shared_ptr<Endpoint>> connected_;
  // Every endpoint by UCX handle, for the handshake handler and the error
  // callback. Communicator thread only.
  folly::F14FastMap<ucp_ep_h, std::shared_ptr<Endpoint>> byHandle_;
  // Endpoints removed from the maps above by the error callback, which cannot
  // close them. Communicator thread only.
  std::vector<std::shared_ptr<Endpoint>> failedEndpoints_;
  std::atomic<int32_t> numEndpoints_{0};
  std::atomic<uint32_t> nextConnectionId_{0};
};

} // namespace facebook::velox::wave::exchange
