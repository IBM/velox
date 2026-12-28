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

#include <cuda_runtime.h> // @manual
#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstring>

#include <fmt/format.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/exec/tests/utils/Ports.h"
#include "velox/experimental/wave/exchange/Communicator.h"
#include "velox/experimental/wave/exchange/ExchangeProtocol.h"
#include "velox/experimental/wave/exchange/ExchangeServer.h"
#include "velox/experimental/wave/exchange/ExchangeSource.h"

namespace facebook::velox::wave::exchange {
namespace {

// The tests share the process's communicator. The first test starts it.
class CommunicatorTest : public testing::Test {
 protected:
  static constexpr const char* kLoopback = "127.0.0.1";

  // Returns 0 or the errno of a TCP connection to 'port' of 'address'.
  static int tcpConnect(const char* address, uint16_t port) {
    const int socketFd = socket(AF_INET, SOCK_STREAM, 0);
    EXPECT_GE(socketFd, 0);
    sockaddr_in peer{};
    peer.sin_family = AF_INET;
    peer.sin_port = htons(port);
    EXPECT_EQ(inet_pton(AF_INET, address, &peer.sin_addr), 1);
    const int result =
        connect(socketFd, reinterpret_cast<sockaddr*>(&peer), sizeof(peer));
    const int error = result == 0 ? 0 : errno;
    close(socketFd);
    return error;
  }

  // A free port that ExchangeSource reaches from the port of a task URL.
  static uint16_t freeUcxPort() {
    uint16_t port;
    do {
      port = exec::test::Ports::findFreePort();
    } while (port <= kUcxPortOffset);
    return port;
  }

  static const std::shared_ptr<Communicator>& communicator() {
    static const auto communicator =
        Communicator::initAndGet(kLoopback, freeUcxPort());
    return communicator;
  }

  // Reads the pages of 'client' until the end.
  static void drain(ExchangeClient& client) {
    for (;;) {
      bool atEnd = false;
      ContinueFuture future = ContinueFuture::makeEmpty();
      const auto page = client.queue()->next(atEnd, &future);
      if (atEnd) {
        return;
      }
      if (!page.has_value()) {
        ASSERT_TRUE(std::move(future).wait(std::chrono::seconds(30)));
      }
    }
  }
};

TEST_F(CommunicatorTest, pageMetadataRowCount) {
  const auto fixedBytes = static_cast<int64_t>(sizeof(PageHeader));
  PageMetadata metadata;
  metadata.bufferBytes = {fixedBytes, 0};
  metadata.numRows = 1;
  const auto page = metadata.serialize();
  const auto decoded = PageMetadata::deserialize(page.data(), page.size());
  EXPECT_EQ(decoded.numRows, 1);
  EXPECT_EQ(decoded.bufferBytes, metadata.bufferBytes);

  metadata.numRows = 0;
  const auto emptyPage = metadata.serialize();
  VELOX_ASSERT_THROW(
      PageMetadata::deserialize(emptyPage.data(), emptyPage.size()),
      "Wave exchange page must have rows");

  metadata.atEnd = true;
  metadata.bufferBytes.clear();
  const auto end = metadata.serialize();
  EXPECT_TRUE(PageMetadata::deserialize(end.data(), end.size()).atEnd);
}

TEST_F(CommunicatorTest, pageMetadataBufferSizes) {
  const auto fixedBytes = static_cast<int64_t>(sizeof(PageHeader));
  PageMetadata metadata;
  metadata.numRows = 1;
  metadata.bufferBytes = {
      fixedBytes, kShuffleChunkBytes + 1, kShuffleChunkBytes};
  const auto decode = [&] {
    const auto bytes = metadata.serialize();
    return PageMetadata::deserialize(bytes.data(), bytes.size());
  };
  EXPECT_EQ(decode().bufferBytes, metadata.bufferBytes);

  metadata.bufferBytes.back() = kShuffleChunkBytes + 1;
  VELOX_ASSERT_THROW(decode(), "Wave exchange chunk is too large");

  metadata.bufferBytes = {fixedBytes - 1};
  VELOX_ASSERT_THROW(
      decode(), "Wave exchange fixed buffer is smaller than its header");
}

// A communicator that cannot listen does not stay the process's communicator.
// A later start on another port succeeds.
TEST_F(CommunicatorTest, failedStartIsNotKept) {
  if (int device; cudaGetDevice(&device) != cudaSuccess) {
    GTEST_SKIP() << "No CUDA detected, skipping GPU test";
  }
  const auto port = freeUcxPort();
  const int socketFd = socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(socketFd, 0);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = INADDR_ANY;
  address.sin_port = htons(port);
  ASSERT_EQ(
      bind(socketFd, reinterpret_cast<sockaddr*>(&address), sizeof(address)),
      0);
  ASSERT_EQ(listen(socketFd, 1), 0);

  VELOX_ASSERT_THROW(
      Communicator::initAndGet(kLoopback, port),
      "UCX error in ucp_listener_create");
  close(socketFd);

  EXPECT_NE(communicator()->port(), port);
}

TEST_F(CommunicatorTest, listenAddressMustBeNumeric) {
  for (const auto* address : {"", "localhost", "127.0.0.1:80", "300.0.0.1"}) {
    SCOPED_TRACE(address);
    VELOX_ASSERT_USER_THROW(
        Communicator::initAndGet(address, freeUcxPort()),
        "Wave exchange listen address must be a numeric IP address");
  }
}

// All of 127.0.0.0/8 is local, so a listener on all interfaces would accept
// the connection to 127.0.0.2.
TEST_F(CommunicatorTest, listensOnlyOnGivenAddress) {
  if (int device; cudaGetDevice(&device) != cudaSuccess) {
    GTEST_SKIP() << "No CUDA detected, skipping GPU test";
  }
  const auto& communicator = this->communicator();
  EXPECT_EQ(communicator->address(), kLoopback);
  EXPECT_EQ(tcpConnect(kLoopback, communicator->port()), 0);
  EXPECT_EQ(tcpConnect("127.0.0.2", communicator->port()), ECONNREFUSED);

  EXPECT_EQ(
      Communicator::initAndGet(kLoopback, communicator->port()), communicator);
  VELOX_ASSERT_THROW(
      Communicator::initAndGet("0.0.0.0", communicator->port()),
      "Wave communicator started with another address");
}

// A producer that sends metadata the consumer cannot read fails the consumer.
// The communicator thread goes on.
TEST_F(CommunicatorTest, corruptMetadataFailsConsumer) {
  if (int device; cudaGetDevice(&device) != cudaSuccess) {
    GTEST_SKIP() << "No CUDA detected, skipping GPU test";
  }
  const auto& communicator = this->communicator();
  communicator->setHandshakeHandler(
      [](const std::shared_ptr<Endpoint>& endpoint,
         const void* data,
         size_t /*size*/) {
        HandshakeMsg message;
        std::memcpy(&message, data, sizeof(message));
        static const HandshakeResponse kAccepted{.accepted = true};
        static const uint8_t kCorrupt[3] = {1, 2, 3};
        endpoint->tagSend(
            &kAccepted,
            sizeof(kAccepted),
            handshakeResponseTag(message.connectionId),
            [](ucs_status_t, size_t) {});
        endpoint->tagSend(
            kCorrupt,
            sizeof(kCorrupt),
            metadataTag(message.connectionId, 0),
            [](ucs_status_t, size_t) {});
      });
  ExchangeClient client("consumer", 0, 1 << 20);
  client.addRemoteTaskId(
      fmt::format(
          "http://127.0.0.1:{}/v1/task/corrupt/results/0",
          communicator->port() - kUcxPortOffset));
  client.noMoreRemoteTasks();

  VELOX_ASSERT_THROW(drain(client), "Wave exchange metadata is corrupt");
}

// The UCX port is the port of the URL plus an offset.
TEST_F(CommunicatorTest, urlMustHaveUsablePort) {
  if (int device; cudaGetDevice(&device) != cudaSuccess) {
    GTEST_SKIP() << "No CUDA detected, skipping GPU test";
  }
  communicator();
  ExchangeClient client("consumer", 0, 1 << 20);
  VELOX_ASSERT_USER_THROW(
      client.addRemoteTaskId("http://127.0.0.1/v1/task/port/results/0"),
      "Wave exchange URL must have a port");
  VELOX_ASSERT_USER_THROW(
      client.addRemoteTaskId("http://127.0.0.1:65533/v1/task/port/results/0"),
      "No UCX port for the port of the Wave exchange URL");
}

// The endpoints of consumers whose producer is gone do not accumulate.
TEST_F(CommunicatorTest, failedEndpointsAreClosed) {
  if (int device; cudaGetDevice(&device) != cudaSuccess) {
    GTEST_SKIP() << "No CUDA detected, skipping GPU test";
  }
  const auto& communicator = this->communicator();
  const auto numEndpoints = communicator->numEndpoints();
  for (int32_t i = 0; i < 5; ++i) {
    ExchangeClient client("consumer", 0, 1 << 20);
    client.addRemoteTaskId(
        fmt::format(
            "http://127.0.0.1:{}/v1/task/gone/results/{}",
            freeUcxPort() - kUcxPortOffset,
            i));
    client.noMoreRemoteTasks();
    VELOX_ASSERT_THROW(drain(client), "Wave exchange");
  }
  // The communicator thread closes them after it fails the consumers.
  for (int32_t i = 0; i < 100 && communicator->numEndpoints() > numEndpoints;
       ++i) {
    // NOLINTNEXTLINE(facebook-hte-BadCall-sleep_for)
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  EXPECT_LE(communicator->numEndpoints(), numEndpoints);
}

// A handshake for a destination that no task can have is refused and does not
// allocate queues.
TEST_F(CommunicatorTest, invalidDestinationIsRefused) {
  if (int device; cudaGetDevice(&device) != cudaSuccess) {
    GTEST_SKIP() << "No CUDA detected, skipping GPU test";
  }
  const auto& communicator = this->communicator();
  const auto queues = std::make_shared<OutputQueueManager>();
  communicator->setHandshakeHandler(
      [queues](
          const std::shared_ptr<Endpoint>& endpoint,
          const void* data,
          size_t size) {
        ExchangeServer::onHandshake(
            Communicator::instance(), queues, endpoint, data, size);
      });
  for (const uint32_t destination : {0x7fffffffU, 0xffffffffU}) {
    SCOPED_TRACE(destination);
    ExchangeClient client("consumer", 0, 1 << 20);
    client.addRemoteTaskId(
        fmt::format(
            "http://127.0.0.1:{}/v1/task/invalid/results/{}",
            communicator->port() - kUcxPortOffset,
            destination));
    client.noMoreRemoteTasks();
    VELOX_ASSERT_THROW(drain(client), "Wave exchange handshake refused");
  }
}

// A second consumer of a destination fails and does not end the first one.
TEST_F(CommunicatorTest, secondConsumerIsRefused) {
  if (int device; cudaGetDevice(&device) != cudaSuccess) {
    GTEST_SKIP() << "No CUDA detected, skipping GPU test";
  }
  const auto& communicator = this->communicator();
  const auto queues = std::make_shared<OutputQueueManager>();
  communicator->setHandshakeHandler(
      [queues](
          const std::shared_ptr<Endpoint>& endpoint,
          const void* data,
          size_t size) {
        ExchangeServer::onHandshake(
            Communicator::instance(), queues, endpoint, data, size);
      });
  const auto makeClient = [&] {
    auto client = std::make_unique<ExchangeClient>("consumer", 0, 1 << 20);
    client->addRemoteTaskId(
        fmt::format(
            "http://127.0.0.1:{}/v1/task/twice/results/0",
            communicator->port() - kUcxPortOffset));
    client->noMoreRemoteTasks();
    return client;
  };
  const auto first = makeClient();
  const auto second = makeClient();
  VELOX_ASSERT_THROW(drain(*second), "Wave exchange handshake refused");

  // The first one still waits for the task and gets its end.
  bool atEnd = false;
  ContinueFuture future = ContinueFuture::makeEmpty();
  EXPECT_FALSE(first->queue()->next(atEnd, &future).has_value());
  EXPECT_FALSE(atEnd);
  queues->removeTask("twice");
  drain(*first);
}

} // namespace
} // namespace facebook::velox::wave::exchange
