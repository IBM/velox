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

#include <gtest/gtest.h>

#include <folly/executors/CPUThreadPoolExecutor.h>

#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/experimental/wave/exchange/OutputQueueManager.h"

namespace facebook::velox::wave::exchange {
namespace {

using Kind = core::PartitionedOutputNode::Kind;

// What a consumer got from getData(): pages by their row counts, -1 for the
// end of the data.
struct Received {
  std::vector<int32_t> rows;
  int64_t lastRemainingBytes{-1};
};

class OutputQueueManagerTest : public exec::test::OperatorTestBase {
 protected:
  static constexpr int64_t kMaxBytes = 1'000;

  void SetUp() override {
    OperatorTestBase::SetUp();
    manager_ = std::make_shared<OutputQueueManager>();
  }

  // A task that is not started, with an output buffer limit of kMaxBytes.
  std::shared_ptr<exec::Task> makeTask(const std::string& taskId) {
    auto plan = exec::test::PlanBuilder()
                    .values({makeRowVector({makeFlatVector<int64_t>({1})})})
                    .planFragment();
    auto queryCtx = core::QueryCtx::create(
        executor_.get(),
        core::QueryConfig(
            std::unordered_map<std::string, std::string>{
                {core::QueryConfig::kMaxOutputBufferSize,
                 std::to_string(kMaxBytes)}}));
    return exec::Task::create(
        taskId,
        std::move(plan),
        0,
        std::move(queryCtx),
        exec::Task::ExecutionMode::kParallel);
  }

  static QueuedPage page(int32_t numRows, int64_t bytes) {
    return QueuedPage{nullptr, numRows, bytes};
  }

  // Asks for the next page of 'destination' and records it in 'received'.
  void
  request(const std::string& taskId, int32_t destination, Received& received) {
    manager_->getData(
        taskId,
        destination,
        [&received](std::optional<QueuedPage> page, int64_t remainingBytes) {
          received.rows.push_back(page.has_value() ? page->numRows : -1);
          received.lastRemainingBytes = remainingBytes;
        });
  }

  // Asks for pages of 'destination' until the end of the data or until no
  // page is ready.
  void drain(const std::string& taskId, int32_t destination, Received& out) {
    for (;;) {
      const auto numBefore = out.rows.size();
      request(taskId, destination, out);
      if (out.rows.size() == numBefore || out.rows.back() == -1) {
        return;
      }
    }
  }

  std::shared_ptr<OutputQueueManager> manager_;
  std::shared_ptr<folly::CPUThreadPoolExecutor> executor_{
      std::make_shared<folly::CPUThreadPoolExecutor>(1)};
};

TEST_F(OutputQueueManagerTest, partitionedInOrderThenEnd) {
  auto task = makeTask("partitioned");
  manager_->initializeTask(task, Kind::kPartitioned, 2, 1, "");

  // A request before any page waits for one.
  Received first;
  request("partitioned", 0, first);
  EXPECT_TRUE(first.rows.empty());
  manager_->enqueue("partitioned", 0, page(10, 100));
  EXPECT_EQ(first.rows, std::vector<int32_t>({10}));
  EXPECT_EQ(first.lastRemainingBytes, 0);

  manager_->enqueue("partitioned", 0, page(20, 100));
  manager_->enqueue("partitioned", 0, page(30, 100));
  manager_->enqueue("partitioned", 1, page(40, 100));
  Received zero;
  request("partitioned", 0, zero);
  EXPECT_EQ(zero.rows, std::vector<int32_t>({20}));
  EXPECT_EQ(zero.lastRemainingBytes, 100);

  manager_->noMoreData("partitioned");
  drain("partitioned", 0, zero);
  EXPECT_EQ(zero.rows, std::vector<int32_t>({20, 30, -1}));
  Received one;
  drain("partitioned", 1, one);
  EXPECT_EQ(one.rows, std::vector<int32_t>({40, -1}));

  const auto stats = manager_->stats("partitioned");
  ASSERT_TRUE(stats.has_value());
  EXPECT_EQ(stats->totalRowsSent, 100);
  EXPECT_EQ(stats->totalPagesSent, 4);
  manager_->removeTask("partitioned");
  EXPECT_FALSE(manager_->stats("partitioned").has_value());
}

TEST_F(OutputQueueManagerTest, requestBeforeTask) {
  Received early;
  request("early", 1, early);
  EXPECT_TRUE(early.rows.empty());
  auto task = makeTask("early");
  manager_->initializeTask(task, Kind::kPartitioned, 2, 1, "");
  manager_->enqueue("early", 1, page(7, 10));
  EXPECT_EQ(early.rows, std::vector<int32_t>({7}));

  // A destination the task does not have ends at once.
  Received unknown;
  request("early", 5, unknown);
  EXPECT_EQ(unknown.rows, std::vector<int32_t>({-1}));
  manager_->removeTask("early");
}

TEST_F(OutputQueueManagerTest, earlyRequestDisconnect) {
  Received disconnected;
  request("reconnect", 0, disconnected);
  manager_->deleteResults("reconnect", 0);
  EXPECT_EQ(disconnected.rows, std::vector<int32_t>({-1}));

  Received replacement;
  request("reconnect", 0, replacement);
  EXPECT_TRUE(replacement.rows.empty());
  auto task = makeTask("reconnect");
  manager_->initializeTask(task, Kind::kPartitioned, 1, 1, "");
  manager_->enqueue("reconnect", 0, page(7, 10));
  EXPECT_EQ(replacement.rows, std::vector<int32_t>({7}));
  manager_->removeTask("reconnect");
}

// Requests for destinations that do not exist yet are refused over a limit. A
// high destination does not make the task fail when it starts.
TEST_F(OutputQueueManagerTest, earlyRequestLimit) {
  constexpr uint32_t kMaxEarly = 16'384;
  int32_t numEnds = 0;
  const auto tryRequest = [&](uint32_t destination) {
    return manager_->tryGetData(
        "limit",
        destination,
        /*allowUninitializedTask=*/true,
        [&](const std::optional<QueuedPage>& page, int64_t /*remainingBytes*/) {
          EXPECT_FALSE(page.has_value());
          ++numEnds;
        });
  };
  for (uint32_t i = 0; i < kMaxEarly; ++i) {
    ASSERT_TRUE(tryRequest(1'000'000 + i));
  }
  EXPECT_FALSE(tryRequest(0));
  EXPECT_EQ(numEnds, 0);

  manager_->initializeTask(makeTask("limit"), Kind::kPartitioned, 1, 1, "");
  EXPECT_EQ(numEnds, kMaxEarly);
  EXPECT_TRUE(tryRequest(0));
  manager_->removeTask("limit");
  EXPECT_EQ(numEnds, kMaxEarly + 1);
}

TEST_F(OutputQueueManagerTest, producerBlocksAndResumes) {
  auto task = makeTask("blocking");
  manager_->initializeTask(task, Kind::kPartitioned, 1, 1, "");
  ContinueFuture future;
  manager_->enqueue("blocking", 0, page(1, 100));
  EXPECT_FALSE(manager_->checkBlocked("blocking", &future));
  manager_->enqueue("blocking", 0, page(1, 100));
  manager_->enqueue("blocking", 0, page(1, 300));
  manager_->enqueue("blocking", 0, page(1, 600));
  ASSERT_TRUE(manager_->checkBlocked("blocking", &future));
  EXPECT_FALSE(future.isReady());

  // 1,100 bytes queued. Producers resume at 90% of the limit, 900 bytes.
  Received received;
  request("blocking", 0, received);
  EXPECT_EQ(received.lastRemainingBytes, 1'000);
  EXPECT_FALSE(future.isReady());
  request("blocking", 0, received);
  EXPECT_TRUE(future.isReady());
  EXPECT_FALSE(manager_->checkBlocked("blocking", &future));
  manager_->removeTask("blocking");
}

TEST_F(OutputQueueManagerTest, broadcastToLaterDestinations) {
  auto task = makeTask("broadcast");
  manager_->initializeTask(task, Kind::kBroadcast, 1, 1, "");
  manager_->enqueue("broadcast", 0, page(5, 10));
  manager_->enqueue("broadcast", 0, page(6, 10));
  manager_->noMoreData("broadcast");

  // More destinations may come, so a drained destination does not end yet.
  Received zero;
  drain("broadcast", 0, zero);
  EXPECT_EQ(zero.rows, std::vector<int32_t>({5, 6}));

  // A consumer can request data before its broadcast buffer is declared.
  Received one;
  request("broadcast", 1, one);
  EXPECT_TRUE(one.rows.empty());

  // A destination added later gets the pages queued before it.
  manager_->updateOutputBuffers("broadcast", 2, /*noMoreBuffers=*/true);
  EXPECT_EQ(zero.rows, std::vector<int32_t>({5, 6, -1}));
  EXPECT_EQ(one.rows, std::vector<int32_t>({5}));
  drain("broadcast", 1, one);
  EXPECT_EQ(one.rows, std::vector<int32_t>({5, 6, -1}));
  manager_->removeTask("broadcast");
}

TEST_F(OutputQueueManagerTest, broadcastCountsPagesOnce) {
  auto task = makeTask("once");
  manager_->initializeTask(task, Kind::kBroadcast, 1, 1, "");
  manager_->updateOutputBuffers("once", 3, /*noMoreBuffers=*/false);

  // A page queued for 3 destinations counts once toward the limit.
  manager_->enqueue("once", 0, page(1, 600));
  EXPECT_EQ(manager_->stats("once")->bufferedBytes, 600);
  ContinueFuture future;
  EXPECT_FALSE(manager_->checkBlocked("once", &future));
  manager_->enqueue("once", 0, page(2, 600));
  ASSERT_TRUE(manager_->checkBlocked("once", &future));

  // The bytes of a page are freed when no destination holds it.
  manager_->updateOutputBuffers("once", 3, /*noMoreBuffers=*/true);
  Received zero;
  drain("once", 0, zero);
  Received one;
  drain("once", 1, one);
  EXPECT_EQ(manager_->stats("once")->bufferedBytes, 1'200);
  EXPECT_FALSE(future.isReady());
  Received two;
  request("once", 2, two);
  EXPECT_EQ(manager_->stats("once")->bufferedBytes, 600);
  EXPECT_TRUE(future.isReady());

  manager_->noMoreData("once");
  drain("once", 2, two);
  EXPECT_EQ(two.rows, std::vector<int32_t>({1, 2, -1}));
  EXPECT_EQ(manager_->stats("once")->bufferedBytes, 0);
  manager_->removeTask("once");
}

TEST_F(OutputQueueManagerTest, broadcastHoldsPagesForLaterDestinations) {
  auto task = makeTask("held");
  manager_->initializeTask(task, Kind::kBroadcast, 1, 1, "");
  // Until no more destinations can come, a later one may need the page.
  manager_->enqueue("held", 0, page(1, 600));
  Received zero;
  drain("held", 0, zero);
  EXPECT_EQ(manager_->stats("held")->bufferedBytes, 600);
  manager_->updateOutputBuffers("held", 2, /*noMoreBuffers=*/true);
  EXPECT_EQ(manager_->stats("held")->bufferedBytes, 600);
  Received one;
  drain("held", 1, one);
  EXPECT_EQ(manager_->stats("held")->bufferedBytes, 0);
  manager_->removeTask("held");
}

TEST_F(OutputQueueManagerTest, arbitraryGoesToLeastQueued) {
  auto task = makeTask("arbitrary");
  manager_->initializeTask(task, Kind::kArbitrary, 2, 1, "");
  manager_->updateOutputBuffers("arbitrary", 2, /*noMoreBuffers=*/true);
  manager_->enqueue("arbitrary", 0, page(1, 100));
  manager_->enqueue("arbitrary", 0, page(2, 50));
  manager_->enqueue("arbitrary", 0, page(3, 10));
  manager_->noMoreData("arbitrary");
  Received zero;
  drain("arbitrary", 0, zero);
  Received one;
  drain("arbitrary", 1, one);
  EXPECT_EQ(zero.rows, std::vector<int32_t>({1, -1}));
  EXPECT_EQ(one.rows, std::vector<int32_t>({2, 3, -1}));
  manager_->removeTask("arbitrary");
}

TEST_F(OutputQueueManagerTest, deleteResultsFreesBytes) {
  auto task = makeTask("delete");
  manager_->initializeTask(task, Kind::kPartitioned, 2, 1, "");
  manager_->enqueue("delete", 0, page(1, 700));
  manager_->enqueue("delete", 1, page(1, 400));
  ContinueFuture future;
  ASSERT_TRUE(manager_->checkBlocked("delete", &future));
  manager_->deleteResults("delete", 0);
  EXPECT_TRUE(future.isReady());

  // Pages for a deleted destination are dropped.
  manager_->enqueue("delete", 0, page(1, 700));
  EXPECT_FALSE(manager_->checkBlocked("delete", &future));
  Received zero;
  request("delete", 0, zero);
  EXPECT_EQ(zero.rows, std::vector<int32_t>({-1}));
  manager_->removeTask("delete");
}

} // namespace
} // namespace facebook::velox::wave::exchange
