/*
 * Copyright (c) Facebook, Inc. and its affiliates.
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

#include <folly/ScopeGuard.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <gtest/gtest.h>

#include "velox/common/file/File.h"
#include "velox/common/memory/SharedArbitrator.h"
#include "velox/core/PlanNode.h"
#include "velox/core/QueryCtx.h"
#include "velox/dwio/common/FileSink.h"
#include "velox/dwio/common/WriterFactory.h"
#include "velox/dwio/text/RegisterTextWriter.h"
#include "velox/dwio/text/writer/TextWriter.h"
#include "velox/exec/Driver.h"
#include "velox/exec/MemoryReclaimer.h"
#include "velox/exec/Task.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::text {
namespace {

class TextWriterArbitrationTest : public testing::Test,
                                  public velox::test::VectorTestBase {
 protected:
  static void SetUpTestSuite() {
    registerTextWriterFactory();
    memory::SharedArbitrator::registerFactory();

    memory::MemoryManager::Options options;
    options.arbitratorKind = "SHARED";
    options.arbitrationStateCheckCb = exec::memoryArbitrationStateCheck;
    // Start every root pool with no capacity so that the writer's first
    // allocation grows its capacity through the arbitrator.
    options.extraArbitratorConfigs = {
        {std::string(
             memory::SharedArbitrator::ExtraConfig::kMemoryPoolInitialCapacity),
         "0B"},
    };
    memory::MemoryManager::testingSetInstance(options);
  }

  static void TearDownTestSuite() {
    unregisterTextWriterFactory();
    memory::SharedArbitrator::unregisterFactory();
  }

  // Creates, writes and closes a text writer whose parent pool is 'pool', with
  // the writer memory reclaimer factory HiveDataSink installs, and returns the
  // written text.
  std::string writeText(const RowVectorPtr& input, memory::MemoryPool& pool) {
    auto options = std::make_shared<text::WriterOptions>();
    options->schema = asRowType(input->type());
    options->memoryPool = &pool;
    options->memoryReclaimerFactory = []() {
      return exec::MemoryReclaimer::create();
    };

    std::string output;
    auto writer = dwio::common::getWriterFactory(dwio::common::FileFormat::TEXT)
                      ->createWriter(
                          std::make_unique<dwio::common::WriteFileSink>(
                              std::make_unique<InMemoryWriteFile>(&output),
                              "<in-memory>"),
                          options);
    // A writer destroyed with rows still buffered fails a check in its
    // destructor, so abort it before the exception leaves this scope.
    try {
      writer->write(input);
      writer->close();
    } catch (const std::exception&) {
      writer->abort();
      throw;
    }
    return output;
  }

  // Runs writeText() from a driver thread, the way TableWrite does.
  std::string writeUnderDriverContext(const RowVectorPtr& input) {
    const auto writerRootPool = memory::memoryManager()->addRootPool(
        "text_writer_root", kWriterCapacity, exec::MemoryReclaimer::create());

    auto driverExecutor = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    core::PlanFragment planFragment;
    planFragment.planNode = std::make_shared<core::ValuesNode>(
        core::PlanNodeId{"0"}, std::vector<RowVectorPtr>{input});
    auto task = exec::Task::create(
        "text_writer_arbitration",
        std::move(planFragment),
        0,
        core::QueryCtx::create(driverExecutor.get()),
        exec::Task::ExecutionMode::kParallel);
    auto driver = exec::Driver::testingCreate(
        std::make_unique<exec::DriverCtx>(task, 0, 0, 0, 0));
    task->testingIncrementThreads();
    driver->state().setThread();
    SCOPE_EXIT {
      task->leave(driver->state(), std::function<void(exec::StopReason)>{});
    };

    exec::ScopedDriverThreadContext scopedDriverThreadContext{
        driver->driverCtx()};
    return writeText(input, *writerRootPool);
  }

  static constexpr uint64_t kWriterCapacity = 8 << 20;
};

TEST_F(TextWriterArbitrationTest, growCapacityFromDriverThread) {
  const auto input = makeRowVector({makeFlatVector<int64_t>({1, 2, 3})});
  const auto numRequestsBefore =
      memory::memoryManager()->arbitrator()->stats().numRequests;
  EXPECT_EQ(writeUnderDriverContext(input), "1\n2\n3\n");
  EXPECT_GT(
      memory::memoryManager()->arbitrator()->stats().numRequests,
      numRequestsBefore);
}

// HiveDataSink leaves the writer pool without a reclaimer when its connector
// pool has none, but still passes a reclaimer factory to the writer.
TEST_F(TextWriterArbitrationTest, parentPoolWithoutReclaimer) {
  const auto input = makeRowVector({makeFlatVector<int64_t>({1, 2, 3})});
  const auto writerRootPool = memory::memoryManager()->addRootPool(
      "text_writer_root_without_reclaimer", kWriterCapacity);
  EXPECT_EQ(writeText(input, *writerRootPool), "1\n2\n3\n");
}

} // namespace
} // namespace facebook::velox::text
