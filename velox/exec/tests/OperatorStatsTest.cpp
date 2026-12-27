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

#include "velox/exec/OperatorStats.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/common/memory/Memory.h"

namespace facebook::velox::exec {
namespace {

class OperatorStatsTest : public testing::Test {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }
};

TEST_F(OperatorStatsTest, memoryStatsFromPool) {
  auto rootPool = memory::memoryManager()->addRootPool();
  auto pool = rootPool->addLeafChild("leaf");
  void* buffer = pool->allocate(2L << 20);
  pool->free(buffer, 2L << 20);

  const auto stats = MemoryStats::fromPool(pool.get());
  ASSERT_EQ(stats.userMemoryReservation, 0);
  ASSERT_EQ(stats.systemMemoryReservation, 0);
  ASSERT_EQ(stats.peakUserMemoryReservation, 2L << 20);
  ASSERT_EQ(stats.peakSystemMemoryReservation, 0);
  ASSERT_EQ(stats.numMemoryAllocations, 1);
}

TEST_F(OperatorStatsTest, cpuTime) {
  OperatorStats stats;
  stats.isBlockedTiming = {.count = 1, .wallNanos = 10, .cpuNanos = 1};
  stats.addInputTiming = {.count = 2, .wallNanos = 20, .cpuNanos = 2};
  stats.getOutputTiming = {.count = 3, .wallNanos = 30, .cpuNanos = 3};
  stats.finishTiming = {.count = 4, .wallNanos = 40, .cpuNanos = 4};
  stats.backgroundTiming = {.count = 5, .wallNanos = 50, .cpuNanos = 5};

  EXPECT_EQ(
      stats.driverTiming(),
      (CpuWallTiming{.count = 10, .wallNanos = 100, .cpuNanos = 10}));
  EXPECT_EQ(
      stats.totalTiming(),
      (CpuWallTiming{.count = 15, .wallNanos = 150, .cpuNanos = 15}));
}

TEST_F(OperatorStatsTest, dynamicFilterStats) {
  DynamicFilterStats stats;
  ASSERT_TRUE(stats.empty());

  stats.add({.producerNodeIds = {"a", "b"}});
  stats.add({.producerNodeIds = {"b", "c"}});
  ASSERT_THAT(
      stats.producerNodeIds, testing::UnorderedElementsAre("a", "b", "c"));

  stats.clear();
  ASSERT_TRUE(stats.empty());
}

} // namespace
} // namespace facebook::velox::exec
