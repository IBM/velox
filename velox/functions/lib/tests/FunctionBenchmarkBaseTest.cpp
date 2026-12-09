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

#include "velox/functions/lib/benchmarks/FunctionBenchmarkBase.h"

#include <gtest/gtest.h>

namespace facebook::velox::functions::test {
namespace {

class FunctionBenchmarkBaseTest : public testing::Test {
 protected:
  static void SetUpTestSuite() {
    memory::MemoryManager::testingSetInstance({});
  }
};

// Exposes the query config so the test can read what the setters stored.
class Benchmark : public FunctionBenchmarkBase {
 public:
  const core::QueryConfig& queryConfig() const {
    return queryCtx_->queryConfig();
  }
};

// Each setter keeps the properties set before it.
TEST_F(FunctionBenchmarkBaseTest, configSetters) {
  Benchmark benchmark;
  benchmark.setTimezone("America/Los_Angeles");
  benchmark.setAdjustTimestampToTimezone("true");
  benchmark.setQueryConfig(core::QueryConfig::kLegacyCast, "true");

  EXPECT_EQ(benchmark.queryConfig().sessionTimezone(), "America/Los_Angeles");
  EXPECT_TRUE(benchmark.queryConfig().adjustTimestampToTimezone());
  EXPECT_TRUE(benchmark.queryConfig().isLegacyCast());
}

} // namespace
} // namespace facebook::velox::functions::test
