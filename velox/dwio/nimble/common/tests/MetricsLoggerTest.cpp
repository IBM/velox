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

#include <cstdint>

#include "velox/dwio/nimble/common/MetricsLogger.h"

namespace facebook::nimble::test {

// --- StripeLoadMetrics::serialize ---

TEST(MetricsLoggerTest, stripeLoadMetricsSerialize) {
  StripeLoadMetrics metrics{
      .stripeIndex = 3,
      .rowsInStripe = 1000,
      .streamCount = 5,
      .totalStreamSize = 4096,
      .cpuUsec = 100,
      .wallTimeUsec = 200,
  };

  auto obj = metrics.serialize();
  EXPECT_EQ(obj["stripeIndex"].asInt(), 3);
  EXPECT_EQ(obj["rowsInStripe"].asInt(), 1000);
  EXPECT_EQ(obj["streamCount"].asInt(), 5);
  EXPECT_EQ(obj["totalStreamSize"].asInt(), 4096);
}

TEST(MetricsLoggerTest, stripeLoadMetricsSerializeDefaults) {
  StripeLoadMetrics metrics{
      .stripeIndex = 0,
      .rowsInStripe = 0,
      .cpuUsec = 0,
      .wallTimeUsec = 0,
  };

  auto obj = metrics.serialize();
  EXPECT_EQ(obj["streamCount"].asInt(), 0);
  EXPECT_EQ(obj["totalStreamSize"].asInt(), 0);
}

// --- StripeFlushMetrics::serialize ---

TEST(MetricsLoggerTest, stripeFlushMetricsSerialize) {
  StripeFlushMetrics metrics{
      .inputSize = 50000,
      .rowCount = 10000,
      .stripeSize = 30000,
      .trackedMemory = 65536,
      .flushCpuUsec = 500,
      .flushWallTimeUsec = 600,
  };

  auto obj = metrics.serialize();
  EXPECT_EQ(obj["inputSize"].asInt(), 50000);
  EXPECT_EQ(obj["rowCount"].asInt(), 10000);
  EXPECT_EQ(obj["stripeSize"].asInt(), 30000);
  EXPECT_EQ(obj["trackedMemory"].asInt(), 65536);
}

// --- FileCloseMetrics::serialize ---

TEST(MetricsLoggerTest, fileCloseMetricsSerialize) {
  FileCloseMetrics metrics{
      .rowCount = 100000,
      .inputSize = 500000,
      .stripeCount = 5,
      .fileSize = 300000,
      .encodingCpuNs = 2000000,
      .encodingWallNs = 3000000,
  };

  auto obj = metrics.serialize();
  EXPECT_EQ(obj["rowCount"].asInt(), 100000);
  EXPECT_EQ(obj["inputSize"].asInt(), 500000);
  EXPECT_EQ(obj["stripeCount"].asInt(), 5);
  EXPECT_EQ(obj["fileSize"].asInt(), 300000);
  EXPECT_EQ(obj["encodingCpuNs"].asInt(), 2000000);
  EXPECT_EQ(obj["encodingWallNs"].asInt(), 3000000);
}

// --- FileOpenMetrics::serialize ---

TEST(MetricsLoggerTest, fileOpenMetricsSerialize) {
  FileOpenMetrics metrics;
  metrics.readerBuildTime = "2026-12-17T00:00:00Z";
  metrics.readerPackage = "presto_cpp";
  metrics.readerCapabilities = 0x5;
  metrics.readerRevision = "abc123";

  auto obj = metrics.serialize();
  EXPECT_EQ(obj["reader_build_time"].asString(), "2026-12-17T00:00:00Z");
  EXPECT_EQ(obj["reader_package"].asString(), "presto_cpp");
  EXPECT_EQ(obj["reader_capabilities"].asInt(), 5);
  EXPECT_EQ(obj["reader_revision"].asString(), "abc123");
}

TEST(MetricsLoggerTest, fileOpenMetricsDefaults) {
  FileOpenMetrics metrics;
  EXPECT_EQ(metrics.readerCapabilities, FileOpenMetrics::kCurrentCapabilities);
  auto obj = metrics.serialize();
  EXPECT_TRUE(obj["reader_build_time"].asString().empty());
  EXPECT_TRUE(obj["reader_package"].asString().empty());
  EXPECT_EQ(
      obj["reader_capabilities"].asInt(),
      static_cast<int64_t>(FileOpenMetrics::kCurrentCapabilities));
  EXPECT_TRUE(obj["reader_revision"].asString().empty());
}

// --- LoggingScope ---

TEST(MetricsLoggerTest, loggingScopeNullInitially) {
  // Without any LoggingScope, getLogger should return nullptr
  EXPECT_EQ(LoggingScope::getLogger(), nullptr);
}

TEST(MetricsLoggerTest, loggingScopeSetAndClear) {
  MetricsLogger logger;
  {
    LoggingScope scope(logger);
    EXPECT_EQ(LoggingScope::getLogger(), &logger);
  }
  // After scope destruction, logger should be null again
  EXPECT_EQ(LoggingScope::getLogger(), nullptr);
}

TEST(MetricsLoggerTest, loggingScopeNestedScopes) {
  MetricsLogger logger1;
  MetricsLogger logger2;
  {
    LoggingScope scope1(logger1);
    EXPECT_EQ(LoggingScope::getLogger(), &logger1);
    {
      LoggingScope scope2(logger2);
      EXPECT_EQ(LoggingScope::getLogger(), &logger2);
    }
    // After inner scope destruction, logger is null (not restored to logger1)
    EXPECT_EQ(LoggingScope::getLogger(), nullptr);
  }
}

// --- Default MetricsLogger virtual methods are safe no-ops ---

TEST(MetricsLoggerTest, defaultMethodsAreNoOps) {
  MetricsLogger logger;
  // These should all execute without error
  logger.logException(LogOperation::Write, "test error");
  logger.logStripeLoad(StripeLoadMetrics{});
  logger.logStripeFlush(StripeFlushMetrics{});
  logger.logFileClose(FileCloseMetrics{});
  logger.logFileOpen(FileOpenMetrics{});
  logger.logCompressionContext("test context");
}

} // namespace facebook::nimble::test
