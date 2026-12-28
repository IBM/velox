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
#include "velox/connectors/paimon/compact/CompactStrategy.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/connectors/paimon/compact/Levels.h"
#include "velox/connectors/paimon/compact/tests/CompactionTestData.h"

namespace facebook::velox::connector::paimon::compact {
namespace {

using compaction_test::fileNames;
using compaction_test::fixtures;
using compaction_test::intKeyComparator;
using compaction_test::kHour;
using compaction_test::kNowMs;
using compaction_test::makeFile;
using compaction_test::makeFiles;
using compaction_test::makeStrategy;

// Returns 'unit' as the fixtures hold it.
folly::dynamic toJson(const std::optional<CompactUnit>& unit) {
  if (!unit.has_value()) {
    return nullptr;
  }
  return folly::dynamic::object("outputLevel", unit->outputLevel)(
      "files", fileNames(unit->files))("fileRewrite", unit->fileRewrite);
}

TEST(CompactStrategyTest, picksMatchJava) {
  for (const auto& testCase : fixtures("picks")) {
    SCOPED_TRACE(testCase["name"].asString());
    const Levels levels(
        makeFiles(testCase["files"]),
        static_cast<int32_t>(testCase["numLevels"].asInt()),
        intKeyComparator());
    const auto strategy = makeStrategy(testCase["strategy"]);
    folly::dynamic units = folly::dynamic::array;
    for (size_t i = 0; i < testCase["units"].size(); ++i) {
      units.push_back(
          toJson(strategy->pick(levels.numLevels(), levels.levelSortedRuns())));
    }
    EXPECT_EQ(units, testCase["units"]);
  }
}

TEST(CompactStrategyTest, earlyFullCompactionInterval) {
  int64_t nowMs{0};
  UniversalCompaction compaction(
      /*maxSizeAmplificationPercent=*/200,
      /*sizeRatio=*/1,
      /*numRunCompactionTrigger=*/2,
      EarlyFullCompaction(
          /*fullCompactionIntervalMs=*/1'000,
          /*totalSizeThreshold=*/std::nullopt,
          /*incrementalSizeThreshold=*/std::nullopt,
          [&] { return nowMs; }),
      /*offPeakHours=*/std::nullopt,
      [] { return kHour; });
  // Runs that only a full compaction by interval compacts.
  const Levels small(
      {makeFile("a", 0, 1, 0, 9, 1), makeFile("b", 2, 1'000, 0, 9, 0)},
      3,
      intKeyComparator());
  // Runs that size amplification compacts.
  const Levels amplified(
      {makeFile("c", 0, 20, 0, 9, 2),
       makeFile("d", 0, 20, 0, 9, 1),
       makeFile("e", 2, 10, 0, 9, 0)},
      3,
      intKeyComparator());
  const auto pick = [&](const Levels& levels) {
    return toJson(compaction.pick(3, levels.levelSortedRuns()));
  };
  const auto fullCompaction =
      [](const folly::dynamic& files) -> folly::dynamic {
    return folly::dynamic::object("outputLevel", 2)("files", files)(
        "fileRewrite", false);
  };

  EXPECT_EQ(pick(Levels({}, 3, intKeyComparator())), nullptr);
  // An empty bucket did not start the timer for the first full compaction.
  EXPECT_EQ(pick(small), fullCompaction(folly::dynamic::array("a", "b")));
  nowMs = 500;
  // A compaction for size amplification is full and restarts the interval.
  EXPECT_EQ(
      pick(amplified), fullCompaction(folly::dynamic::array("c", "d", "e")));
  nowMs = 1'500;
  EXPECT_EQ(pick(small), nullptr);
  nowMs = 1'501;
  EXPECT_EQ(pick(small), fullCompaction(folly::dynamic::array("a", "b")));
}

TEST(CompactStrategyTest, totalSizeThresholdSkipsEmptyBucket) {
  EarlyFullCompaction compaction(
      /*fullCompactionIntervalMs=*/std::nullopt,
      /*totalSizeThreshold=*/1,
      /*incrementalSizeThreshold=*/std::nullopt,
      [] { return kNowMs; });
  EXPECT_FALSE(compaction.tryFullCompact(/*numLevels=*/3, {}).has_value());
}

TEST(CompactStrategyTest, invalidLevels) {
  const Levels levels(
      {makeFile("a", 0, 100, 0, 9, 2), makeFile("b", 2, 100, 0, 9, 1)},
      /*numLevels=*/3,
      intKeyComparator());
  const auto runs = levels.levelSortedRuns();
  EXPECT_TRUE(
      CompactStrategy::pickFullCompaction(
          /*numLevels=*/3, runs, /*forceRewriteAllFiles=*/false)
          .has_value());
  VELOX_ASSERT_THROW(
      CompactStrategy::pickFullCompaction(
          /*numLevels=*/2, runs, /*forceRewriteAllFiles=*/false),
      "Paimon sorted run is above the highest level");
  VELOX_ASSERT_THROW(
      CompactStrategy::pickFullCompaction(
          /*numLevels=*/1, runs, /*forceRewriteAllFiles=*/false),
      "Paimon tables must have at least 2 levels");
}

TEST(CompactStrategyTest, offPeakHours) {
  EXPECT_FALSE(OffPeakHours::create(-1, 5, 10).has_value());
  EXPECT_FALSE(OffPeakHours::create(5, -1, 10).has_value());
  EXPECT_FALSE(OffPeakHours::create(5, 5, 10).has_value());
  // Returns the hours of the day in which 'hours' add their ratio.
  const auto offPeak = [](const std::optional<OffPeakHours>& hours) {
    std::vector<int32_t> offPeakHours;
    for (int32_t hour = 0; hour < 24; ++hour) {
      if (hours->nextRunCompactionSizeRatioAdjustment(hour) == 10) {
        offPeakHours.emplace_back(hour);
      } else {
        EXPECT_EQ(hours->nextRunCompactionSizeRatioAdjustment(hour), 0);
      }
    }
    return offPeakHours;
  };
  EXPECT_THAT(
      offPeak(OffPeakHours::create(2, 5, 10)), testing::ElementsAre(2, 3, 4));
  // Off-peak hours that wrap around midnight.
  EXPECT_THAT(
      offPeak(OffPeakHours::create(22, 2, 10)),
      testing::ElementsAre(0, 1, 22, 23));
}

TEST(CompactStrategyTest, fullCompactionsMatchJava) {
  for (const auto& testCase : fixtures("fullCompactions")) {
    SCOPED_TRACE(testCase["name"].asString());
    const Levels levels(
        makeFiles(testCase["files"]),
        static_cast<int32_t>(testCase["numLevels"].asInt()),
        intKeyComparator());
    EXPECT_EQ(
        toJson(
            CompactStrategy::pickFullCompaction(
                levels.numLevels(),
                levels.levelSortedRuns(),
                testCase["forceRewriteAllFiles"].asBool())),
        testCase["unit"]);
  }
}

} // namespace
} // namespace facebook::velox::connector::paimon::compact
