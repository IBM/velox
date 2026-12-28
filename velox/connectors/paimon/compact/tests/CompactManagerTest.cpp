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
#include "velox/connectors/paimon/compact/CompactManager.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <folly/json.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/connectors/paimon/compact/CompactRewriter.h"
#include "velox/connectors/paimon/compact/CompactStrategy.h"
#include "velox/connectors/paimon/compact/Levels.h"
#include "velox/connectors/paimon/compact/tests/CompactionTestData.h"
#include "velox/connectors/paimon/compact/tests/RecordingRewriter.h"

namespace facebook::velox::connector::paimon::compact {
namespace {

using compaction_test::fixtures;
using compaction_test::intKeyComparator;
using compaction_test::kHour;
using compaction_test::makeFile;
using compaction_test::makeFiles;
using compaction_test::makeStrategy;
using compaction_test::RecordingRewriter;
using compaction_test::toJson;

TEST(CompactManagerTest, matchesJava) {
  for (const auto& testCase : fixtures("managers")) {
    SCOPED_TRACE(testCase["name"].asString());
    auto rewriter = std::make_unique<RecordingRewriter>();
    const auto* calls = &rewriter->calls();
    CompactManager manager(
        Levels(
            makeFiles(testCase["files"]),
            static_cast<int32_t>(testCase["numLevels"].asInt()),
            intKeyComparator()),
        makeStrategy(testCase["strategy"]),
        intKeyComparator(),
        std::move(rewriter),
        {
            .compactionFileSize = 70,
            .forceRewriteAllFiles = testCase["forceRewriteAllFiles"].asBool(),
        });
    for (const auto& step : testCase["steps"]) {
      if (const auto* file = step.get_ptr("add")) {
        manager.addNewFile(makeFile(*file));
        continue;
      }
      SCOPED_TRACE(fmt::format("step {}", folly::toJson(step)));
      const auto numCalls = calls->size();
      const auto result = manager.compact(step["fullCompaction"].asBool());
      EXPECT_EQ(
          folly::dynamic::array_range(calls->begin() + numCalls, calls->end()),
          step["calls"]);
      EXPECT_EQ(
          result.has_value() ? toJson(*result) : folly::dynamic(nullptr),
          step["result"]);
      EXPECT_EQ(toJson(manager.levels().levelSortedRuns()), step["runs"]);
    }
  }
}

// Returns a manager of 'files' in 3 levels that compacts only if asked for a
// full compaction.
std::unique_ptr<CompactManager> makeFullCompactManager(
    const std::vector<DataFilePtr>& files,
    std::unique_ptr<CompactRewriter> rewriter,
    const CompactManager::Options& options) {
  return std::make_unique<CompactManager>(
      Levels(files, /*numLevels=*/3, intKeyComparator()),
      std::make_unique<UniversalCompaction>(
          /*maxSizeAmplificationPercent=*/200,
          /*sizeRatio=*/1,
          /*numRunCompactionTrigger=*/10,
          /*earlyFullCompaction=*/std::nullopt,
          /*offPeakHours=*/std::nullopt,
          [] { return kHour; }),
      intKeyComparator(),
      std::move(rewriter),
      options);
}

TEST(CompactManagerTest, forceKeepDelete) {
  for (const bool forceKeepDelete : {false, true}) {
    SCOPED_TRACE(fmt::format("forceKeepDelete {}", forceKeepDelete));
    auto rewriter = std::make_unique<RecordingRewriter>();
    const auto* calls = &rewriter->calls();
    const auto manager = makeFullCompactManager(
        {makeFile("a", 0, 100, 0, 9, 1), makeFile("b", 0, 100, 0, 9, 2)},
        std::move(rewriter),
        {.forceKeepDelete = forceKeepDelete});
    ASSERT_TRUE(manager->compact(/*fullCompaction=*/true).has_value());
    // The output is the oldest data of the bucket.
    ASSERT_EQ(calls->size(), 1);
    EXPECT_EQ((*calls)[0]["outputLevel"], 2);
    EXPECT_EQ((*calls)[0]["dropDelete"], !forceKeepDelete);
  }
}

TEST(CompactManagerTest, dropDeleteOnlyFromOldestData) {
  // Returns the output level of the compaction of 'files' and whether it drops
  // deletes.
  const auto compact = [](const std::vector<DataFilePtr>& files) {
    auto rewriter = std::make_unique<RecordingRewriter>();
    const auto* calls = &rewriter->calls();
    CompactManager manager(
        Levels(files, /*numLevels=*/4, intKeyComparator()),
        std::make_unique<UniversalCompaction>(
            /*maxSizeAmplificationPercent=*/200,
            /*sizeRatio=*/1,
            /*numRunCompactionTrigger=*/2,
            /*earlyFullCompaction=*/std::nullopt,
            /*offPeakHours=*/std::nullopt,
            [] { return kHour; }),
        intKeyComparator(),
        std::move(rewriter),
        {});
    EXPECT_TRUE(manager.compact(/*fullCompaction=*/false).has_value());
    EXPECT_EQ(calls->size(), 1);
    const auto& call = (*calls)[0];
    return std::make_pair(
        call["outputLevel"].asInt(), call["dropDelete"].asBool());
  };
  const auto newerFile = makeFile("a", 0, 100, 0, 9, 3);
  const auto olderFile = makeFile("b", 0, 100, 0, 9, 2);
  // Only level 0 has files. The compaction picks them all, so it outputs to the
  // highest level rather than to level 1.
  EXPECT_EQ(compact({newerFile, olderFile}), std::make_pair(int64_t{3}, true));
  // The compaction also picks the file of the highest level, its output level.
  EXPECT_EQ(
      compact({newerFile, olderFile, makeFile("c", 3, 50, 0, 9, 1)}),
      std::make_pair(int64_t{3}, true));
  // The compaction leaves an older and much larger file in the highest level.
  EXPECT_EQ(
      compact({newerFile, olderFile, makeFile("c", 3, 10'000, 0, 9, 1)}),
      std::make_pair(int64_t{2}, false));
}

TEST(CompactManagerTest, addNewFileToItsLevel) {
  const auto manager = makeFullCompactManager(
      {makeFile("a", 2, 100, 0, 9, 1)},
      std::make_unique<RecordingRewriter>(),
      {});
  manager->addNewFile(makeFile("b", 0, 100, 0, 9, 3));
  manager->addNewFile(makeFile("c", 1, 100, 0, 9, 2));
  manager->addNewFile(makeFile("d", 2, 100, 10, 19, 1));
  const folly::dynamic expected = folly::dynamic::array(
      folly::dynamic::object("level", 0)("files", folly::dynamic::array("b")),
      folly::dynamic::object("level", 1)("files", folly::dynamic::array("c")),
      folly::dynamic::object("level", 2)(
          "files", folly::dynamic::array("a", "d")));
  EXPECT_EQ(toJson(manager->levels().levelSortedRuns()), expected);
}

} // namespace
} // namespace facebook::velox::connector::paimon::compact
