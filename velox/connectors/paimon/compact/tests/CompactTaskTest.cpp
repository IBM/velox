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
#include "velox/connectors/paimon/compact/CompactTask.h"

#include <cstdint>
#include <vector>

#include <folly/json.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/connectors/paimon/compact/CompactStrategy.h"
#include "velox/connectors/paimon/compact/tests/CompactionTestData.h"
#include "velox/connectors/paimon/compact/tests/RecordingRewriter.h"

namespace facebook::velox::connector::paimon::compact {
namespace {

using compaction_test::fixtures;
using compaction_test::intKeyComparator;
using compaction_test::makeFile;
using compaction_test::makeFiles;
using compaction_test::RecordingRewriter;
using compaction_test::toJson;

TEST(CompactTaskTest, matchesJava) {
  const auto comparator = intKeyComparator();
  for (const auto& testCase : fixtures("tasks")) {
    SCOPED_TRACE(testCase["name"].asString());
    const CompactUnit unit{
        .outputLevel = static_cast<int32_t>(testCase["outputLevel"].asInt()),
        .files = makeFiles(testCase["files"]),
        .fileRewrite = testCase["fileRewrite"].asBool(),
    };
    RecordingRewriter rewriter;
    const auto result = CompactTask::run(
        unit,
        static_cast<int32_t>(testCase["maxLevel"].asInt()),
        comparator,
        rewriter,
        {
            .dropDelete = testCase["dropDelete"].asBool(),
            .minFileSize = testCase["minFileSize"].asInt(),
            .forceRewriteAllFiles = testCase["forceRewriteAllFiles"].asBool(),
        });
    EXPECT_EQ(rewriter.calls(), testCase["calls"]);
    EXPECT_EQ(toJson(result), testCase["result"]);
  }
}

TEST(CompactTaskTest, unknownDeleteRowCount) {
  // makeFile() leaves the number of deletes unknown.
  const auto file = makeFile("a", 0, 100, 0, 9, 1);
  ASSERT_FALSE(file->deleteRowCount.has_value());
  const auto comparator = intKeyComparator();
  const auto callOf = [&](int32_t outputLevel, bool dropDelete) {
    RecordingRewriter rewriter;
    CompactTask::run(
        {.outputLevel = outputLevel, .files = {file}},
        /*maxLevel=*/2,
        comparator,
        rewriter,
        {.dropDelete = dropDelete});
    EXPECT_EQ(rewriter.calls().size(), 1);
    return rewriter.calls()[0]["call"].asString();
  };
  EXPECT_EQ(callOf(1, /*dropDelete=*/true), "upgrade");
  // A rewrite drops the deletes that the file may hold.
  EXPECT_EQ(callOf(2, /*dropDelete=*/true), "rewrite");
  // A rewrite would keep the deletes, so it would write the same rows.
  EXPECT_EQ(callOf(2, /*dropDelete=*/false), "upgrade");
}

TEST(CompactTaskTest, invalidArguments) {
  const auto comparator = intKeyComparator();
  const auto run = [&](int32_t outputLevel, int64_t minFileSize) {
    RecordingRewriter rewriter;
    return CompactTask::run(
        {.outputLevel = outputLevel, .files = {makeFile("a", 0, 100, 0, 9, 1)}},
        /*maxLevel=*/2,
        comparator,
        rewriter,
        {.minFileSize = minFileSize});
  };
  VELOX_ASSERT_THROW(run(-1, 0), "Paimon compaction output level is negative");
  VELOX_ASSERT_THROW(
      run(3, 0), "Paimon compaction outputs above the highest level");
  VELOX_ASSERT_THROW(run(1, -1), "Paimon compaction file size is negative");
}

} // namespace
} // namespace facebook::velox::connector::paimon::compact
