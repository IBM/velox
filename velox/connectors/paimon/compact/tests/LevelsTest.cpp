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
#include "velox/connectors/paimon/compact/Levels.h"

#include <algorithm>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/connectors/paimon/compact/tests/CompactionTestData.h"

namespace facebook::velox::connector::paimon::compact {
namespace {

using compaction_test::fileNames;
using compaction_test::fixtures;
using compaction_test::intKeyComparator;
using compaction_test::makeFile;
using compaction_test::makeFiles;
using compaction_test::toJson;

// Returns what the fixtures hold about the state of 'levels'.
folly::dynamic toJson(const Levels& levels) {
  return folly::dynamic::object("numberOfLevels", levels.numLevels())(
      "maxLevel", levels.maxLevel())(
      "numberOfSortedRuns", levels.numSortedRuns())(
      "nonEmptyHighestLevel", levels.nonEmptyHighestLevel())(
      "totalFileSize", levels.totalFileSize())(
      "runs", toJson(levels.levelSortedRuns()));
}

// Returns the state of levels in 'json', a case of the fixtures.
folly::dynamic levelsState(const folly::dynamic& json) {
  folly::dynamic state = folly::dynamic::object;
  for (const auto* key :
       {"numberOfLevels",
        "maxLevel",
        "numberOfSortedRuns",
        "nonEmptyHighestLevel",
        "totalFileSize",
        "runs"}) {
    state[key] = json[key];
  }
  return state;
}

TEST(LevelsTest, levelsMatchJava) {
  for (const auto& testCase : fixtures("levels")) {
    SCOPED_TRACE(testCase["name"].asString());
    const auto files = makeFiles(testCase["files"]);
    Levels levels(
        files,
        static_cast<int32_t>(testCase["numLevels"].asInt()),
        intKeyComparator());
    EXPECT_EQ(toJson(levels), levelsState(testCase));
    EXPECT_EQ(fileNames(levels.allFiles()), [&] {
      folly::dynamic names = folly::dynamic::array;
      for (const auto& run : testCase["runs"]) {
        for (const auto& name : run["files"]) {
          names.push_back(name);
        }
      }
      return names;
    }());
    if (testCase.count("before") == 0) {
      continue;
    }
    std::vector<DataFilePtr> before;
    for (const auto& name : testCase["before"]) {
      before.emplace_back(
          *std::find_if(files.begin(), files.end(), [&](const auto& file) {
            return file->fileName == name.asString();
          }));
    }
    levels.update(before, makeFiles(testCase["after"]));
    EXPECT_EQ(toJson(levels), levelsState(testCase["updated"]));
  }
}

TEST(LevelsTest, addLevel0File) {
  Levels levels(
      {makeFile("old", 0, 10, 0, 9, 1), makeFile("level1", 1, 10, 0, 9, 0)},
      3,
      intKeyComparator());
  const auto newest = makeFile("new", 0, 10, 0, 9, 2);
  levels.addLevel0File(newest);
  EXPECT_EQ(toJson(levels.levelSortedRuns()), folly::parseJson(R"([
        {"level": 0, "files": ["new"]},
        {"level": 0, "files": ["old"]},
        {"level": 1, "files": ["level1"]}
      ])"));
  EXPECT_EQ(
      fileNames(levels.runOfLevel(1).files()), folly::dynamic::array("level1"));
  VELOX_ASSERT_THROW(
      levels.addLevel0File(newest),
      "Paimon data file is in level 0 twice: new");
  VELOX_ASSERT_THROW(levels.runOfLevel(0), "Level 0 has no single sorted run");
}

TEST(LevelsTest, level0FileNameTieBreaker) {
  const auto first = makeFile("a", 0, 10, 0, 9, 1);
  const auto second = makeFile("b", 0, 10, 0, 9, 1);
  const Levels levels({second, first}, 2, intKeyComparator());
  EXPECT_THAT(levels.allFiles(), testing::ElementsAre(first, second));
}

TEST(LevelsTest, invalidLevels) {
  VELOX_ASSERT_THROW(
      Levels(
          {makeFile("a", 1, 10, 0, 5, 0), makeFile("b", 1, 10, 5, 9, 0)},
          3,
          intKeyComparator()),
      "Key ranges of Paimon data files of a sorted run overlap: a, b");
  VELOX_ASSERT_THROW(
      Levels({}, 1, intKeyComparator()),
      "Paimon tables must have at least 2 levels");
  Levels levels({}, 3, intKeyComparator());
  VELOX_ASSERT_THROW(
      levels.update({}, {makeFile("a", 3, 10, 0, 9, 0)}),
      "Level of a Paimon data file is above the highest level: a");
}

TEST(LevelsTest, sortedRun) {
  const auto lower = makeFile("lower", 1, 11, 0, 4, 0);
  const auto upper = makeFile("upper", 1, 29, 5, 9, 0);
  const auto run = SortedRun::fromUnsorted({upper, lower}, intKeyComparator());
  EXPECT_THAT(run.files(), testing::ElementsAre(lower, upper));
  EXPECT_EQ(run.totalSize(), 40);
}

} // namespace
} // namespace facebook::velox::connector::paimon::compact
