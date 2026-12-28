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
#include "velox/connectors/paimon/compact/IntervalPartition.h"

#include <string>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/connectors/paimon/compact/tests/CompactionTestData.h"

namespace facebook::velox::connector::paimon::compact {
namespace {

using compaction_test::fixtures;
using compaction_test::intKeyComparator;
using compaction_test::makeFiles;

TEST(IntervalPartitionTest, intervalPartitionsMatchJava) {
  const auto comparator = intKeyComparator();
  for (const auto& testCase : fixtures("intervalPartitions")) {
    SCOPED_TRACE(testCase["name"].asString());
    const auto sections =
        partitionIntervals(makeFiles(testCase["files"]), comparator);
    const auto& expectedSections = testCase["sections"];
    ASSERT_EQ(sections.size(), expectedSections.size());
    // Paimon Java and Velox may add a file to different runs that end at the
    // same key, so compares the files and the number of runs of each section.
    for (size_t i = 0; i < sections.size(); ++i) {
      std::vector<std::string> names;
      for (const auto& run : sections[i]) {
        run.validate(comparator);
        for (const auto& file : run.files()) {
          names.emplace_back(file->fileName);
        }
      }
      std::vector<std::string> expectedNames;
      for (const auto& run : expectedSections[i]) {
        for (const auto& name : run) {
          expectedNames.emplace_back(name.asString());
        }
      }
      EXPECT_THAT(names, testing::UnorderedElementsAreArray(expectedNames));
      EXPECT_EQ(sections[i].size(), expectedSections[i].size());
    }
  }
}

} // namespace
} // namespace facebook::velox::connector::paimon::compact
