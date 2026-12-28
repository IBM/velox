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
#include "velox/connectors/paimon/compact/CompactRewriter.h"

#include <cstdint>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/common/base/Exceptions.h"
#include "velox/connectors/paimon/PaimonCommitMessage.h"
#include "velox/connectors/paimon/compact/Levels.h"
#include "velox/connectors/paimon/compact/tests/CompactionTestData.h"

namespace facebook::velox::connector::paimon::compact {
namespace {

using compaction_test::makeFile;

// Uses the default upgrade().
class UpgradeOnlyRewriter : public CompactRewriter {
 public:
  CompactionResult rewrite(
      int32_t /*outputLevel*/,
      bool /*dropDelete*/,
      const std::vector<std::vector<SortedRun>>& /*sections*/) override {
    VELOX_UNREACHABLE();
  }
};

TEST(CompactRewriterTest, upgradeFile) {
  const auto file = makeFile("a", 0, 100, 0, 9, 1);
  const auto upgraded = upgradeFile(file, 3);
  auto expected = *file;
  expected.level = 3;
  EXPECT_EQ(*upgraded, expected);
  // Other holders of the file still see it in its old level.
  EXPECT_EQ(file->level, 0);
}

TEST(CompactRewriterTest, defaultUpgrade) {
  const auto file = makeFile("a", 1, 100, 0, 9, 1);
  UpgradeOnlyRewriter rewriter;
  const auto result = rewriter.upgrade(/*outputLevel=*/2, file);
  EXPECT_THAT(result.filesToRemove, testing::ElementsAre(file));
  auto expected = *file;
  expected.level = 2;
  EXPECT_THAT(
      result.filesToAdd, testing::ElementsAre(testing::Pointee(expected)));
  EXPECT_THAT(result.changelog, testing::IsEmpty());
}

} // namespace
} // namespace facebook::velox::connector::paimon::compact
