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
#include "velox/connectors/paimon/compact/CompactionResult.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/connectors/paimon/compact/tests/CompactionTestData.h"

namespace facebook::velox::connector::paimon::compact {
namespace {

using compaction_test::makeFile;

TEST(CompactionResultTest, merge) {
  const auto removedFile = makeFile("a", 0, 100, 0, 9, 1);
  const auto addedFile = makeFile("b", 0, 100, 0, 9, 2);
  const auto otherRemovedFile = makeFile("c", 1, 100, 0, 9, 3);
  const auto otherAddedFile = makeFile("d", 1, 100, 0, 9, 4);
  const auto changelogFile = makeFile("e", 1, 100, 0, 9, 5);
  CompactionResult result{
      .filesToRemove = {removedFile}, .filesToAdd = {addedFile}};
  result.merge({
      .filesToRemove = {otherRemovedFile},
      .filesToAdd = {otherAddedFile},
      .changelog = {changelogFile},
  });
  EXPECT_THAT(
      result.filesToRemove,
      testing::ElementsAre(removedFile, otherRemovedFile));
  EXPECT_THAT(
      result.filesToAdd, testing::ElementsAre(addedFile, otherAddedFile));
  EXPECT_THAT(result.changelog, testing::ElementsAre(changelogFile));
}

} // namespace
} // namespace facebook::velox::connector::paimon::compact
