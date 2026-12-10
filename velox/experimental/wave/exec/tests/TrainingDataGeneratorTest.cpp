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

#include "velox/experimental/wave/exec/tests/TrainingDataGenerator.h"

#include <gtest/gtest.h>
#include <set>

#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::wave::test {
namespace {

class TrainingDataGeneratorTest : public testing::Test,
                                  public velox::test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  static constexpr int32_t kNumRows{1'000};

  RowVectorPtr makeRows(const std::vector<ColumnGroup>& groups) {
    TrainingDataConfig config;
    config.groups = groups;
    return makeTrainingDataRows(config, kNumRows, 1, pool());
  }

  static const ArrayVectorBase& listColumn(
      const RowVectorPtr& rows,
      const std::string& name) {
    return *rows->childAt(name)->asChecked<ArrayVectorBase>();
  }

  // Returns the mean size of the lists in the present rows of 'name'.
  static double meanLength(const RowVectorPtr& rows, const std::string& name) {
    const auto& lists = listColumn(rows, name);
    int64_t numElements{0};
    int32_t numPresent{0};
    for (auto row = 0; row < lists.size(); ++row) {
      if (!lists.isNullAt(row)) {
        numElements += lists.sizeAt(row);
        ++numPresent;
      }
    }
    return static_cast<double>(numElements) / std::max(1, numPresent);
  }

  // Expects the columns in 'names' to be null and to have list sizes in the
  // same rows.
  static void expectSameLengths(
      const RowVectorPtr& rows,
      const std::vector<std::string>& names) {
    const auto& first = listColumn(rows, names[0]);
    for (auto i = 1; i < names.size(); ++i) {
      const auto& other = listColumn(rows, names[i]);
      for (auto row = 0; row < first.size(); ++row) {
        ASSERT_EQ(first.isNullAt(row), other.isNullAt(row))
            << names[i] << " row " << row;
        ASSERT_EQ(first.sizeAt(row), other.sizeAt(row))
            << names[i] << " row " << row;
      }
    }
  }
};

// Returns a group of 'count' parallel list columns 'name'<n> of 'kind' with
// lists of 'meanLength' and ids from 'vocabulary'.
ColumnGroup parallelLists(
    std::string name,
    ColumnKind kind,
    int32_t count,
    double meanLength,
    LogRange vocabulary) {
  ColumnGroup group;
  group.name = std::move(name);
  group.kind = kind;
  group.count = count;
  group.parallelColumns = count;
  group.cardinality = {100, 100};
  group.meanLength = {meanLength, meanLength};
  group.lengthSigma = 0.1;
  group.maxLength = 3'000;
  group.vocabulary = vocabulary;
  group.ids.kind = IdKind::kSmall;
  return group;
}

TEST_F(TrainingDataGeneratorTest, listLengths) {
  // Float lists have no vocabulary, and the ids of id lists may repeat, so
  // neither is limited by a vocabulary.
  const auto rows = makeRows({
      parallelLists("f", ColumnKind::kFloatList, 3, 5.5, {1, 1}),
      parallelLists("l", ColumnKind::kIdList, 3, 2'800, {4, 4}),
  });
  EXPECT_NEAR(meanLength(rows, "f0"), 5.5, 0.3);
  EXPECT_NEAR(meanLength(rows, "l0"), 2'800, 50);
  expectSameLengths(rows, {"f0", "f1", "f2"});
  expectSameLengths(rows, {"l0", "l1", "l2"});
}

TEST_F(TrainingDataGeneratorTest, idScoreListsWithSmallVocabularies) {
  // Each column draws a vocabulary in [5, 40], smaller than the mean length.
  // Hashed ids, as in the profiles, are distinct for distinct ranks.
  auto group = parallelLists("s", ColumnKind::kIdScoreList, 4, 50, {5, 40});
  group.ids.kind = IdKind::kHash;
  const auto rows = makeRows({group});
  expectSameLengths(rows, {"s0", "s1", "s2", "s3"});
  for (const std::string name : {"s0", "s1", "s2", "s3"}) {
    const auto& map = *rows->childAt(name)->asChecked<MapVector>();
    const auto* keys = map.mapKeys()->asFlatVector<int64_t>();
    for (auto row = 0; row < map.size(); ++row) {
      if (map.isNullAt(row)) {
        continue;
      }
      std::set<int64_t> distinct;
      for (auto i = 0; i < map.sizeAt(row); ++i) {
        distinct.insert(keys->valueAt(map.offsetAt(row) + i));
      }
      ASSERT_EQ(distinct.size(), map.sizeAt(row)) << name << " row " << row;
      ASSERT_LE(map.sizeAt(row), 40) << name << " row " << row;
    }
  }
}

} // namespace
} // namespace facebook::velox::wave::test
