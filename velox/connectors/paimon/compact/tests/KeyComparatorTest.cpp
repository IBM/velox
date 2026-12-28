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
#include "velox/connectors/paimon/compact/KeyComparator.h"

#include <string>
#include <vector>

#include <fmt/format.h>
#include <folly/String.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/connectors/paimon/compact/tests/CompactionTestData.h"

namespace facebook::velox::connector::paimon::compact {
namespace {

using compaction_test::fixtures;

TEST(KeyComparatorTest, keyComparisonsMatchJava) {
  struct TestParam {
    std::string name;
    RowTypePtr keyType;
    std::vector<int32_t> timestampPrecisions;

    std::string debugString() const {
      return fmt::format("name {}, keyType {}", name, keyType->toString());
    }
  };
  const std::vector<TestParam> testSettings = {
      {"boolean", ROW("k", BOOLEAN()), {0}},
      {"tinyint", ROW("k", TINYINT()), {0}},
      {"smallint", ROW("k", SMALLINT()), {0}},
      {"int", ROW("k", INTEGER()), {0}},
      {"bigint", ROW("k", BIGINT()), {0}},
      {"date", ROW("k", DATE()), {0}},
      {"float", ROW("k", REAL()), {0}},
      {"double", ROW("k", DOUBLE()), {0}},
      {"string", ROW("k", VARCHAR()), {0}},
      {"bytes", ROW("k", VARBINARY()), {0}},
      {"decimal_compact", ROW("k", DECIMAL(10, 2)), {0}},
      {"decimal", ROW("k", DECIMAL(38, 2)), {0}},
      {"timestamp3", ROW("k", TIMESTAMP()), {3}},
      {"timestamp9", ROW("k", TIMESTAMP()), {9}},
      {"timestamp_ltz6", ROW("k", TIMESTAMP()), {6}},
      {"composite", ROW({{"k", INTEGER()}, {"s", VARCHAR()}}), {0, 0}},
      {"nullable_int", ROW("k", INTEGER()), {0}},
  };
  const auto& comparisons = fixtures("keyComparisons");
  ASSERT_EQ(comparisons.size(), testSettings.size());
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    const KeyComparator comparator(
        testData.keyType, testData.timestampPrecisions);
    const auto& expected = comparisons.at(testData.name);
    std::vector<std::string> keys;
    for (const auto& key : expected["rows"]) {
      keys.emplace_back(folly::unhexlify(key.asString()));
    }
    folly::dynamic signs = folly::dynamic::array;
    for (const auto& left : keys) {
      folly::dynamic leftSigns = folly::dynamic::array;
      for (const auto& right : keys) {
        const auto result = comparator.compare(left, right);
        leftSigns.push_back((result > 0) - (result < 0));
      }
      signs.push_back(std::move(leftSigns));
    }
    EXPECT_EQ(signs, expected["signs"]);
  }
}

TEST(KeyComparatorTest, unsupportedKeyType) {
  VELOX_ASSERT_USER_THROW(
      KeyComparator(ROW("k", ARRAY(INTEGER())), {0}),
      "Unsupported type of a Paimon primary key: ARRAY<INTEGER>");
}

} // namespace
} // namespace facebook::velox::connector::paimon::compact
