/*
 * Copyright (c) Meta Platforms, Inc. and its affiliates.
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

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/functions/axiom/Register.h"
#include "velox/functions/lib/aggregates/tests/utils/AggregationTestBase.h"

using namespace facebook::velox::functions::aggregate::test;

namespace facebook::velox::functions::axiom {
namespace {

class MinMaxShortStringTest : public AggregationTestBase {
 protected:
  static void SetUpTestCase() {
    AggregationTestBase::SetUpTestCase();
    registerFunctions("axiom_");
  }

  // Asserts the min and max of 'values' with 'limit', as 'expected' SQL.
  void testMinMax(
      const std::vector<std::string>& values,
      int64_t limit,
      const std::string& expected) {
    AggregationTester(*this)
        .inputs(makeRowVector({makeFlatVector<std::string>(values)}))
        .aggregates({
            fmt::format("axiom_min_short_string(c0, {})", limit),
            fmt::format("axiom_max_short_string(c0, {})", limit),
        })
        .assertResults(expected);
  }
};

TEST_F(MinMaxShortStringTest, basic) {
  // Group 1 has only short strings, group 2 a string longer than the limit in
  // its second batch, group 3 only nulls, and group 4 an empty string.
  const std::vector<RowVectorPtr> inputs{
      makeRowVector({
          makeFlatVector<int64_t>({1, 1, 2, 2, 3, 4}),
          makeNullableFlatVector<StringView>(
              {"bb", "a long code 1", "x", "y", std::nullopt, ""}),
      }),
      makeRowVector({
          makeFlatVector<int64_t>({1, 1, 2, 3, 4}),
          makeNullableFlatVector<StringView>(
              {std::nullopt,
               "c",
               "a value longer than the limit",
               std::nullopt,
               "ab"}),
      }),
  };

  AggregationTester(*this)
      .inputs(inputs)
      .groupBy({"c0"})
      .aggregates(
          {"axiom_min_short_string(c1, 20)", "axiom_max_short_string(c1, 20)"})
      .assertResults(
          "VALUES (1, 'a long code 1', 'c'), (2, NULL, NULL), (3, NULL, NULL), "
          "(4, '', 'ab')");

  AggregationTester(*this)
      .inputs(inputs)
      .aggregates(
          {"axiom_min_short_string(c1, 20)", "axiom_max_short_string(c1, 20)"})
      .assertResults("SELECT NULL, NULL");

  AggregationTester(*this)
      .inputs(inputs)
      .aggregates(
          {"axiom_min_short_string(c1, 32)", "axiom_max_short_string(c1, 32)"})
      .assertResults("SELECT '', 'y'");
}

TEST_F(MinMaxShortStringTest, limit) {
  // A value as long as the limit is kept.
  testMinMax({"abc", "ab"}, 3, "SELECT 'ab', 'abc'");

  // The limit counts bytes: 'ééé' is 3 characters and 6 bytes.
  testMinMax({"ééé"}, 5, "SELECT NULL, NULL");
  testMinMax({"ééé"}, 6, "SELECT 'ééé', 'ééé'");

  // With limit 0, only empty strings are kept.
  testMinMax({"", ""}, 0, "SELECT '', ''");
  testMinMax({"", "a"}, 0, "SELECT NULL, NULL");

  // No input.
  testMinMax({}, 20, "SELECT NULL, NULL");
}

TEST_F(MinMaxShortStringTest, invalidLimit) {
  const auto input = makeRowVector({
      makeFlatVector<StringView>({"a"}),
      makeFlatVector<int64_t>({1}),
  });

  VELOX_ASSERT_USER_THROW(
      AggregationTester(*this)
          .inputs(input)
          .aggregates({"axiom_min_short_string(c0, -1)"})
          .assertResults("SELECT NULL"),
      "Limit must not be negative");
  VELOX_ASSERT_USER_THROW(
      AggregationTester(*this)
          .inputs(input)
          .aggregates({"axiom_min_short_string(c0, 33)"})
          .assertResults("SELECT NULL"),
      "Limit must be at most 32");
  VELOX_ASSERT_USER_THROW(
      AggregationTester(*this)
          .inputs(input)
          .aggregates({"axiom_min_short_string(c0, CAST(NULL AS BIGINT))"})
          .assertResults("SELECT NULL"),
      "Limit must not be null");
  VELOX_ASSERT_USER_THROW(
      AggregationTester(*this)
          .inputs(input)
          .aggregates({"axiom_max_short_string(c0, c1)"})
          .assertResults("SELECT NULL"),
      "Limit must be a constant");
}

} // namespace
} // namespace facebook::velox::functions::axiom
