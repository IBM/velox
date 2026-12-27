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
#include <limits>
#include <optional>

#include <gtest/gtest.h>
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/functions/sparksql/SparkErrorCodes.h"
#include "velox/functions/sparksql/SparkQueryConfig.h"
#include "velox/functions/sparksql/tests/SparkFunctionBaseTest.h"

using namespace facebook::velox;
using namespace facebook::velox::functions::test;

namespace facebook::velox::functions::sparksql::test {
using namespace facebook::velox::test;

class SequenceTest : public SparkFunctionBaseTest {};

TEST_F(SequenceTest, ascending) {
  auto result = evaluate(
      "sequence(c0, c1)",
      makeRowVector({
          makeFlatVector<int64_t>({1, 3}),
          makeFlatVector<int64_t>({5, 6}),
      }));
  auto expected = makeArrayVector<int64_t>({{1, 2, 3, 4, 5}, {3, 4, 5, 6}});
  assertEqualVectors(expected, result);
}

TEST_F(SequenceTest, descending) {
  auto result = evaluate(
      "sequence(c0, c1)",
      makeRowVector({
          makeFlatVector<int64_t>({5}),
          makeFlatVector<int64_t>({1}),
      }));
  auto expected = makeArrayVector<int64_t>({{5, 4, 3, 2, 1}});
  assertEqualVectors(expected, result);
}

TEST_F(SequenceTest, withStep) {
  auto result = evaluate(
      "sequence(c0, c1, c2)",
      makeRowVector({
          makeFlatVector<int64_t>({1, 5}),
          makeFlatVector<int64_t>({10, 1}),
          makeFlatVector<int64_t>({3, -2}),
      }));
  auto expected = makeArrayVector<int64_t>({{1, 4, 7, 10}, {5, 3, 1}});
  assertEqualVectors(expected, result);
}

TEST_F(SequenceTest, singleElement) {
  auto result = evaluate(
      "sequence(c0, c1)",
      makeRowVector({
          makeFlatVector<int64_t>({5}),
          makeFlatVector<int64_t>({5}),
      }));
  auto expected = makeArrayVector<int64_t>({{5}});
  assertEqualVectors(expected, result);
}

TEST_F(SequenceTest, integerType) {
  auto result = evaluate(
      "sequence(c0, c1)",
      makeRowVector({
          makeFlatVector<int32_t>({1, 5}),
          makeFlatVector<int32_t>({5, 1}),
      }));
  auto expected = makeArrayVector<int32_t>({{1, 2, 3, 4, 5}, {5, 4, 3, 2, 1}});
  assertEqualVectors(expected, result);
}

TEST_F(SequenceTest, integerWithStep) {
  auto result = evaluate(
      "sequence(c0, c1, c2)",
      makeRowVector({
          makeFlatVector<int32_t>({1}),
          makeFlatVector<int32_t>({9}),
          makeFlatVector<int32_t>({2}),
      }));
  auto expected = makeArrayVector<int32_t>({{1, 3, 5, 7, 9}});
  assertEqualVectors(expected, result);
}

TEST_F(SequenceTest, smallintType) {
  auto result = evaluate(
      "sequence(c0, c1)",
      makeRowVector({
          makeFlatVector<int16_t>({1, 5}),
          makeFlatVector<int16_t>({5, 1}),
      }));
  auto expected = makeArrayVector<int16_t>({{1, 2, 3, 4, 5}, {5, 4, 3, 2, 1}});
  assertEqualVectors(expected, result);
}

TEST_F(SequenceTest, tinyintType) {
  auto result = evaluate(
      "sequence(c0, c1)",
      makeRowVector({
          makeFlatVector<int8_t>({1, 5}),
          makeFlatVector<int8_t>({5, 1}),
      }));
  auto expected = makeArrayVector<int8_t>({{1, 2, 3, 4, 5}, {5, 4, 3, 2, 1}});
  assertEqualVectors(expected, result);
}

TEST_F(SequenceTest, nullInputs) {
  auto start = makeNullableFlatVector<int64_t>({std::nullopt, 1, 1});
  auto stop = makeNullableFlatVector<int64_t>({5, std::nullopt, 3});
  auto result = evaluate("sequence(c0, c1)", makeRowVector({start, stop}));

  auto expected = makeNullableArrayVector<int64_t>(
      {std::nullopt,
       std::nullopt,
       std::optional<std::vector<std::optional<int64_t>>>({{1, 2, 3}})});
  assertEqualVectors(expected, result);
}

TEST_F(SequenceTest, nullStep) {
  auto start = makeNullableFlatVector<int64_t>({1});
  auto stop = makeNullableFlatVector<int64_t>({5});
  auto step = makeNullableFlatVector<int64_t>({std::nullopt});
  auto result =
      evaluate("sequence(c0, c1, c2)", makeRowVector({start, stop, step}));

  auto expected = makeNullableArrayVector<int64_t>(
      {std::optional<std::vector<std::optional<int64_t>>>(std::nullopt)});
  assertEqualVectors(expected, result);
}

TEST_F(SequenceTest, stepZeroError) {
  // step=0 with start != stop must still error.
  VELOX_ASSERT_USER_THROW_CODE(
      evaluate(
          "sequence(c0, c1, c2)",
          makeRowVector({
              makeFlatVector<int64_t>({1}),
              makeFlatVector<int64_t>({5}),
              makeFlatVector<int64_t>({0}),
          })),
      spark_error_code::kLegacyErrorTemp3243,
      "Illegal sequence boundaries: 1 to 5 by 0");
  // Spark returns [5] for sequence(5, 5, 0). This case keeps the error without
  // a Spark error code.
  VELOX_ASSERT_USER_THROW_CODE(
      evaluate(
          "sequence(c0, c1, c2)",
          makeRowVector({
              makeFlatVector<int64_t>({5}),
              makeFlatVector<int64_t>({5}),
              makeFlatVector<int64_t>({0}),
          })),
      error_code::kInvalidArgument.c_str(),
      "step must not be zero");
}

TEST_F(SequenceTest, wrongDirectionError) {
  VELOX_ASSERT_USER_THROW_CODE(
      evaluate(
          "sequence(c0, c1, c2)",
          makeRowVector({
              makeFlatVector<int64_t>({1}),
              makeFlatVector<int64_t>({5}),
              makeFlatVector<int64_t>({-1}),
          })),
      spark_error_code::kLegacyErrorTemp3243,
      "Illegal sequence boundaries: 1 to 5 by -1");
}

TEST_F(SequenceTest, integralBoundariesErrorCodes) {
  // Spark raises the error with or without ANSI mode.
  for (const auto* ansiEnabled : {"false", "true"}) {
    SCOPED_TRACE(fmt::format("ansiEnabled: {}", ansiEnabled));
    queryCtx_->testingOverrideConfigUnsafe(
        {{SparkQueryConfig::qualify(SparkQueryConfig::kAnsiEnabled),
          ansiEnabled}});
    VELOX_ASSERT_USER_THROW_CODE(
        evaluate(
            "sequence(c0, c1, c2)",
            makeRowVector({
                makeFlatVector<int32_t>({2}),
                makeFlatVector<int32_t>({1}),
                makeFlatVector<int32_t>({0}),
            })),
        spark_error_code::kLegacyErrorTemp3243,
        "Illegal sequence boundaries: 2 to 1 by 0");
    VELOX_ASSERT_USER_THROW_CODE(
        evaluate(
            "sequence(c0, c1, c2)",
            makeRowVector({
                makeFlatVector<int16_t>({2}),
                makeFlatVector<int16_t>({1}),
                makeFlatVector<int16_t>({1}),
            })),
        spark_error_code::kLegacyErrorTemp3243,
        "Illegal sequence boundaries: 2 to 1 by 1");
    VELOX_ASSERT_USER_THROW_CODE(
        evaluate(
            "sequence(c0, c1, c2)",
            makeRowVector({
                makeFlatVector<int8_t>({1}),
                makeFlatVector<int8_t>({2}),
                makeFlatVector<int8_t>({-1}),
            })),
        spark_error_code::kLegacyErrorTemp3243,
        "Illegal sequence boundaries: 1 to 2 by -1");
    // Under TRY the row is null.
    auto result = evaluate(
        "try(sequence(c0, c1, c2))",
        makeRowVector({
            makeFlatVector<int64_t>({1, 1}),
            makeFlatVector<int64_t>({2, 3}),
            makeFlatVector<int64_t>({0, 1}),
        }));
    assertEqualVectors(
        makeNullableArrayVector<int64_t>(
            {std::nullopt,
             std::optional<std::vector<std::optional<int64_t>>>({{1, 2, 3}})}),
        result);
  }
}

// Spark's limit is 2147483632 elements. The Spark error code applies only
// above it, as for array_insert.
TEST_F(SequenceTest, sizeLimitErrorCodes) {
  queryCtx_->testingOverrideConfigUnsafe(
      {{core::QueryConfig::kMaxElementsSizeInRepeatAndSequence, "2147483632"}});
  VELOX_ASSERT_USER_THROW_CODE(
      evaluate(
          "sequence(c0, c1, c2)",
          makeRowVector({
              makeFlatVector<int32_t>({std::numeric_limits<int32_t>::min()}),
              makeFlatVector<int32_t>({std::numeric_limits<int32_t>::max()}),
              makeFlatVector<int32_t>({1}),
          })),
      spark_error_code::kCollectionSizeLimitExceededParameter,
      "result of sequence function must not have more than 2147483632 "
      "entries, but got 4294967296");
  VELOX_ASSERT_USER_THROW_CODE(
      evaluate(
          "sequence(c0, c1)",
          makeRowVector({
              makeFlatVector<int64_t>({std::numeric_limits<int64_t>::min()}),
              makeFlatVector<int64_t>({std::numeric_limits<int64_t>::max()}),
          })),
      spark_error_code::kCollectionSizeLimitExceededParameter,
      "result of sequence function must not have more than 2147483632 "
      "entries, but got 18446744073709551616");

  // Above Spark's limit but within a higher configured limit.
  queryCtx_->testingOverrideConfigUnsafe(
      {{core::QueryConfig::kMaxElementsSizeInRepeatAndSequence, "2147483647"}});
  VELOX_ASSERT_USER_THROW_CODE(
      evaluate(
          "sequence(c0, c1)",
          makeRowVector({
              makeFlatVector<int64_t>({1}),
              makeFlatVector<int64_t>({2'147'483'640}),
          })),
      spark_error_code::kCollectionSizeLimitExceededParameter,
      "result of sequence function must not have more than 2147483632 "
      "entries, but got 2147483640");

  queryCtx_->testingOverrideConfigUnsafe(
      {{core::QueryConfig::kMaxElementsSizeInRepeatAndSequence, "10000"}});
  // Above Spark's limit.
  VELOX_ASSERT_USER_THROW_CODE(
      evaluate(
          "sequence(c0, c1)",
          makeRowVector({
              makeFlatVector<int64_t>({1}),
              makeFlatVector<int64_t>({2'147'483'633}),
          })),
      spark_error_code::kCollectionSizeLimitExceededParameter,
      "result of sequence function must not have more than 10000 entries, "
      "but got 2147483633");
  // Above the configured limit but within Spark's limit.
  VELOX_ASSERT_USER_THROW_CODE(
      evaluate(
          "sequence(c0, c1)",
          makeRowVector({
              makeFlatVector<int64_t>({1}),
              makeFlatVector<int64_t>({2'147'483'632}),
          })),
      error_code::kInvalidArgument.c_str(),
      "result of sequence function must not have more than 10000 entries");
}

} // namespace facebook::velox::functions::sparksql::test
