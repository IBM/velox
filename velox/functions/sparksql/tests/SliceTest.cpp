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
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/functions/lib/tests/SliceTestBase.h"
#include "velox/functions/sparksql/SparkErrorCodes.h"
#include "velox/functions/sparksql/SparkQueryConfig.h"
#include "velox/functions/sparksql/registration/Register.h"

namespace facebook::velox::functions::sparksql::test {

namespace {
class SliceTest : public ::facebook::velox::functions::test::SliceTestBase {
 protected:
  static void SetUpTestCase() {
    SliceTestBase::SetUpTestCase();
    sparksql::registerFunctions("");
  }

  void SetUp() override {
    // Parses integer literals as INTEGER, not BIGINT.
    options_.parseIntegerAsBigint = false;
  }
};

TEST_F(SliceTest, basic) {
  basicTestCases();
}

// Spark raises INVALID_PARAMETER_VALUE.START and .LENGTH, with or without ANSI
// mode.
TEST_F(SliceTest, errorCodes) {
  const auto data = makeRowVector({
      makeArrayVector<int64_t>({{1, 2, 3, 4}}),
      makeFlatVector<int32_t>({0}),
      makeFlatVector<int32_t>({-2}),
  });

  for (const auto* ansiEnabled : {"false", "true"}) {
    SCOPED_TRACE(fmt::format("ansiEnabled: {}", ansiEnabled));
    queryCtx_->testingOverrideConfigUnsafe(
        {{SparkQueryConfig::qualify(SparkQueryConfig::kAnsiEnabled),
          ansiEnabled}});

    VELOX_ASSERT_USER_THROW_CODE(
        evaluate("slice(c0, 0, 1)", data),
        spark_error_code::kInvalidParameterValueStart,
        "SQL array indices start at 1");
    VELOX_ASSERT_USER_THROW_CODE(
        evaluate("slice(c0, c1, 1)", data),
        spark_error_code::kInvalidParameterValueStart,
        "SQL array indices start at 1");
    VELOX_ASSERT_USER_THROW_CODE(
        evaluate("slice(c0, 1, -1)", data),
        spark_error_code::kInvalidParameterValueLength,
        "The value of length argument of slice() function should not be "
        "negative, but got -1");
    VELOX_ASSERT_USER_THROW_CODE(
        evaluate("slice(c0, 1, c2)", data),
        spark_error_code::kInvalidParameterValueLength,
        "The value of length argument of slice() function should not be "
        "negative, but got -2");
    // Start is checked before length.
    VELOX_ASSERT_USER_THROW_CODE(
        evaluate("slice(c0, c1, c2)", data),
        spark_error_code::kInvalidParameterValueStart,
        "SQL array indices start at 1");

    // NULL arguments and TRY return NULL.
    EXPECT_TRUE(
        evaluate("slice(c0, cast(null as integer), c2)", data)->isNullAt(0));
    EXPECT_TRUE(evaluate("try(slice(c0, c1, 1))", data)->isNullAt(0));
    EXPECT_TRUE(evaluate("try(slice(c0, 1, c2))", data)->isNullAt(0));
  }
}

} // namespace
} // namespace facebook::velox::functions::sparksql::test
