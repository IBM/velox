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

#include "velox/functions/lib/SubscriptUtil.h"
#include "velox/functions/prestosql/tests/utils/FunctionBaseTest.h"

using facebook::velox::test::assertEqualVectors;

namespace facebook::velox::functions {
namespace {

// Flink SQL's arr[i]: 1-based, NULL for any out of bound index, including 0
// and negative ones.
using NullOnZeroSubscript = SubscriptImpl<
    /*allowNegativeIndices=*/true,
    /*nullOnIndicesBelowStart=*/true,
    /*allowOutOfBound=*/true,
    /*indexStartsAtOne=*/true>;

class SubscriptUtilTest : public functions::test::FunctionBaseTest {
 protected:
  static void SetUpTestCase() {
    FunctionBaseTest::SetUpTestCase();
    exec::registerVectorFunction(
        "null_on_zero_subscript",
        NullOnZeroSubscript::signatures(),
        std::make_unique<NullOnZeroSubscript>(false));
  }

  void testExpression(
      const std::string& expression,
      const std::vector<VectorPtr>& input,
      const VectorPtr& expected) {
    auto result = evaluate(expression, makeRowVector(input));
    assertEqualVectors(expected, result);
  }
};

TEST_F(SubscriptUtilTest, nullOnZero) {
  // Constant index over flat and constant arrays.
  {
    auto array = makeArrayVector<int64_t>({{10, 11, 12}, {10, 11, 12}});
    for (const auto& input :
         {VectorPtr(array), BaseVector::wrapInConstant(2, 0, array)}) {
      auto allNull =
          makeNullableFlatVector<int64_t>({std::nullopt, std::nullopt});
      testExpression("null_on_zero_subscript(c0, 0)", {input}, allNull);
      testExpression(
          "null_on_zero_subscript(c0, cast(0 as integer))", {input}, allNull);
      testExpression("null_on_zero_subscript(c0, 4)", {input}, allNull);
      testExpression("null_on_zero_subscript(c0, -1)", {input}, allNull);
      testExpression(
          "null_on_zero_subscript(c0, 1)",
          {input},
          makeFlatVector<int64_t>({10, 10}));
      testExpression(
          "null_on_zero_subscript(c0, 3)",
          {input},
          makeFlatVector<int64_t>({12, 12}));
    }
  }

  // Per-row index.
  {
    auto array = makeArrayVector<int64_t>({{10, 11}, {10, 11}, {10, 11}, {}});
    testExpression(
        "null_on_zero_subscript(c0, c1)",
        {array, makeNullableFlatVector<int64_t>({0, std::nullopt, 2, 0})},
        makeNullableFlatVector<int64_t>(
            {std::nullopt, std::nullopt, 11, std::nullopt}));
    testExpression(
        "null_on_zero_subscript(c0, c1)",
        {array, makeFlatVector<int32_t>({1, 0, 0, 1})},
        makeNullableFlatVector<int64_t>(
            {10, std::nullopt, std::nullopt, std::nullopt}));
  }

  // Empty array.
  {
    auto empty = makeArrayVector<int64_t>({{}});
    testExpression(
        "null_on_zero_subscript(c0, 0)",
        {empty},
        makeNullableFlatVector<int64_t>({std::nullopt}));
  }
}

} // namespace
} // namespace facebook::velox::functions
