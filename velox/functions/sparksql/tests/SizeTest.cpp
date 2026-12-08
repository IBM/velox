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
#include <string>

#include <gtest/gtest.h>
#include <velox/core/QueryConfig.h>
#include <optional>
#include "velox/functions/sparksql/tests/SparkFunctionBaseTest.h"
#include "velox/type/Timestamp.h"
#include "velox/vector/FlatMapVector.h"

using namespace facebook::velox;
using namespace facebook::velox::exec;
using namespace facebook::velox::functions::test;

namespace facebook::velox::functions::sparksql::test {
class SizeTest : public SparkFunctionBaseTest {
 protected:
  std::function<vector_size_t(vector_size_t /* row */)> sizeAt =
      [](vector_size_t row) { return 1 + row % 7; };

  void testLegacySizeOfNull(VectorPtr vector, vector_size_t numRows) {
    auto result = evaluate<SimpleVector<int32_t>>(
        "size(c0, true)", makeRowVector({vector}));
    for (vector_size_t i = 0; i < numRows; ++i) {
      if (vector->isNullAt(i)) {
        EXPECT_EQ(result->valueAt(i), -1) << "at " << i;
      } else {
        EXPECT_EQ(result->valueAt(i), sizeAt(i)) << "at " << i;
      }
    }
  }

  void testSize(VectorPtr vector, vector_size_t numRows) {
    auto result = evaluate<SimpleVector<int32_t>>(
        "size(c0, false)", makeRowVector({vector}));
    for (vector_size_t i = 0; i < numRows; ++i) {
      EXPECT_EQ(result->isNullAt(i), vector->isNullAt(i)) << "at " << i;
    }
  }

  template <typename T>
  int32_t testArraySize(const std::vector<std::optional<T>>& input) {
    auto row = makeRowVector({makeNullableArrayVector(
        std::vector<std::vector<std::optional<T>>>{input})});
    return evaluateOnce<int32_t>("size(c0, false)", row).value();
  }

  static inline vector_size_t valueAt(vector_size_t idx) {
    return idx + 1;
  }
};

// Ensure that out is set to -1 for null input if legacySizeOfNull = true.
TEST_F(SizeTest, legacySizeOfNull) {
  vector_size_t numRows = 100;
  auto arrayVector =
      makeArrayVector<int64_t>(numRows, sizeAt, valueAt, nullptr);
  testLegacySizeOfNull(arrayVector, numRows);
  arrayVector =
      makeArrayVector<int64_t>(numRows, sizeAt, valueAt, nullEvery(5));
  testLegacySizeOfNull(arrayVector, numRows);
  auto mapVector = makeMapVector<int64_t, int64_t>(
      numRows, sizeAt, valueAt, valueAt, nullptr);
  testLegacySizeOfNull(mapVector, numRows);
  mapVector = makeMapVector<int64_t, int64_t>(
      numRows, sizeAt, valueAt, valueAt, nullEvery(5));
  testLegacySizeOfNull(mapVector, numRows);
}

// Ensure that out is set to null for null input if legacySizeOfNull = false.
TEST_F(SizeTest, size) {
  vector_size_t numRows = 100;
  auto arrayVector =
      makeArrayVector<int64_t>(numRows, sizeAt, valueAt, nullEvery(1));
  testSize(arrayVector, numRows);
  auto mapVector = makeMapVector<int64_t, int64_t>(
      numRows, sizeAt, valueAt, valueAt, nullEvery(1));
  testSize(mapVector, numRows);
}

TEST_F(SizeTest, flatMap) {
  const vector_size_t numRows{100};
  auto map = makeMapVector<int64_t, int64_t>(
      numRows, sizeAt, valueAt, valueAt, nullEvery(5));
  auto flatMap = FlatMapVector::fromMapVector(*map);
  auto indices = makeIndicesInReverse(numRows);
  for (const auto& expression : {"size(c0, true)", "size(c0, false)"}) {
    SCOPED_TRACE(expression);
    auto expected = evaluate(expression, makeRowVector({map}));
    velox::test::assertEqualVectors(
        expected, evaluate(expression, makeRowVector({flatMap})));
    velox::test::assertEqualVectors(
        evaluate(expression, makeRowVector({wrapInDictionary(indices, map)})),
        evaluate(
            expression, makeRowVector({wrapInDictionary(indices, flatMap)})));
  }
}

TEST_F(SizeTest, flatMapInMaps) {
  auto flatMap = makeNullableFlatMapVector<int64_t, int64_t>({
      {{{1, 10}, {2, 20}}},
      {std::nullopt},
      {{{1, 11}}},
      {{{1, 12}, {2, 22}, {3, 32}}},
  });
  flatMap->inMapsAt(0) = nullptr;
  ASSERT_EQ(flatMap->rawInMapsAt(0), nullptr);
  ASSERT_NE(flatMap->rawInMapsAt(1), nullptr);
  auto data = makeRowVector({
      flatMap,
      makeFlatVector<bool>({true, true, false, true}),
  });

  {
    auto expected = makeFlatVector<int32_t>({2, -1, 1, 3});
    velox::test::assertEqualVectors(expected, evaluate("size(c0, true)", data));
  }
  {
    auto expected = makeNullableFlatVector<int32_t>({2, std::nullopt, 1, 3});
    velox::test::assertEqualVectors(
        expected, evaluate("size(c0, false)", data));
  }
  {
    auto expected = makeFlatVector<int32_t>({2, -1, 1'000, 3});
    velox::test::assertEqualVectors(
        expected,
        evaluate("if(c1, size(c0, true), cast(1000 as integer))", data));
  }
  {
    auto expected =
        makeNullableFlatVector<int32_t>({2, std::nullopt, 1'000, 3});
    velox::test::assertEqualVectors(
        expected,
        evaluate("if(c1, size(c0, false), cast(1000 as integer))", data));
  }
  {
    auto dictionary = BaseVector::wrapInDictionary(
        makeNulls({false, false, false, true}),
        makeIndices({3, 1, 0, 2}),
        4,
        flatMap);
    auto expected =
        makeNullableFlatVector<int32_t>({3, std::nullopt, 2, std::nullopt});
    velox::test::assertEqualVectors(
        expected, evaluate("size(c0, false)", makeRowVector({dictionary})));
  }
  {
    auto map = makeNullableMapVector<int64_t, int64_t>({
        {{{1, 10}, {2, 20}}},
        {std::nullopt},
        {{{1, 11}}},
    });
    auto expected = makeFlatVector<int32_t>({2, -1, 1});
    velox::test::assertEqualVectors(
        expected, evaluate("size(c0, true)", makeRowVector({map})));
  }
}

TEST_F(SizeTest, boolean) {
  EXPECT_EQ(testArraySize<bool>({true, false}), 2);
  EXPECT_EQ(testArraySize<bool>({true}), 1);
  EXPECT_EQ(testArraySize<bool>({}), 0);
  EXPECT_EQ(testArraySize<bool>({true, false, true, std::nullopt}), 4);
}

TEST_F(SizeTest, smallint) {
  EXPECT_EQ(testArraySize<int8_t>({}), 0);
  EXPECT_EQ(testArraySize<int8_t>({1}), 1);
  EXPECT_EQ(testArraySize<int8_t>({std::nullopt}), 1);
  EXPECT_EQ(testArraySize<int8_t>({std::nullopt, 1}), 2);
}

TEST_F(SizeTest, real) {
  EXPECT_EQ(testArraySize<float>({}), 0);
  EXPECT_EQ(testArraySize<float>({1.1}), 1);
  EXPECT_EQ(testArraySize<float>({std::nullopt}), 1);
  EXPECT_EQ(testArraySize<float>({std::nullopt, 1.1}), 2);
}

TEST_F(SizeTest, varchar) {
  EXPECT_EQ(testArraySize<std::string>({"red", "blue"}), 2);
  EXPECT_EQ(
      testArraySize<std::string>({std::nullopt, "blue", "yellow", "orange"}),
      4);
  EXPECT_EQ(testArraySize<std::string>({}), 0);
  EXPECT_EQ(testArraySize<std::string>({std::nullopt}), 1);
}

TEST_F(SizeTest, integer) {
  EXPECT_EQ(testArraySize<int32_t>({1, 2}), 2);
}

TEST_F(SizeTest, timestamp) {
  auto ts = [](int64_t micros) { return Timestamp::fromMicros(micros); };
  EXPECT_EQ(testArraySize<Timestamp>({}), 0);
  EXPECT_EQ(testArraySize<Timestamp>({std::nullopt}), 1);
  EXPECT_EQ(testArraySize<Timestamp>({ts(0), ts(1)}), 2);
}

} // namespace facebook::velox::functions::sparksql::test
