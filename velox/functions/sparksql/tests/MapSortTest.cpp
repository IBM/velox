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
#include <algorithm>
#include <numeric>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/functions/sparksql/tests/SparkFunctionBaseTest.h"
#include "velox/vector/FlatMapVector.h"
#include "velox/vector/fuzzer/VectorFuzzer.h"

using namespace facebook::velox::test;

namespace facebook::velox::functions::sparksql::test {
namespace {

class MapSortTest : public SparkFunctionBaseTest {
 protected:
  // Returns 'maps' with the entries of each map in reverse order. A flat map
  // stays a flat map, with its distinct keys reversed.
  VectorPtr reverseEntries(const VectorPtr& maps) {
    if (maps->encoding() == VectorEncoding::Simple::FLAT_MAP) {
      const auto* flatMap = maps->as<FlatMapVector>();
      const auto numKeys = flatMap->numDistinctKeys();
      BufferPtr indices = allocateIndices(numKeys, pool());
      auto* rawIndices = indices->asMutable<vector_size_t>();
      std::iota(rawIndices, rawIndices + numKeys, 0);
      std::reverse(rawIndices, rawIndices + numKeys);
      std::vector<VectorPtr> values(
          flatMap->mapValues().rbegin(), flatMap->mapValues().rend());
      std::vector<BufferPtr> inMaps(flatMap->inMaps());
      inMaps.resize(numKeys);
      std::reverse(inMaps.begin(), inMaps.end());
      return std::make_shared<FlatMapVector>(
          pool(),
          maps->type(),
          maps->nulls(),
          maps->size(),
          BaseVector::wrapInDictionary(
              nullptr, indices, numKeys, flatMap->distinctKeys()),
          std::move(values),
          std::move(inMaps));
    }
    const auto* map = maps->as<MapVector>();
    const auto numElements = map->mapKeys()->size();
    BufferPtr indices = allocateIndices(numElements, pool());
    auto* rawIndices = indices->asMutable<vector_size_t>();
    std::iota(rawIndices, rawIndices + numElements, 0);
    for (vector_size_t row = 0; row < map->size(); ++row) {
      if (!map->isNullAt(row)) {
        std::reverse(
            rawIndices + map->offsetAt(row),
            rawIndices + map->offsetAt(row) + map->sizeAt(row));
      }
    }
    return std::make_shared<MapVector>(
        pool(),
        map->type(),
        map->nulls(),
        map->size(),
        map->offsets(),
        map->sizes(),
        BaseVector::wrapInDictionary(
            nullptr, indices, numElements, map->mapKeys()),
        BaseVector::wrapInDictionary(
            nullptr, indices, numElements, map->mapValues()));
  }

  static bool hasSortedKeys(const VectorPtr& vector) {
    const auto* base = vector->wrappedVector();
    if (base->encoding() == VectorEncoding::Simple::FLAT_MAP) {
      return base->as<FlatMapVector>()->hasSortedKeys();
    }
    return base->as<MapVector>()->hasSortedKeys();
  }

  VectorFuzzer::Options fuzzerOptions() const {
    VectorFuzzer::Options options;
    options.vectorSize = 100;
    options.nullRatio = 0.1;
    options.containerVariableLength = true;
    return options;
  }

  // Map types whose keys compare in different ways.
  const std::vector<TypePtr> kMapTypes{
      MAP(INTEGER(), VARCHAR()),
      MAP(VARCHAR(), ARRAY(BIGINT())),
  };
};

// Spark's hash() depends on the order of a map's entries. Repartitioning by a
// map hashes it after map_sort, so equal maps go to the same partition.
TEST_F(MapSortTest, allRows) {
  VectorFuzzer fuzzer(fuzzerOptions(), pool());
  for (const auto& type : kMapTypes) {
    for (auto i = 0; i < 10; ++i) {
      for (const auto& input :
           {fuzzer.fuzzFlat(type),
            VectorPtr(fuzzer.fuzzFlatMap(
                type->asMap().keyType(), type->asMap().valueType(), 100))}) {
        auto data = makeRowVector({input, reverseEntries(input)});
        assertEqualVectors(
            evaluate("hash(map_sort(c0))", data),
            evaluate("hash(map_sort(c1))", data));
        // A flat map stays a flat map, with its distinct keys sorted. The
        // evaluator may wrap the result to add the null maps.
        auto sorted = evaluate("map_sort(c0)", data);
        ASSERT_EQ(sorted->wrappedVector()->encoding(), input->encoding());
        assertEqualVectors(input, sorted);
        ASSERT_TRUE(hasSortedKeys(sorted));
        // The result has sorted keys, so map_sort returns it as is.
        ASSERT_EQ(
            evaluate("map_sort(c0)", makeRowVector({sorted}))->wrappedVector(),
            sorted->wrappedVector());
      }
    }
  }
}

TEST_F(MapSortTest, partialRows) {
  VectorFuzzer fuzzer(fuzzerOptions(), pool());
  for (const auto& type : kMapTypes) {
    for (auto i = 0; i < 10; ++i) {
      auto condition = fuzzer.fuzzFlatNotNull(BOOLEAN());
      for (const auto& input :
           {fuzzer.fuzzFlat(type),
            VectorPtr(fuzzer.fuzzFlatMap(
                type->asMap().keyType(), type->asMap().valueType(), 100))}) {
        auto data = makeRowVector({input, reverseEntries(input), condition});
        assertEqualVectors(
            evaluate("if(c2, hash(map_sort(c0)), cast(0 as integer))", data),
            evaluate("if(c2, hash(map_sort(c1)), cast(0 as integer))", data));
      }
    }
  }
}

TEST_F(MapSortTest, constantInput) {
  // Constant folding passes map_sort a constant map.
  auto data = makeRowVector({makeFlatVector<int32_t>({1, 2, 3})});
  auto sorted = evaluate("map_sort(map(2, 20, 1, 10))", data);
  ASSERT_TRUE(sorted->isConstantEncoding());
  assertEqualVectors(evaluate("map(2, 20, 1, 10)", data), sorted);
  ASSERT_TRUE(hasSortedKeys(sorted));
  auto row = makeRowVector({makeFlatVector<int32_t>({1})});
  EXPECT_NE(
      evaluateOnce<int32_t>("hash(map(2, 20, 1, 10))", row),
      evaluateOnce<int32_t>("hash(map(1, 10, 2, 20))", row));
  assertEqualVectors(
      evaluate("hash(map_sort(map(2, 20, 1, 10)))", data),
      evaluate("hash(map_sort(map(1, 10, 2, 20)))", data));
}

TEST_F(MapSortTest, mapKeysAreNotOrderable) {
  VELOX_ASSERT_THROW(
      evaluate(
          "map_sort(c0)",
          makeRowVector({makeMapVector(
              {0},
              makeMapVectorFromJson<int32_t, int32_t>({"{1: 1}"}),
              makeFlatVector<int32_t>({1}))})),
      "Scalar function signature is not supported");
}

} // namespace
} // namespace facebook::velox::functions::sparksql::test
