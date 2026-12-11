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
#pragma once

#include <bit>
#include <cstdint>
#include <vector>

#include "velox/functions/prestosql/tests/utils/FunctionBaseTest.h"
#include "velox/functions/sparksql/SparkQueryConfig.h"
#include "velox/functions/sparksql/registration/Register.h"
#include "velox/parse/TypeResolver.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::functions::sparksql::test {

using facebook::velox::functions::test::FunctionBaseTest;

class SparkFunctionBaseTest : public FunctionBaseTest {
 protected:
  // Ensure Spark functions are registered; don't register the "common"
  // (CoreSQL) functions.
  static void SetUpTestCase() {
    parse::registerTypeResolver();
    sparksql::registerFunctions("");
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  void setSparkPartitionId(int32_t partitionId) {
    setQueryConfig(
        SparkQueryConfig::qualify(SparkQueryConfig::kPartitionId),
        std::to_string(partitionId));
  }

  // Sets the Spark 'spark.sql.mapKeyDedupPolicy' equivalent query config. With
  // 'legacyDisableMapKeyNormalization', -0.0 and 0.0 map keys stay distinct.
  void setThrowExceptionOnDuplicateMapKeys(
      bool value,
      bool legacyDisableMapKeyNormalization = false) {
    setQueryConfig(
        core::QueryConfig::kThrowExceptionOnDuplicateMapKeys,
        value ? "true" : "false");
    setQueryConfig(
        SparkQueryConfig::qualify(
            SparkQueryConfig::kLegacyDisableMapKeyNormalization),
        legacyDisableMapKeyNormalization ? "true" : "false");
  }

  // Builds flat maps in map() for constant keys, under the given duplicate map
  // key policy.
  void setGenerateConstantMapsAsFlatMaps(
      bool throwExceptionOnDuplicateMapKeys) {
    setThrowExceptionOnDuplicateMapKeys(throwExceptionOnDuplicateMapKeys);
    setQueryConfig(core::QueryConfig::kGenerateConstantMapsAsFlatMaps, "true");
  }

  // Returns the bit pattern of each element of 'arrays', an ARRAY(DOUBLE) or
  // ARRAY(REAL) vector, row by row, skipping null arrays. assertEqualVectors
  // treats 0.0 and -0.0 as equal, and their bit patterns differ.
  template <typename T = double>
  static std::vector<uint64_t> elementBitPatterns(const VectorPtr& arrays) {
    using Bits = std::conditional_t<sizeof(T) == 4, uint32_t, uint64_t>;
    DecodedVector decodedArrays(*arrays);
    const auto* baseArrays = decodedArrays.base()->as<ArrayVector>();
    DecodedVector decodedElements(*baseArrays->elements());
    std::vector<uint64_t> bitPatterns;
    for (vector_size_t row = 0; row < arrays->size(); ++row) {
      if (decodedArrays.isNullAt(row)) {
        continue;
      }
      const auto index = decodedArrays.index(row);
      const auto offset = baseArrays->offsetAt(index);
      for (vector_size_t i = 0; i < baseArrays->sizeAt(index); ++i) {
        bitPatterns.push_back(
            std::bit_cast<Bits>(decodedElements.valueAt<T>(offset + i)));
      }
    }
    return bitPatterns;
  }
};

} // namespace facebook::velox::functions::sparksql::test
