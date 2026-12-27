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

#include <folly/Benchmark.h>
#include <folly/init/Init.h>

#include <unordered_map>

#include "velox/functions/Registerer.h"
#include "velox/functions/lib/benchmarks/FunctionBenchmarkBase.h"
#include "velox/functions/prestosql/Cardinality.h"
#include "velox/functions/sparksql/registration/Register.h"
#include "velox/parse/TypeResolver.h"
#include "velox/vector/FlatMapVector.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

using namespace facebook::velox;
using namespace facebook::velox::exec;

namespace {

class SizeBenchmark : public functions::test::FunctionBenchmarkBase {
 public:
  SizeBenchmark() {
    parse::registerTypeResolver();
    functions::sparksql::registerFunctions("");
    registerFunction<
        functions::CardinalityFunction,
        int32_t,
        Array<Generic<T1>>>({"size_reference"});
    registerFunction<
        functions::CardinalityFunction,
        int32_t,
        Map<Generic<T1>, Generic<T2>>>({"size_reference"});

    const auto sizeAt = [](vector_size_t row) { return 1 + row % 7; };
    const auto valueAt = [](vector_size_t row) { return row; };
    const auto keyAt = [](vector_size_t entry) { return entry % 16; };
    auto arrays = vectorMaker_.arrayVector<int32_t>(kNumRows, sizeAt, valueAt);
    data_["flatArray"] = vectorMaker_.rowVector({arrays});
    data_["nullableArray"] =
        vectorMaker_.rowVector({vectorMaker_.arrayVector<int32_t>(
            kNumRows, sizeAt, valueAt, [](vector_size_t row) {
              return row % 17 == 0;
            })});

    auto indices = allocateIndices(kNumRows, pool());
    auto* rawIndices = indices->asMutable<vector_size_t>();
    for (vector_size_t row = 0; row < kNumRows; ++row) {
      rawIndices[row] = kNumRows - row - 1;
    }
    auto nulls = allocateNulls(kNumRows, pool());
    auto* rawNulls = nulls->asMutable<uint64_t>();
    for (vector_size_t row = 0; row < kNumRows; row += 17) {
      bits::setNull(rawNulls, row);
    }
    data_["dictionaryArray"] = vectorMaker_.rowVector(
        {BaseVector::wrapInDictionary(nulls, indices, kNumRows, arrays)});
    data_["constantArray"] = vectorMaker_.rowVector(
        {BaseVector::wrapInConstant(kNumRows, 1, arrays)});

    data_["map"] =
        vectorMaker_.rowVector({vectorMaker_.mapVector<int32_t, int32_t>(
            kNumRows, sizeAt, keyAt, valueAt)});
    auto nullableMaps = vectorMaker_.mapVector<int32_t, int32_t>(
        kNumRows, sizeAt, keyAt, valueAt, [](vector_size_t row) {
          return row % 17 == 0;
        });
    data_["nullableMap"] = vectorMaker_.rowVector({nullableMaps});
    data_["dictionaryMap"] =
        vectorMaker_.rowVector({BaseVector::wrapInDictionary(
            nulls, indices, kNumRows, data_.at("map")->childAt(0))});
    data_["constantMap"] = vectorMaker_.rowVector(
        {BaseVector::wrapInConstant(kNumRows, 1, data_.at("map")->childAt(0))});
    data_["flatMap"] =
        vectorMaker_.rowVector({FlatMapVector::fromMapVector(*nullableMaps)});

    for (const auto legacy : {false, true}) {
      for (const auto& [name, data] : data_) {
        // The cardinality oracle reads ordinary MAP vectors.
        verify(
            data, name == "flatMap" ? data_.at("nullableMap") : data, legacy);
      }
    }
  }

  void run(
      size_t iterations,
      const std::string& dataName,
      bool legacySizeOfNull,
      bool sparse) {
    folly::BenchmarkSuspender suspender;
    const auto& data = data_.at(dataName);
    auto expression = compileExpression(
        legacySizeOfNull ? "size(c0, true)" : "size(c0, false)",
        asRowType(data->type()));
    SelectivityVector rows(data->size(), !sparse);
    if (sparse) {
      for (vector_size_t row = 1; row < data->size(); row += 19) {
        rows.setValid(row, true);
      }
      rows.updateBounds();
      vector_size_t numNulls = 0;
      rows.applyToSelected([&](vector_size_t row) {
        numNulls += data->childAt(0)->isNullAt(row);
      });
      VELOX_CHECK_GT(
          numNulls, 0, "Sparse size benchmark must select null inputs");
      VELOX_CHECK_LT(
          numNulls,
          rows.countSelected(),
          "Sparse size benchmark must select non-null inputs");
    }
    suspender.dismiss();

    for (size_t i = 0; i < iterations; ++i) {
      auto result = evaluate(expression, data, rows);
      folly::doNotOptimizeAway(result);
    }
  }

 private:
  void verify(
      const RowVectorPtr& data,
      const RowVectorPtr& referenceData,
      bool legacySizeOfNull) {
    const auto arguments = legacySizeOfNull ? "(c0, true)" : "(c0, false)";
    auto baseline = evaluate(
        legacySizeOfNull ? "coalesce(size_reference(c0), cast('-1' as integer))"
                         : "size_reference(c0)",
        referenceData);
    auto candidate = evaluate("size" + std::string(arguments), data);
    facebook::velox::test::assertEqualVectors(baseline, candidate);
    VELOX_CHECK(
        !testing::Test::HasFailure(),
        "Size benchmark reference comparison failed");
  }

  static constexpr vector_size_t kNumRows = 10'024;
  std::unordered_map<std::string, RowVectorPtr> data_;
};

std::unique_ptr<SizeBenchmark> benchmark;

void collectionSize(
    size_t iterations,
    const std::string& dataName,
    bool legacy,
    bool sparse) {
  benchmark->run(iterations, dataName, legacy, sparse);
}

BENCHMARK_NAMED_PARAM(collectionSize, flatArray, "flatArray", false, false);
BENCHMARK_NAMED_PARAM(
    collectionSize,
    nullableArray,
    "nullableArray",
    false,
    false);
BENCHMARK_NAMED_PARAM(
    collectionSize,
    nullableArrayLegacy,
    "nullableArray",
    true,
    false);
BENCHMARK_NAMED_PARAM(
    collectionSize,
    dictionaryArray,
    "dictionaryArray",
    false,
    false);
BENCHMARK_NAMED_PARAM(
    collectionSize,
    dictionaryArrayLegacy,
    "dictionaryArray",
    true,
    false);
BENCHMARK_NAMED_PARAM(
    collectionSize,
    constantArray,
    "constantArray",
    false,
    false);
BENCHMARK_NAMED_PARAM(
    collectionSize,
    sparseArray,
    "nullableArray",
    false,
    true);
BENCHMARK_NAMED_PARAM(collectionSize, map, "map", false, false);
BENCHMARK_NAMED_PARAM(collectionSize, nullableMap, "nullableMap", false, false);
BENCHMARK_NAMED_PARAM(
    collectionSize,
    nullableMapLegacy,
    "nullableMap",
    true,
    false);
BENCHMARK_NAMED_PARAM(
    collectionSize,
    dictionaryMap,
    "dictionaryMap",
    false,
    false);
BENCHMARK_NAMED_PARAM(
    collectionSize,
    dictionaryMapLegacy,
    "dictionaryMap",
    true,
    false);
BENCHMARK_NAMED_PARAM(collectionSize, constantMap, "constantMap", false, false);
BENCHMARK_NAMED_PARAM(
    collectionSize,
    sparseMapLegacy,
    "nullableMap",
    true,
    true);
BENCHMARK_NAMED_PARAM(collectionSize, flatMap, "flatMap", false, false);
BENCHMARK_NAMED_PARAM(collectionSize, flatMapLegacy, "flatMap", true, false);

} // namespace

int main(int argc, char** argv) {
  folly::Init init{&argc, &argv};
  memory::MemoryManager::initialize(memory::MemoryManager::Options{});
  benchmark = std::make_unique<SizeBenchmark>();
  folly::runBenchmarks();
  benchmark.reset();
  return 0;
}
