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
#include "velox/functions/sparksql/MapSort.h"

#include <algorithm>
#include <numeric>

#include "velox/expression/VectorFunction.h"
#include "velox/vector/FlatMapVector.h"

namespace facebook::velox::functions::sparksql {
namespace {

bool hasSortedKeys(const BaseVector& input) {
  switch (input.encoding()) {
    case VectorEncoding::Simple::FLAT_MAP:
      return input.asUnchecked<FlatMapVector>()->hasSortedKeys();
    case VectorEncoding::Simple::MAP:
      return input.asUnchecked<MapVector>()->hasSortedKeys();
    default:
      VELOX_UNREACHABLE(
          "map_sort not supported for encoding: {}", input.encoding());
  }
}

// A flat map stores its keys once for all rows, so sorting them sorts every
// map. Returns a flat map with the keys in order, and the value vectors and
// in-map buffers in the same order, so no value is copied. The null rows
// aren't selected, so the result has no nulls of its own.
VectorPtr sortFlatMap(
    const VectorPtr& input,
    const TypePtr& outputType,
    exec::EvalCtx& context) {
  const auto& flatMap = *input->asUnchecked<FlatMapVector>();
  const auto numKeys = flatMap.numDistinctKeys();
  if (numKeys == 0) {
    return input;
  }
  const auto& keys = flatMap.distinctKeys();
  std::vector<vector_size_t> order(numKeys);
  std::iota(order.begin(), order.end(), 0);
  std::sort(
      order.begin(), order.end(), [&](vector_size_t left, vector_size_t right) {
        return keys->compare(keys.get(), left, right) < 0;
      });

  auto* pool = context.pool();
  auto sortedKeys = BaseVector::create(keys->type(), numKeys, pool);
  sortedKeys->copy(keys.get(), SelectivityVector(numKeys), order.data());
  const auto& inMaps = flatMap.inMaps();
  std::vector<VectorPtr> sortedValues;
  std::vector<BufferPtr> sortedInMaps;
  sortedValues.reserve(numKeys);
  if (!inMaps.empty()) {
    sortedInMaps.reserve(numKeys);
  }
  for (const auto key : order) {
    sortedValues.push_back(flatMap.mapValues()[key]);
    if (!inMaps.empty()) {
      sortedInMaps.push_back(key < inMaps.size() ? inMaps[key] : nullptr);
    }
  }
  return std::make_shared<FlatMapVector>(
      pool,
      outputType,
      nullptr,
      flatMap.size(),
      std::move(sortedKeys),
      std::move(sortedValues),
      std::move(sortedInMaps),
      std::nullopt,
      /*sortedKeys=*/true);
}

// Returns a vector whose maps in 'rows' are the maps of 'input' sorted.
VectorPtr sortMaps(
    const VectorPtr& input,
    const SelectivityVector& rows,
    const TypePtr& outputType,
    exec::EvalCtx& context) {
  if (input->encoding() == VectorEncoding::Simple::FLAT_MAP) {
    return sortFlatMap(input, outputType, context);
  }
  // A map over the input's entries, with the input's offsets and the sizes of
  // the rows to sort. The other rows are empty, so canonicalize() sorts only
  // the rows to sort.
  const auto* inputMap = input->asUnchecked<MapVector>();
  auto* pool = context.pool();
  BufferPtr sizes = allocateSizes(rows.end(), pool);
  auto* rawSizes = sizes->asMutable<vector_size_t>();
  rows.applyToSelected(
      [&](vector_size_t row) { rawSizes[row] = inputMap->sizeAt(row); });
  auto map = std::make_shared<MapVector>(
      pool,
      outputType,
      nullptr,
      rows.end(),
      inputMap->offsets(),
      std::move(sizes),
      inputMap->mapKeys(),
      inputMap->mapValues());
  MapVector::canonicalize(map);
  return map;
}

// Implements Spark's map_sort(map(K,V)) -> map(K,V). Sorts the entries of each
// map by key in ascending order. NULLs inside a key sort first, NaN is larger
// than every other value, and -0.0 equals 0.0. Not callable in Spark SQL:
// Spark's optimizer inserts it before grouping or repartitioning by a map.
class MapSortFunction : public exec::VectorFunction {
 public:
  void apply(
      const SelectivityVector& rows,
      std::vector<VectorPtr>& args,
      const TypePtr& outputType,
      exec::EvalCtx& context,
      VectorPtr& result) const override {
    VELOX_CHECK_EQ(args.size(), 1, "map_sort requires one argument");
    // The evaluator passes a function of one argument a flat or a constant
    // input. A constant has one map, which is sorted once.
    const auto& input = args[0];
    const auto& base = input->isConstantEncoding()
        ? BaseVector::wrappedVectorShared(input)
        : input;
    if (hasSortedKeys(*base)) {
      context.moveOrCopyResult(input, rows, result);
      return;
    }
    if (input->isConstantEncoding()) {
      const auto index = input->wrappedIndex(rows.begin());
      exec::LocalSingleRow singleRow(context, index);
      auto sorted = sortMaps(base, *singleRow, outputType, context);
      context.moveOrCopyResult(
          BaseVector::wrapInConstant(rows.end(), index, sorted), rows, result);
      return;
    }
    context.moveOrCopyResult(
        sortMaps(input, rows, outputType, context), rows, result);
  }

  static std::vector<std::shared_ptr<exec::FunctionSignature>> signatures() {
    // map(K,V) -> map(K,V)
    // K is orderable, which rejects a key type that is or contains a map, as
    // Spark does.
    return {
        exec::FunctionSignatureBuilder()
            .orderableTypeVariable("K")
            .typeVariable("V")
            .returnType("map(K,V)")
            .argumentType("map(K,V)")
            .build(),
    };
  }
};
} // namespace

void registerMapSortFunction(const std::string& name) {
  exec::registerVectorFunction(
      name, MapSortFunction::signatures(), std::make_unique<MapSortFunction>());
}

} // namespace facebook::velox::functions::sparksql
