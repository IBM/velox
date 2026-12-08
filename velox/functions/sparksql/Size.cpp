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
#include "velox/functions/sparksql/Size.h"

#include "velox/core/QueryConfig.h"

#include "velox/expression/DecodedArgs.h"
#include "velox/expression/VectorFunction.h"
#include "velox/functions/Macros.h"
#include "velox/functions/Registerer.h"
#include "velox/vector/FlatMapVector.h"

namespace facebook::velox::functions::sparksql {
namespace {

template <typename TExecParams>
struct Size {
  VELOX_DEFINE_FUNCTION_TYPES(TExecParams);

  template <typename TInput>
  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& /*inputTypes*/,
      const core::QueryConfig& /*config*/,
      const TInput* /*input*/,
      const bool* legacySizeOfNull) {
    if (legacySizeOfNull == nullptr) {
      VELOX_USER_FAIL("Constant legacySizeOfNull is expected.");
    }
    legacySizeOfNull_ = *legacySizeOfNull;
  }

  template <typename TInput>
  FOLLY_ALWAYS_INLINE bool callNullable(
      int32_t& out,
      const TInput* input,
      const bool* /*legacySizeOfNull*/) {
    if (input == nullptr) {
      if (legacySizeOfNull_) {
        out = -1;
        return true;
      }
      return false;
    }
    out = input->size();
    return true;
  }

 private:
  // If true, returns -1 for null input. Otherwise, returns null.
  bool legacySizeOfNull_;
};

void countFlatMapSizes(
    const FlatMapVector& flatMap,
    const SelectivityVector& rows,
    const DecodedVector& decoded,
    int32_t* rawSizes) {
  rows.applyToSelected([&](vector_size_t row) { rawSizes[row] = 0; });
  for (column_index_t channel = 0; channel < flatMap.numDistinctKeys();
       ++channel) {
    const auto* inMap = flatMap.rawInMapsAt(channel);
    rows.applyToSelected([&](vector_size_t row) {
      rawSizes[row] += !inMap || bits::isBitSet(inMap, decoded.index(row));
    });
  }
}

// size() of a map, also for flat maps, whose rows count the keys present in
// them.
class MapSizeFunction : public exec::VectorFunction {
 public:
  void apply(
      const SelectivityVector& rows,
      std::vector<VectorPtr>& args,
      const TypePtr& /*outputType*/,
      exec::EvalCtx& context,
      VectorPtr& result) const override {
    VELOX_CHECK(
        args[1]->isConstantEncoding(),
        "Constant legacySizeOfNull is expected.");
    const bool legacySizeOfNull =
        args[1]->asUnchecked<ConstantVector<bool>>()->valueAt(0);
    exec::DecodedArgs decodedArgs(rows, {args[0]}, context);
    const auto* decoded = decodedArgs.at(0);
    const auto* base = decoded->base();

    context.ensureWritable(rows, INTEGER(), result);
    auto* flatResult = result->asFlatVector<int32_t>();
    flatResult->clearNulls(rows);
    auto* rawSizes = flatResult->mutableRawValues();
    exec::LocalSelectivityVector nonNullRowsHolder(context);
    const SelectivityVector* nonNullRows = &rows;
    if (decoded->mayHaveNulls()) {
      nonNullRowsHolder.get(rows);
      nonNullRowsHolder->deselectNulls(
          decodedArgs.at(0)->nulls(&rows), rows.begin(), rows.end());
      nonNullRows = nonNullRowsHolder.get();
    }
    if (base->encoding() == VectorEncoding::Simple::FLAT_MAP) {
      countFlatMapSizes(
          *base->asUnchecked<FlatMapVector>(),
          *nonNullRows,
          *decoded,
          rawSizes);
    } else {
      const auto* map = base->asUnchecked<MapVector>();
      nonNullRows->applyToSelected([&](vector_size_t row) {
        rawSizes[row] = map->sizeAt(decoded->index(row));
      });
    }

    if (decoded->mayHaveNulls()) {
      rows.applyToSelected([&](vector_size_t row) {
        if (decoded->isNullAt(row)) {
          if (legacySizeOfNull) {
            rawSizes[row] = -1;
          } else {
            flatResult->setNull(row, true);
          }
        }
      });
    }
  }
};
} // namespace

void registerSize(const std::string& prefix) {
  registerFunction<Size, int32_t, Array<Any>, bool>({prefix + "size"});
  exec::registerVectorFunction(
      prefix + "size",
      {exec::FunctionSignatureBuilder()
           .typeVariable("K")
           .typeVariable("V")
           .returnType("integer")
           .argumentType("map(K,V)")
           .constantArgumentType("boolean")
           .build()},
      std::make_unique<MapSizeFunction>(),
      exec::VectorFunctionMetadataBuilder().defaultNullBehavior(false).build());
}

} // namespace facebook::velox::functions::sparksql
