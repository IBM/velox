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

#include <cstring>

#include "velox/expression/VectorFunction.h"
#include "velox/functions/Registerer.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/FlatMapVector.h"

namespace facebook::velox::functions::sparksql {
namespace {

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

// Computes ARRAY and MAP sizes with the legacy-null policy fixed at creation.
class SizeFunction final : public exec::VectorFunction {
 public:
  explicit SizeFunction(bool legacySizeOfNull)
      : legacySizeOfNull_(legacySizeOfNull) {}

  void apply(
      const SelectivityVector& rows,
      std::vector<VectorPtr>& args,
      const TypePtr& outputType,
      exec::EvalCtx& context,
      VectorPtr& result) const override {
    VELOX_CHECK_EQ(args.size(), 2);
    if (!rows.hasSelections()) {
      return;
    }
    const auto& input = args[0];

    context.ensureWritable(rows, outputType, result);
    auto* rawResult =
        result->asUnchecked<FlatVector<int32_t>>()->mutableRawValues();
    result->clearNulls(rows);

    if (input->encoding() == VectorEncoding::Simple::ARRAY ||
        input->encoding() == VectorEncoding::Simple::MAP) {
      const auto* rawSizes = input->asUnchecked<ArrayVectorBase>()->rawSizes();
      // Copy bytes without interpreting sizes that may be unset for null rows.
      if (rows.isAllSelected()) {
        std::memcpy(rawResult, rawSizes, rows.end() * sizeof(*rawResult));
      } else {
        rows.applyToSelected([&](vector_size_t row) {
          std::memcpy(rawResult + row, rawSizes + row, sizeof(*rawResult));
        });
      }
      applyNullPolicy(rows, input->rawNulls(), rawResult, *result);
      return;
    }

    exec::LocalDecodedVector decoded(context, *input, rows);
    const auto* rawNulls = decoded->nulls(&rows);
    exec::LocalSelectivityVector nonNullRowsHolder(context);
    const SelectivityVector* nonNullRows = &rows;
    if (rawNulls != nullptr) {
      // Null rows may not have valid dictionary indices or a collection base.
      nonNullRowsHolder.get(rows);
      nonNullRowsHolder->deselectNulls(rawNulls, rows.begin(), rows.end());
      nonNullRows = nonNullRowsHolder.get();
    }
    if (nonNullRows->hasSelections()) {
      const auto* base = decoded->base();
      if (const auto* collection = base->as<ArrayVectorBase>()) {
        const auto* rawSizes = collection->rawSizes();
        nonNullRows->applyToSelected([&](vector_size_t row) {
          rawResult[row] = rawSizes[decoded->index(row)];
        });
      } else {
        const auto* flatMap = base->as<FlatMapVector>();
        VELOX_CHECK_NOT_NULL(
            flatMap,
            "Unsupported base vector encoding for Spark size: {}",
            base->encoding());
        countFlatMapSizes(*flatMap, *nonNullRows, *decoded, rawResult);
      }
    }
    applyNullPolicy(rows, rawNulls, rawResult, *result);
  }

 private:
  // Applies the configured null policy without changing unselected rows.
  void applyNullPolicy(
      const SelectivityVector& rows,
      const uint64_t* rawNulls,
      int32_t* rawResult,
      BaseVector& result) const {
    if (rawNulls == nullptr) {
      return;
    }
    if (!legacySizeOfNull_) {
      result.addNulls(rawNulls, rows);
      return;
    }
    if (rows.isAllSelected()) {
      bits::forEachUnsetBit(rawNulls, rows.begin(), rows.end(), [&](auto row) {
        rawResult[row] = -1;
      });
      return;
    }
    const auto* selected = rows.allBits();
    bits::forEachWord(
        rows.begin(), rows.end(), [&](int32_t word, uint64_t mask) {
          const auto selectedNulls = selected[word] & ~rawNulls[word] & mask;
          bits::forEachSetBit(&selectedNulls, 0, 64, [&](int32_t bit) {
            rawResult[word * 64 + bit] = -1;
          });
        });
  }

  // If true, returns -1 for null input. Otherwise, returns null.
  const bool legacySizeOfNull_;
};

std::vector<std::shared_ptr<exec::FunctionSignature>> sizeSignatures() {
  return {
      exec::FunctionSignatureBuilder()
          .typeVariable("T")
          .returnType("integer")
          .argumentType("array(T)")
          .constantArgumentType("boolean")
          .build(),
      exec::FunctionSignatureBuilder()
          .typeVariable("K")
          .typeVariable("V")
          .returnType("integer")
          .argumentType("map(K,V)")
          .constantArgumentType("boolean")
          .build()};
}

// Captures the constant legacy-null policy when creating the function.
std::shared_ptr<exec::VectorFunction> makeSize(
    const std::string& name,
    const std::vector<exec::VectorFunctionArg>& inputArgs,
    const core::QueryConfig& /*config*/) {
  try {
    VELOX_CHECK_EQ(inputArgs.size(), 2);
    const auto& legacySizeOfNull = inputArgs[1].constantValue;
    VELOX_CHECK_NOT_NULL(legacySizeOfNull);
    VELOX_USER_CHECK(
        !legacySizeOfNull->isNullAt(0),
        "legacySizeOfNull must be a non-null constant boolean: {}",
        name);
    return std::make_shared<SizeFunction>(
        legacySizeOfNull->asUnchecked<ConstantVector<bool>>()->valueAt(0));
  } catch (...) {
    return std::make_shared<exec::AlwaysFailingVectorFunction>(
        std::current_exception());
  }
}
} // namespace

void registerSize(const std::string& prefix) {
  exec::registerStatefulVectorFunction(
      prefixedNames(prefix, {"size", "cardinality"}),
      sizeSignatures(),
      makeSize,
      exec::VectorFunctionMetadataBuilder().defaultNullBehavior(false).build());
}

} // namespace facebook::velox::functions::sparksql
