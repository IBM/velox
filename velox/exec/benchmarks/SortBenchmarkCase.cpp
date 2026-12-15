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
#include "velox/exec/benchmarks/SortBenchmarkCase.h"

#include <limits>
#include <random>

#include "velox/exec/PrefixSort.h"
#include "velox/vector/fuzzer/VectorFuzzer.h"

namespace facebook::velox::exec {
namespace {

// Returns a fuzzer of 'size' rows for one column. Sets every option the
// generated values depend on, so that a change to the fuzzer's defaults does
// not change the benchmark's input.
VectorFuzzer makeFuzzer(
    const SortBenchmarkCase& testCase,
    vector_size_t size,
    uint64_t seed,
    memory::MemoryPool* pool) {
  VectorFuzzer::Options options;
  options.vectorSize = size;
  options.nullRatio = testCase.nullRatio;
  options.useRandomNullPattern = false;
  options.stringLength = testCase.stringLength;
  options.stringVariableLength = testCase.variableStringLength;
  options.charEncodings = {fuzzer::ASCII};
  options.timestampPrecision = fuzzer::FuzzerTimestampPrecision::kNanoSeconds;
  options.dataSpec = {
      .includeNaN = false,
      .includeInfinity = false,
      .includeNegative = true,
  };
  options.allowLazyVector = false;
  options.allowSlice = false;
  options.allowConstantVector = false;
  options.allowDictionaryVector = false;
  return VectorFuzzer(options, pool, seed);
}

// Returns 'size' indices into the case's distinct values.
BufferPtr makeValueIndices(
    const SortBenchmarkCase& testCase,
    vector_size_t size,
    uint64_t seed,
    memory::MemoryPool* pool) {
  auto indices = allocateIndices(size, pool);
  auto* rawIndices = indices->asMutable<vector_size_t>();
  std::mt19937_64 rng{seed};
  const auto numValues = testCase.numDistinctValues;
  for (vector_size_t row = 0; row < size; ++row) {
    rawIndices[row] = static_cast<vector_size_t>(rng() % numValues);
  }
  return indices;
}

// Returns a flat column of 'size' rows. Payload columns and keys of distinct
// values hold random values. Keys of repeated values pick each row's value
// among 'numDistinctValues' random values.
VectorPtr makeColumn(
    const TypePtr& type,
    vector_size_t size,
    const SortBenchmarkCase& testCase,
    bool isKey,
    uint64_t seed,
    memory::MemoryPool* pool) {
  auto fuzzer = makeFuzzer(testCase, size, seed, pool);
  const bool repeated =
      isKey && testCase.cardinality != SortKeyCardinality::kDistinct;
  VectorPtr column = repeated
      ? fuzzer.fuzzFlatNotNull(type, testCase.numDistinctValues)
      : fuzzer.fuzzFlat(type, size);

  // Repeated values: gather them by index, with nulls, into a flat column.
  if (repeated) {
    column = BaseVector::wrapInDictionary(
        fuzzer.fuzzNulls(size),
        makeValueIndices(testCase, size, seed + 1, pool),
        size,
        column);
    BaseVector::flattenVector(column);
  }
  return column;
}

} // namespace

RowTypePtr SortBenchmarkCase::rowType() const {
  std::vector<std::string> names;
  std::vector<TypePtr> types{keyTypes};
  types.insert(types.end(), payloadTypes.begin(), payloadTypes.end());
  names.reserve(types.size());
  for (size_t i = 0; i < types.size(); ++i) {
    names.push_back(fmt::format("c{}", i));
  }
  return ROW(std::move(names), std::move(types));
}

std::vector<CompareFlags> SortBenchmarkCase::compareFlags() const {
  std::vector<CompareFlags> flags;
  flags.reserve(sortOrders.size());
  for (const auto& sortOrder : sortOrders) {
    flags.push_back(
        {.nullsFirst = sortOrder.isNullsFirst(),
         .ascending = sortOrder.isAscending()});
  }
  return flags;
}

vector_size_t SortBenchmarkCase::resolveNumRows() const {
  if (numRows.has_value()) {
    return numRows.value();
  }

  // Lay out the prefix sort entries as the default config would.
  const common::PrefixSortConfig defaultConfig;
  const bool hasNulls = nullRatio > 0;
  std::vector<std::optional<uint32_t>> maxStringLengths;
  maxStringLengths.reserve(keyTypes.size());
  for (const auto& type : keyTypes) {
    maxStringLengths.push_back(
        type->isVarchar() || type->isVarbinary()
            ? std::optional<uint32_t>(stringLength)
            : std::nullopt);
  }
  const auto layout = PrefixSortLayout::generate(
      keyTypes,
      std::vector<bool>(keyTypes.size(), hasNulls),
      compareFlags(),
      defaultConfig.maxNormalizedKeyBytes,
      defaultConfig.maxStringPrefixLength,
      maxStringLengths);

  // Each row takes an entry, if any key is normalized, and a row pointer.
  const uint64_t bytesPerRow =
      sizeof(char*) + (layout.hasNormalizedKeys ? layout.entrySize : 0);
  const auto rows = std::max<uint64_t>(1, workingSetBytes / bytesPerRow);
  VELOX_CHECK_LE(
      rows,
      std::numeric_limits<vector_size_t>::max(),
      "Sort benchmark has too many rows: {}",
      name);
  return static_cast<vector_size_t>(rows);
}

std::vector<RowVectorPtr> SortBenchmarkCase::makeInput(
    memory::MemoryPool* pool) const {
  // Generate each column from its own fixed seed, so that a case always
  // builds the same input.
  const auto type = rowType();
  const auto size = resolveNumRows();
  std::vector<VectorPtr> columns;
  columns.reserve(type->size());
  for (column_index_t i = 0; i < type->size(); ++i) {
    columns.push_back(makeColumn(
        type->childAt(i), size, *this, i < numKeys(), 2 * i + 1, pool));
  }
  const auto input = std::make_shared<RowVector>(
      pool, type, nullptr, size, std::move(columns));

  // Split into batches.
  const auto rowsPerBatch = std::min<vector_size_t>(batchSize, size);
  std::vector<RowVectorPtr> batches;
  for (vector_size_t offset = 0; offset < size; offset += rowsPerBatch) {
    auto batch = std::static_pointer_cast<RowVector>(
        input->slice(offset, std::min(rowsPerBatch, size - offset)));
    batches.push_back(std::move(batch));
  }
  return batches;
}
} // namespace facebook::velox::exec
