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
#include "velox/exec/sort/benchmarks/SortBenchmarkCase.h"

#include <limits>
#include <numeric>
#include <random>

#include "velox/common/base/PrefixSortConfig.h"
#include "velox/exec/sort/NormalizedKeyLayout.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/SelectivityVector.h"
#include "velox/vector/fuzzer/VectorFuzzer.h"

namespace facebook::velox::exec {
namespace {

// Fraction of nulls that SortInputEncoding::kDictionaryWithNulls adds.
constexpr double kDictionaryNullRatio{0.05};

// Number of runs of SortInputOrder::kSortedRuns.
constexpr size_t kNumSortedRuns{16};

// Pairs of rows that SortInputOrder::kNearlySorted swaps, per row.
constexpr double kNearlySortedSwapsPerRow{0.01};

// Edge-case strings: empty, zero bytes that tie with zero padding, and 0xFF
// bytes that sort after all other bytes.
const std::vector<std::string>& specialStrings() {
  static const std::vector<std::string> kStrings{
      std::string(""),
      std::string("\0", 1),
      std::string("a"),
      std::string("a\0", 2),
      std::string("a\0\0", 3),
      std::string("\xff"),
      std::string("\xff\xff"),
      std::string("a\xff"),
  };
  return kStrings;
}

// Returns a fuzzer of 'size' rows for one column. Sets every option the
// generated values depend on, so that a change to the fuzzer's defaults does
// not change the benchmark's input.
VectorFuzzer makeFuzzer(
    const SortBenchmarkCase& testCase,
    vector_size_t size,
    bool isKey,
    uint64_t seed,
    memory::MemoryPool* pool) {
  VectorFuzzer::Options options;
  options.vectorSize = size;
  options.nullRatio = testCase.nullRatio;
  options.useRandomNullPattern = false;
  options.stringLength = testCase.stringLength;
  options.stringVariableLength = testCase.variableStringLength;
  options.charEncodings = testCase.stringCharset == SortStringCharset::kAscii
      ? std::vector<fuzzer::UTF8CharList>{fuzzer::ASCII}
      : std::vector<fuzzer::UTF8CharList>{
            fuzzer::ASCII,
            fuzzer::UNICODE_CASE_SENSITIVE,
            fuzzer::EXTENDED_UNICODE,
            fuzzer::MATHEMATICAL_SYMBOLS,
        };
  options.timestampPrecision = fuzzer::FuzzerTimestampPrecision::kNanoSeconds;
  const bool specialFloats = isKey && testCase.specialValueRatio > 0;
  options.dataSpec = {
      .includeNaN = specialFloats,
      .includeInfinity = specialFloats,
      .includeNegativeInfinity = specialFloats,
      .includeSignedZeros = specialFloats,
      .includeNegative = true,
  };
  // With variable lengths, the fuzzer draws lengths from 0 to twice
  // 'containerLength', which is the average.
  options.containerLength = testCase.averageArraySize;
  options.containerVariableLength = true;
  options.containerHasNulls = false;
  options.complexElementsMaxSize =
      static_cast<size_t>(size) * options.containerLength;
  options.allowLazyVector = false;
  options.allowSlice = false;
  options.allowConstantVector = false;
  options.allowDictionaryVector = false;
  return VectorFuzzer(options, pool, seed);
}

// Returns 'column' with a prefix of 'length' bytes added to each string.
VectorPtr addSharedPrefix(
    const VectorPtr& column,
    size_t length,
    memory::MemoryPool* pool) {
  const auto* strings = column->asFlatVector<StringView>();
  VELOX_CHECK_NOT_NULL(strings);
  auto result = BaseVector::create<FlatVector<StringView>>(
      column->type(), column->size(), pool);
  std::string value(length, 'p');
  for (vector_size_t row = 0; row < column->size(); ++row) {
    if (strings->isNullAt(row)) {
      result->setNull(row, true);
      continue;
    }
    value.resize(length);
    value.append(strings->valueAt(row));
    result->set(row, StringView(value));
  }
  return result;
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
  VELOX_CHECK_GT(
      numValues, 0, "Sort benchmark needs distinct values: {}", testCase.name);

  // Zipf with exponent 1: value i has weight 1 / (i + 1), so the most common
  // value appears about twice as often as the second.
  if (testCase.cardinality == SortKeyCardinality::kZipf) {
    std::vector<double> weights(numValues);
    for (size_t i = 0; i < weights.size(); ++i) {
      weights[i] = 1.0 / static_cast<double>(i + 1);
    }
    std::discrete_distribution<vector_size_t> zipf(
        weights.begin(), weights.end());
    for (vector_size_t row = 0; row < size; ++row) {
      rawIndices[row] = zipf(rng);
    }
    return indices;
  }

  // Uniform: all values equally likely.
  for (vector_size_t row = 0; row < size; ++row) {
    rawIndices[row] = static_cast<vector_size_t>(rng() % numValues);
  }
  return indices;
}

// Replaces a 'ratio' fraction of the non-null values of 'column' with edge
// cases that the fuzzer does not generate: strings with 0x00 and 0xFF bytes,
// and timestamps of the same second that differ in nanoseconds.
void addSpecialValues(const VectorPtr& column, double ratio, uint64_t seed) {
  std::mt19937_64 rng{seed};
  std::bernoulli_distribution isSpecial(ratio);
  const auto kind = column->typeKind();
  for (vector_size_t row = 0; row < column->size(); ++row) {
    if (column->isNullAt(row) || !isSpecial(rng)) {
      continue;
    }
    if (kind == TypeKind::VARCHAR || kind == TypeKind::VARBINARY) {
      const auto& strings = specialStrings();
      column->asFlatVector<StringView>()->set(
          row, StringView(strings[rng() % strings.size()]));
    } else if (kind == TypeKind::TIMESTAMP) {
      column->asFlatVector<Timestamp>()->set(
          row, Timestamp(0, rng() % 1'000'000'000));
    }
  }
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
  auto fuzzer = makeFuzzer(testCase, size, isKey, seed, pool);
  const bool repeated =
      isKey && testCase.cardinality != SortKeyCardinality::kDistinct;
  VectorPtr column = repeated
      ? fuzzer.fuzzFlatNotNull(type, testCase.numDistinctValues)
      : fuzzer.fuzzFlat(type, size);

  // String keys start with the shared prefix.
  if (isKey && testCase.sharedStringPrefixLength > 0 &&
      (type->isVarchar() || type->isVarbinary())) {
    column = addSharedPrefix(column, testCase.sharedStringPrefixLength, pool);
  }

  // Repeated values: gather them by index, with nulls, into a flat column.
  if (repeated) {
    column = BaseVector::wrapInDictionary(
        fuzzer.fuzzNulls(size),
        makeValueIndices(testCase, size, seed + 1, pool),
        size,
        column);
    BaseVector::flattenVector(column);
  }

  // Edge-case values the fuzzer does not generate.
  if (isKey && testCase.specialValueRatio > 0) {
    addSpecialValues(column, testCase.specialValueRatio, seed + 2);
  }
  return column;
}

// Returns 'input' with its rows arranged in the case's order.
RowVectorPtr arrangeRows(
    const RowVectorPtr& input,
    const SortBenchmarkCase& testCase,
    memory::MemoryPool* pool) {
  if (testCase.order == SortInputOrder::kRandom) {
    return input;
  }

  // Compares rows on the keys in the case's sort order.
  const auto flags = testCase.compareFlags();
  auto lessThan = [&](vector_size_t leftRow, vector_size_t rightRow) {
    return testCase.compareRows(flags, *input, leftRow, *input, rightRow) < 0;
  };

  // Sorted runs: sort each run of consecutive rows on its own.
  std::vector<vector_size_t> rowOrder(input->size());
  std::iota(rowOrder.begin(), rowOrder.end(), 0);
  if (testCase.order == SortInputOrder::kSortedRuns) {
    const auto numRows = static_cast<std::ptrdiff_t>(rowOrder.size());
    const auto runSize = static_cast<std::ptrdiff_t>(
        (rowOrder.size() + kNumSortedRuns - 1) / kNumSortedRuns);
    for (std::ptrdiff_t start = 0; start < numRows; start += runSize) {
      const auto end = std::min(start + runSize, numRows);
      std::sort(rowOrder.begin() + start, rowOrder.begin() + end, lessThan);
    }
  } else {
    std::sort(rowOrder.begin(), rowOrder.end(), lessThan);
  }

  // Disturb the sorted order.
  std::mt19937_64 rng{static_cast<uint64_t>(input->size())};
  switch (testCase.order) {
    case SortInputOrder::kReverseSorted:
      std::reverse(rowOrder.begin(), rowOrder.end());
      break;
    case SortInputOrder::kNearlySorted: {
      const auto numSwaps = static_cast<size_t>(
          static_cast<double>(rowOrder.size()) * kNearlySortedSwapsPerRow);
      for (size_t i = 0; i < numSwaps; ++i) {
        std::swap(
            rowOrder[rng() % rowOrder.size()],
            rowOrder[rng() % rowOrder.size()]);
      }
      break;
    }
    case SortInputOrder::kSortedExceptLast:
      std::rotate(rowOrder.begin(), rowOrder.begin() + 1, rowOrder.end());
      break;
    case SortInputOrder::kRandom:
    case SortInputOrder::kSorted:
    case SortInputOrder::kSortedRuns:
      break;
  }

  // Copy the rows into a new flat vector in that order.
  auto result =
      BaseVector::create<RowVector>(input->type(), input->size(), pool);
  result->copy(input.get(), SelectivityVector(input->size()), rowOrder.data());
  return result;
}

// Returns 'column' in the case's encoding.
VectorPtr encodeColumn(
    const VectorPtr& column,
    SortInputEncoding encoding,
    std::mt19937_64& rng,
    memory::MemoryPool* pool) {
  const auto size = column->size();
  switch (encoding) {
    case SortInputEncoding::kFlat:
      return column;

    // Shuffled indices over all the values.
    case SortInputEncoding::kDictionary: {
      auto indices = allocateIndices(size, pool);
      auto* rawIndices = indices->asMutable<vector_size_t>();
      std::iota(rawIndices, rawIndices + size, 0);
      std::shuffle(rawIndices, rawIndices + size, rng);
      return BaseVector::wrapInDictionary(nullptr, indices, size, column);
    }

    // Random indices over the first tenth of the values.
    case SortInputEncoding::kDictionaryRepeated: {
      const auto baseSize = std::max<vector_size_t>(1, size / 10);
      auto indices = allocateIndices(size, pool);
      auto* rawIndices = indices->asMutable<vector_size_t>();
      for (vector_size_t i = 0; i < size; ++i) {
        rawIndices[i] = static_cast<vector_size_t>(rng() % baseSize);
      }
      return BaseVector::wrapInDictionary(
          nullptr, indices, size, column->slice(0, baseSize));
    }

    // Identity indices, with nulls added by the dictionary.
    case SortInputEncoding::kDictionaryWithNulls: {
      auto indices = allocateIndices(size, pool);
      auto* rawIndices = indices->asMutable<vector_size_t>();
      std::iota(rawIndices, rawIndices + size, 0);
      auto nulls = allocateNulls(size, pool);
      auto* rawNulls = nulls->asMutable<uint64_t>();
      std::bernoulli_distribution isNull(kDictionaryNullRatio);
      for (vector_size_t i = 0; i < size; ++i) {
        bits::setNull(rawNulls, i, isNull(rng));
      }
      return BaseVector::wrapInDictionary(nulls, indices, size, column);
    }

    // The batch's first value for every row.
    case SortInputEncoding::kConstant:
      return BaseVector::wrapInConstant(size, 0, column);
  }
  VELOX_UNREACHABLE();
}

// Returns 'batch' with the case's encoding applied to its encoded columns.
RowVectorPtr encodeBatch(
    const RowVectorPtr& batch,
    const SortBenchmarkCase& testCase,
    std::mt19937_64& rng,
    memory::MemoryPool* pool) {
  if (testCase.encoding == SortInputEncoding::kFlat) {
    return batch;
  }
  std::vector<VectorPtr> columns;
  for (column_index_t i = 0; i < batch->childrenSize(); ++i) {
    const bool isKey = i < testCase.numKeys();
    const bool encode = testCase.encodedColumns == SortEncodedColumns::kAll ||
        (isKey && testCase.encodedColumns == SortEncodedColumns::kKeys) ||
        (!isKey && testCase.encodedColumns == SortEncodedColumns::kPayload);
    if (!encode) {
      columns.push_back(batch->childAt(i));
      continue;
    }

    // Encode, then flatten for the flat reference of the same values.
    auto column = encodeColumn(batch->childAt(i), testCase.encoding, rng, pool);
    if (testCase.flattenEncoded) {
      BaseVector::flattenVector(column);
    }
    columns.push_back(std::move(column));
  }
  return std::make_shared<RowVector>(
      pool, batch->type(), nullptr, batch->size(), std::move(columns));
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

int32_t SortBenchmarkCase::compareRows(
    const std::vector<CompareFlags>& flags,
    const RowVector& left,
    vector_size_t leftRow,
    const RowVector& right,
    vector_size_t rightRow) const {
  for (int32_t i = 0; i < numKeys(); ++i) {
    const auto result = left.childAt(i)->compare(
        right.childAt(i).get(), leftRow, rightRow, flags[i]);
    VELOX_CHECK(result.has_value());
    if (result.value() != 0) {
      return result.value();
    }
  }
  return 0;
}

vector_size_t SortBenchmarkCase::resolveNumRows() const {
  if (numRows.has_value()) {
    return numRows.value();
  }

  // Lay out the prefix sort entries as the default config would.
  const common::PrefixSortConfig defaultConfig;
  const bool hasNulls =
      nullRatio > 0 || encoding == SortInputEncoding::kDictionaryWithNulls;
  std::vector<std::optional<uint32_t>> maxStringLengths;
  maxStringLengths.reserve(keyTypes.size());
  for (const auto& type : keyTypes) {
    maxStringLengths.push_back(
        type->isVarchar() || type->isVarbinary()
            ? std::optional<uint32_t>(sharedStringPrefixLength + stringLength)
            : std::nullopt);
  }
  const auto layout = NormalizedKeyLayout::generate(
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
  if (customInput) {
    return customInput(*this, pool);
  }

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
  auto input = arrangeRows(
      std::make_shared<RowVector>(
          pool, type, nullptr, size, std::move(columns)),
      *this,
      pool);

  // Split into batches.
  const auto rowsPerBatch =
      std::min<vector_size_t>(rowsPerSort.value_or(batchSize), size);
  std::mt19937_64 encodingRng{type->size()};
  std::vector<RowVectorPtr> batches;
  for (vector_size_t offset = 0; offset < size; offset += rowsPerBatch) {
    auto batch = std::static_pointer_cast<RowVector>(
        input->slice(offset, std::min(rowsPerBatch, size - offset)));
    batches.push_back(encodeBatch(batch, *this, encodingRng, pool));
  }
  return batches;
}
} // namespace facebook::velox::exec
