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

#include "velox/common/base/CompareFlags.h"
#include "velox/common/base/PrefixSortConfig.h"
#include "velox/core/PlanNode.h"
#include "velox/type/Type.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::exec {

/// How many distinct values each key column takes.
enum class SortKeyCardinality {
  /// Uniform over the type's domain, so almost all keys are distinct.
  kDistinct,
  /// 'numDistinctValues' values, all equally likely.
  kUniform,
  /// 'numDistinctValues' values with a Zipf distribution: the most common
  /// values make up most rows.
  kZipf,
};

/// How the input rows are arranged relative to the sort order.
enum class SortInputOrder {
  /// In the order the generator made them.
  kRandom,
  /// In the sort order.
  kSorted,
  /// In the opposite of the sort order.
  kReverseSorted,
  /// Sorted, then one pair of random rows swapped per 100 rows.
  kNearlySorted,
  /// 16 runs of consecutive rows, each sorted on its own.
  kSortedRuns,
  /// Sorted, except that the smallest row comes last. A check for sorted
  /// input must scan all rows to find out.
  kSortedExceptLast,
};

/// Vector encoding of the encoded input columns.
enum class SortInputEncoding {
  kFlat,
  /// Dictionary over the batch's values in shuffled order.
  kDictionary,
  /// Dictionary over a tenth as many values as the batch has rows, so values
  /// repeat.
  kDictionaryRepeated,
  /// Dictionary that adds 5% nulls over values without nulls.
  kDictionaryWithNulls,
  /// One value for the whole batch.
  kConstant,
};

/// Input columns that 'SortInputEncoding' applies to.
enum class SortEncodedColumns {
  kKeys,
  kPayload,
  kAll,
};

/// Characters of generated strings.
enum class SortStringCharset {
  /// Lowercase ASCII letters.
  kAscii,
  /// A mix of 1- to 4-byte UTF-8 characters.
  kUtf8,
};

/// Describes one sort benchmark: the input, how it is encoded, and how the
/// sort runs. The defaults are the baseline that benchmark sections vary one
/// dimension at a time.
struct SortBenchmarkCase {
  /// Name of the case within its section.
  std::string name;

  /// Types of the sort keys, which are the first input columns.
  std::vector<TypePtr> keyTypes{BIGINT()};

  /// Sort order of each key.
  std::vector<core::SortOrder> sortOrders{core::kAscNullsLast};

  /// Types of the columns carried along with the keys.
  std::vector<TypePtr> payloadTypes;

  /// Bytes of the sort's working set: the prefix sort entries plus a row
  /// pointer per row. Sets the number of rows unless 'numRows' is set. Row
  /// counts follow from the default prefix sort config, so that cases that
  /// differ only in config sort the same rows.
  uint64_t workingSetBytes{1 << 20};

  /// Number of rows. Overrides 'workingSetBytes'.
  std::optional<vector_size_t> numRows;

  /// How many distinct values each key column takes.
  SortKeyCardinality cardinality{SortKeyCardinality::kDistinct};

  /// Number of distinct key values of kUniform and kZipf.
  vector_size_t numDistinctValues{1'000};

  /// How the rows are arranged relative to the sort order.
  SortInputOrder order{SortInputOrder::kRandom};

  /// Fraction of key values that are edge cases: strings with 0x00 and 0xFF
  /// bytes, and timestamps that differ only in nanoseconds. Any fraction above
  /// zero also has REAL and DOUBLE keys include the fuzzer's NaN, infinities
  /// and signed zeros, at the fuzzer's own rates.
  double specialValueRatio{0};

  /// Length of generated strings, in characters, not counting the shared
  /// prefix. The maximum length if 'variableStringLength'.
  size_t stringLength{40};

  /// Whether string lengths vary from 0 to 'stringLength'.
  bool variableStringLength{true};

  /// Length of a prefix that all string keys share.
  size_t sharedStringPrefixLength{0};

  SortStringCharset stringCharset{SortStringCharset::kAscii};

  /// Average number of elements of ARRAY columns.
  vector_size_t averageArraySize{4};

  /// Fraction of null values in each column.
  double nullRatio{0.05};

  SortInputEncoding encoding{SortInputEncoding::kFlat};

  SortEncodedColumns encodedColumns{SortEncodedColumns::kKeys};

  /// Flattens the encoded columns after encoding them: the same values as
  /// 'encoding' gives, in flat vectors. The reference of an encoded case.
  bool flattenEncoded{false};

  /// Rows per input batch.
  vector_size_t batchSize{1'024};

  common::PrefixSortConfig prefixSortConfig;

  /// Splits the input into independent sorts of this many rows, as with
  /// window partitions or spill runs. Each sort gets one batch.
  std::optional<vector_size_t> rowsPerSort;

  /// Number of threads that each sort their own copy of the input at the
  /// same time.
  int32_t numThreads{1};

  /// Cycles through copies of the input that together are larger than the L3
  /// cache, so that each sort reads its input from memory.
  bool coldInput{false};

  /// Builds the input instead of the generator, for inputs such as TPC-H
  /// tables. The batches must have the type of rowType().
  std::function<std::vector<RowVectorPtr>(
      const SortBenchmarkCase& testCase,
      memory::MemoryPool* pool)>
      customInput;

  int32_t numKeys() const {
    return static_cast<int32_t>(keyTypes.size());
  }

  /// Returns the type of the input: the keys, then the payload, named c0, c1,
  /// and so on.
  RowTypePtr rowType() const;

  /// Returns how to compare each key.
  std::vector<CompareFlags> compareFlags() const;

  /// Returns <0, 0 or >0 as row 'leftRow' of 'left' sorts before, ties with,
  /// or sorts after row 'rightRow' of 'right'. Compares the keys with 'flags',
  /// from compareFlags().
  int32_t compareRows(
      const std::vector<CompareFlags>& flags,
      const RowVector& left,
      vector_size_t leftRow,
      const RowVector& right,
      vector_size_t rightRow) const;

  /// Returns 'numRows' if set, or else the number of rows whose working set
  /// fits 'workingSetBytes'.
  vector_size_t resolveNumRows() const;

  /// Builds the input as batches of 'batchSize' rows, or of 'rowsPerSort' rows
  /// if set. A case always builds the same input.
  std::vector<RowVectorPtr> makeInput(memory::MemoryPool* pool) const;
};
} // namespace facebook::velox::exec
