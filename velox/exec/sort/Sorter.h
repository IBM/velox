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

#include <optional>
#include <span>

#include <folly/CancellationToken.h>

#include "velox/common/base/IdentityProjection.h"
#include "velox/common/base/PrefixSortConfig.h"
#include "velox/exec/RowContainer.h"
#include "velox/exec/sort/RowSorter.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::exec {

/// Sorts vectors in memory: copies the input rows into a RowContainer, sorts
/// pointers to them, and copies the sorted rows out. It neither reserves
/// memory nor spills.
///
/// Internal to the sorting code in velox/exec: the interface may change as
/// the sorting code is reorganized.
class Sorter {
 public:
  /// Sorts rows of 'inputType' by the columns at 'sortColumnIndices', in the
  /// order of 'sortCompareFlags'. Allocates the rows from 'pool'.
  Sorter(
      const RowTypePtr& inputType,
      const std::vector<column_index_t>& sortColumnIndices,
      const std::vector<CompareFlags>& sortCompareFlags,
      common::PrefixSortConfig prefixSortConfig,
      memory::MemoryPool* pool);

  /// The runtime stat with the number of rows that sort() found already in
  /// sort order, and so output without sorting.
  static constexpr std::string_view kNumPresortedRows{
      RowSorter::kNumPresortedRows};

  /// Copies the rows of 'input', which has the input type, into the row
  /// container. Not allowed after sort().
  void addInput(const RowVector& input);

  /// Sorts the rows added so far. Skips the sort if they are already in sort
  /// order, so that rows that tie on the sort columns stay in input order.
  /// Allowed once, until clear(). Throws if 'cancellationToken' is cancelled
  /// during the sort.
  void sort(const folly::CancellationToken& cancellationToken = {});

  /// Returns true after sort(), until clear(), even if there were no rows to
  /// sort.
  bool isSorted() const {
    return sorted_;
  }

  /// Returns the sorted rows that copyNextRows() has not copied yet. Empty
  /// before sort().
  std::span<char* const> remainingSortedRows() const {
    return std::span(sortedRows_).subspan(numOutputRows_);
  }

  /// Copies the next 'output.size()' sorted rows into 'output', which has
  /// the input type, and moves past them. Requires sort().
  void copyNextRows(RowVector& output);

  /// Frees the rows and the sort order. Allows addInput() and sort() again.
  void clear();

  /// Returns the number of rows added since construction or the last clear().
  int64_t numRows() const {
    return data_->numRows();
  }

  /// Returns the estimated size of a row, or std::nullopt if there are no rows
  /// to estimate it from.
  std::optional<int64_t> estimateRowSize() const {
    return data_->estimateRowSize();
  }

  /// Estimates the bytes that addInput(input) allocates. Counts the flat size
  /// of 'input' as variable-width data only if the rows added so far have
  /// some, so input whose strings are all inline counts none. Underestimates
  /// the first input with out-of-line strings.
  int64_t estimateInputGrowthBytes(const RowVector& input) const;

  /// Returns the most bytes that sort() may allocate for the rows added so
  /// far.
  uint64_t sortRequiredBytes() const;

  /// The rows, with the sort columns first, then the other columns in input
  /// order, for a spiller to read and free. The container stays at the same
  /// address across clear(), so a spiller may keep it. clear() frees the rows,
  /// which invalidates the row pointers and remainingSortedRows().
  RowContainer* rowContainerForSpill() {
    return data_.get();
  }

  const RowContainer* testingRowContainer() const {
    return data_.get();
  }

  /// The type of the rows in rowContainerForSpill().
  const RowTypePtr& rowContainerType() const {
    return rowContainerType_;
  }

  /// Maps the columns of rowContainerForSpill() to the columns of the input.
  const std::vector<IdentityProjection>& columnMap() const {
    return columnMap_;
  }

  const std::vector<CompareFlags>& sortCompareFlags() const {
    return sortCompareFlags_;
  }

 private:
  const std::vector<CompareFlags> sortCompareFlags_;
  memory::MemoryPool* const pool_;

  // Maps the columns of 'data_' to the columns of the input.
  std::vector<IdentityProjection> columnMap_;

  // The type of the rows in 'data_'.
  RowTypePtr rowContainerType_;

  // The input rows, with the sort columns first.
  std::unique_ptr<RowContainer> data_;

  // Sorts the rows of 'data_'. Set by the constructor, after 'data_'.
  std::optional<RowSorter> rowSorter_;

  // Pointers to the rows of 'data_' in sort order, set by sort().
  std::vector<char*, memory::StlAllocator<char*>> sortedRows_;

  // The number of rows of 'sortedRows_' that copyNextRows() has copied.
  size_t numOutputRows_{0};

  // Set by sort(), even when there are no rows to sort, until clear().
  bool sorted_{false};
};

} // namespace facebook::velox::exec
