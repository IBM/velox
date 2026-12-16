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

#include "velox/exec/Sorter.h"

#include "velox/common/base/RuntimeMetrics.h"
#include "velox/exec/PrefixSort.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::exec {

Sorter::Sorter(
    const RowTypePtr& inputType,
    const std::vector<column_index_t>& sortColumnIndices,
    const std::vector<CompareFlags>& sortCompareFlags,
    common::PrefixSortConfig prefixSortConfig,
    memory::MemoryPool* pool)
    : sortCompareFlags_(sortCompareFlags),
      prefixSortConfig_(prefixSortConfig),
      pool_(pool),
      sortedRows_(0, memory::StlAllocator<char*>(*pool)) {
  VELOX_CHECK_GE(inputType->size(), sortCompareFlags_.size());
  VELOX_CHECK_GT(sortCompareFlags_.size(), 0);
  VELOX_CHECK_EQ(sortColumnIndices.size(), sortCompareFlags_.size());

  std::vector<TypePtr> sortedColumnTypes;
  std::vector<TypePtr> nonSortedColumnTypes;
  std::vector<std::string> rowContainerNames;
  std::vector<TypePtr> rowContainerTypes;
  sortedColumnTypes.reserve(sortColumnIndices.size());
  nonSortedColumnTypes.reserve(inputType->size() - sortColumnIndices.size());
  rowContainerNames.reserve(inputType->size());
  rowContainerTypes.reserve(inputType->size());
  columnMap_.reserve(inputType->size());
  std::unordered_set<column_index_t> sortedChannelSet;

  // Sort columns first.
  for (column_index_t i = 0; i < sortColumnIndices.size(); ++i) {
    const auto channel = sortColumnIndices.at(i);
    columnMap_.emplace_back(i, channel);
    sortedColumnTypes.emplace_back(inputType->childAt(channel));
    rowContainerTypes.emplace_back(inputType->childAt(channel));
    rowContainerNames.emplace_back(inputType->nameOf(channel));
    sortedChannelSet.emplace(channel);
  }

  // Then the other columns, in input order.
  auto nonSortedIndex = static_cast<column_index_t>(sortCompareFlags_.size());
  for (column_index_t i = 0; i < inputType->size(); ++i) {
    if (sortedChannelSet.count(i) != 0) {
      continue;
    }
    columnMap_.emplace_back(nonSortedIndex++, i);
    nonSortedColumnTypes.emplace_back(inputType->childAt(i));
    rowContainerTypes.emplace_back(inputType->childAt(i));
    rowContainerNames.emplace_back(inputType->nameOf(i));
  }

  // NOTE: do not enable 'useListRowIndex' here. It makes RowContainer::newRow()
  // eagerly push each row pointer into a pool-backed 'rowPointers_' vector,
  // which grows by doubling reallocation during input accumulation. Under
  // memory pressure (e.g. a large/skewed OrderBy), that reallocation goes
  // through memory arbitration (growCapacity) and can OOM in addInput -- the
  // sort cannot spill its way out because the index is not spillable. The
  // listRowsFast speedup is not worth this failure mode; listRows() falls back
  // to scanning when the index is absent.
  data_ = std::make_unique<RowContainer>(
      sortedColumnTypes, nonSortedColumnTypes, pool_);
  rowContainerType_ =
      ROW(std::move(rowContainerNames), std::move(rowContainerTypes));
}

void Sorter::addInput(const RowVector& input) {
  VELOX_CHECK(!sorted_, "addInput() after sort() is not allowed");

  // Allocate a row for each input row.
  const SelectivityVector allRows(input.size());
  std::vector<char*> rows(input.size());
  for (int row = 0; row < input.size(); ++row) {
    rows[row] = data_->newRow();
  }

  // Copy the input into the rows, column by column.
  for (const auto& columnProjection : columnMap_) {
    DecodedVector decoded(
        *input.childAt(columnProjection.outputChannel), allRows);
    data_->store(
        decoded,
        folly::Range(rows.data(), input.size()),
        columnProjection.inputChannel);
  }
}

int64_t Sorter::estimateInputGrowthBytes(const RowVector& input) const {
  // Count variable-width bytes only once the rows hold some, using the flat
  // size of the input as their bound.
  const int64_t variableWidthBytes = data_->usedVariableWidthBytes() > 0
      ? static_cast<int64_t>(input.estimateFlatSize())
      : 0;
  return data_->maxGrowthBytes(input.size(), variableWidthBytes);
}

namespace {

// Returns true if 'rows' are in the order of 'compareFlags'. Ties may be in any
// order.
bool inSortOrder(
    const RowContainer& data,
    const std::vector<CompareFlags>& compareFlags,
    std::span<char* const> rows) {
  // Compares rows spread across 'rows' before comparing every neighbor, so
  // that most input that is not in order is rejected after a few comparisons.
  // Any small number works. 10 costs 9 comparisons, which is little next to a
  // sort or a full scan.
  constexpr size_t kNumSamples{10};
  if (rows.size() > kNumSamples) {
    for (size_t i = 1; i < kNumSamples; ++i) {
      if (data.compareRows(
              rows[rows.size() * (i - 1) / kNumSamples],
              rows[rows.size() * i / kNumSamples],
              compareFlags) > 0) {
        return false;
      }
    }
  }

  // Compare every row with the next.
  for (size_t i = 1; i < rows.size(); ++i) {
    if (data.compareRows(rows[i - 1], rows[i], compareFlags) > 0) {
      return false;
    }
  }
  return true;
}

} // namespace

void Sorter::sort(const folly::CancellationToken& cancellationToken) {
  VELOX_CHECK(!sorted_, "sort() must not be called twice before clear()");
  sorted_ = true;
  const auto numRows = data_->numRows();
  if (numRows == 0) {
    return;
  }

  // List the rows. They come in input order, since none were erased.
  // TODO: Reuse 'RowContainer::rowPointers_'.
  sortedRows_.resize(numRows);
  RowContainerIterator iter;
  data_->listRows(&iter, std::span(sortedRows_.data(), numRows));

  // Sort them, unless they are in order already.
  if (inSortOrder(*data_, sortCompareFlags_, sortedRows_)) {
    addThreadLocalRuntimeStat(
        kNumPresortedRows,
        RuntimeCounter(numRows, RuntimeCounter::Unit::kNone));
    return;
  }
  PrefixSort::sort(
      data_.get(),
      sortCompareFlags_,
      prefixSortConfig_,
      pool_,
      sortedRows_,
      cancellationToken);
}

void Sorter::copyNextRows(RowVector& output) {
  VELOX_CHECK(sorted_, "copyNextRows() before sort() is not allowed");
  VELOX_CHECK_LE(output.size(), remainingSortedRows().size());
  for (const auto& columnProjection : columnMap_) {
    data_->extractColumn(
        sortedRows_.data() + numOutputRows_,
        output.size(),
        columnProjection.inputChannel,
        output.childAt(columnProjection.outputChannel));
  }
  numOutputRows_ += output.size();
}

void Sorter::clear() {
  data_->clear();
  sortedRows_.clear();
  sortedRows_.shrink_to_fit();
  numOutputRows_ = 0;
  sorted_ = false;
}

uint64_t Sorter::sortRequiredBytes() const {
  return data_->numRows() * sizeof(char*) +
      PrefixSort::maxRequiredBytes(
             data_.get(), sortCompareFlags_, prefixSortConfig_, pool_);
}

} // namespace facebook::velox::exec
