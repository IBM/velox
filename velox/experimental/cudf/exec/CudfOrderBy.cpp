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

#include "velox/experimental/cudf/CudfNoDefaults.h"
#include "velox/experimental/cudf/exec/CudfOrderBy.h"
#include "velox/experimental/cudf/exec/GpuResources.h"
#include "velox/experimental/cudf/exec/NvtxHelper.h"
#include "velox/experimental/cudf/exec/Utilities.h"

#include "velox/core/PlanNode.h"

#include <cudf/copying.hpp>
#include <cudf/filling.hpp>
#include <cudf/lists/lists_column_view.hpp>
#include <cudf/merge.hpp>
#include <cudf/scalar/scalar.hpp>
#include <cudf/sorting.hpp>

#include <algorithm>
#include <limits>
#include <numeric>

namespace facebook::velox::cudf_velox {

CudfOrderBy::CudfOrderBy(
    int32_t operatorId,
    exec::DriverCtx* driverCtx,
    const std::shared_ptr<const core::OrderByNode>& orderByNode)
    : CudfOperatorBase(
          operatorId,
          driverCtx,
          orderByNode->outputType(),
          orderByNode->id(),
          "CudfOrderBy",
          nvtx3::rgb{64, 224, 208}, // Turquoise
          NvtxMethodFlag::kAll,
          std::nullopt,
          orderByNode),
      planNodeBoundary_{core::PlanNode::Boundary::kBoth},
      inputsAreSorted_{false} {
  initializeSortKeys(orderByNode->sortingKeys(), orderByNode->sortingOrders());
}

CudfOrderBy::CudfOrderBy(
    int32_t operatorId,
    exec::DriverCtx* driverCtx,
    const std::shared_ptr<const core::MergeExchangeNode>& mergeExchangeNode)
    : CudfOperatorBase(
          operatorId,
          driverCtx,
          mergeExchangeNode->outputType(),
          mergeExchangeNode->id(),
          "CudfOrderBy",
          nvtx3::rgb{64, 224, 208}, // Turquoise
          NvtxMethodFlag::kAll,
          std::nullopt,
          mergeExchangeNode),
      planNodeBoundary_{core::PlanNode::Boundary::kOutput},
      inputsAreSorted_{true} {
  initializeSortKeys(
      mergeExchangeNode->sortingKeys(), mergeExchangeNode->sortingOrders());
}

void CudfOrderBy::initializeSortKeys(
    const std::vector<core::FieldAccessTypedExprPtr>& sortingKeys,
    const std::vector<core::SortOrder>& sortingOrders) {
  sortKeys_.reserve(sortingKeys.size());
  columnOrder_.reserve(sortingKeys.size());
  nullOrder_.reserve(sortingKeys.size());
  for (size_t i = 0; i < sortingKeys.size(); ++i) {
    const auto channel = exec::exprToChannel(sortingKeys[i].get(), outputType_);
    VELOX_CHECK(
        channel != kConstantChannel,
        "OrderBy doesn't allow constant sorting keys");
    sortKeys_.push_back(channel);
    const auto& sortingOrder = sortingOrders[i];
    columnOrder_.push_back(
        sortingOrder.isAscending() ? cudf::order::ASCENDING
                                   : cudf::order::DESCENDING);
    nullOrder_.push_back(
        (sortingOrder.isNullsFirst() ^ !sortingOrder.isAscending())
            ? cudf::null_order::BEFORE
            : cudf::null_order::AFTER);
  }
}

void CudfOrderBy::doAddInput(RowVectorPtr input) {
  // Accumulate inputs
  if (input->size() > 0) {
    auto cudfInput = std::dynamic_pointer_cast<CudfVector>(input);
    VELOX_CHECK_NOT_NULL(cudfInput);
    inputs_.push_back(std::move(cudfInput));
  }
}

namespace {

// Returns true if the rows of 'keys' are in 'columnOrder' and 'nullOrder'.
bool isSorted(
    const cudf::table_view& keys,
    const std::vector<cudf::order>& columnOrder,
    const std::vector<cudf::null_order>& nullOrder,
    cuda::stream_ref stream) {
  if (!cudf::has_nested_columns(keys)) {
    return cudf::is_sorted(keys, columnOrder, nullOrder, stream);
  }

  // TODO: Remove the row index once cudf::is_sorted accepts equal adjacent
  // rows for nested keys (https://github.com/NVIDIA/cudf/issues/25964).
  // Strictly increasing, it breaks every tie.
  cudf::numeric_scalar<cudf::size_type> zero(0, true, stream, tempMrs());
  const auto rowIndex =
      cudf::sequence(keys.num_rows(), zero, stream, tempMrs());
  std::vector<cudf::column_view> columns(keys.begin(), keys.end());
  columns.push_back(rowIndex->view());
  auto tieBreakOrder = columnOrder;
  tieBreakOrder.push_back(cudf::order::ASCENDING);
  auto tieBreakNullOrder = nullOrder;
  tieBreakNullOrder.push_back(cudf::null_order::AFTER);
  return cudf::is_sorted(
      cudf::table_view{columns}, tieBreakOrder, tieBreakNullOrder, stream);
}

// Returns true if 'column' is, or holds at any depth, a list of structs.
bool hasListOfStructs(const cudf::column_view& column) {
  if (column.type().id() == cudf::type_id::LIST &&
      column.num_children() > cudf::lists_column_view::child_column_index &&
      column.child(cudf::lists_column_view::child_column_index).type().id() ==
          cudf::type_id::STRUCT) {
    return true;
  }
  return std::any_of(
      column.child_begin(), column.child_end(), hasListOfStructs);
}

} // namespace

void CudfOrderBy::doNoMoreInput() {
  Operator::noMoreInput();

  if (inputs_.empty()) {
    return;
  }

  if (inputsAreSorted_ && inputs_.size() == 1) {
    auto& input = inputs_.front();
    if (isSorted(
            input->getTableView().select(sortKeys_),
            columnOrder_,
            nullOrder_,
            input->stream())) {
      // A single sorted input is the result.
      outputTable_ = std::move(input);
      inputs_.clear();
      return;
    }
    recordSortFallback();
  }

  // cudf::merge merges k inputs in k - 1 pairwise merges; see kMaxMergeInputs.
  bool mergeRuns = inputsAreSorted_ && inputs_.size() > 1 &&
      inputs_.size() <= kMaxMergeInputs;
  if (mergeRuns) {
    // TODO: Merge these keys too once cuDF compares sliced lists of structs
    // correctly (https://github.com/NVIDIA/cudf/issues/25965 and
    // https://github.com/NVIDIA/cudf/issues/25966). The runs to merge are
    // slices of the concatenated table.
    const auto keys = inputs_.front()->getTableView().select(sortKeys_);
    mergeRuns = std::ranges::none_of(keys, hasListOfStructs);
  }
  // Where the inputs meet in the concatenated table.
  std::vector<cudf::size_type> splitPoints;
  int64_t numRows = 0;
  if (mergeRuns) {
    splitPoints.reserve(inputs_.size() - 1);
    for (size_t i = 0; i < inputs_.size(); ++i) {
      numRows += inputs_[i]->size();
      VELOX_CHECK_LE(
          numRows,
          std::numeric_limits<cudf::size_type>::max(),
          "Merge exchange input exceeds the cuDF row limit");
      if (i + 1 < inputs_.size()) {
        splitPoints.push_back(static_cast<cudf::size_type>(numRows));
      }
    }
  }

  auto stream = cudfGlobalStreamPool().get_stream();
  // Using the output memory resource to allow spilling to CPU memory.
  auto tbl = getConcatenatedTable(
      std::exchange(inputs_, {}), outputType_, stream, get_output_mr());

  VELOX_CHECK_NOT_NULL(tbl);
  if (mergeRuns) {
    VELOX_CHECK_EQ(
        tbl->num_rows(),
        numRows,
        "The concatenated table does not hold the merge exchange input rows");
  }

  auto result = mergeRuns ? mergeSortedRuns(tbl->view(), splitPoints, stream)
                          : sortRows(tbl->view(), stream);
  auto const size = result->num_rows();
  outputTable_ = std::make_shared<CudfVector>(
      pool(), outputType_, size, std::move(result), stream);
}

std::unique_ptr<cudf::table> CudfOrderBy::sortRows(
    const cudf::table_view& rows,
    cuda::stream_ref stream) {
  auto keys = rows.select(sortKeys_);
  return cudf::sort_by_key(
      rows,
      keys,
      columnOrder_,
      nullOrder_,
      stream,
      withTempMr(get_output_mr()));
}

std::unique_ptr<cudf::table> CudfOrderBy::mergeSortedRuns(
    const cudf::table_view& rows,
    const std::vector<cudf::size_type>& splitPoints,
    cuda::stream_ref stream) {
  // Merge only the keys and a row index, then gather the rows once:
  // cudf::merge copies every column it is given at each pairwise merge.
  cudf::numeric_scalar<cudf::size_type> zero(0, true, stream, tempMrs());
  auto rowIndex = cudf::sequence(rows.num_rows(), zero, stream, tempMrs());
  std::vector<cudf::column_view> keyColumns;
  keyColumns.reserve(sortKeys_.size() + 1);
  for (const auto key : sortKeys_) {
    keyColumns.push_back(rows.column(key));
  }
  keyColumns.push_back(rowIndex->view());
  const auto runs =
      cudf::split(cudf::table_view{keyColumns}, splitPoints, stream);
  std::vector<cudf::size_type> keyIndices(sortKeys_.size());
  std::iota(keyIndices.begin(), keyIndices.end(), 0);

  // cudf::merge drops and duplicates rows of an unsorted input, so check each
  // input first.
  for (const auto& run : runs) {
    if (!isSorted(run.select(keyIndices), columnOrder_, nullOrder_, stream)) {
      recordSortFallback();
      rowIndex.reset();
      return sortRows(rows, stream);
    }
  }

  auto merged = cudf::merge(
      runs, keyIndices, columnOrder_, nullOrder_, stream, tempMrs());
  stats_.wlock()->addRuntimeStat(
      kMergedInputs, RuntimeCounter(static_cast<int64_t>(runs.size())));

  // Only the merged row index is needed; free the key copies first.
  auto gatherMap = std::move(merged->release().back());
  rowIndex.reset();

  return cudf::gather(
      rows,
      gatherMap->view(),
      cudf::out_of_bounds_policy::DONT_CHECK,
      stream,
      withTempMr(get_output_mr()));
}

void CudfOrderBy::recordSortFallback() {
  LOG(WARNING) << "CudfOrderBy: an input of the merge exchange is not sorted "
                  "by its keys; sorting the rows instead";
  stats_.wlock()->addRuntimeStat(kSortFallbacks, RuntimeCounter(1));
}

RowVectorPtr CudfOrderBy::doGetOutput() {
  if (finished_ || !noMoreInput_) {
    return nullptr;
  }
  finished_ = true;
  return outputTable_;
}

void CudfOrderBy::doClose() {
  Operator::close();
  // Release stored inputs. close() can run before noMoreInput() (task
  // cancellation), in which case inputs_ still holds CudfVectors and this
  // clear is real work. After noMoreInput(), inputs_ was std::exchange'd
  // away and this is a no-op.
  //
  // outputTable_ is freed on the stream that allocated it, after the work
  // that wrote it. No host sync.
  inputs_.clear();
  outputTable_.reset();
}
} // namespace facebook::velox::cudf_velox
