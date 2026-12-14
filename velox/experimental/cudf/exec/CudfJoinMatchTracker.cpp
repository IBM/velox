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
#include "velox/experimental/cudf/exec/CudfJoinIndices.h"
#include "velox/experimental/cudf/exec/CudfJoinMatchTracker.h"

#include <cudf/binaryop.hpp>
#include <cudf/column/column_factories.hpp>
#include <cudf/detail/utilities/stream_pool.hpp>
#include <cudf/scalar/scalar.hpp>
#include <cudf/search.hpp>

#include <span>

namespace facebook::velox::cudf_velox {

CudfJoinMatchTracker::CudfJoinMatchTracker(
    cudf::size_type numRows,
    cuda::stream_ref stream,
    rmm::device_async_resource_ref mr)
    : flags_(allFalseFlags(numRows, stream, mr)), stream_(stream) {}

void CudfJoinMatchTracker::update(
    cudf::column_view matchedIndices,
    cuda::stream_ref stream,
    rmm::device_async_resource_ref mr) {
  auto matchedInBatch =
      matchedFlags(matchedIndices, flags_->size(), stream, get_temp_mr());
  orFlags(matchedInBatch->view(), stream, mr);
}

void CudfJoinMatchTracker::merge(
    const CudfJoinMatchTracker& peer,
    cuda::stream_ref stream,
    rmm::device_async_resource_ref mr) {
  orFlags(peer.flags(stream), stream, mr);
  if (peer.stream_.get() != stream.get()) {
    // Order the free on the peer's allocation stream after the OR reads it.
    cudf::detail::join_streams(std::span{&stream, 1}, peer.stream_);
  }
}

cudf::column_view CudfJoinMatchTracker::flags(cuda::stream_ref stream) const {
  if (stream.get() != stream_.get()) {
    cudf::detail::join_streams(std::span{&stream_, 1}, stream);
  }
  return flags_->view();
}

std::unique_ptr<cudf::column> CudfJoinMatchTracker::matchedIndices(
    cuda::stream_ref stream,
    rmm::device_async_resource_ref mr) const {
  return CudfJoinIndices::fromMask(
      flags(stream), CudfJoinIndices::MaskType::kTrue, stream, mr);
}

std::unique_ptr<cudf::column> CudfJoinMatchTracker::unmatchedIndices(
    cuda::stream_ref stream,
    rmm::device_async_resource_ref mr) const {
  return CudfJoinIndices::fromMask(
      flags(stream), CudfJoinIndices::MaskType::kFalse, stream, mr);
}

std::unique_ptr<cudf::column> CudfJoinMatchTracker::matchedFlags(
    cudf::column_view matchedIndices,
    cudf::size_type numRows,
    cuda::stream_ref stream,
    rmm::device_async_resource_ref mr) {
  auto rowIndices = CudfJoinIndices::sequence(numRows, stream, get_temp_mr());
  return cudf::contains(
      matchedIndices, rowIndices->view(), stream, withTempMr(mr));
}

std::unique_ptr<cudf::column> CudfJoinMatchTracker::allFalseFlags(
    cudf::size_type numRows,
    cuda::stream_ref stream,
    rmm::device_async_resource_ref mr) {
  auto falseScalar = cudf::numeric_scalar<bool>(false, true, stream, tempMrs());
  return cudf::make_column_from_scalar(
      falseScalar, numRows, stream, withTempMr(mr));
}

void CudfJoinMatchTracker::orFlags(
    cudf::column_view otherFlags,
    cuda::stream_ref stream,
    rmm::device_async_resource_ref mr) {
  const bool crossStream = stream.get() != stream_.get();
  auto updatedFlags = cudf::binary_operation(
      flags(stream),
      otherFlags,
      cudf::binary_operator::BITWISE_OR,
      cudf::data_type{cudf::type_id::BOOL8},
      stream,
      withTempMr(mr));
  if (crossStream) {
    // Free the old flags on their allocation stream only after the OR reads
    // them.
    cudf::detail::join_streams(std::span{&stream, 1}, stream_);
  }
  flags_ = std::move(updatedFlags);
  stream_ = stream;
}

} // namespace facebook::velox::cudf_velox
