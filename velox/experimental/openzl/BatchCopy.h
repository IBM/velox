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

#include <cuda_runtime_api.h>

#include <cstddef>
#include <cstdint>

namespace facebook::velox::openzl {

/// One device-to-device copy of a batch copy kernel.
struct BatchCopyPiece {
  /// Device address to copy to.
  std::byte* dst_d;
  /// Device address to copy from.
  const std::byte* src_d;
  /// Bytes to copy, at most kBatchCopyPieceBytes.
  uint64_t size;
};

/// Largest piece that one CTA copies; callers split larger copies.
inline constexpr uint64_t kBatchCopyPieceBytes = 64 * 1024;

/// Copies each of the @p numPieces pieces at @p pieces_d, which is in device
/// memory, on @p stream. Each piece is at most @c kBatchCopyPieceBytes.
cudaError_t launchBatchCopy(
    const BatchCopyPiece* pieces_d,
    size_t numPieces,
    cudaStream_t stream);

/// Copies the pieces pieces_d[0, *numPieces_d), whose count is in device
/// memory and at most @p maxPieces, on @p stream.
cudaError_t launchBatchCopyCounted(
    const BatchCopyPiece* pieces_d,
    const uint32_t* numPieces_d,
    size_t maxPieces,
    cudaStream_t stream);

} // namespace facebook::velox::openzl
