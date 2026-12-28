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

#include "velox/experimental/openzl/BatchCopy.h"

#include <algorithm>

namespace facebook::velox::openzl {
namespace {

constexpr int kThreads = 256;

__global__ void __launch_bounds__(kThreads) batchCopyKernel(
    const BatchCopyPiece* __restrict__ pieces,
    size_t numPieces,
    const uint32_t* __restrict__ numPieces_d) {
  if (numPieces_d != nullptr) {
    numPieces = *numPieces_d;
  }
  for (size_t p = blockIdx.x; p < numPieces; p += gridDim.x) {
    const BatchCopyPiece piece = pieces[p];
    std::byte* const dst = piece.dst_d;
    const std::byte* const src = piece.src_d;
    const uint64_t size = piece.size;
    const bool aligned =
        ((reinterpret_cast<uintptr_t>(dst) | reinterpret_cast<uintptr_t>(src)) &
         15) == 0;
    uint64_t done = 0;
    if (aligned) {
      const uint64_t vectors = size / 16;
      auto* const dst16 = reinterpret_cast<uint4*>(dst);
      const auto* const src16 = reinterpret_cast<const uint4*>(src);
      for (uint64_t i = threadIdx.x; i < vectors; i += kThreads) {
        dst16[i] = src16[i];
      }
      done = vectors * 16;
    }
    for (uint64_t i = done + threadIdx.x; i < size; i += kThreads) {
      dst[i] = src[i];
    }
  }
}

} // namespace

cudaError_t launchBatchCopy(
    const BatchCopyPiece* pieces_d,
    size_t numPieces,
    cudaStream_t stream) {
  if (numPieces == 0) {
    return cudaSuccess;
  }
  const unsigned grid =
      static_cast<unsigned>(std::min<size_t>(numPieces, 65535));
  batchCopyKernel<<<grid, kThreads, 0, stream>>>(pieces_d, numPieces, nullptr);
  return cudaGetLastError();
}

cudaError_t launchBatchCopyCounted(
    const BatchCopyPiece* pieces_d,
    const uint32_t* numPieces_d,
    size_t maxPieces,
    cudaStream_t stream) {
  if (maxPieces == 0) {
    return cudaSuccess;
  }
  const unsigned grid =
      static_cast<unsigned>(std::min<size_t>(maxPieces, 65535));
  batchCopyKernel<<<grid, kThreads, 0, stream>>>(
      pieces_d, maxPieces, numPieces_d);
  return cudaGetLastError();
}

} // namespace facebook::velox::openzl
