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

#include "velox/experimental/openzl/PieceSize.h"

#include <algorithm>

#include <cuda_runtime.h>

namespace facebook::velox::openzl {
namespace {

__global__ void pieceSizesKernel(
    const uint8_t* const* pieces,
    const uint64_t* pieceBytes,
    uint64_t* sizes,
    uint32_t* codes,
    size_t numPieces) {
  for (size_t i = blockIdx.x * size_t{blockDim.x} + threadIdx.x; i < numPieces;
       i += size_t{gridDim.x} * blockDim.x) {
    uint64_t size = 0;
    codes[i] = static_cast<uint32_t>(
        pieceDecompressedSize(pieces[i], pieceBytes[i], size));
    sizes[i] = size;
  }
}

} // namespace

int launchPieceDecompressedSizes(
    const uint8_t* const* pieces_d,
    const uint64_t* pieceBytes_d,
    uint64_t* sizes_d,
    uint32_t* codes_d,
    size_t numPieces,
    void* stream) {
  if (numPieces == 0) {
    return 0;
  }
  constexpr unsigned kThreads = 256;
  const auto blocks = static_cast<unsigned>(
      std::min<size_t>((numPieces + kThreads - 1) / kThreads, 65535));
  pieceSizesKernel<<<blocks, kThreads, 0, static_cast<cudaStream_t>(stream)>>>(
      pieces_d, pieceBytes_d, sizes_d, codes_d, numPieces);
  return static_cast<int>(cudaGetLastError());
}

} // namespace facebook::velox::openzl
