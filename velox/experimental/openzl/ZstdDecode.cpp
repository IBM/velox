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

#include "velox/experimental/openzl/ZstdDecode.h"

#include <algorithm>
#include <cstdint>
#include <limits>

#include "velox/experimental/openzl/ZstdDecodeKernels.cuh"

namespace facebook::velox::openzl {

size_t zstdDecodeScratchBytes(size_t numFrames, size_t totalDstSize) {
  return zstd::decodeScratchBytes(numFrames, totalDstSize);
}

cudaError_t decodeZstdFrames(
    const ZstdFrame* frames_d,
    size_t numFrames,
    size_t maxDstSize,
    size_t totalDstSize,
    ZstdFrameStatus* statuses_d,
    void* scratch_d,
    size_t scratchBytes,
    cudaStream_t stream,
    uint32_t* done_d,
    size_t pathFrames) {
  if (numFrames == 0) {
    return cudaSuccess;
  }
  const size_t needed = zstdDecodeScratchBytes(numFrames, totalDstSize);
  const bool badScratch = needed != 0 &&
      (scratch_d == nullptr ||
       reinterpret_cast<uintptr_t>(scratch_d) % kZstdScratchAlignment != 0);
  if (numFrames > std::numeric_limits<uint32_t>::max() || frames_d == nullptr ||
      statuses_d == nullptr || scratchBytes < needed || badScratch) {
    return cudaErrorInvalidValue;
  }
  return zstd::launchDecodeFrames(
      frames_d,
      static_cast<uint32_t>(numFrames),
      maxDstSize,
      totalDstSize,
      reinterpret_cast<uint32_t*>(statuses_d),
      scratch_d,
      scratchBytes,
      stream,
      done_d,
      static_cast<uint32_t>(
          std::min<size_t>(pathFrames, std::numeric_limits<uint32_t>::max())));
}

} // namespace facebook::velox::openzl
