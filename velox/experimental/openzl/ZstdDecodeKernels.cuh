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

#include <cstddef>
#include <cstdint>

#include <cuda_runtime.h>

#include "velox/experimental/openzl/ZstdFrame.h"

// Launchers of the CUDA zstd decode kernels. They return CUDA errors instead
// of throwing, so the host wrapper can report them.

namespace facebook::velox::openzl::zstd {

/// Decode paths of launchDecodeFrames.
enum class DecodePath {
  /// Two warps per frame for small batches of frames of one block or
  /// less, the block pipeline for the other batches.
  automatic,
  /// The block pipeline for every batch.
  pipeline,
  /// Two warps per frame for every batch: one decodes sequences, the
  /// other executes them.
  twoWarp,
  /// The warp-per-frame kernel for every batch.
  warpPerFrame,
};

/// Testing aid: every launch takes @p path.
void setDecodePathForTesting(DecodePath path);

/// Device scratch bytes for @p numFrames frames of at most @p maxDstSize bytes.
/// Scratch bytes for @p numFrames frames whose content sizes add up to
/// @p totalDstSize.
size_t decodeScratchBytes(size_t numFrames, size_t totalDstSize);

/**
 * Enqueues the decode of @p numFrames frames whose descriptors are already in
 * device memory at @p frames_d. Writes one ZstdFrameStatus per frame to
 * @p statuses_d. @p scratch_d holds at least
 * decodeScratchBytes(numFrames, totalDstSize) bytes. @p maxDstSize bounds
 * and @p totalDstSize is the sum of the frames' @c dstSize. When @p done_d
 * is not null, the pipeline sets done_d[i] to 1 once frame i is written, for
 * consumers that run beside it; frames of the other paths are not marked.
 */
cudaError_t launchDecodeFrames(
    const ZstdFrame* frames_d,
    uint32_t numFrames,
    size_t maxDstSize,
    size_t totalDstSize,
    uint32_t* statuses_d,
    void* scratch_d,
    size_t scratchBytes,
    cudaStream_t stream,
    uint32_t* done_d = nullptr,
    uint32_t pathFrames = 0);

} // namespace facebook::velox::openzl::zstd
