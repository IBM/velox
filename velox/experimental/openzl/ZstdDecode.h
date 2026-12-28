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

#include <cuda_runtime_api.h>

#include "velox/experimental/openzl/ZstdFrame.h"

namespace facebook::velox::openzl {

/// Alignment that decodeZstdFrames requires of its scratch.
constexpr size_t kZstdScratchAlignment = 256;

/// The device scratch bytes that decodeZstdFrames needs for @p numFrames
/// frames whose contents add up to @p totalDstSize bytes. Each frame takes
/// scratch for its own size.
size_t zstdDecodeScratchBytes(size_t numFrames, size_t totalDstSize);

/// Enqueues the decode of the @p numFrames zstd frames whose descriptors are
/// in device memory at @p frames_d, and returns without waiting for the
/// device. @p maxDstSize must bound every frame's @c dstSize, and
/// @p totalDstSize must be their sum.
///
/// Frames decode independently. Skippable frames after a frame, up to its
/// @c srcSize, are skipped. Dictionaries, a skippable frame in place of a
/// frame, frames without a content size, and content checksums are not
/// supported: the decoder skips the checksum, and reports the others per
/// frame in @p statuses_d, one ZstdFrameStatus per frame. A frame whose status
/// is not ok has unspecified destination content.
///
/// @p scratch_d has at least zstdDecodeScratchBytes bytes, aligned to
/// kZstdScratchAlignment, and stays allocated until @p stream reaches this
/// work. With @p done_d, done_d[i] becomes 1 once frame i is written.
///
/// The decode path is chosen by the number of frames and @p maxDstSize. A
/// caller that pads @p numFrames with empty frames, which the decoder
/// rejects without reading, passes the frames it expects in
/// @p pathFrames; 0 chooses by @p numFrames.
///
/// Returns cudaErrorInvalidValue for invalid arguments, else the error of
/// the launches.
cudaError_t decodeZstdFrames(
    const ZstdFrame* frames_d,
    size_t numFrames,
    size_t maxDstSize,
    size_t totalDstSize,
    ZstdFrameStatus* statuses_d,
    void* scratch_d,
    size_t scratchBytes,
    cudaStream_t stream,
    uint32_t* done_d = nullptr,
    size_t pathFrames = 0);

} // namespace facebook::velox::openzl
