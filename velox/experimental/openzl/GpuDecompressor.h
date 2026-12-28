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
#include <functional>
#include <map>
#include <memory>
#include <span>
#include <string>

#include "velox/experimental/openzl/ShapeProgram.h"

// OpenZL's decompression context, ZL_DCtx.
struct ZL_DCtx_s;

namespace facebook::velox::openzl {

/// One compressed OpenZL frame and the place of its output.
struct GpuFrame {
  /// The frame in device memory.
  const void* src_d{nullptr};
  /// A host copy of the frame, or null. Frames that the GPU path does not
  /// decode are decoded on the CPU, from this copy or else from a copy of
  /// src_d.
  const void* src_h{nullptr};
  /// Bytes of the frame.
  size_t srcSize{0};
  /// Device memory for the decompressed bytes.
  void* dst_d{nullptr};
  /// Bytes at dst_d. The decode fails if the frame decompresses to more.
  size_t dstCapacity{0};
};

/// Device memory for the temporary buffers of a GpuDecompressor. Both calls
/// are in the order of @p stream: memory that is freed may be reused by
/// work that comes later on the stream.
class GpuDecompressorMemory {
 public:
  virtual ~GpuDecompressorMemory() = default;

  /// Returns @p bytes of device memory for work that comes later on
  /// @p stream. Throws if there is no memory.
  virtual void* allocate(size_t bytes, cudaStream_t stream) = 0;

  /// Frees @p ptr from allocate(@p bytes). @p stream is null when a
  /// GpuDecompressor is destroyed, after the work that uses the memory is
  /// done. An error is then logged, not thrown.
  virtual void free(void* ptr, size_t bytes, cudaStream_t stream) = 0;
};

/// Counts over the life of a GpuDecompressor.
struct GpuDecompressorStats {
  /// Calls of decompress() and decompressAsync().
  uint64_t calls{0};
  /// Frames decoded on the GPU.
  uint64_t gpuFrames{0};
  /// Frames decoded on the CPU, because the GPU path does not decode their
  /// codecs or graph.
  uint64_t cpuFrames{0};
  /// Distinct frame shapes (codec graphs) seen.
  uint64_t shapes{0};
  /// The shapes that the GPU path decodes.
  uint64_t gpuShapes{0};
  /// Calls that ran the setup kernels twice because they met new shapes.
  uint64_t setupRetries{0};
  /// Calls planned on the device whose totals did not fit the decode block,
  /// which then ran again with a larger one.
  uint64_t planRetries{0};
  /// Setup and decode launches planned on the device, retries included.
  uint64_t devicePlans{0};

  /// Frames decoded on the CPU, by the reason the GPU path does not take
  /// them.
  std::map<std::string, uint64_t> cpuFramesByReason;
};

/// Decodes batches of OpenZL frames on the GPU.
///
/// The GPU path takes frames with one chunk and one output whose codecs are
/// zstd, field_lz, fse and huffman (deprecated and v2), fse_ncount,
/// flatpack, splitn, quantize, transpose_split, delta_int, tokenize,
/// bitpack, range_pack, constant and the little-endian conversions. That
/// covers the frames that Nimble writes with OpenZL. Other frames are
/// decoded with OpenZL on the CPU and copied to their destination.
///
/// A frame's shape is its codec graph. The host builds a decode program for
/// each new shape from the frame header and keeps it for later calls. The
/// frames of a call are parsed, sized and placed by kernels, and the device
/// makes the plan: the runs go to a decode block that the host allocated
/// from the sizes of earlier calls, and the decoders launch with counts in
/// device memory. A call then waits for the device once, after the decode.
/// It decodes again if the plan did not fit the block or a frame had a new
/// shape.
///
/// Allocates the temporary device memory of a call when the call starts and
/// frees it when decompress() or finish() returns or throws. Between calls
/// only the table of the learned shapes stays on the device.
///
/// Not thread safe: use one per thread, or serialize the calls.
class GpuDecompressor {
 public:
  struct Options {
    /// Provides the temporary device buffers; null uses cudaMallocAsync.
    std::shared_ptr<GpuDecompressorMemory> memory;

    /// Prepares the OpenZL context of the CPU path once, for example to
    /// register custom codecs. Null leaves it as created.
    std::function<void(ZL_DCtx_s*)> configureCpuContext;

    /// Plans on the host: the setup results go to the host, which allocates
    /// by the totals and launches the decode with host counts. Two round
    /// trips per call, one with zstd. For comparing with the plan made on
    /// the device.
    bool planOnHost{false};

    /// Scales the room of the decode block that a call planned on the device
    /// starts with, before it knows the sizes. A smaller room makes calls
    /// run again with a larger one; 0 gives the least room, for tests.
    double planRoomScale{1.0};
  };

  GpuDecompressor();

  explicit GpuDecompressor(Options options);

  ~GpuDecompressor();

  GpuDecompressor(const GpuDecompressor&) = delete;
  GpuDecompressor& operator=(const GpuDecompressor&) = delete;
  GpuDecompressor(GpuDecompressor&&) = delete;
  GpuDecompressor& operator=(GpuDecompressor&&) = delete;

  /// Enqueues the decode of @p frames on @p stream and returns the size of
  /// each frame's output in @p sizes, which has one entry per frame. The
  /// outputs are complete when @p stream reaches the end of the work. Waits
  /// for the device once, and again to learn new shapes, to grow the decode
  /// block or to decode frames on the CPU. Throws if a frame is corrupt or
  /// its output does not fit its destination.
  void decompress(
      std::span<const GpuFrame> frames,
      std::span<size_t> sizes,
      cudaStream_t stream);

  /// Enqueues the decode of @p frames on @p stream and returns without
  /// waiting. The device makes the plan: it sizes every frame, places its
  /// runs in a decode block allocated before the sizes are known and
  /// launches the decoders with counts in device memory. The caller
  /// synchronizes @p stream and then calls finish(). @p frames and their
  /// memory must stay valid until finish() returns. Nothing else may be
  /// called in between.
  void decompressAsync(std::span<const GpuFrame> frames, cudaStream_t stream);

  /// Completes the last decompressAsync() after the caller synchronized
  /// @p stream. Writes the size of each frame's output to @p sizes. Decodes
  /// again, waiting for @p stream, if the plan did not fit the decode block
  /// or a frame had a new shape, and decodes on the CPU the frames the GPU
  /// path does not take. Throws like decompress().
  void finish(std::span<size_t> sizes, cudaStream_t stream);

  const GpuDecompressorStats& stats() const;

  /// Learns the shapes of frames from host copies of their starts, so that a
  /// later decompress() of frames with these shapes finds them on the device
  /// and makes no round trip to learn them. Each span holds a frame's bytes
  /// from its start through the end of its chunk header (frame header and
  /// chunk header, as found by setup::findShape()). Returns true if a shape
  /// was new.
  bool learnShapes(std::span<const std::span<const uint8_t>> headers);

  /// Returns the device table of the shapes learned so far, uploaded on
  /// @p stream if it changed, for kernels of the caller that look frames up
  /// with setup::findShape(). The table stays valid until the next call to
  /// learnShapes() or decompress(). Empty if no shape is known.
  setup::ShapeTable shapeTable(cudaStream_t stream);

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

} // namespace facebook::velox::openzl
