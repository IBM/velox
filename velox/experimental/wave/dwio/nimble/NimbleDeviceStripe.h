/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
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

#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "velox/experimental/wave/common/GpuArena.h"
#include "velox/experimental/wave/dwio/DeviceDecompression.h"
#include "velox/experimental/wave/dwio/EncodedStream.h"
#include "velox/experimental/wave/dwio/HostStripe.h"

namespace facebook::velox::wave {

/// A stream of a stripe in its pinned host buffer.
struct DeviceStripeInput {
  /// Offset of the stream in the pinned buffer. Each stream is followed by
  /// HostStripe::kStreamPadding zeros.
  int64_t offset;
  int64_t size;
};

/// A stripe on the device with its payloads decompressed.
struct DeviceStripe {
  /// A stream of the stripe on the device.
  struct Stream {
    /// Offset of the stream in 'buffer'. Nodes are relative to it.
    int64_t offset{0};
    /// Where the bytes of the stream are on the device, in 'buffer' and
    /// 'decompressed'.
    std::shared_ptr<const std::vector<DeviceRange>> ranges;
    /// The nodes and chunks of the stream that the walk found, with offsets
    /// in the stream. NimbleStream::finishDeviceTree() completes it.
    std::shared_ptr<const EncodedStream> tree;
  };

  DeviceStripePolicy policy{DeviceStripePolicy::kUncompressed};
  /// The buffer that has the streams, the copy of the stripe or the compacted
  /// buffer.
  WaveBufferPtr buffer;
  /// The decompressed payloads. nullptr if none.
  WaveBufferPtr decompressed;
  /// One per input stream.
  std::vector<Stream> streams;
};

/// Counts and times of decompressStripeOnDevice() over the process.
struct DeviceStripeStats {
  std::atomic<int64_t> numStripes{0};
  std::atomic<int64_t> numUncompressed{0};
  std::atomic<int64_t> numKeepCopy{0};
  std::atomic<int64_t> numCompact{0};
  std::atomic<int64_t> numStreams{0};
  std::atomic<int64_t> numZstdPayloads{0};
  std::atomic<int64_t> numOpenZlPayloads{0};
  std::atomic<int64_t> numUncompressedPayloads{0};
  /// MetaInternal payloads of stored bytes, copied instead of decompressed.
  std::atomic<int64_t> numStoredPayloads{0};
  /// OpenZL payloads with codecs that the GPU does not decode. The
  /// decompressor decodes them on the CPU.
  std::atomic<int64_t> numCpuOpenZlPayloads{0};
  /// Encoding nodes that the walk returned.
  std::atomic<int64_t> numNodes{0};
  /// OpenZL payloads whose shape the decompressor learned from the headers the
  /// walk copied out.
  std::atomic<int64_t> numNewShapes{0};
  /// Walks rerun because the outputs did not fit.
  std::atomic<int64_t> numRetries{0};
  std::atomic<int64_t> stripeBytes{0};
  std::atomic<int64_t> compressedBytes{0};
  std::atomic<int64_t> decompressedBytes{0};
  /// Host to device copy of the stripe, the walk and the wait for both.
  std::atomic<int64_t> extractMicros{0};
  /// The host to device copy of the stripe, timed on the device.
  std::atomic<int64_t> copyMicros{0};
  /// The walk, timed on the device from the end of the copy.
  std::atomic<int64_t> walkMicros{0};
  /// The part of 'extractMicros' that is not on the device: the launches and
  /// the wait for the results on the host.
  std::atomic<int64_t> syncMicros{0};
  /// Decompression, compaction and the wait for them.
  std::atomic<int64_t> decompressMicros{0};

  void clear();

  std::string toString() const;
};

/// Returns the process-wide stats of decompressStripeOnDevice().
DeviceStripeStats& deviceStripeStats();

/// Copies the stripe in 'pinned' to the device and decompresses its zstd and
/// OpenZL payloads there. A kernel walks the encodings of each stream and
/// returns their encoding trees, the payloads, their decompressed sizes and
/// the OpenZL headers of shapes the decompressor does not know. 'pinned' is
/// freed when the walk is done, so the host plans the decompression and
/// makes the decoders from what the walk returned and nothing of the stripe
/// stays in host memory. The host then allocates the destinations,
/// decompresses and picks a DeviceStripePolicy. Throws if a stream has an
/// encoding or a compression that the device does not decode. Returns when
/// the device is done. Uses a CUDA stream and an OpenZL decompressor of the
/// calling thread.
DeviceStripe decompressStripeOnDevice(
    WaveBufferPtr pinned,
    int64_t pinnedSize,
    const std::vector<DeviceStripeInput>& streams);

} // namespace facebook::velox::wave
