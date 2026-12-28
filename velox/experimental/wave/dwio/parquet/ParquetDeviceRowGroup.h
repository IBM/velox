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

#include <atomic>
#include <cstdint>
#include <string>
#include <vector>

#include "velox/common/compression/Compression.h"
#include "velox/experimental/wave/dwio/DeviceDecompression.h"
#include "velox/experimental/wave/dwio/parquet/ParquetPageStream.h"

namespace facebook::velox::wave {

/// A column chunk of a row group in a pinned host buffer.
struct DeviceChunkInput {
  const ParquetColumn* column;
  /// Offset of the chunk in the pinned buffer.
  int64_t offset;
  int64_t size;
  /// Entries of the chunk in its metadata.
  int64_t numEntries;
  common::CompressionKind codec;
  /// As for makeDeviceChunk().
  bool readValues;
};

/// A row group on the device with its pages decompressed and checked.
struct ParquetDeviceRowGroup {
  /// The stream of a column chunk on the device.
  struct Chunk {
    /// True if the stream is in 'decompressed', false if in 'copy'.
    bool inDecompressed{false};
    /// Offset of the stream in its buffer. The offsets in 'pages' are from
    /// here.
    int64_t offset{0};
    /// Bytes of the stream.
    int64_t size{0};
    /// The pages, laid out and checked. ParquetPage::numNonNulls is set for
    /// the pages that were checked.
    std::vector<ParquetPage> pages;
  };

  DeviceStripePolicy policy{DeviceStripePolicy::kUncompressed};
  /// The copy of the row group. nullptr if freed by kCompact.
  WaveBufferPtr copy;
  /// The decompressed pages, and the uncompressed chunks with kCompact.
  /// nullptr if no chunk is compressed.
  WaveBufferPtr decompressed;
  /// One per input.
  std::vector<Chunk> chunks;
};

/// Counts and times of prepareRowGroupOnDevice() over the process.
struct ParquetDeviceStats {
  std::atomic<int64_t> numRowGroups{0};
  std::atomic<int64_t> numUncompressed{0};
  std::atomic<int64_t> numKeepCopy{0};
  std::atomic<int64_t> numCompact{0};
  std::atomic<int64_t> numChunks{0};
  std::atomic<int64_t> numPages{0};
  std::atomic<int64_t> numZstdPages{0};
  /// Walks rerun because the page records did not fit.
  std::atomic<int64_t> numRetries{0};
  std::atomic<int64_t> rowGroupBytes{0};
  std::atomic<int64_t> compressedBytes{0};
  std::atomic<int64_t> decompressedBytes{0};
  /// The copy to the device, the walk of the page headers and the wait for
  /// both.
  std::atomic<int64_t> walkMicros{0};
  /// Decompression, the copies, the page checks and the wait for them.
  std::atomic<int64_t> decompressMicros{0};

  void clear();

  std::string toString() const;
};

/// Returns the process-wide stats of prepareRowGroupOnDevice().
ParquetDeviceStats& parquetDeviceStats();

/// Copies the column chunks 'inputs' in 'pinned' to the device and prepares
/// their pages there, without reading page bytes on the host. A kernel walks
/// the page headers and returns their fields. 'pinned' is freed when the walk
/// is done, so nothing of the row group stays in host memory. The host then
/// lays out the pages from the records, allocates the destinations of the
/// zstd pages and decompresses them. A second kernel finds the levels of data
/// pages v1, counts the non-null values and checks that levels and values
/// stay in their pages. Picks a DeviceStripePolicy like for Nimble stripes.
/// Returns when the device is done. Throws if a chunk has a codec that the
/// device does not decompress, i.e. other than zstd, or if a page is invalid.
/// Uses the DeviceThreadContext of the calling thread.
ParquetDeviceRowGroup prepareRowGroupOnDevice(
    WaveBufferPtr pinned,
    int64_t pinnedSize,
    const std::vector<DeviceChunkInput>& inputs);

} // namespace facebook::velox::wave
