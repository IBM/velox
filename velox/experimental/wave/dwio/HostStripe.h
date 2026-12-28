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

#include <folly/container/F14Map.h>
#include <deque>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "velox/experimental/wave/dwio/EncodedStream.h"
#include "velox/experimental/wave/dwio/FormatData.h"

namespace facebook::velox::wave {

/// Where a range of the bytes of a stream is on the device when the stripe was
/// decompressed on the device. The ranges of a stream cover it, in order of
/// 'streamOffset'.
struct DeviceRange {
  /// First byte of the range in the stream.
  int64_t streamOffset;
  /// Bytes of the range in the stream.
  int64_t size;
  /// Device address of the first byte. For a compressed payload, the address
  /// of its decompressed bytes.
  const char* device;
  /// True for a compressed payload. Its encoding refers to its first byte.
  bool compressed;
};

/// The bytes of the stream of a column, in host memory or on the device.
struct StreamBytes {
  /// The bytes in host memory, followed by HostStripe::kStreamPadding readable
  /// bytes. Empty for a stream of a stripe that was prepared on the device,
  /// which has no bytes in host memory: its encoding trees are in 'encoded'
  /// and its bytes in 'stripeBuffers'.
  std::string_view data;
  /// True if 'data' is in pinned host memory, from where it is copied to the
  /// device as is.
  bool pinned{false};
  /// The pinned buffer of the stripe that contains 'data', staged to the
  /// device in one transfer for all its streams. nullptr if 'data' is not in
  /// the pinned buffer of a stripe.
  std::shared_ptr<StagedBuffers> stripeBuffers;
  /// Offset of 'data' in the buffer of 'stripeBuffers'.
  int64_t stripeOffset{0};
  /// The chunks and encoding trees of the stream if the producer made them,
  /// e.g. for the pages of a Parquet column chunk, or the nodes of a Nimble
  /// stream that the walk of the stripe on the device found. nullptr if the
  /// reader of the format makes them from 'data'.
  std::shared_ptr<const EncodedStream> encoded;
  /// The device ranges of a Nimble stream of a stripe prepared on the device.
  /// The format reader completes the trees in 'encoded' and points their
  /// nodes at the ranges. nullptr for a stream that is not of such a stripe.
  std::shared_ptr<const std::vector<DeviceRange>> deviceRanges;
};

/// The streams of a stripe that a scan reads, in host memory, e.g. of a
/// Nimble stripe or of the column chunks of a Parquet row group.
struct HostStripe {
  /// Bytes after each stream. Bit unpacking reads whole words that may extend
  /// past the last value.
  static constexpr int32_t kStreamPadding = 16;

  /// Returns the bytes of stream 'streamId', nullopt if the stripe does not
  /// have the stream.
  std::optional<StreamBytes> stream(uint32_t streamId) const;

  int32_t numRows{0};
  /// Pinned host memory with the streams of the file.
  WaveBufferPtr pinned;
  /// More pinned host memory with streams, e.g. the Parquet column chunks
  /// with pages decompressed on the host.
  std::vector<WaveBufferPtr> extraPinned;
  /// The streams in 'pinned' by stream id.
  folly::F14FastMap<uint32_t, StreamBytes> streams;
  /// Streams made on the host for columns without a stream in the stripe.
  /// Each is followed by kStreamPadding bytes.
  std::deque<std::string> nullStreams;
};

} // namespace facebook::velox::wave
