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

/// The bytes of the stream of a column in host memory. They are followed by
/// HostStripe::kStreamPadding readable bytes.
struct StreamBytes {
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
  /// The chunks and encoding trees of 'data' if the producer made them, e.g.
  /// for the pages of a Parquet column chunk. nullptr if the reader of the
  /// format makes them from 'data'.
  std::shared_ptr<const EncodedStream> encoded;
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
