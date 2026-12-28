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

// Frame descriptors and per-frame status codes of the CUDA zstd decoder. This
// header has no CUDA or OpenZL dependency, so host code, tests, and kernels
// share it.

namespace facebook::velox::openzl {

/**
 * One zstd frame to decode on the device.
 *
 * The decoder reads exactly @c srcSize bytes at @c src_d and writes exactly
 * @c dstSize bytes at @c dst_d. The source and destination must not overlap,
 * and destinations of different frames must not overlap.
 */
struct ZstdFrame {
  /// First byte of the zstd frame: the magic number, or the frame header
  /// when @c magicless is set. For an OpenZL zstd stream, this is the byte
  /// after the element-width varint.
  const uint8_t* src_d;
  /// Size of the frame in bytes. The frame must end exactly here or be
  /// followed only by skippable frames up to here.
  size_t srcSize;
  /// Destination of the decompressed content.
  uint8_t* dst_d;
  /// Frame content size from the frame header. The decoder checks it.
  size_t dstSize;
  /// Whether the frame omits the 4-byte magic number
  /// (`ZSTD_f_zstd1_magicless`), as OpenZL frame format version 9 and later
  /// produce.
  bool magicless;
};

/// Decode result of one frame, written by the device.
enum class ZstdFrameStatus : uint32_t {
  kOk = 0,
  /// The frame is malformed, or it decodes to a size other than @c dstSize.
  kCorruption = 1,
  /// The frame header names a dictionary. The GPU decoder has no
  /// dictionaries.
  kUnsupportedDictionary = 2,
  /// The input is a skippable frame.
  kUnsupportedSkippableFrame = 3,
  /// The frame header has no content size.
  kUnsupportedUnknownContentSize = 4,
  /// The window size is larger than libzstd accepts (window log above 31).
  kUnsupportedWindowSize = 5,
  /// The frame content size differs from @c dstSize.
  kContentSizeMismatch = 6,
  /// The input has bytes after the end of the frame that are not skippable
  /// frames.
  kTrailingBytes = 7,
};

/// Stable name of @p status for logs and test output.
inline const char* zstdFrameStatusName(ZstdFrameStatus status) {
  switch (status) {
    case ZstdFrameStatus::kOk:
      return "ok";
    case ZstdFrameStatus::kCorruption:
      return "corruption";
    case ZstdFrameStatus::kUnsupportedDictionary:
      return "unsupportedDictionary";
    case ZstdFrameStatus::kUnsupportedSkippableFrame:
      return "unsupportedSkippableFrame";
    case ZstdFrameStatus::kUnsupportedUnknownContentSize:
      return "unsupportedUnknownContentSize";
    case ZstdFrameStatus::kUnsupportedWindowSize:
      return "unsupportedWindowSize";
    case ZstdFrameStatus::kContentSizeMismatch:
      return "contentSizeMismatch";
    case ZstdFrameStatus::kTrailingBytes:
      return "trailingBytes";
  }
  return "unknown";
}

} // namespace facebook::velox::openzl
