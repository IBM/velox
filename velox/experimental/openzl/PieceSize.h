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

// The decompressed size of one compressed piece, read from its frame header
// on the host or on the device: an OpenZL frame (format 8 and later, single
// output) or a zstd frame with a content size.

#include <cstddef>
#include <cstdint>

#include "velox/experimental/openzl/OpenZlFormat.h"

namespace facebook::velox::openzl {

/// Why a piece has no decompressed size in its header.
enum class PieceSizeStatus : uint32_t {
  kOk = 0,
  kTooSmall,
  kUnknownMagic,
  kUnsupportedVersion,
  kMultipleOutputs,
  kNoSize,
  kCorrupt,
};

namespace piece_size_detail {

ZLGPU_HD inline uint64_t readLE(const uint8_t* p, unsigned numBytes) {
  uint64_t value = 0;
  for (unsigned i = 0; i < numBytes; ++i) {
    value |= uint64_t{p[i]} << (8 * i);
  }
  return value;
}

// As OpenZL's ZL_getDecompressedSize for formats 8 to 27.
ZLGPU_HD inline PieceSizeStatus
openzlSize(const uint8_t* src, size_t size, uint32_t version, uint64_t& out) {
  constexpr uint32_t kChunkVersionMin = 21;
  constexpr uint32_t kBundleVersionMin = 25;
  if (size < 5) {
    return PieceSizeStatus::kTooSmall;
  }
  const uint8_t flags = src[4];
  size_t bundleBytes = 0;
  if (version >= kBundleVersionMin && (flags & (1 << 3)) != 0) {
    if (size < 6) {
      return PieceSizeStatus::kTooSmall;
    }
    bundleBytes = 1 + size_t{src[5]};
  }
  const size_t headerBytes =
      4 + (version > 13) + (version >= kChunkVersionMin) + bundleBytes;
  if (size < headerBytes + 4) {
    return PieceSizeStatus::kTooSmall;
  }
  if (version > 14 &&
      src[4 + (version >= kChunkVersionMin) + bundleBytes] >= 64) {
    return PieceSizeStatus::kMultipleOutputs;
  }
  if (version < kChunkVersionMin) {
    out = readLE(src + headerBytes, 4);
    return PieceSizeStatus::kOk;
  }
  uint64_t value = 0;
  unsigned shift = 0;
  for (size_t pos = headerBytes;; ++pos) {
    if (pos == size || shift > 63) {
      return PieceSizeStatus::kCorrupt;
    }
    value |= uint64_t{src[pos] & 0x7fu} << shift;
    if ((src[pos] & 0x80) == 0) {
      break;
    }
    shift += 7;
  }
  if (value == 0) {
    return PieceSizeStatus::kNoSize;
  }
  out = value - 1;
  return PieceSizeStatus::kOk;
}

// The Frame_Content_Size of a zstd frame (RFC 8878 3.1.1.1).
ZLGPU_HD inline PieceSizeStatus
zstdSize(const uint8_t* src, size_t size, uint64_t& out) {
  if (size < 5) {
    return PieceSizeStatus::kTooSmall;
  }
  const uint8_t descriptor = src[4];
  const unsigned fcsFlag = descriptor >> 6;
  const bool singleSegment = ((descriptor >> 5) & 1) != 0;
  const unsigned dictFlag = descriptor & 3;
  constexpr unsigned kDictBytes[4] = {0, 1, 2, 4};
  constexpr unsigned kFcsBytes[4] = {0, 2, 4, 8};
  const unsigned fcsBytes =
      fcsFlag == 0 && singleSegment ? 1 : kFcsBytes[fcsFlag];
  if (fcsBytes == 0) {
    return PieceSizeStatus::kNoSize;
  }
  const size_t at = 5 + (singleSegment ? 0 : 1) + kDictBytes[dictFlag];
  if (size < at + fcsBytes) {
    return PieceSizeStatus::kTooSmall;
  }
  out = readLE(src + at, fcsBytes) + (fcsBytes == 2 ? 256 : 0);
  return PieceSizeStatus::kOk;
}

} // namespace piece_size_detail

/**
 * Sets @p out to the decompressed size of the piece of @p size bytes at
 * @p src, an OpenZL or zstd frame, from its header.
 *
 * @returns kOk, or the reason there is no size.
 */
ZLGPU_HD inline PieceSizeStatus
pieceDecompressedSize(const uint8_t* src, size_t size, uint64_t& out) {
  constexpr uint32_t kOpenzlMagicBase = 0xD7B1A5C0;
  constexpr uint32_t kMinVersion = 8;
  constexpr uint32_t kMaxVersion = 27;
  constexpr uint32_t kZstdMagic = 0xFD2FB528;
  if (size < 4) {
    return PieceSizeStatus::kTooSmall;
  }
  const auto magic = static_cast<uint32_t>(piece_size_detail::readLE(src, 4));
  if (magic == kZstdMagic) {
    return piece_size_detail::zstdSize(src, size, out);
  }
  if (magic < kOpenzlMagicBase || magic > kOpenzlMagicBase + kMaxVersion + 16) {
    return PieceSizeStatus::kUnknownMagic;
  }
  const uint32_t version = magic - kOpenzlMagicBase;
  if (version < kMinVersion || version > kMaxVersion) {
    return PieceSizeStatus::kUnsupportedVersion;
  }
  return piece_size_detail::openzlSize(src, size, version, out);
}

/// The format of a compressed piece, from its magic number.
enum class PieceKind : uint8_t {
  kUnknown = 0,
  kOpenZl,
  kZstd,
};

/**
 * Returns the format of the piece of @p size bytes at @p src from its magic
 * number. A container that stores bare OpenZL or zstd frames, such as Nimble's
 * MetaInternal compression (managed compression), decodes its payloads as
 * the format this returns. Does not check the version or the rest of the
 * header: pieceDecompressedSize() does that.
 */
ZLGPU_HD inline PieceKind pieceKind(const uint8_t* src, size_t size) {
  constexpr uint32_t kOpenzlMagicBase = 0xD7B1A5C0;
  constexpr uint32_t kMaxVersion = 27;
  constexpr uint32_t kZstdMagic = 0xFD2FB528;
  if (size < 4) {
    return PieceKind::kUnknown;
  }
  const auto magic = static_cast<uint32_t>(piece_size_detail::readLE(src, 4));
  if (magic == kZstdMagic) {
    return PieceKind::kZstd;
  }
  if (magic >= kOpenzlMagicBase && magic <= kOpenzlMagicBase + kMaxVersion) {
    return PieceKind::kOpenZl;
  }
  return PieceKind::kUnknown;
}

/**
 * Returns whether the bytes at @p src from @p pos to @p size are whole zstd
 * skippable frames (RFC 8878 3.1.2): a magic number from 0x184D2A50 to
 * 0x184D2A5F, a uint32 size and that many bytes. Managed compression appends
 * one with its metadata after some zstd and OpenZL frames.
 */
ZLGPU_HD inline bool
onlySkippableFrames(const uint8_t* src, size_t pos, size_t size) {
  constexpr uint32_t kSkippableBase = 0x184D2A50;
  constexpr uint32_t kSkippableMask = 0xFFFFFFF0;
  while (pos < size) {
    if (size - pos < 8) {
      return false;
    }
    const auto magic =
        static_cast<uint32_t>(piece_size_detail::readLE(src + pos, 4));
    if ((magic & kSkippableMask) != kSkippableBase) {
      return false;
    }
    const uint64_t bytes = piece_size_detail::readLE(src + pos + 4, 4);
    pos += 8;
    if (bytes > size - pos) {
      return false;
    }
    pos += bytes;
  }
  return true;
}

/**
 * Enqueues one kernel on @p stream that writes, for each of @p numPieces
 * compressed pieces at @p pieces_d[i] with @p pieceBytes_d[i] bytes, the
 * decompressed size to @p sizes_d[i] and the PieceSizeStatus to @p codes_d[i]
 * (see pieceDecompressedSize). All arrays are in device memory.
 *
 * @returns a CUDA error code as an int, 0 for success.
 */
int launchPieceDecompressedSizes(
    const uint8_t* const* pieces_d,
    const uint64_t* pieceBytes_d,
    uint64_t* sizes_d,
    uint32_t* codes_d,
    size_t numPieces,
    void* stream);

} // namespace facebook::velox::openzl
