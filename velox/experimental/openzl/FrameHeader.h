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

// The frame and chunk headers of an OpenZL frame with one chunk and one
// output, as OpenZL's decode_frameheader.c reads them. The parse kernel and
// the host shape builder share this code, so that both make the same shape
// key of a frame.

#include <cstdint>

#include "velox/experimental/openzl/LegacyEntropyFormat.h"
#include "velox/experimental/openzl/OpenZlFormat.h"
#include "velox/experimental/openzl/PieceSize.h"
#include "velox/experimental/openzl/ShapeProgram.h"

namespace facebook::velox::openzl::setup {

ZLGPU_HD inline uint64_t
readVarint(const uint8_t*& p, const uint8_t* end, bool& ok) {
  uint64_t value = 0;
  const uint32_t n = legacy_entropy::readVarint(p, end, value);
  ok = ok && n != 0;
  p += n;
  return value;
}

constexpr uint32_t kMagicBase = 0xD7B1A5C0u;
constexpr uint32_t kMinVersion = 8;
constexpr uint32_t kMaxVersion = 27;
constexpr uint32_t kChunkVersion = 21;
constexpr uint32_t kCommentVersion = 22;
constexpr uint32_t kDictVersion = 25;
constexpr uint32_t kDictIndexNone = 0xFFFFFFFFu;

ZLGPU_HD inline uint32_t readLE32(const uint8_t* p) {
  return static_cast<uint32_t>(p[0]) | (static_cast<uint32_t>(p[1]) << 8) |
      (static_cast<uint32_t>(p[2]) << 16) | (static_cast<uint32_t>(p[3]) << 24);
}

/// Bits [bit, bit + n) of the LSB-first bit stream at @p p, n <= 32.
ZLGPU_HD inline uint32_t bitsAt(const uint8_t* p, uint64_t bit, uint32_t n) {
  if (n == 0) {
    return 0;
  }
  const uint8_t* const q = p + (bit >> 3);
  const uint32_t shift = static_cast<uint32_t>(bit & 7);
  const uint32_t bytes = (shift + n + 7) / 8;
  uint64_t v = 0;
  for (uint32_t i = 0; i < bytes; ++i) {
    v |= static_cast<uint64_t>(q[i]) << (8 * i);
  }
  return static_cast<uint32_t>((v >> shift) & ((uint64_t{1} << n) - 1));
}

/// The n so that (1 << n) >= @p bound.
ZLGPU_HD inline uint32_t nextPow2(uint64_t bound) {
  uint32_t n = 0;
  while (n < 64 && (uint64_t{1} << n) < bound) {
    ++n;
  }
  return n;
}

ZLGPU_HD inline uint32_t decodeType(uint32_t et) {
  switch (et & 3) {
    case 0:
      return kTypeSerial;
    case 1:
      return kTypeStruct;
    case 2:
      return kTypeNumeric;
    default:
      return kTypeString;
  }
}

struct HeaderParse {
  uint32_t chunkOffset; ///< the frame header size
  uint32_t chunkHeaderSize;
  uint64_t totalTHSize;
  uint64_t declaredSize;
  /// Bytes of the frame. Less than the parsed size when zstd skippable
  /// frames follow the frame, as managed compression writes. Set by a
  /// whole frame parse.
  uint64_t frameSize;
};

/// Hashes the key words.
struct HashSink {
  uint64_t hash = kKeyHashSeed;
  uint32_t words = 0;
  ZLGPU_HD inline void put(uint32_t w) {
    hash = hashKeyWord(hash, w);
    ++words;
  }
};

/// Compares the key words with a stored key.
struct CompareSink {
  const uint32_t* key{nullptr};
  uint32_t keyWords{0};
  uint32_t words = 0;
  bool equal = true;
  ZLGPU_HD inline void put(uint32_t w) {
    equal = equal && words < keyWords && key[words] == w;
    ++words;
  }
};

/// Parses the frame header and the header of the frame's only chunk, as
/// OpenZL's DFH_decodeFrameHeader and DFH_decodeChunkHeader do. Puts the
/// shape key words in @p sink and, when @p sizes is not null, the node
/// header sizes and stored stream sizes in @p sizes. With @p wholeFrame,
/// @p size is the frame's, possibly followed by zstd skippable frames, and
/// the parse checks that the chunk ends the frame and sets h.frameSize;
/// else the bytes may end after the chunk header.
template <typename Sink>
ZLGPU_HD FrameStatus parseHeaders(
    const uint8_t* src,
    uint64_t size,
    Sink& sink,
    uint32_t* sizes,
    HeaderParse& h,
    bool wholeFrame = true) {
  if (src == nullptr || size < 8) {
    return FrameStatus::Unsupported;
  }
  const uint8_t* const end = src + size;
  const uint32_t magic = readLE32(src);
  if (magic < kMagicBase + kMinVersion || magic > kMagicBase + kMaxVersion) {
    return FrameStatus::Unsupported;
  }
  const uint32_t v = magic - kMagicBase;
  uint64_t c = 4;
  bool content = false;
  bool compressed = false;
  bool comment = false;
  if (v >= kChunkVersion) {
    const uint8_t flags = src[c++];
    content = (flags & 1) != 0;
    compressed = (flags & 2) != 0;
    comment = (flags & 4) != 0;
    if (v >= kDictVersion && (flags & 8) != 0) {
      return FrameStatus::Unsupported;
    }
  }
  uint32_t type0 = kTypeSerial;
  if (v <= 14) {
    c += v == 14;
  } else if (v < kChunkVersion) {
    if (size < c + 5 || (src[c] >> 6) != 0) {
      return FrameStatus::Unsupported;
    }
    ++c;
  } else {
    if (size < c + 1) {
      return FrameStatus::Unsupported;
    }
    const uint8_t token = src[c++];
    if ((token & 15) != 1) {
      return FrameStatus::Unsupported;
    }
    type0 = decodeType(token >> 4);
  }
  if (v >= 14 && v < kChunkVersion) {
    type0 = decodeType(src[4]);
  }
  bool ok = true;
  if (v < kChunkVersion) {
    if (size < c + 4) {
      return FrameStatus::Unsupported;
    }
    h.declaredSize = readLE32(src + c);
    c += 4;
  } else {
    if (c >= size || src[c] == 0) {
      return FrameStatus::Unsupported;
    }
    const uint8_t* p = src + c;
    const uint64_t d = readVarint(p, end, ok);
    if (!ok || d == 0) {
      return FrameStatus::Unsupported;
    }
    h.declaredSize = d - 1;
    if (type0 == kTypeString) {
      readVarint(p, end, ok);
    }
    c = static_cast<uint64_t>(p - src);
  }
  if (v >= kCommentVersion && comment) {
    const uint8_t* p = src + c;
    const uint64_t n = readVarint(p, end, ok);
    if (!ok || n == 0) {
      return FrameStatus::Corrupt;
    }
    c = static_cast<uint64_t>(p - src) + n;
  }
  if (v >= kChunkVersion && compressed) {
    ++c;
  }
  if (!ok || c + 2 > size) {
    return FrameStatus::Corrupt;
  }
  h.chunkOffset = static_cast<uint32_t>(c);
  const uint8_t* p = src + c;
  uint64_t numNodes;
  uint64_t numStored;
  if (v < 9) {
    numNodes = *p++;
    numStored = *p++;
  } else {
    numNodes = readVarint(p, end, ok);
    if (v >= kChunkVersion) {
      if (numNodes == 0) {
        return FrameStatus::Corrupt;
      }
      --numNodes;
    }
    numStored = readVarint(p, end, ok);
  }
  if (!ok) {
    return FrameStatus::Corrupt;
  }
  if (numNodes > kMaxShapeNodes || numStored > kMaxShapeStreams) {
    return FrameStatus::Unsupported;
  }
  const uint32_t n = static_cast<uint32_t>(numNodes);
  if (v >= 4 && v < kChunkVersion) {
    if (p >= end) {
      return FrameStatus::Corrupt;
    }
    const uint8_t flags = *p++;
    content = (flags & 1) != 0;
    compressed = (flags & 2) != 0;
  }
  sink.put(v);
  sink.put(n);
  sink.put(static_cast<uint32_t>(numStored));
  sink.put((content ? 1u : 0u) | (compressed ? 2u : 0u));
  sink.put(1);
  sink.put(type0);
  const uint64_t flagBytes = (n + 7) / 8;
  // Codec types, one bit each.
  if (static_cast<uint64_t>(end - p) < flagBytes) {
    return FrameStatus::Corrupt;
  }
  const uint8_t* const types = p;
  p += flagBytes;
  uint32_t numStandard = 0;
  for (uint32_t u = 0; u < n; ++u) {
    const uint32_t t = bitsAt(types, u, 1);
    numStandard += t == 0;
    sink.put(t);
  }
  // Codec ids: the standard ones bit-packed, then the custom ones as
  // varints.
  const uint32_t idBits = v < 24 ? 6 : 7;
  const uint64_t standardBytes =
      (static_cast<uint64_t>(numStandard) * idBits + 7) / 8;
  if (static_cast<uint64_t>(end - p) < standardBytes) {
    return FrameStatus::Corrupt;
  }
  const uint8_t* const standard = p;
  p += standardBytes;
  for (uint32_t u = 0, k = 0; u < n; ++u) {
    if (bitsAt(types, u, 1) == 0) {
      sink.put(bitsAt(standard, uint64_t{k++} * idBits, idBits));
    } else {
      const uint64_t id = readVarint(p, end, ok);
      if (!ok || id > 0xFFFFFFFFull) {
        return FrameStatus::Corrupt;
      }
      sink.put(static_cast<uint32_t>(id));
    }
  }
  // Node header sizes: zero flags, then varints of the others minus one.
  if (static_cast<uint64_t>(end - p) < flagBytes) {
    return FrameStatus::Corrupt;
  }
  const uint8_t* flags = p;
  p += flagBytes;
  h.totalTHSize = 0;
  for (uint32_t u = 0; u < n; ++u) {
    uint64_t trh = 0;
    if (bitsAt(flags, u, 1) != 0) {
      trh = readVarint(p, end, ok) + 1;
      if (!ok || trh >= 0xFFFFFFFFull) {
        return FrameStatus::Corrupt;
      }
    }
    if (sizes != nullptr) {
      sizes[u] = static_cast<uint32_t>(trh);
    }
    h.totalTHSize += trh;
  }
  // Variable outputs: zero flags, then varints of the others minus one.
  if (static_cast<uint64_t>(end - p) < flagBytes) {
    return FrameStatus::Corrupt;
  }
  flags = p;
  p += flagBytes;
  for (uint32_t u = 0; u < n; ++u) {
    uint64_t vos = 0;
    if (bitsAt(flags, u, 1) != 0) {
      vos = readVarint(p, end, ok) + 1;
    }
    sink.put(static_cast<uint32_t>(vos));
  }
  // Regenerated streams: one flags, then varints of the others minus two.
  uint64_t totalRegens = n;
  if (v >= 16) {
    if (static_cast<uint64_t>(end - p) < flagBytes) {
      return FrameStatus::Corrupt;
    }
    flags = p;
    p += flagBytes;
    totalRegens = 0;
    for (uint32_t u = 0; u < n; ++u) {
      uint64_t regens = 1;
      if (bitsAt(flags, u, 1) != 0) {
        regens = readVarint(p, end, ok) + 2;
        if (regens > 2048) {
          return FrameStatus::Corrupt;
        }
      }
      totalRegens += regens;
      sink.put(static_cast<uint32_t>(regens));
    }
  } else {
    for (uint32_t u = 0; u < n; ++u) {
      sink.put(1);
    }
  }
  for (uint32_t u = 0; u < n; ++u) {
    sink.put(kDictIndexNone);
  }
  // Regenerated stream distances, bit-packed.
  const uint32_t distanceBits = nextPow2(totalRegens + numStored);
  const uint64_t distanceBytes = (totalRegens * distanceBits + 7) / 8;
  if (!ok || static_cast<uint64_t>(end - p) < distanceBytes) {
    return FrameStatus::Corrupt;
  }
  for (uint64_t r = 0; r < totalRegens; ++r) {
    sink.put(bitsAt(p, r * distanceBits, distanceBits));
  }
  p += distanceBytes;
  // Stored stream sizes.
  uint64_t storedBytes = 0;
  for (uint64_t k = 0; k < numStored; ++k) {
    const uint64_t bytes = readVarint(p, end, ok);
    if (!ok || bytes >= 0xFFFFFFFFull) {
      return FrameStatus::Corrupt;
    }
    if (sizes != nullptr) {
      sizes[n + k] = static_cast<uint32_t>(bytes);
    }
    storedBytes += bytes;
  }
  h.chunkHeaderSize = static_cast<uint32_t>(p - (src + h.chunkOffset));
  if (!wholeFrame) {
    return FrameStatus::Ok;
  }
  uint64_t chunkEnd = h.chunkOffset + h.chunkHeaderSize + h.totalTHSize +
      storedBytes + (content ? 4 : 0) + (compressed ? 4 : 0);
  if (v >= kChunkVersion) {
    // One chunk, then the end of frame mark.
    if (chunkEnd >= size || src[chunkEnd] != 0) {
      return FrameStatus::Unsupported;
    }
    ++chunkEnd;
  }
  if (chunkEnd > size ||
      (chunkEnd < size && !onlySkippableFrames(src, chunkEnd, size)) ||
      h.chunkHeaderSize + h.totalTHSize > 0xFFFFFFFFull) {
    return FrameStatus::Corrupt;
  }
  h.frameSize = chunkEnd;
  return FrameStatus::Ok;
}

/// Finds the shape of the frame of @p size bytes at @p src in @p table, as
/// the parse kernel does. Sets @p h to the parsed headers and, when @p sizes
/// is not null, the node header and stored stream sizes as parseHeaders()
/// does. Returns Ok with @p shape set for a shape the GPU path decodes,
/// Unsupported with @p shape set for a known shape that it does not decode,
/// NewShape for a frame whose shape is not in the table, or the error of
/// the parse. Callers outside the decoder use this to learn which frames
/// need their headers on the host before a decompress() call.
ZLGPU_HD inline FrameStatus findShape(
    const uint8_t* src,
    uint64_t size,
    const ShapeTable& table,
    uint32_t* sizes,
    HeaderParse& h,
    uint16_t& shape) {
  HashSink hash;
  const FrameStatus status = parseHeaders(src, size, hash, sizes, h);
  if (status != FrameStatus::Ok) {
    return status;
  }
  if (table.slots_d == nullptr) {
    return FrameStatus::NewShape;
  }
  uint32_t slot = static_cast<uint32_t>(hash.hash) & (kShapeTableSlots - 1);
  for (uint32_t probe = 0; probe < kShapeTableSlots; ++probe) {
    const ShapeTableSlot s = table.slots_d[slot];
    if (s.keyWords == 0) {
      break;
    }
    if (s.hash == hash.hash && s.keyWords == hash.words) {
      CompareSink compare{table.keys_d + s.keyOffset, s.keyWords};
      HeaderParse again{};
      parseHeaders(src, size, compare, nullptr, again);
      if (compare.equal && compare.words == s.keyWords) {
        shape = s.shape;
        return s.shape >= kUnsupportedShape ? FrameStatus::Unsupported
                                            : FrameStatus::Ok;
      }
    }
    slot = (slot + 1) & (kShapeTableSlots - 1);
  }
  return FrameStatus::NewShape;
}

} // namespace facebook::velox::openzl::setup
