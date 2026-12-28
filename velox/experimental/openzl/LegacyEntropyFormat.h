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

// The block headers of OpenZL's deprecated entropy format
// (codecs/entropy/deprecated/common_entropy.h and
// decode_entropy_decompress.c), which the deprecated fse, huffman, and
// huffman_fixed codecs (transform IDs 15, 16, 17) use. Shared by the
// setup kernels and the decode kernel.
//
// A block starts with a header whose low 3 bits are its type:
//  - huf (0), fse (1): 2 bytes LE: table mode bits 3-4, format bit 5,
//    varint flag bit 6, decoded size low 5 bits (7-11), encoded size low 4
//    bits (12-15); then, with the flag, a varint of the decoded size >> 5
//    and a varint of the encoded size >> 4. The payload is the encoded size.
//  - constant (2), raw (3): 1 byte: decoded size low 4 bits (3-6), varint
//    flag bit 7; then a varint of the decoded size >> 4. The payload is one
//    element (constant) or the elements (raw).
//  - bit (4): 1 byte: bits per element (3-7); then a varint decoded size.
//    The payload is the elements, LSB-first bit-packed.
//  - multi (5): 1 byte: block count low 4 bits (3-6), varint flag bit 7,
//    then a varint of the count >> 4; then the blocks, back to back.

#include <cstddef>
#include <cstdint>

#include "velox/experimental/openzl/OpenZlFormat.h"

namespace facebook::velox::openzl::legacy_entropy {

enum BlockType : uint32_t {
  kHuf = 0,
  kFse = 1,
  kConstant = 2,
  kRaw = 3,
  kBit = 4,
  kMulti = 5,
};

/// One parsed block header.
struct BlockHeader {
  uint32_t type;
  uint32_t headerBytes;
  uint32_t format; ///< huf and fse: the format flag (1 = AVX2 Huffman).
  uint32_t numBits; ///< bit: bits per element.
  uint64_t decodedSize; ///< elements; multi: the block count
  uint64_t payloadBytes; ///< bytes after the header; 0 for multi
};

/// Reads a LEB128 varint at [p, end). Returns the bytes read, 0 on error.
ZLGPU_HD inline uint32_t
readVarint(const uint8_t* p, const uint8_t* end, uint64_t& value) {
  value = 0;
  for (uint32_t i = 0; i < 10 && p + i < end; ++i) {
    value |= static_cast<uint64_t>(p[i] & 0x7F) << (7 * i);
    if ((p[i] & 0x80) == 0) {
      return i + 1;
    }
  }
  return 0;
}

/**
 * Parses the block header at [p, end) for elements of @p eltWidth bytes.
 * @returns false on a malformed or truncated header.
 */
ZLGPU_HD inline bool parseBlockHeader(
    const uint8_t* p,
    const uint8_t* end,
    size_t eltWidth,
    BlockHeader& h) {
  if (p >= end) {
    return false;
  }
  h = BlockHeader{};
  h.type = p[0] & 7;
  uint64_t v;
  uint32_t n;
  switch (h.type) {
    case kHuf:
    case kFse: {
      if (end - p < 2) {
        return false;
      }
      const uint32_t hdr = p[0] | (uint32_t{p[1]} << 8);
      h.format = (hdr >> 5) & 1;
      h.decodedSize = (hdr >> 7) & 0x1F;
      h.payloadBytes = (hdr >> 12) & 0x0F;
      h.headerBytes = 2;
      if ((hdr >> 6) & 1) {
        if ((n = readVarint(p + h.headerBytes, end, v)) == 0) {
          return false;
        }
        h.decodedSize |= v << 5;
        h.headerBytes += n;
        if ((n = readVarint(p + h.headerBytes, end, v)) == 0) {
          return false;
        }
        h.payloadBytes |= v << 4;
        h.headerBytes += n;
      }
      return true;
    }
    case kConstant:
    case kRaw:
    case kMulti: {
      h.decodedSize = (p[0] >> 3) & 0xF;
      h.headerBytes = 1;
      if (p[0] & 0x80) {
        if ((n = readVarint(p + 1, end, v)) == 0) {
          return false;
        }
        h.decodedSize |= v << 4;
        h.headerBytes += n;
      }
      h.payloadBytes = h.type == kConstant ? eltWidth
          : h.type == kRaw                 ? h.decodedSize * eltWidth
                                           : 0;
      return true;
    }
    case kBit: {
      h.numBits = p[0] >> 3;
      if ((n = readVarint(p + 1, end, v)) == 0) {
        return false;
      }
      h.decodedSize = v;
      h.headerBytes = 1 + n;
      h.payloadBytes = (h.decodedSize * h.numBits + 7) / 8;
      return true;
    }
    default:
      return false;
  }
}

/// The most leaf blocks one walk lists; a decode walks longer inputs in
/// windows of this many leaves.
constexpr uint32_t kMaxBlocks = 64;

/// One leaf block of a decode: its header and where it starts.
struct LeafBlock {
  BlockHeader header;
  uint64_t srcOffset; ///< of the header, from the start of the input
  uint64_t dstOffset; ///< in elements
};

/**
 * Walks the blocks of an input of @p size bytes at @p src, expanding multi
 * blocks (to a depth of 4), and lists the leaf blocks in output order. It
 * reads headers only in the first @p readable bytes; a header past them
 * fails the walk. Fails on a malformed
 * header, a block past the end, a zero-sized block in a multi block, or bytes
 * left after the blocks.
 *
 * @param blocks when not null, receives the leaf blocks from @p firstLeaf on,
 * at most @p maxLeaves of them.
 * @param consumed when not null, the walk reads one top-level block, which
 * need not end the input, and receives its bytes.
 * @returns the number of leaf blocks, or -1 on failure; @p decodedSize
 * receives the total elements.
 */
ZLGPU_HD inline int walkBlocks(
    const uint8_t* src,
    size_t size,
    size_t readable,
    size_t eltWidth,
    LeafBlock* blocks,
    uint32_t firstLeaf,
    uint32_t maxLeaves,
    uint64_t& decodedSize,
    uint64_t* consumed = nullptr) {
  struct Frame {
    uint64_t remaining; // blocks left in this multi block
  };
  Frame stack[4];
  int depth = 0;
  uint64_t pos = 0;
  uint64_t dst = 0;
  int numLeaves = 0;
  const uint8_t* end = src + (readable < size ? readable : size);
  bool topDone = false;
  while (!topDone) {
    BlockHeader h{};
    if (!parseBlockHeader(src + pos, end, eltWidth, h)) {
      return -1;
    }
    const uint64_t blockStart = pos;
    pos += h.headerBytes;
    if (h.type == kMulti) {
      if (depth == 4 || h.decodedSize == 0) {
        return -1;
      }
      stack[depth++] = Frame{h.decodedSize};
      continue;
    }
    if (h.payloadBytes > size - pos) {
      return -1;
    }
    if (depth > 0 && h.decodedSize == 0) {
      return -1;
    }
    const uint32_t leaf = static_cast<uint32_t>(numLeaves);
    if (blocks != nullptr && leaf >= firstLeaf &&
        leaf - firstLeaf < maxLeaves) {
      blocks[leaf - firstLeaf] = LeafBlock{h, blockStart, dst};
    }
    ++numLeaves;
    pos += h.payloadBytes;
    dst += h.decodedSize;
    // Close finished multi blocks.
    while (true) {
      if (depth == 0) {
        topDone = true;
        break;
      }
      if (--stack[depth - 1].remaining > 0) {
        break;
      }
      --depth;
    }
  }
  if (consumed != nullptr) {
    *consumed = pos;
  } else if (pos != size) {
    return -1;
  }
  decodedSize = dst;
  return numLeaves;
}

} // namespace facebook::velox::openzl::legacy_entropy
