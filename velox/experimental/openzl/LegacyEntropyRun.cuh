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

// The fused kernel member of legacy_entropy: it decodes one run with one block.

#include <algorithm>
#include <cstddef>
#include <cstdint>

#include "velox/experimental/openzl/BitStream.cuh"
#include "velox/experimental/openzl/FseDecode.cuh"
#include "velox/experimental/openzl/HufDecode.cuh"
#include "velox/experimental/openzl/LegacyEntropyFormat.h"
#include "velox/experimental/openzl/LsbBits.cuh"
#include "velox/experimental/openzl/OpenZlFormat.h"
#include "velox/experimental/openzl/RunGraph.cuh"

namespace facebook::velox::openzl::legacy_entropy_run {
namespace {

using legacy_entropy::BlockHeader;
using legacy_entropy::kMaxBlocks;
using legacy_entropy::LeafBlock;

/// The largest FSE table log of OpenZL's FSE (FSE_MAX_TABLELOG).
constexpr int kFseMaxTableLog = 12;
/// Limits of the 16-bit Huffman tables that fit in shared memory; larger
/// ones are left to the CPU (the setup kernel rejects them).
constexpr int kLargeHufMaxTableLog = 13;
constexpr uint32_t kLargeHufMaxSymbols = 4096;

/// ZS_HufTransformPrefix_e of the 16-bit Huffman format.
enum LargeHufPrefix : uint8_t {
  kLargeHuf = 0,
  kLargeLiterals = 1,
  kLargeConstant = 2,
};

struct FseShared {
  int16_t norm[256];
  uint16_t symbolNext[256];
  fse::FseCell cells[1 << kFseMaxTableLog];
};

struct HufShared {
  fse::HufBuildScratch build;
  alignas(16) uint16_t table[fse::kHufTableBytes / sizeof(uint16_t)];
  int nbSymbols;
  int tableLog;
  uint32_t headerBytes;
};

/// 8-bit Huffman leaves that decode at the same time, one warp each.
constexpr int kHufGroup = 4;

/// Leaf blocks that the kernel lists at a time; it walks longer inputs again
/// for each window of this many leaves.
constexpr int kWindowBlocks = 16;

struct Shared {
  LeafBlock blocks[kWindowBlocks];
  LeafBlock innerBlocks[kWindowBlocks];
  int numBlocks; ///< listed in blocks
  int numLeaves; ///< of the whole input
  int leafEnd; ///< of the leaves this run decodes
  int numInnerBlocks;
  int failed;
  // 16-bit Huffman state that thread 0 parses.
  uint32_t largeTableLog;
  uint32_t largeNumSymbols;
  uint64_t largePos;
  // The 16-bit Huffman table is built after its weights are decoded, when
  // the FSE and 8-bit Huffman state is no longer needed.
  union {
    FseShared fse;
    HufShared huf;
    HufShared hufGroup[kHufGroup];
    /// 16-bit Huffman decode table: symbol | nbBits << 12.
    uint16_t largeTable[1 << kLargeHufMaxTableLog];
  } a;
  uint8_t weights[kLargeHufMaxSymbols];
};
static_assert(kLargeHufMaxSymbols <= (1u << 12), "symbol must fit 12 bits");

/**
 * Decodes the deprecated entropy codecs fse (15), huffman (16), and
 * huffman_fixed (17) with one block of 128 threads per run. The input is a
 * list of blocks (legacy_entropy_format.h); the block decodes them in order:
 *  - raw, constant, bit: data-parallel.
 *  - fse (1-byte symbols): OpenZL's FSE_decompress2, 2 or 4 interleaved
 *    states over one backward bit stream, on one thread.
 *  - huf, 1-byte symbols: libzstd's HUF_decompress (raw, RLE, or four
 *    streams with a jump table), one lane per stream.
 *  - huf, 2-byte symbols: OpenZL's large-alphabet Huffman, whose weights
 *    are themselves an entropy block of 1-byte symbols.
 * Corrupt input stops the run and leaves the output incomplete.
 */
struct LegacyEntropyKernel {
  static constexpr int kThreads = 128;
  static_assert(kHufGroup * 32 <= kThreads, "a warp per grouped leaf");
  // The FSE and Huffman readers load through the read-only data cache.
  static constexpr bool kReadsInputsCoherently = false;
  static constexpr size_t kSharedBytes = sizeof(Shared);

  struct alignas(16) Desc {
    const uint8_t* src_d;
    uint8_t* dst_d;
    uint64_t srcBytes;
    uint64_t numEntropyElts;
    uint32_t entropyEltWidth;
    uint32_t fseStates;
    /// The leaf blocks [leafBegin, leafEnd) to decode; all when leafEnd
    /// is 0. The pieces of a large input decode different leaves.
    uint32_t leafBegin;
    uint32_t leafEnd;
  };

  // ---------------------------------------------------------------------
  // Leaf decoders. Every thread calls them; they synchronize the block.

  __device__ static void fail(Shared& s) {
    s.failed = 1;
  }

  __device__ static void
  copyBytes(uint8_t* dst, const uint8_t* src, uint64_t bytes) {
    for (uint64_t i = threadIdx.x; i < bytes; i += blockDim.x) {
      dst[i] = src[i];
    }
  }

  /// FSE on thread 0: exactly @p n symbols, round robin over the states.
  /// The bytes from @p lo up to the stream are readable.
  __device__ static bool decodeFse(
      const uint8_t* lo,
      const uint8_t* src,
      uint64_t size,
      uint8_t* dst,
      uint64_t n,
      uint32_t nbStates,
      FseShared& f) {
    int lastSymbol = 0;
    int tableLog = 0;
    const size_t hs = fse::readNCount(
        src, size, f.norm, 255, kFseMaxTableLog, &lastSymbol, &tableLog);
    if (hs == 0 || hs > size) {
      return false;
    }
    fse::buildFseTable(f.cells, f.norm, lastSymbol, tableLog, f.symbolNext);
    const uint8_t* const stream = src + hs;
    // The faster reader loads the aligned words around the stream; the
    // first of them must be readable.
    if ((reinterpret_cast<uintptr_t>(stream) & ~uintptr_t{7}) >=
        reinterpret_cast<uintptr_t>(lo)) {
      fse::SeqBitReader br;
      return br.init(stream, size - hs, lo, src + size) &&
          decodeFseStream(f, br, tableLog, dst, n, nbStates);
    }
    fse::BackwardBitReader br;
    return br.init(stream, size - hs, stream, src + size) &&
        decodeFseStream(f, br, tableLog, dst, n, nbStates);
  }

  template <typename Reader>
  __device__ static bool decodeFseStream(
      const FseShared& f,
      Reader& br,
      int tableLog,
      uint8_t* dst,
      uint64_t n,
      uint32_t nbStates) {
    uint32_t states[4];
    for (uint32_t k = 0; k < nbStates; ++k) {
      states[k] = static_cast<uint32_t>(br.read(tableLog));
      br.refill();
    }
    uint64_t i = 0;
    if (nbStates == 2) {
      i = decodeFseRounds<2>(f, br, states, dst, n);
    } else if (nbStates == 4) {
      i = decodeFseRounds<4>(f, br, states, dst, n);
    }
    for (; i < n; ++i) {
      const uint32_t k = static_cast<uint32_t>(i % nbStates);
      const fse::FseCell cell = f.cells[states[k]];
      dst[i] = cell.symbol;
      // The last symbol of each state needs no transition.
      if (i + nbStates < n) {
        states[k] =
            cell.nextState + static_cast<uint32_t>(br.read(cell.nbBits));
        br.refill();
      }
    }
    return br.exactlyConsumed();
  }

  // Decodes rounds of 4 symbols, each followed by its state transition,
  // with one refill per round: 4 reads of at most kFseMaxTableLog bits fit
  // in the 57 bits a refill leaves. Stops while every symbol left still
  // has a transition except the last one of each state.
  // @returns the symbols decoded.
  template <uint32_t kStates, typename Reader>
  __device__ static uint64_t decodeFseRounds(
      const FseShared& f,
      Reader& br,
      uint32_t* states,
      uint8_t* dst,
      uint64_t n) {
    static_assert(4 * kFseMaxTableLog <= 57);
    uint32_t state[kStates];
#pragma unroll
    for (uint32_t k = 0; k < kStates; ++k) {
      state[k] = states[k];
    }
    uint64_t i = 0;
    // A round stores its four symbols as one word when dst is aligned.
    const bool packed = (reinterpret_cast<uintptr_t>(dst) & 3) == 0;
    for (; i + 4 + kStates <= n; i += 4) {
      uint32_t word = 0;
#pragma unroll
      for (uint32_t j = 0; j < 4; ++j) {
        const uint32_t k = j % kStates;
        const fse::FseCell cell = f.cells[state[k]];
        if (packed) {
          word |= uint32_t{cell.symbol} << (8 * j);
        } else {
          dst[i + j] = cell.symbol;
        }
        state[k] = cell.nextState + static_cast<uint32_t>(br.read(cell.nbBits));
      }
      if (packed) {
        *reinterpret_cast<uint32_t*>(dst + i) = word;
      }
      br.refill();
    }
#pragma unroll
    for (uint32_t k = 0; k < kStates; ++k) {
      states[k] = state[k];
    }
    return i;
  }

  /// libzstd HUF_decompress of @p n bytes from @p size bytes at @p src.
  __device__ static void decodeHuf8(
      const uint8_t* src,
      uint64_t size,
      uint8_t* dst,
      uint64_t n,
      Shared& s) {
    if (size == n) {
      copyBytes(dst, src, n);
      return;
    }
    if (size == 1) {
      for (uint64_t i = threadIdx.x; i < n; i += blockDim.x) {
        dst[i] = src[0];
      }
      return;
    }
    HufShared& h = s.a.huf;
    if (threadIdx.x == 0) {
      if (size > n || n == 0) {
        fail(s);
      } else {
        const fse::HufTreeInfo info =
            fse::readHufTree(src, size, src, src + size, h.build);
        h.headerBytes = info.headerSize;
        h.nbSymbols = info.nbSymbols;
        h.tableLog = info.tableLog;
        if (info.headerSize == 0) {
          fail(s);
        }
      }
    }
    __syncthreads();
    if (s.failed) {
      return;
    }
    if (threadIdx.x < 32) {
      fse::buildHufTableWarp<32>(
          h.table, h.build, h.nbSymbols, h.tableLog, threadIdx.x);
    }
    __syncthreads();
    if (threadIdx.x < 4) {
      const uint8_t* body = src + h.headerBytes;
      const auto bodySize = static_cast<uint32_t>(size - h.headerBytes);
      fse::Huf4XStream<uint64_t> stream;
      bool ok = fse::findHuf4XStream<uint64_t>(
          body, bodySize, n, threadIdx.x, stream);
      ok = ok &&
          fse::decodeHufStream(
               body + stream.srcOffset,
               stream.srcSize,
               src,
               src + size,
               h.table,
               h.tableLog,
               dst + stream.dstOffset,
               stream.dstSize);
      if (!ok) {
        fail(s);
      }
    }
    __syncthreads();
  }

  /// libzstd HUF_decompress of @p n bytes from @p size bytes at @p src on
  /// one warp, with @p h for its table, so that several leaves decode at
  /// the same time.
  __device__ static void decodeHuf8Warp(
      const uint8_t* src,
      uint64_t size,
      uint8_t* dst,
      uint64_t n,
      HufShared& h,
      Shared& s,
      unsigned lane) {
    if (size == n) {
      for (uint64_t i = lane; i < n; i += 32) {
        dst[i] = src[i];
      }
      return;
    }
    if (size == 1) {
      for (uint64_t i = lane; i < n; i += 32) {
        dst[i] = src[0];
      }
      return;
    }
    if (lane == 0) {
      h.headerBytes = 0;
      if (size <= n && n != 0) {
        const fse::HufTreeInfo info =
            fse::readHufTree(src, size, src, src + size, h.build);
        h.headerBytes = info.headerSize;
        h.nbSymbols = info.nbSymbols;
        h.tableLog = info.tableLog;
      }
      if (h.headerBytes == 0) {
        fail(s);
      }
    }
    __syncwarp();
    if (h.headerBytes == 0) {
      return;
    }
    fse::buildHufTableWarp<32>(
        h.table, h.build, h.nbSymbols, h.tableLog, (int)lane);
    __syncwarp();
    if (lane < 4) {
      const uint8_t* body = src + h.headerBytes;
      const auto bodySize = static_cast<uint32_t>(size - h.headerBytes);
      fse::Huf4XStream<uint64_t> stream;
      bool ok = fse::findHuf4XStream<uint64_t>(body, bodySize, n, lane, stream);
      ok = ok &&
          fse::decodeHufStream(
               body + stream.srcOffset,
               stream.srcSize,
               src,
               src + size,
               h.table,
               h.tableLog,
               dst + stream.dstOffset,
               stream.dstSize);
      if (!ok) {
        fail(s);
      }
    }
    __syncwarp();
  }

  /// One leaf block of @p width-byte elements into @p dst.
  __device__ static void decodeLeaf(
      const uint8_t* src,
      const LeafBlock& leaf,
      uint32_t width,
      uint32_t fseStates,
      uint8_t* dst,
      Shared& s,
      bool inner) {
    const BlockHeader& h = leaf.header;
    const uint8_t* payload = src + leaf.srcOffset + h.headerBytes;
    uint8_t* const out = dst + leaf.dstOffset * width;
    const uint64_t n = h.decodedSize;
    switch (h.type) {
      case legacy_entropy::kRaw:
        copyBytes(out, payload, n * width);
        break;
      case legacy_entropy::kConstant:
        for (uint64_t i = threadIdx.x; i < n * width; i += blockDim.x) {
          out[i] = payload[i % width];
        }
        break;
      case legacy_entropy::kBit:
        if (h.numBits >= 8 * width) {
          fail(s);
          break;
        }
        for (uint64_t i = threadIdx.x; i < n; i += blockDim.x) {
          storeIntLE(
              out + i * width,
              width,
              readLsbBits(payload, h.payloadBytes, i * h.numBits, h.numBits));
        }
        break;
      case legacy_entropy::kFse:
        if (width != 1) {
          fail(s);
        } else if (threadIdx.x == 0) {
          if (!decodeFse(
                  src, payload, h.payloadBytes, out, n, fseStates, s.a.fse)) {
            fail(s);
          }
        }
        break;
      case legacy_entropy::kHuf:
        if (width == 1) {
          decodeHuf8(payload, h.payloadBytes, out, n, s);
        } else if (!inner) {
          decodeLargeHuf(payload, h.payloadBytes, out, n, s);
        } else {
          fail(s);
        }
        break;
      default:
        fail(s);
    }
    __syncthreads();
  }

  /// OpenZL's 16-bit Huffman (ZS_largeHuffmanDecode).
  __device__ static void decodeLargeHuf(
      const uint8_t* src,
      uint64_t size,
      uint8_t* dst,
      uint64_t n,
      Shared& s) {
    __shared__ uint32_t mode;
    __shared__ uint64_t value;
    if (threadIdx.x == 0) {
      mode = 0xff;
      if (size < 1) {
        fail(s);
      } else {
        const uint8_t prefix = src[0];
        uint64_t count;
        const uint32_t vn =
            legacy_entropy::readVarint(src + 1, src + size, count);
        if (prefix == kLargeConstant || prefix == kLargeLiterals) {
          const uint64_t at = 1 + vn;
          const uint64_t need = prefix == kLargeConstant ? 2 : 2 * count;
          if (vn == 0 || count != n || at + need != size) {
            fail(s);
          } else {
            mode = prefix;
            s.largePos = at;
            value = src[at] | (uint32_t{src[at + 1]} << 8);
          }
        } else if (prefix == kLargeHuf && size >= 4) {
          s.largeTableLog = src[1];
          s.largeNumSymbols = (src[2] | (uint32_t{src[3]} << 8)) + 1;
          s.largePos = 4;
          mode = prefix;
          if (s.largeTableLog == 0 || s.largeTableLog > kLargeHufMaxTableLog ||
              s.largeNumSymbols > kLargeHufMaxSymbols) {
            fail(s);
          } else {
            // The weights are one entropy block of bytes.
            uint64_t decoded = 0;
            uint64_t consumed = 0;
            s.numInnerBlocks = legacy_entropy::walkBlocks(
                src + 4,
                size - 4,
                size - 4,
                1,
                s.innerBlocks,
                0,
                kWindowBlocks,
                decoded,
                &consumed);
            if (s.numInnerBlocks < 0 || s.numInnerBlocks > kWindowBlocks ||
                decoded != s.largeNumSymbols) {
              fail(s);
            }
            s.largePos = 4 + consumed;
          }
        } else {
          fail(s);
        }
      }
    }
    __syncthreads();
    if (s.failed) {
      return;
    }
    if (mode == kLargeConstant) {
      for (uint64_t i = threadIdx.x; i < n; i += blockDim.x) {
        storeIntLE(dst + 2 * i, 2, value);
      }
      __syncthreads();
      return;
    }
    if (mode == kLargeLiterals) {
      copyBytes(dst, src + s.largePos, 2 * n);
      __syncthreads();
      return;
    }
    // Weights, then the decode table.
    for (int b = 0; b < s.numInnerBlocks && !s.failed; ++b) {
      decodeLeaf(src + 4, s.innerBlocks[b], 1, 2, s.weights, s, true);
    }
    if (s.failed) {
      return;
    }
    if (threadIdx.x == 0) {
      buildLargeTable(s);
    }
    __syncthreads();
    if (s.failed) {
      return;
    }
    decodeLargeStreams(src, size, dst, n, s);
  }

  /// Thread 0: validates the weights and fills the decode table, like
  /// ZS_largeHuffmanBuildDTable.
  __device__ static void buildLargeTable(Shared& s) {
    const int tableLog = static_cast<int>(s.largeTableLog);
    uint64_t sum = 0;
    int rankStart[kLargeHufMaxTableLog + 2] = {};
    for (uint32_t i = 0; i < s.largeNumSymbols; ++i) {
      const int w = s.weights[i];
      if (w > tableLog) {
        fail(s);
        return;
      }
      sum += (uint64_t{1} << w) >> 1;
      ++rankStart[w];
    }
    if (sum != (uint64_t{1} << tableLog)) {
      fail(s);
      return;
    }
    rankStart[0] = 0;
    for (int r = 1, next = 0; r < tableLog + 1; ++r) {
      const int current = next;
      next += rankStart[r] << (r - 1);
      rankStart[r] = current;
    }
    for (uint32_t sym = 0; sym < s.largeNumSymbols; ++sym) {
      const int w = s.weights[sym];
      const int length = (1 << w) >> 1;
      const int start = rankStart[w];
      rankStart[w] += length;
      const auto elt = static_cast<uint16_t>(
          sym | (static_cast<uint32_t>(tableLog + 1 - w) << 12));
      for (int i = 0; i < length; ++i) {
        s.a.largeTable[start + i] = elt;
      }
    }
  }

  /// The 1 or 4 streams of a 16-bit Huffman block, one lane each.
  __device__ static void decodeLargeStreams(
      const uint8_t* src,
      uint64_t size,
      uint8_t* dst,
      uint64_t n,
      Shared& s) {
    __shared__ uint64_t streamSrc[4], streamSrcSize[4], streamDst[4],
        streamDstSize[4];
    __shared__ uint32_t numStreams;
    if (threadIdx.x == 0) {
      uint64_t pos = s.largePos;
      if (pos >= size) {
        fail(s);
      } else {
        numStreams = src[pos++] ? 4 : 1;
        uint64_t outPos = 0;
        for (uint32_t i = 0; i < numStreams; ++i) {
          if (pos + 8 > size) {
            fail(s);
            break;
          }
          const uint64_t dstSize = loadIntLE(src + pos, 4);
          const uint64_t srcSize = loadIntLE(src + pos + 4, 4);
          pos += 8;
          if (srcSize > size - pos) {
            fail(s);
            break;
          }
          streamSrc[i] = pos;
          streamSrcSize[i] = srcSize;
          streamDst[i] = outPos;
          streamDstSize[i] = dstSize;
          pos += srcSize;
          outPos += dstSize;
        }
        // The streams must fill the output and end the block.
        if (!s.failed && (outPos != n || pos != size)) {
          fail(s);
        }
      }
    }
    __syncthreads();
    if (s.failed) {
      return;
    }
    if (threadIdx.x < numStreams) {
      const uint32_t i = threadIdx.x;
      const uint8_t* stream = src + streamSrc[i];
      const uint32_t tableLog = s.largeTableLog;
      fse::BackwardBitReader br;
      if (!br.init(
              stream, streamSrcSize[i], stream, stream + streamSrcSize[i])) {
        fail(s);
      } else {
        uint8_t* out = dst + 2 * streamDst[i];
        for (uint64_t k = 0; k < streamDstSize[i]; ++k) {
          const uint32_t e = s.a.largeTable[br.peek(tableLog)];
          br.skip(e >> 12);
          br.refill();
          out[2 * k] = static_cast<uint8_t>(e);
          out[2 * k + 1] = static_cast<uint8_t>((e >> 8) & 0xf);
        }
      }
    }
    __syncthreads();
  }

  __device__ static void decodeRun(const Desc& d, std::byte* shared) {
    Shared& s = *reinterpret_cast<Shared*>(shared);
    // Longer inputs are walked again for each window of kWindowBlocks
    // leaves.
    for (int first = static_cast<int>(d.leafBegin);; first += kWindowBlocks) {
      if (threadIdx.x == 0) {
        s.failed = 0;
        uint64_t decoded = 0;
        s.numLeaves = legacy_entropy::walkBlocks(
            d.src_d,
            d.srcBytes,
            d.srcBytes,
            d.entropyEltWidth,
            s.blocks,
            first,
            kWindowBlocks,
            decoded);
        if (s.numLeaves < 0 || decoded != d.numEntropyElts) {
          s.failed = 1;
        }
        const int end = d.leafEnd != 0
            ? min(s.numLeaves, static_cast<int>(d.leafEnd))
            : s.numLeaves;
        s.numBlocks = s.failed ? 0 : max(0, min(end - first, kWindowBlocks));
        s.leafEnd = end;
      }
      __syncthreads();
      for (int b = 0; b < s.numBlocks && !s.failed;) {
        // Consecutive 8-bit Huffman leaves decode together, one warp
        // each; the others take the whole block.
        int group = 0;
        while (d.entropyEltWidth == 1 && group < kHufGroup &&
               b + group < s.numBlocks &&
               s.blocks[b + group].header.type == legacy_entropy::kHuf) {
          ++group;
        }
        if (group >= 2) {
          const unsigned warp = threadIdx.x / 32;
          if (warp < (unsigned)group) {
            const LeafBlock& leaf = s.blocks[b + warp];
            decodeHuf8Warp(
                d.src_d + leaf.srcOffset + leaf.header.headerBytes,
                leaf.header.payloadBytes,
                d.dst_d + leaf.dstOffset,
                leaf.header.decodedSize,
                s.a.hufGroup[warp],
                s,
                threadIdx.x % 32);
          }
          __syncthreads();
          b += group;
          continue;
        }
        decodeLeaf(
            d.src_d,
            s.blocks[b],
            d.entropyEltWidth,
            d.fseStates,
            d.dst_d,
            s,
            false);
        ++b;
      }
      const bool more = !s.failed && first + kWindowBlocks < s.leafEnd;
      __syncthreads();
      if (!more) {
        return;
      }
    }
  }
};

} // namespace
} // namespace facebook::velox::openzl::legacy_entropy_run
