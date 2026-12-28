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

// The fused kernel member of field_lz: it decodes one run with one block.

#include <cstddef>
#include <cstdint>

#include "velox/experimental/openzl/BlockScan.cuh"
#include "velox/experimental/openzl/OpenZlFormat.h"
#include "velox/experimental/openzl/RunGraph.cuh"

namespace facebook::velox::openzl::field_lz_run {
namespace {

constexpr unsigned kFullMask = 0xffffffffu;

/**
 * Decodes field_lz (codecs/lz/decode_field_lz.c) with one block per run.
 *
 * A token holds an offset code (bits 0-1), a literal length code (bits 2-5),
 * and a match length code (bits 6-9). Lengths and offsets count elements.
 *  - Offset code 3 reads a new offset; codes 0, 1, 2 reuse one of three
 *    repeat offsets, which start at 1, 2, 4.
 *  - Literal length: the code, or 15 plus the next extra literal length.
 *  - Match length: the code plus the minimum match (4, 2, or 1 elements for
 *    1-, 2-, and wider fields), or 15 plus that plus the next extra length.
 *
 * The block decodes a window of kThreads tokens at a time, one token per
 * thread. Block scans give each token its positions in the side streams, in
 * the literals and in the output. The repeat offsets are a scan too: each
 * token maps the three repeat offsets to new ones, these maps compose, and
 * the token's offset is the first repeat offset after it. Then the block
 * writes every output element of the window independently: a literal
 * element is copied; a match element at position q of a match that starts
 * at m with offset o has the value at m - o + (q - m) % o, which the thread
 * follows until it reaches a literal or the output of an earlier window.
 * Corrupt input stops the run; the output is then incomplete.
 */
struct FieldLzKernel {
  static constexpr int kThreads = 256;
  static constexpr int kWarps = kThreads / 32;
  /// Windows with at most this many output elements find the sequence of
  /// an element in a map instead of a binary search.
  static constexpr uint32_t kMapElts = 4096;

  // Repeat offsets after a token, as a function of those before it: each
  // slot is an offset, or kInput | i for the slot i before the token.
  struct RepeatMap {
    uint64_t slot[3];
  };
  static constexpr uint64_t kInput = uint64_t{1} << 63;

  struct Shared {
    BlockScanShared scan;
    RepeatMap warpMaps[kWarps];
    uint64_t repeats[3]; // before the window
    uint64_t nextRepeats[3]; // after the window
    uint64_t seqOut[kThreads];
    uint64_t seqLit[kThreads];
    uint64_t seqOffset[kThreads];
    uint32_t seqLiterals[kThreads];
    uint32_t seqMatch[kThreads];
    /// seqOut relative to the window start, for the searches.
    uint32_t seqRel[kThreads];
    /// Sequence of each element of the window, plus one, when the
    /// window has at most kMapElts elements.
    uint16_t eltSeq[kMapElts];
    uint64_t pairSums[kWarps][2];
    uint32_t warpMax[kWarps];
    uint64_t litPos;
    uint64_t outPos;
    uint64_t offIdx;
    uint64_t ellIdx;
    uint64_t emlIdx;
    int failed;
    int mapped; ///< eltSeq holds the window's elements
  };
  static constexpr size_t kSharedBytes = sizeof(Shared);

  struct alignas(16) Desc {
    const uint8_t* literals_d;
    // Stored streams need not be aligned, so the kernel reads the u16
    // tokens and the u32 values byte by byte.
    const uint8_t* tokens_d;
    const uint8_t* offsets_d;
    const uint8_t* extraLiteralLengths_d;
    const uint8_t* extraMatchLengths_d;
    uint8_t* dst_d;
    uint64_t numLiterals;
    uint64_t numTokens;
    uint64_t numOffsets;
    uint64_t numExtraLiteralLengths;
    uint64_t numExtraMatchLengths;
    uint64_t numElts;
    uint32_t eltBits;
  };

  __device__ static uint32_t load16(const uint8_t* p) {
    return p[0] | (uint32_t{p[1]} << 8);
  }

  __device__ static uint32_t load32(const uint8_t* p) {
    return p[0] | (uint32_t{p[1]} << 8) | (uint32_t{p[2]} << 16) |
        (uint32_t{p[3]} << 24);
  }

  // The map of applying @p first, then @p then.
  __device__ static RepeatMap compose(
      const RepeatMap& first,
      const RepeatMap& then) {
    RepeatMap result;
#pragma unroll
    for (int i = 0; i < 3; ++i) {
      const uint64_t slot = then.slot[i];
      result.slot[i] = (slot & kInput) ? first.slot[slot & 3] : slot;
    }
    return result;
  }

  __device__ static RepeatMap shuffleUp(const RepeatMap& map, int delta) {
    RepeatMap result;
#pragma unroll
    for (int i = 0; i < 3; ++i) {
      result.slot[i] = __shfl_up_sync(kFullMask, map.slot[i], delta);
    }
    return result;
  }

  // The map of a token with offset code @p ofCode and new offset
  // @p newOffset.
  __device__ static RepeatMap tokenMap(uint32_t ofCode, uint64_t newOffset) {
    switch (ofCode) {
      case 3:
        return {{newOffset, kInput | 0, kInput | 1}};
      case 1:
        return {{kInput | 1, kInput | 0, kInput | 2}};
      case 2:
        return {{kInput | 2, kInput | 0, kInput | 1}};
      default:
        return {{kInput | 0, kInput | 1, kInput | 2}};
    }
  }

  // The repeat offsets after this thread's token, from @p map and the
  // repeat offsets before the window. Every thread must call it.
  __device__ static RepeatMap repeatsAfter(RepeatMap map, Shared& s) {
    const unsigned lane = threadIdx.x & 31;
    const unsigned warp = threadIdx.x >> 5;
#pragma unroll
    for (int delta = 1; delta < 32; delta <<= 1) {
      const RepeatMap earlier = shuffleUp(map, delta);
      if (lane >= static_cast<unsigned>(delta)) {
        map = compose(earlier, map);
      }
    }
    if (lane == 31) {
      s.warpMaps[warp] = map;
    }
    __syncthreads();
    RepeatMap before = {{s.repeats[0], s.repeats[1], s.repeats[2]}};
    for (unsigned w = 0; w < warp; ++w) {
      before = compose(before, s.warpMaps[w]);
    }
    return compose(before, map);
  }

  __device__ static void
  copyElement(uint8_t* dst, const uint8_t* src, uint32_t eltBits) {
    const uint32_t width = 1u << eltBits;
    const uintptr_t mis =
        (reinterpret_cast<uintptr_t>(dst) | reinterpret_cast<uintptr_t>(src)) &
        (width - 1);
    if (mis == 0) {
      switch (eltBits) {
        case 0:
          *dst = *src;
          return;
        case 1:
          *reinterpret_cast<uint16_t*>(dst) =
              *reinterpret_cast<const uint16_t*>(src);
          return;
        case 2:
          *reinterpret_cast<uint32_t*>(dst) =
              *reinterpret_cast<const uint32_t*>(src);
          return;
        default:
          *reinterpret_cast<uint64_t*>(dst) =
              *reinterpret_cast<const uint64_t*>(src);
          return;
      }
    }
    for (uint32_t b = 0; b < width; ++b) {
      dst[b] = src[b];
    }
  }

  // The index of the window's sequence that holds output position @p q.
  __device__ static unsigned findSequence(
      const Shared& s,
      unsigned numSeq,
      uint64_t q,
      uint64_t windowStart) {
    const uint64_t rel64 = q - windowStart;
    if (s.mapped) {
      return s.eltSeq[rel64] - 1u;
    }
    const uint32_t rel = rel64 > UINT32_MAX ? UINT32_MAX : (uint32_t)rel64;
    unsigned lo = 0;
    unsigned hi = numSeq - 1;
    while (lo < hi) {
      const unsigned mid = (lo + hi + 1) / 2;
      if (s.seqRel[mid] <= rel) {
        lo = mid;
      } else {
        hi = mid - 1;
      }
    }
    return lo;
  }

  // The source of output element @p e of the window that starts at
  // @p windowStart: a literal, or an element of an earlier window, which is
  // final. Reads only the window's sequences in shared memory.
  __device__ static const uint8_t* sourceOf(
      const Desc& d,
      const Shared& s,
      unsigned numSeq,
      uint64_t windowStart,
      uint64_t e) {
    const uint32_t eltBits = d.eltBits;
    uint64_t q = e;
    while (q >= windowStart) {
      const unsigned j = findSequence(s, numSeq, q, windowStart);
      const uint64_t rel = q - s.seqOut[j];
      if (rel < s.seqLiterals[j]) {
        return d.literals_d + ((s.seqLit[j] + rel) << eltBits);
      }
      const uint64_t matchStart = s.seqOut[j] + s.seqLiterals[j];
      const uint64_t offset = s.seqOffset[j];
      const uint64_t inMatch = q - matchStart;
      // The source is q - offset unless the match overlaps itself; a
      // 64-bit modulo is slow, so it is the last resort.
      if (inMatch < offset) {
        q -= offset;
      } else if (offset <= UINT32_MAX && inMatch <= UINT32_MAX) {
        q = matchStart - offset + (uint32_t)inMatch % (uint32_t)offset;
      } else {
        q = matchStart - offset + inMatch % offset;
      }
    }
    return d.dst_d + (q << eltBits);
  }

  /// Elements a thread resolves before it issues their loads together.
  static constexpr int kBatch = 4;

  // Writes the output elements [@p windowStart, @p end): each thread
  // resolves kBatch sources, then loads them all, then stores them, so the
  // loads are in flight together.
  __device__ static void writeWindow(
      const Desc& d,
      const Shared& s,
      unsigned numSeq,
      uint64_t windowStart,
      uint64_t end) {
    const uint32_t eltBits = d.eltBits;
    const uint32_t width = 1u << eltBits;
    const bool aligned = ((reinterpret_cast<uintptr_t>(d.dst_d) |
                           reinterpret_cast<uintptr_t>(d.literals_d)) &
                          (width - 1)) == 0;
    for (uint64_t base = windowStart + threadIdx.x; base < end;
         base += uint64_t{kThreads} * kBatch) {
      const uint8_t* src[kBatch];
#pragma unroll
      for (int k = 0; k < kBatch; ++k) {
        const uint64_t e = base + uint64_t{kThreads} * k;
        src[k] = e < end ? sourceOf(d, s, numSeq, windowStart, e) : nullptr;
      }
      if (aligned && eltBits >= 2) {
        uint64_t v[kBatch];
#pragma unroll
        for (int k = 0; k < kBatch; ++k) {
          if (src[k] != nullptr) {
            v[k] = eltBits == 3 ? *reinterpret_cast<const uint64_t*>(src[k])
                                : *reinterpret_cast<const uint32_t*>(src[k]);
          }
        }
#pragma unroll
        for (int k = 0; k < kBatch; ++k) {
          if (src[k] != nullptr) {
            uint8_t* const out =
                d.dst_d + ((base + uint64_t{kThreads} * k) << eltBits);
            if (eltBits == 3) {
              *reinterpret_cast<uint64_t*>(out) = v[k];
            } else {
              *reinterpret_cast<uint32_t*>(out) = (uint32_t)v[k];
            }
          }
        }
      } else {
#pragma unroll
        for (int k = 0; k < kBatch; ++k) {
          if (src[k] != nullptr) {
            copyElement(
                d.dst_d + ((base + uint64_t{kThreads} * k) << eltBits),
                src[k],
                eltBits);
          }
        }
      }
    }
  }

  // Exclusive sums of @p a and @p b over the threads before this one, and
  // their totals, in one pass over the block.
  __device__ static void pairExclusiveSum(
      uint64_t a,
      uint64_t b,
      uint64_t& aBefore,
      uint64_t& bBefore,
      uint64_t& aTotal,
      uint64_t& bTotal,
      Shared& s) {
    const unsigned lane = threadIdx.x & 31;
    const unsigned warp = threadIdx.x >> 5;
    uint64_t ai = a;
    uint64_t bi = b;
#pragma unroll
    for (int delta = 1; delta < 32; delta <<= 1) {
      const uint64_t ao = __shfl_up_sync(kFullMask, ai, delta);
      const uint64_t bo = __shfl_up_sync(kFullMask, bi, delta);
      if (lane >= static_cast<unsigned>(delta)) {
        ai += ao;
        bi += bo;
      }
    }
    if (lane == 31) {
      s.pairSums[warp][0] = ai;
      s.pairSums[warp][1] = bi;
    }
    __syncthreads();
    uint64_t aBase = 0;
    uint64_t bBase = 0;
    aTotal = 0;
    bTotal = 0;
#pragma unroll
    for (int w = 0; w < kWarps; ++w) {
      if (static_cast<unsigned>(w) < warp) {
        aBase += s.pairSums[w][0];
        bBase += s.pairSums[w][1];
      }
      aTotal += s.pairSums[w][0];
      bTotal += s.pairSums[w][1];
    }
    aBefore = aBase + ai - a;
    bBefore = bBase + bi - b;
  }

  // Fills eltSeq for a window of @p outTotal elements whose sequence
  // starts are in seqRel, when it fits: each sequence marks its first
  // element, then a block max-scan carries the marks forward.
  __device__ static void
  buildElementMap(Shared& s, unsigned numSeq, uint64_t outTotal) {
    const unsigned tid = threadIdx.x;
    if (outTotal > kMapElts) {
      if (tid == 0) {
        s.mapped = 0;
      }
      __syncthreads();
      return;
    }
    const uint32_t n = (uint32_t)outTotal;
    for (uint32_t i = tid; i < n; i += kThreads) {
      s.eltSeq[i] = 0;
    }
    __syncthreads();
    if (tid < numSeq && s.seqLiterals[tid] + s.seqMatch[tid] != 0) {
      s.eltSeq[s.seqRel[tid]] = (uint16_t)(tid + 1);
    }
    __syncthreads();
    const uint32_t chunk = (n + kThreads - 1) / kThreads;
    const uint32_t first = min(n, tid * chunk);
    const uint32_t end = min(n, first + chunk);
    uint32_t m = 0;
    for (uint32_t i = first; i < end; ++i) {
      m = max(m, (uint32_t)s.eltSeq[i]);
    }
    const unsigned lane = tid & 31;
    const unsigned warp = tid >> 5;
    uint32_t incl = m;
#pragma unroll
    for (int delta = 1; delta < 32; delta <<= 1) {
      const uint32_t o = __shfl_up_sync(kFullMask, incl, delta);
      if (lane >= static_cast<unsigned>(delta)) {
        incl = max(incl, o);
      }
    }
    if (lane == 31) {
      s.warpMax[warp] = incl;
    }
    __syncthreads();
    uint32_t carry = __shfl_up_sync(kFullMask, incl, 1);
    if (lane == 0) {
      carry = 0;
    }
    for (unsigned w = 0; w < warp; ++w) {
      carry = max(carry, s.warpMax[w]);
    }
    for (uint32_t i = first; i < end; ++i) {
      carry = max(carry, (uint32_t)s.eltSeq[i]);
      s.eltSeq[i] = (uint16_t)carry;
    }
    if (tid == 0) {
      s.mapped = 1;
    }
    __syncthreads();
  }

  __device__ static void decodeRun(const Desc& d, std::byte* shared) {
    Shared& s = *reinterpret_cast<Shared*>(shared);
    const unsigned tid = threadIdx.x;
    const uint32_t eltBits = d.eltBits;
    const uint64_t outEnd = d.numElts;
    if (d.numTokens == 0) {
      if (d.numLiterals == d.numElts) {
        for (uint64_t k = tid; k < (d.numElts << eltBits); k += blockDim.x) {
          d.dst_d[k] = d.literals_d[k];
        }
      }
      return;
    }
    const uint32_t minMatch = eltBits == 0 ? 4 : eltBits == 1 ? 2 : 1;
    if (tid == 0) {
      s.repeats[0] = 1;
      s.repeats[1] = 2;
      s.repeats[2] = 4;
      s.litPos = s.outPos = s.offIdx = s.ellIdx = s.emlIdx = 0;
      s.failed = 0;
    }
    __syncthreads();
    constexpr uint64_t kCountMask = (uint64_t{1} << 21) - 1;
    for (uint64_t base = 0; base < d.numTokens; base += kThreads) {
      const uint64_t t = base + tid;
      const bool active = t < d.numTokens;
      const uint32_t token = active ? load16(d.tokens_d + 2 * t) : 0;
      const uint32_t ofCode = token & 3;
      const uint32_t llCode = (token >> 2) & 15;
      const uint32_t mlCode = (token >> 6) & 15;
      // Side stream positions: three counts of at most kThreads, packed.
      const uint64_t flags = active ? uint64_t{ofCode == 3} |
              (uint64_t{llCode == 15} << 21) | (uint64_t{mlCode == 15} << 42)
                                    : 0;
      uint64_t flagTotal;
      const uint64_t flagsBefore = blockExclusiveSum(flags, flagTotal, s.scan);
      const uint64_t myOff = s.offIdx + (flagsBefore & kCountMask);
      const uint64_t myEll = s.ellIdx + ((flagsBefore >> 21) & kCountMask);
      const uint64_t myEml = s.emlIdx + ((flagsBefore >> 42) & kCountMask);
      bool ok = true;
      uint32_t ll = llCode;
      if (active && llCode == 15) {
        ok &= myEll < d.numExtraLiteralLengths;
        ll += ok ? load32(d.extraLiteralLengths_d + 4 * myEll) : 0;
      }
      uint32_t ml = mlCode + minMatch;
      if (active && mlCode == 15) {
        ok &= myEml < d.numExtraMatchLengths;
        ml += ok ? load32(d.extraMatchLengths_d + 4 * myEml) : 0;
      }
      uint64_t newOffset = 0;
      if (active && ofCode == 3) {
        ok &= myOff < d.numOffsets;
        newOffset = ok ? load32(d.offsets_d + 4 * myOff) : 0;
      }
      if (!active) {
        ll = ml = 0;
      }
      const RepeatMap after =
          repeatsAfter(tokenMap(active ? ofCode : 0, newOffset), s);
      const uint64_t offset = after.slot[0];
      uint64_t literalTotal;
      uint64_t outTotal;
      uint64_t literalsBefore;
      uint64_t outBefore;
      pairExclusiveSum(
          ll,
          uint64_t{ll} + ml,
          literalsBefore,
          outBefore,
          literalTotal,
          outTotal,
          s);
      const uint64_t myLit = s.litPos + literalsBefore;
      const uint64_t myOut = s.outPos + outBefore;
      ok &= !active ||
          (myLit + ll <= d.numLiterals && myOut + ll + ml <= outEnd &&
           offset != 0 && offset <= myOut + ll);
      if (!ok) {
        s.failed = 1;
      }
      s.seqOut[tid] = myOut;
      {
        const uint64_t rel = myOut - s.outPos;
        s.seqRel[tid] = rel > UINT32_MAX ? UINT32_MAX : (uint32_t)rel;
      }
      s.seqLit[tid] = myLit;
      s.seqOffset[tid] = offset;
      s.seqLiterals[tid] = ll;
      s.seqMatch[tid] = ml;
      if (tid == kThreads - 1) {
        for (int i = 0; i < 3; ++i) {
          s.nextRepeats[i] = after.slot[i];
        }
      }
      __syncthreads();
      if (s.failed) {
        return;
      }
      const uint64_t remaining = d.numTokens - base;
      const unsigned numSeq =
          remaining < kThreads ? static_cast<unsigned>(remaining) : kThreads;
      const uint64_t windowStart = s.outPos;
      buildElementMap(s, numSeq, outTotal);
      writeWindow(d, s, numSeq, windowStart, windowStart + outTotal);
      __syncthreads();
      if (tid == 0) {
        s.litPos += literalTotal;
        s.outPos += outTotal;
        s.offIdx += flagTotal & kCountMask;
        s.ellIdx += (flagTotal >> 21) & kCountMask;
        s.emlIdx += (flagTotal >> 42) & kCountMask;
        for (int i = 0; i < 3; ++i) {
          s.repeats[i] = s.nextRepeats[i];
        }
      }
      __syncthreads();
    }
    // The literals after the last match end the output.
    const uint64_t litPos = s.litPos;
    const uint64_t outPos = s.outPos;
    const uint64_t tail = d.numLiterals - litPos;
    if (litPos <= d.numLiterals && outPos + tail == outEnd &&
        s.offIdx == d.numOffsets && s.ellIdx == d.numExtraLiteralLengths &&
        s.emlIdx == d.numExtraMatchLengths) {
      for (uint64_t k = tid; k < (tail << eltBits); k += blockDim.x) {
        d.dst_d[(outPos << eltBits) + k] =
            d.literals_d[(litPos << eltBits) + k];
      }
    }
  }
};

} // namespace
} // namespace facebook::velox::openzl::field_lz_run
