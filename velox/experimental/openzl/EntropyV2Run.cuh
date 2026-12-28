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

// The fused kernel member of the entropy codecs of format 15 and later:
// huffman_v2, fse_v2 and fse_ncount, and of flatpack. One block decodes one
// run.

#include <cstddef>
#include <cstdint>

#include "velox/experimental/openzl/BitStream.cuh"
#include "velox/experimental/openzl/Bits.cuh"
#include "velox/experimental/openzl/FseDecode.cuh"
#include "velox/experimental/openzl/HufDecode.cuh"
#include "velox/experimental/openzl/LegacyEntropyRun.cuh"
#include "velox/experimental/openzl/WarpOps.cuh"

namespace facebook::velox::openzl::entropy_v2_run {
namespace {

enum Mode : uint32_t {
  // huffman_v2: the weights are the table input, the bits the source.
  kHuffman = 0,
  // fse_v2: the normalized counts (int16) are the table input.
  kFse = 1,
  // fse_ncount: the source is an FSE count header, the output its counts.
  kFseNcount = 2,
  // flatpack: the alphabet is the table input, the packed indices the
  // source.
  kFlatpack = 3,
};

struct HufPart {
  fse::HufBuildScratch build;
  alignas(16) uint16_t table[fse::kHufTableBytes / sizeof(uint16_t)];
};

struct Shared {
  union {
    legacy_entropy_run::FseShared fse;
    HufPart huf;
  } a;
  int tableLog;
  int ok;
};

// Decodes huffman_v2, fse_v2, fse_ncount and flatpack, one block per run.
// A corrupt run leaves its output incomplete.
struct EntropyV2Kernel {
  static constexpr int kThreads = 256;
  static constexpr size_t kSharedBytes = sizeof(Shared);

  struct alignas(16) Desc {
    // The coded input is in the frame, which starts here: the bit readers
    // may load the aligned words around the input from here on.
    const uint8_t* lo_d;
    const uint8_t* src_d;
    const uint8_t* table_d;
    uint8_t* dst_d;
    uint64_t srcBytes;
    uint64_t dstSize;
    uint32_t tableElts;
    uint32_t mode;
    // Huffman: 4 streams with a jump table. FSE: interleaved states.
    // Flatpack: bits per index.
    uint32_t param;
  };

  __device__ static void decodeRun(const Desc& d, std::byte* sharedBytes) {
    auto& s = *reinterpret_cast<Shared*>(sharedBytes);
    switch (d.mode) {
      case kHuffman:
        decodeHuffman(d, s);
        break;
      case kFse:
        decodeFse(d, s);
        break;
      case kFseNcount:
        if (threadIdx.x == 0) {
          decodeNcount(d, s);
        }
        break;
      default:
        decodeFlatpack(d);
        break;
    }
  }

  // The table log of Huffman weights whose (1 << w) / 2 add up to a power
  // of 2, or 0 if they do not.
  __device__ static int hufTableLog(const uint8_t* weights, uint32_t n) {
    uint32_t sum = 0;
    uint32_t nonZero = 0;
    for (uint32_t i = 0; i < n; ++i) {
      const uint32_t w = weights[i];
      if (w > static_cast<uint32_t>(fse::kMaxHufTableLog)) {
        return 0;
      }
      sum += (1u << w) >> 1;
      nonZero += w != 0;
    }
    if (sum == 0 || (sum & (sum - 1)) != 0 || nonZero < 2) {
      return 0;
    }
    const int tableLog = highbit32(sum);
    return tableLog <= fse::kMaxHufTableLog ? tableLog : 0;
  }

  __device__ static void decodeHuffman(const Desc& d, Shared& s) {
    HufPart& h = s.a.huf;
    const uint32_t n = d.tableElts;
    if (n < 2 || n > 256) {
      return;
    }
    for (uint32_t i = threadIdx.x; i < n; i += blockDim.x) {
      h.build.weights[i] = d.table_d[i];
    }
    __syncthreads();
    if (threadIdx.x == 0) {
      s.tableLog = hufTableLog(h.build.weights, n);
    }
    __syncthreads();
    const int tableLog = s.tableLog;
    if (tableLog == 0) {
      return;
    }
    if (threadIdx.x < 32) {
      fse::buildHufTableWarp<32>(
          h.table, h.build, static_cast<int>(n), tableLog, threadIdx.x);
    }
    __syncthreads();
    const uint8_t* const src = d.src_d;
    if (d.param != 0) {
      if (threadIdx.x < 4) {
        fse::Huf4XStream<uint64_t> stream;
        if (fse::findHuf4XStream<uint64_t>(
                src,
                static_cast<uint32_t>(d.srcBytes),
                d.dstSize,
                threadIdx.x,
                stream)) {
          fse::decodeHufStream(
              src + stream.srcOffset,
              stream.srcSize,
              d.lo_d,
              src + d.srcBytes,
              h.table,
              tableLog,
              d.dst_d + stream.dstOffset,
              stream.dstSize);
        }
      }
    } else if (threadIdx.x == 0) {
      fse::decodeHufStream(
          src,
          d.srcBytes,
          d.lo_d,
          src + d.srcBytes,
          h.table,
          tableLog,
          d.dst_d,
          d.dstSize);
    }
  }

  __device__ static void decodeFse(const Desc& d, Shared& s) {
    using legacy_entropy_run::LegacyEntropyKernel;
    legacy_entropy_run::FseShared& f = s.a.fse;
    if (threadIdx.x != 0) {
      return;
    }
    const uint32_t n = d.tableElts;
    if (n < 2 || n > 256) {
      return;
    }
    const auto* const norm = reinterpret_cast<const int16_t*>(d.table_d);
    uint32_t sum = 0;
    for (uint32_t i = 0; i < n; ++i) {
      const int16_t count = norm[i];
      if (count < -1) {
        return;
      }
      f.norm[i] = count;
      sum += count == -1 ? 1 : static_cast<uint32_t>(count);
    }
    if (sum == 0 || (sum & (sum - 1)) != 0) {
      return;
    }
    const int tableLog = highbit32(sum);
    if (tableLog < 5 || tableLog > legacy_entropy_run::kFseMaxTableLog) {
      return;
    }
    fse::buildFseTable(
        f.cells, f.norm, static_cast<int>(n) - 1, tableLog, f.symbolNext);
    const uint8_t* const src = d.src_d;
    if ((reinterpret_cast<uintptr_t>(src) & ~uintptr_t{7}) >=
        reinterpret_cast<uintptr_t>(d.lo_d)) {
      fse::SeqBitReader br;
      if (br.init(src, d.srcBytes, d.lo_d, src + d.srcBytes)) {
        LegacyEntropyKernel::decodeFseStream(
            f, br, tableLog, d.dst_d, d.dstSize, d.param);
      }
      return;
    }
    fse::BackwardBitReader br;
    if (br.init(src, d.srcBytes, src, src + d.srcBytes)) {
      LegacyEntropyKernel::decodeFseStream(
          f, br, tableLog, d.dst_d, d.dstSize, d.param);
    }
  }

  __device__ static void decodeNcount(const Desc& d, Shared& s) {
    legacy_entropy_run::FseShared& f = s.a.fse;
    int lastSymbol = 0;
    int tableLog = 0;
    const size_t consumed = fse::readNCount(
        d.src_d,
        d.srcBytes,
        f.norm,
        255,
        legacy_entropy_run::kFseMaxTableLog,
        &lastSymbol,
        &tableLog);
    if (consumed != d.srcBytes) {
      return;
    }
    const uint64_t numCounts = d.dstSize / sizeof(int16_t);
    for (uint64_t i = 0; i < numCounts && i < 256; ++i) {
      reinterpret_cast<int16_t*>(d.dst_d)[i] = f.norm[i];
    }
  }

  __device__ static void decodeFlatpack(const Desc& d) {
    const uint32_t nbBits = d.param;
    const uint32_t mask = (1u << nbBits) - 1;
    for (uint64_t i = threadIdx.x; i < d.dstSize; i += blockDim.x) {
      const uint64_t bit = i * nbBits;
      const uint64_t byte = bit >> 3;
      uint32_t word = d.src_d[byte];
      if (byte + 1 < d.srcBytes) {
        word |= static_cast<uint32_t>(d.src_d[byte + 1]) << 8;
      }
      const uint32_t index = (word >> (bit & 7)) & mask;
      d.dst_d[i] = index < d.tableElts ? d.table_d[index] : 0;
    }
  }
};

} // namespace
} // namespace facebook::velox::openzl::entropy_v2_run
