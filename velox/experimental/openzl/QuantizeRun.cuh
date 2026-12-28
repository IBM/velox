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

// The fused kernel member of quantize: it decodes one run with one block.

#include <cstddef>
#include <cstdint>

#include "velox/experimental/openzl/BlockScan.cuh"
#include "velox/experimental/openzl/LsbBits.cuh"
#include "velox/experimental/openzl/OpenZlFormat.h"
#include "velox/experimental/openzl/RunGraph.cuh"

namespace facebook::velox::openzl::quantize_run {
namespace {

/**
 * Decodes quantized values: value = base[code] + the next bits[code] extra
 * bits, LSB first, in code order (codecs/quantize/common_quantize.c).
 *  - offsets: 32 codes, bits = code, base = 1 << code.
 *  - lengths: 44 codes; codes below 16 are the value with no extra bits,
 *    code c >= 16 has c - 12 bits and base 1 << (c - 12).
 * A block scans the bit counts to find each value's extra bits.
 */
struct QuantizeKernel {
  static constexpr int kThreads = 256;
  static constexpr size_t kSharedBytes = sizeof(BlockScanShared);

  struct alignas(16) Desc {
    const uint8_t* codes_d;
    const uint8_t* bits_d;
    uint32_t* dst_d;
    uint64_t numElts;
    uint64_t bitsBytes;
    uint32_t lengths;
  };

  __device__ static uint32_t extraBitsOf(uint32_t code, bool lengths) {
    if (lengths) {
      return code < 16 ? 0 : code - 12;
    }
    return code;
  }

  __device__ static uint32_t baseOf(uint32_t code, bool lengths) {
    if (lengths) {
      return code < 16 ? code : 1u << (code - 12);
    }
    return 1u << code;
  }

  __device__ static void decodeRun(const Desc& d, std::byte* shared) {
    auto& scan = *reinterpret_cast<BlockScanShared*>(shared);
    const uint32_t numCodes = d.lengths ? 44 : 32;
    uint64_t bitBase = 0;
    for (uint64_t start = 0; start < d.numElts; start += blockDim.x) {
      const uint64_t i = start + threadIdx.x;
      const bool active = i < d.numElts;
      uint32_t code = active ? d.codes_d[i] : 0;
      // A code past the table is corrupt. The CPU decoder rejects the
      // run, so this one leaves the value at zero.
      const bool valid = code < numCodes;
      const uint32_t bits = active && valid ? extraBitsOf(code, d.lengths) : 0;
      uint64_t total;
      const uint64_t offset = bitBase + blockExclusiveSum(bits, total, scan);
      if (active) {
        d.dst_d[i] = valid ? baseOf(code, d.lengths) +
                static_cast<uint32_t>(readLsbBits(
                    d.bits_d, d.bitsBytes, offset, bits))
                           : 0;
      }
      bitBase += total;
    }
  }
};

} // namespace
} // namespace facebook::velox::openzl::quantize_run
