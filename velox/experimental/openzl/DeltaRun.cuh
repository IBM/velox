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

// The fused kernel member of delta: it decodes one run with one block.

#include <cstddef>
#include <cstdint>
#include <cstring>

#include "velox/experimental/openzl/BlockScan.cuh"
#include "velox/experimental/openzl/LsbBits.cuh"
#include "velox/experimental/openzl/OpenZlFormat.h"
#include "velox/experimental/openzl/RunGraph.cuh"

namespace facebook::velox::openzl::delta_run {
namespace {

/**
 * Decodes delta_int: dst[0] = first, dst[n] = dst[n - 1] + delta[n - 1],
 * wrapping at the element width. Before format version 13 the first value is
 * element 0 of the input; from 13 on it is the codec header.
 */
struct DeltaKernel {
  static constexpr int kThreads = 256;
  static constexpr size_t kSharedBytes = sizeof(BlockScanShared);

  struct alignas(16) Desc {
    const uint8_t* deltas_d;
    uint8_t* dst_d;
    uint64_t numDeltas;
    uint64_t first;
    uint32_t width;
    /// Format < 13: the first value is input element 0, not @c first.
    uint32_t firstInInput;
  };

  __device__ static void decodeRun(const Desc& d, std::byte* shared) {
    if (d.dst_d == nullptr) {
      return;
    }
    auto& scan = *reinterpret_cast<BlockScanShared*>(shared);
    const uint32_t w = d.width;
    const uint8_t* deltas = d.deltas_d;
    uint64_t first = d.first;
    if (d.firstInInput) {
      first = loadIntLE(d.deltas_d, w);
      deltas += w;
    }
    if (threadIdx.x == 0) {
      storeIntLE(d.dst_d, w, first);
    }
    uint64_t carry = first;
    for (uint64_t start = 0; start < d.numDeltas; start += blockDim.x) {
      const uint64_t i = start + threadIdx.x;
      const bool active = i < d.numDeltas;
      const uint64_t delta = active ? loadIntLE(deltas + i * w, w) : 0;
      uint64_t total;
      const uint64_t before = blockExclusiveSum(delta, total, scan);
      if (active) {
        storeIntLE(d.dst_d + (i + 1) * w, w, carry + before + delta);
      }
      carry += total;
    }
  }
};

} // namespace
} // namespace facebook::velox::openzl::delta_run
