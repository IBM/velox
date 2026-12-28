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

// The fused kernel member of transpose: it decodes one run with one block.

#include <cstddef>
#include <cstdint>

#include "velox/experimental/openzl/OpenZlFormat.h"
#include "velox/experimental/openzl/RunGraph.cuh"

namespace facebook::velox::openzl::transpose_run {
namespace {

/// The most byte planes, the widest element, that the kernel interleaves.
constexpr size_t kMaxPlanes = 16;

struct TransposeSplitKernel {
  static constexpr int kThreads = 256;
  static constexpr size_t kSharedBytes = 0;

  struct alignas(16) Desc {
    const uint8_t* planes_d[kMaxPlanes];
    uint8_t* dst_d;
    uint64_t numElts;
    uint32_t width;
  };

  template <int kWidth>
  __device__ static void interleave(const Desc& d) {
    for (uint64_t e = threadIdx.x; e < d.numElts; e += blockDim.x) {
#pragma unroll
      for (int p = 0; p < kWidth; ++p) {
        d.dst_d[e * kWidth + p] = d.planes_d[p][e];
      }
    }
  }

  __device__ static void decodeRun(const Desc& d, std::byte*) {
    switch (d.width) {
      case 2:
        return interleave<2>(d);
      case 4:
        return interleave<4>(d);
      case 8:
        return interleave<8>(d);
      default:
        break;
    }
    for (uint64_t e = threadIdx.x; e < d.numElts; e += blockDim.x) {
      for (uint32_t p = 0; p < d.width; ++p) {
        d.dst_d[e * d.width + p] = d.planes_d[p][e];
      }
    }
  }
};

} // namespace
} // namespace facebook::velox::openzl::transpose_run
