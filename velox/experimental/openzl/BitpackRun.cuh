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

// The fused kernel member of bitpack: it decodes one run with one block.

#include <cstddef>
#include <cstdint>

#include "velox/experimental/openzl/LsbBits.cuh"
#include "velox/experimental/openzl/OpenZlFormat.h"
#include "velox/experimental/openzl/RunGraph.cuh"

namespace facebook::velox::openzl::bitpack_run {
namespace {

/// Decodes bitpack: element i is the nbBits bits at bit i * nbBits, LSB first.
struct BitpackKernel {
  static constexpr int kThreads = 256;
  static constexpr size_t kSharedBytes = 0;

  struct alignas(16) Desc {
    const uint8_t* src_d;
    uint8_t* dst_d;
    uint64_t srcBytes;
    uint64_t numElts;
    uint32_t nbBits;
    uint32_t width;
  };

  __device__ static void decodeRun(const Desc& d, std::byte*) {
    for (uint64_t i = threadIdx.x; i < d.numElts; i += blockDim.x) {
      const uint64_t value =
          readLsbBits(d.src_d, d.srcBytes, i * d.nbBits, d.nbBits);
      storeIntLE(d.dst_d + i * d.width, d.width, value);
    }
  }
};

} // namespace
} // namespace facebook::velox::openzl::bitpack_run
