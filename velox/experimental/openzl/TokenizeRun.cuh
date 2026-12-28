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

// The fused kernel member of tokenize: it decodes one run with one block.

#include <cstddef>
#include <cstdint>

#include "velox/experimental/openzl/LsbBits.cuh"
#include "velox/experimental/openzl/OpenZlFormat.h"
#include "velox/experimental/openzl/RunGraph.cuh"

namespace facebook::velox::openzl::tokenize_run {
namespace {

/**
 * Decodes tokenize_numeric and tokenize_fixed: dst[i] = alphabet[indices[i]].
 * An index past the alphabet reads alphabet[0], as on the CPU
 * (decode_tokenize_kernel.c).
 */
struct TokenizeKernel {
  static constexpr int kThreads = 256;
  static constexpr size_t kSharedBytes = 0;

  struct alignas(16) Desc {
    const uint8_t* alphabet_d;
    const uint8_t* indices_d;
    uint8_t* dst_d;
    uint64_t numElts;
    uint64_t alphabetSize;
    uint32_t width;
    uint32_t indexWidth;
  };

  __device__ static void decodeRun(const Desc& d, std::byte*) {
    for (uint64_t i = threadIdx.x; i < d.numElts; i += blockDim.x) {
      uint64_t index = loadIntLE(d.indices_d + i * d.indexWidth, d.indexWidth);
      if (index >= d.alphabetSize) {
        index = 0;
      }
      const uint8_t* src = d.alphabet_d + index * d.width;
      uint8_t* dst = d.dst_d + i * d.width;
      switch (d.width) {
        case 4:
          storeIntLE(dst, 4, loadIntLE(src, 4));
          break;
        case 8:
          storeIntLE(dst, 8, loadIntLE(src, 8));
          break;
        default:
          for (uint32_t b = 0; b < d.width; ++b) {
            dst[b] = src[b];
          }
      }
    }
  }
};

} // namespace
} // namespace facebook::velox::openzl::tokenize_run
