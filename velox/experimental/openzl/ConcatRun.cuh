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

// The fused kernel member of splitn, splitn_struct and splitn_num: it
// decodes one run with one block.

#include <cstddef>
#include <cstdint>

namespace facebook::velox::openzl::concat_run {
namespace {

/// The most inputs that one run concatenates.
constexpr size_t kMaxInputs = 16;

/// Decodes the splitn codecs: the output is the inputs end to end.
struct ConcatKernel {
  static constexpr int kThreads = 256;
  static constexpr size_t kSharedBytes = 0;

  struct alignas(16) Desc {
    const uint8_t* inputs_d[kMaxInputs];
    // Input i ends at byte ends[i] of the output.
    uint32_t ends[kMaxInputs];
    uint8_t* dst_d;
    uint32_t numInputs;
  };

  __device__ static void decodeRun(const Desc& d, std::byte*) {
    uint32_t begin = 0;
    for (uint32_t i = 0; i < d.numInputs; ++i) {
      const uint8_t* input = d.inputs_d[i];
      uint8_t* dst = d.dst_d + begin;
      const uint32_t size = d.ends[i] - begin;
      for (uint32_t j = threadIdx.x; j < size; j += blockDim.x) {
        dst[j] = input[j];
      }
      begin = d.ends[i];
    }
  }
};

} // namespace
} // namespace facebook::velox::openzl::concat_run
