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

// Block-wide prefix sums for kernels that decode a run with one block
// (run_block_kernel.cuh). The block size is a multiple of 32 and at most
// 1024. The sums wrap around modulo 2^64.

#include <cstdint>

namespace facebook::velox::openzl {

/// Shared memory that blockExclusiveSum needs: one word per warp, and the
/// block total.
struct BlockScanShared {
  uint64_t warpSums[32];
  uint64_t total;
};

/**
 * Returns the sum of @p value over the threads before this one in the block,
 * and sets @p total to the sum over all threads. Every thread of the block
 * must call it. Synchronizes the block.
 */
__device__ inline uint64_t
blockExclusiveSum(uint64_t value, uint64_t& total, BlockScanShared& shared) {
  const unsigned lane = threadIdx.x & 31;
  const unsigned warp = threadIdx.x >> 5;
  uint64_t inclusive = value;
#pragma unroll
  for (int delta = 1; delta < 32; delta <<= 1) {
    const uint64_t other = __shfl_up_sync(0xffffffffu, inclusive, delta);
    if (lane >= static_cast<unsigned>(delta)) {
      inclusive += other;
    }
  }
  if (lane == 31) {
    shared.warpSums[warp] = inclusive;
  }
  __syncthreads();
  if (warp == 0) {
    const unsigned numWarps = (blockDim.x + 31) >> 5;
    uint64_t sum = lane < numWarps ? shared.warpSums[lane] : 0;
#pragma unroll
    for (int delta = 1; delta < 32; delta <<= 1) {
      const uint64_t other = __shfl_up_sync(0xffffffffu, sum, delta);
      if (lane >= static_cast<unsigned>(delta)) {
        sum += other;
      }
    }
    if (lane < numWarps) {
      shared.warpSums[lane] = sum;
    }
    if (lane == numWarps - 1) {
      shared.total = sum;
    }
  }
  __syncthreads();
  const uint64_t warpBase = warp == 0 ? 0 : shared.warpSums[warp - 1];
  total = shared.total;
  __syncthreads();
  return warpBase + inclusive - value;
}

} // namespace facebook::velox::openzl
