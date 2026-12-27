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

#include <gtest/gtest.h>

#include <numeric>
#include <random>
#include <vector>

#include "velox/experimental/wave/common/Cuda.h"
#include "velox/experimental/wave/common/Scan.cuh"

namespace facebook::velox::wave {
namespace {

constexpr int32_t kBlockSize = 256;
constexpr int32_t kItemsPerBlock = 4 * kBlockSize;

// First launch of a grid-wide scan: the total of each TB's items.
__global__ void blockTotals(const int32_t* values, int32_t n, int32_t* totals) {
  __shared__ int32_t temp[kBlockSize / kWarpThreads];
  __shared__ int32_t total;
  const auto base = blockIdx.x * kItemsPerBlock;
  int32_t sum{0};
  for (auto i = threadIdx.x; i < kItemsPerBlock; i += kBlockSize) {
    sum += base + i < n ? values[base + i] : 0;
  }
  exclusiveSum<int32_t, kBlockSize>(sum, &total, temp);
  if (threadIdx.x == 0) {
    totals[blockIdx.x] = total;
  }
}

// Second launch: one TB scans the totals.
__global__ void scanTotals(int32_t* totals, int32_t numTotals, int32_t* sum) {
  __shared__ int32_t temp[kBlockSize / kWarpThreads];
  const int32_t total =
      exclusiveScanInPlace<int32_t, kBlockSize>(totals, numTotals, temp);
  if (threadIdx.x == 0) {
    *sum = total;
  }
}

// Third launch: each TB scans its items from the scanned total of the TB.
__global__ void scanItems(
    const int32_t* values,
    int32_t n,
    const int32_t* totals,
    int32_t* result) {
  __shared__ int32_t temp[kBlockSize / kWarpThreads];
  __shared__ int32_t total;
  const auto base = blockIdx.x * kItemsPerBlock;
  int32_t start = totals[blockIdx.x];
  for (int32_t first = 0; first < kItemsPerBlock; first += kBlockSize) {
    const auto i = base + first + threadIdx.x;
    const int32_t value = i < n ? values[i] : 0;
    const int32_t sum = exclusiveSum<int32_t, kBlockSize>(value, &total, temp);
    if (i < n) {
      result[i] = start + sum;
    }
    start += total;
    __syncthreads();
  }
}

class ScanTest : public testing::Test {
 protected:
  void SetUp() override {
    if (int device; cudaGetDevice(&device) != cudaSuccess) {
      GTEST_SKIP() << "No CUDA detected, skipping all tests";
    }
    allocator_ = getAllocator(getDevice());
  }

  // Returns the exclusive scan of 'values' and its total, computed with three
  // launches.
  std::pair<std::vector<int32_t>, int32_t> gridScan(
      const std::vector<int32_t>& values) {
    const auto n = static_cast<int32_t>(values.size());
    const int32_t numBlocks =
        std::max(1, (n + kItemsPerBlock - 1) / kItemsPerBlock);
    auto deviceValues = allocator_->allocate<int32_t>(std::max(n, 1));
    std::copy(values.begin(), values.end(), deviceValues.get());
    auto totals = allocator_->allocate<int32_t>(numBlocks);
    auto result = allocator_->allocate<int32_t>(std::max(n, 1));
    auto sum = allocator_->allocate<int32_t>(1);
    blockTotals<<<numBlocks, kBlockSize>>>(deviceValues.get(), n, totals.get());
    scanTotals<<<1, kBlockSize>>>(totals.get(), numBlocks, sum.get());
    scanItems<<<numBlocks, kBlockSize>>>(
        deviceValues.get(), n, totals.get(), result.get());
    EXPECT_EQ(cudaGetLastError(), cudaSuccess);
    EXPECT_EQ(cudaDeviceSynchronize(), cudaSuccess);
    return {std::vector<int32_t>(result.get(), result.get() + n), *sum.get()};
  }

  GpuAllocator* allocator_{nullptr};
  std::mt19937 rng_{1};
};

TEST_F(ScanTest, gridScan) {
  std::uniform_int_distribution<int32_t> distribution(0, 100);
  // Fewer items than a TB, a partial last TB, and more TBs than threads, so
  // that the scan of the totals takes several steps.
  for (const int32_t n :
       {0, 1, 255, 1'000, 1'024, 70'001, 300 * kItemsPerBlock + 17}) {
    SCOPED_TRACE(n);
    std::vector<int32_t> values(n);
    for (auto& value : values) {
      value = distribution(rng_);
    }
    std::vector<int32_t> expected(n);
    std::exclusive_scan(values.begin(), values.end(), expected.begin(), 0);
    const auto [result, total] = gridScan(values);
    EXPECT_EQ(result, expected);
    EXPECT_EQ(total, std::accumulate(values.begin(), values.end(), 0));
  }
}

} // namespace
} // namespace facebook::velox::wave
