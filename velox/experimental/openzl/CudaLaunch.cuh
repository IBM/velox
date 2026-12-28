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

#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <utility>

#include <cuda_runtime.h>

namespace facebook::velox::openzl {

inline void cudaCheck(cudaError_t err, const char* file, int line) {
  if (err != cudaSuccess) {
    throw std::runtime_error(
        std::string("CUDA error ") + file + ":" + std::to_string(line) + ": " +
        cudaGetErrorString(err));
  }
}

} // namespace facebook::velox::openzl

#define ZLGPU_CUDA_CHECK(expr) \
  ::facebook::velox::openzl::cudaCheck((expr), __FILE__, __LINE__)
#define ZLGPU_CUDA_CHECK_LAST() \
  ::facebook::velox::openzl::cudaCheck(cudaGetLastError(), __FILE__, __LINE__)

namespace facebook::velox::openzl {

// A kernel's block size and its max active blocks per SM.
struct KernelLaunchInfo {
  int blockSize;
  int maxActiveBlocksPerSM;
};

// 1D grid size that fills the GPU for `kernel` launched at `blockSize` threads.
inline uint32_t fillGpuGrid(const void* kernel, int blockSize) {
  int maxBlocksPerSM = 0;
  ZLGPU_CUDA_CHECK(cudaOccupancyMaxActiveBlocksPerMultiprocessor(
      &maxBlocksPerSM, kernel, blockSize, 0));
  int dev = 0;
  int numSMs = 0;
  ZLGPU_CUDA_CHECK(cudaGetDevice(&dev));
  ZLGPU_CUDA_CHECK(
      cudaDeviceGetAttribute(&numSMs, cudaDevAttrMultiProcessorCount, dev));
  const uint32_t grid = (uint32_t)maxBlocksPerSM * (uint32_t)numSMs;
  return grid == 0 ? 1 : grid;
}

// Occupancy metadata for `kernel` at `blockSize`: block size + max active
// blocks per SM.
inline KernelLaunchInfo launchInfoFor(const void* kernel, int blockSize) {
  int maxActiveBlocksPerSM = 0;
  ZLGPU_CUDA_CHECK(cudaOccupancyMaxActiveBlocksPerMultiprocessor(
      &maxActiveBlocksPerSM, kernel, blockSize, 0));
  return {blockSize, maxActiveBlocksPerSM};
}

// Launches `kernel` on `stream` and returns the status of this launch only. A
// `<<<...>>>` launch reports only through cudaGetLastError, which also returns,
// and clears, an error that the caller left pending.
template <typename... Params, typename... Args>
cudaError_t launchKernel(
    void (*kernel)(Params...),
    dim3 grid,
    dim3 block,
    size_t sharedMemBytes,
    cudaStream_t stream,
    Args&&... args) {
  cudaLaunchConfig_t config{};
  config.gridDim = grid;
  config.blockDim = block;
  config.dynamicSmemBytes = sharedMemBytes;
  config.stream = stream;
  return cudaLaunchKernelEx(&config, kernel, std::forward<Args>(args)...);
}

} // namespace facebook::velox::openzl
