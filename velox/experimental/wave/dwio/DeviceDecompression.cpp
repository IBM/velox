/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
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

#include "velox/experimental/wave/dwio/DeviceDecompression.h"

#include <algorithm>
#include <cstring>
#include <list>
#include <memory>
#include <mutex>
#include <utility>

#include "velox/common/base/BitUtil.h"
#include "velox/common/base/Exceptions.h"
#include "velox/experimental/openzl/ZstdDecode.h"
#include "velox/experimental/wave/common/Cuda.h"

namespace facebook::velox::wave {

void checkCuda(cudaError_t error, const char* what) {
  if (error != cudaSuccess) {
    // CUDA keeps the error for the thread. The check after the next kernel
    // launch would take it for an error of that launch.
    cudaGetLastError();
  }
  VELOX_CHECK_EQ(
      static_cast<int32_t>(error),
      static_cast<int32_t>(cudaSuccess),
      "CUDA error in {}: {}",
      what,
      cudaGetErrorString(error));
}

int64_t microsSince(std::chrono::steady_clock::time_point start) {
  return std::chrono::duration_cast<std::chrono::microseconds>(
             std::chrono::steady_clock::now() - start)
      .count();
}

GpuArena& deviceStripeArena() {
  static std::unique_ptr<GpuArena> arena = std::make_unique<GpuArena>(
      1UL << 28, getDeviceAllocator(getDevice()), 1UL << 30);
  return *arena;
}

namespace {

// Rounds 'bytes' up by at most a quarter, so that stripes of about the same
// size can use each other's blocks.
size_t roundScratchBytes(size_t bytes) {
  constexpr size_t kMinBytes = 4 << 10;
  const auto step = bits::nextPowerOfTwo(std::max(bytes, kMinBytes)) / 8;
  return bits::roundUp(std::max(bytes, kMinBytes), step);
}

} // namespace

DecompressionScratch::~DecompressionScratch() {
  for (const auto& block : cached_) {
    cudaFree(block.ptr);
  }
}

void* FOLLY_NULLABLE DecompressionScratch::takeCachedLocked(size_t bytes) {
  auto best = cached_.end();
  for (auto it = cached_.begin(); it != cached_.end(); ++it) {
    // A small buffer must not take the block that a decode needs.
    if (it->bytes >= bytes && it->bytes <= 2 * bytes &&
        (best == cached_.end() || it->bytes < best->bytes)) {
      best = it;
    }
  }
  if (best == cached_.end()) {
    return nullptr;
  }
  auto* const ptr = best->ptr;
  cachedBytes_ -= best->bytes;
  usedBytes_ += best->bytes;
  used_[ptr] = best->bytes;
  cached_.erase(best);
  return ptr;
}

void* DecompressionScratch::allocate(size_t bytes, cudaStream_t /*stream*/) {
  const auto rounded = roundScratchBytes(bytes);
  auto* const allocator = getDeviceAllocator(getDevice());
  if (allocator->isCaching()) {
    // Free blocks are cached there.
    auto* ptr = allocator->allocate(rounded);
    std::lock_guard<std::mutex> l(mutex_);
    used_[ptr] = rounded;
    usedBytes_ += rounded;
    return ptr;
  }
  {
    std::lock_guard<std::mutex> l(mutex_);
    if (auto* ptr = takeCachedLocked(rounded)) {
      return ptr;
    }
  }
  void* ptr = nullptr;
  auto error = cudaMalloc(&ptr, rounded);
  if (error == cudaErrorMemoryAllocation) {
    // The error is handled here, see checkCuda().
    cudaGetLastError();
    // The cached blocks are too small or too large but hold memory.
    std::list<Block> dropped;
    {
      std::lock_guard<std::mutex> l(mutex_);
      dropped.swap(cached_);
      cachedBytes_ = 0;
    }
    for (const auto& block : dropped) {
      checkCuda(cudaFree(block.ptr), "cudaFree");
    }
    error = cudaMalloc(&ptr, rounded);
  }
  checkCuda(error, "cudaMalloc of decompression scratch");
  std::lock_guard<std::mutex> l(mutex_);
  used_[ptr] = rounded;
  usedBytes_ += rounded;
  return ptr;
}

void DecompressionScratch::free(
    void* ptr,
    size_t /*bytes*/,
    cudaStream_t stream) {
  // The next user can be on another stream. The decompressor frees after a
  // synchronization, so this seldom waits.
  if (stream != nullptr) {
    checkCuda(cudaStreamSynchronize(stream), "cudaStreamSynchronize");
  }
  auto* const allocator = getDeviceAllocator(getDevice());
  std::list<Block> dropped;
  {
    std::lock_guard<std::mutex> l(mutex_);
    const auto it = used_.find(ptr);
    VELOX_CHECK(it != used_.end(), "Not a block of the decompression scratch");
    const Block block{ptr, it->second};
    usedBytes_ -= block.bytes;
    used_.erase(it);
    if (allocator->isCaching()) {
      allocator->free(ptr, block.bytes);
      return;
    }
    if (block.bytes > maxCachedBytes_) {
      dropped.push_back(block);
    } else {
      cached_.push_back(block);
      cachedBytes_ += block.bytes;
    }
    // The blocks unused for the longest time go first.
    while (cachedBytes_ > maxCachedBytes_) {
      cachedBytes_ -= cached_.front().bytes;
      dropped.splice(dropped.end(), cached_, cached_.begin());
    }
  }
  for (const auto& block : dropped) {
    checkCuda(cudaFree(block.ptr), "cudaFree");
  }
}

size_t DecompressionScratch::usedBytes() const {
  std::lock_guard<std::mutex> l(mutex_);
  return usedBytes_;
}

size_t DecompressionScratch::cachedBytes() const {
  std::lock_guard<std::mutex> l(mutex_);
  return cachedBytes_;
}

const std::shared_ptr<DecompressionScratch>& decompressionScratch() {
  // Not destroyed at exit: the contexts of threads that end later use it.
  static const auto* const scratch = new std::shared_ptr<DecompressionScratch>(
      std::make_shared<DecompressionScratch>(1UL << 30));
  return *scratch;
}

MappedBuffer::~MappedBuffer() {
  if (host_ != nullptr) {
    freeHostMapped(host_);
  }
}

void MappedBuffer::ensure(size_t size) {
  if (size <= capacity_) {
    return;
  }
  const auto capacity = std::max(size, 2 * capacity_);
  // The allocation can throw, so 'this' is empty until it succeeds.
  if (host_ != nullptr) {
    freeHostMapped(std::exchange(host_, nullptr));
  }
  device_ = nullptr;
  capacity_ = 0;
  void* device = nullptr;
  host_ = static_cast<char*>(allocateHostMapped(capacity, &device));
  device_ = static_cast<char*>(device);
  capacity_ = capacity;
}

DeviceThreadContext::DeviceThreadContext() {
  setDevice(getDevice());
  checkCuda(
      cudaStreamCreateWithFlags(&stream, cudaStreamNonBlocking),
      "cudaStreamCreateWithFlags");
  checkCuda(cudaEventCreate(&started), "cudaEventCreate");
  checkCuda(cudaEventCreate(&copied), "cudaEventCreate");
  checkCuda(cudaEventCreate(&walked), "cudaEventCreate");
}

DeviceThreadContext::~DeviceThreadContext() {
  cudaEventDestroy(started);
  cudaEventDestroy(copied);
  cudaEventDestroy(walked);
  cudaStreamDestroy(stream);
}

DeviceThreadContext& deviceThreadContext() {
  thread_local std::unique_ptr<DeviceThreadContext> context =
      std::make_unique<DeviceThreadContext>();
  return *context;
}

size_t zstdDescriptorBytes(size_t numFrames) {
  return numFrames == 0
      ? 0
      : bits::roundUp(
            bits::roundUp(
                sizeof(openzl::ZstdFrame) * numFrames, sizeof(int64_t)) +
                sizeof(openzl::ZstdFrameStatus) * numFrames,
            sizeof(int64_t));
}

StreamUnwindGuard::~StreamUnwindGuard() {
  if (std::uncaught_exceptions() > numExceptions_) {
    // An error here is of the work whose failure is being reported.
    cudaStreamSynchronize(stream_);
  }
}

const openzl::ZstdFrameStatus* FOLLY_NULLABLE decodeZstd(
    DeviceThreadContext& context,
    const std::vector<openzl::ZstdFrame>& frames,
    std::vector<WaveBufferPtr>& temporaries) {
  if (frames.empty()) {
    return nullptr;
  }
  size_t maxSize = 0;
  size_t totalSize = 0;
  for (const auto& frame : frames) {
    maxSize = std::max(maxSize, frame.dstSize);
    totalSize += frame.dstSize;
  }
  const size_t framesBytes = sizeof(openzl::ZstdFrame) * frames.size();
  const size_t statusesOffset = bits::roundUp(framesBytes, sizeof(int64_t));
  memcpy(context.descriptors.host(0), frames.data(), framesBytes);
  const size_t scratchBytes =
      openzl::zstdDecodeScratchBytes(frames.size(), totalSize);
  auto scratch = deviceStripeArena().allocate<char>(
      scratchBytes + openzl::kZstdScratchAlignment);
  // NOLINTNEXTLINE(performance-no-int-to-ptr)
  auto* aligned = reinterpret_cast<char*>(bits::roundUp(
      reinterpret_cast<uintptr_t>(scratch->as<char>()),
      openzl::kZstdScratchAlignment));
  temporaries.push_back(std::move(scratch));
  checkCuda(
      openzl::decodeZstdFrames(
          context.descriptors.device<openzl::ZstdFrame>(0),
          frames.size(),
          maxSize,
          totalSize,
          context.descriptors.device<openzl::ZstdFrameStatus>(statusesOffset),
          aligned,
          scratchBytes,
          context.stream),
      "decodeZstdFrames");
  return context.descriptors.host<openzl::ZstdFrameStatus>(statusesOffset);
}

void batchCopy(
    DeviceThreadContext& context,
    const std::vector<openzl::BatchCopyPiece>& pieces,
    size_t offset) {
  if (pieces.empty()) {
    return;
  }
  memcpy(
      context.descriptors.host(offset),
      pieces.data(),
      sizeof(openzl::BatchCopyPiece) * pieces.size());
  checkCuda(
      openzl::launchBatchCopy(
          context.descriptors.device<openzl::BatchCopyPiece>(offset),
          pieces.size(),
          context.stream),
      "launchBatchCopy");
}

void addCopy(
    char* destination,
    const char* source,
    int64_t size,
    std::vector<openzl::BatchCopyPiece>& pieces) {
  for (int64_t done = 0; done < size; done += openzl::kBatchCopyPieceBytes) {
    pieces.push_back(
        {reinterpret_cast<std::byte*>(destination + done),
         reinterpret_cast<const std::byte*>(source + done),
         static_cast<uint64_t>(
             std::min<int64_t>(openzl::kBatchCopyPieceBytes, size - done))});
  }
}

} // namespace facebook::velox::wave
