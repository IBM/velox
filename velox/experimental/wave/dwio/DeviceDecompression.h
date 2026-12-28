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

#pragma once

#include <chrono>
#include <cstdint>
#include <exception>
#include <list>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>

#include <cuda_runtime_api.h>
#include <folly/CppAttributes.h>

#include "velox/experimental/openzl/BatchCopy.h"
#include "velox/experimental/openzl/GpuDecompressor.h"
#include "velox/experimental/openzl/ZstdFrame.h"
#include "velox/experimental/wave/common/GpuArena.h"

/// Host side of preparing the data of a stripe on the device: the copy to the
/// device, the kernels that find the compressed parts, their decompression and
/// the copies that place the other bytes. The Nimble and Parquet readers share
/// it.
namespace facebook::velox::wave {

/// What happens to the copy of the stripe on the device after its compressed
/// parts are decompressed.
enum class DeviceStripePolicy {
  /// Nothing is compressed. The streams are read from the copy.
  kUncompressed,
  /// The compressed parts are a small fraction of the stripe. The copy is
  /// kept and the decompressed parts are in another buffer.
  kKeepCopy,
  /// The compressed parts are a large fraction of the stripe. The bytes
  /// outside them are copied to a smaller buffer and the copy is freed.
  kCompact,
};

/// Throws if 'error' is not cudaSuccess. 'what' names the call.
void checkCuda(cudaError_t error, const char* what);

/// Microseconds from 'start' to now.
int64_t microsSince(std::chrono::steady_clock::time_point start);

/// Device memory for stripes copied to the device and their decompressed
/// parts.
GpuArena& deviceStripeArena();

/// Device memory for the temporary buffers of the OpenZL decompressors of all
/// threads. The decompressors free their buffers after each stripe. This keeps
/// up to 'maxCachedBytes' of the freed blocks for the next stripe of any
/// thread, because allocating them again takes a good part of the time of a
/// decode. Thread safe.
class DecompressionScratch : public openzl::GpuDecompressorMemory {
 public:
  explicit DecompressionScratch(size_t maxCachedBytes)
      : maxCachedBytes_(maxCachedBytes) {}

  ~DecompressionScratch() override;

  DecompressionScratch(const DecompressionScratch&) = delete;
  DecompressionScratch& operator=(const DecompressionScratch&) = delete;
  DecompressionScratch(DecompressionScratch&&) = delete;
  DecompressionScratch& operator=(DecompressionScratch&&) = delete;

  void* allocate(size_t bytes, cudaStream_t stream) override;

  void free(void* ptr, size_t bytes, cudaStream_t stream) override;

  /// Bytes in blocks that are in use.
  size_t usedBytes() const;

  /// Bytes in free blocks kept for reuse.
  size_t cachedBytes() const;

 private:
  struct Block {
    void* ptr;
    size_t bytes;
  };

  // Takes the smallest cached block that fits 'bytes' and is not much larger.
  // Returns nullptr if there is none.
  void* FOLLY_NULLABLE takeCachedLocked(size_t bytes);

  const size_t maxCachedBytes_;
  mutable std::mutex mutex_;
  // Free blocks, the one freed last at the end.
  std::list<Block> cached_;
  size_t cachedBytes_{0};
  // Sizes of the blocks in use.
  std::unordered_map<void*, size_t> used_;
  size_t usedBytes_{0};
};

/// The DecompressionScratch of the process.
const std::shared_ptr<DecompressionScratch>& decompressionScratch();

/// Pinned host memory that the device addresses, so that kernels read their
/// arguments and write their results for the host without a copy.
class MappedBuffer {
 public:
  MappedBuffer() = default;

  MappedBuffer(const MappedBuffer&) = delete;
  MappedBuffer& operator=(const MappedBuffer&) = delete;
  MappedBuffer(MappedBuffer&&) = delete;
  MappedBuffer& operator=(MappedBuffer&&) = delete;

  ~MappedBuffer();

  /// Makes the buffer at least 'size' bytes. Discards the contents.
  void ensure(size_t size);

  template <typename T = char>
  T* host(size_t offset) const {
    return reinterpret_cast<T*>(host_ + offset);
  }

  template <typename T = char>
  T* device(size_t offset) const {
    return reinterpret_cast<T*>(device_ + offset);
  }

 private:
  char* host_{nullptr};
  char* device_{nullptr};
  size_t capacity_{0};
};

/// The CUDA stream, the OpenZL decompressor and the mapped buffers of a thread
/// that prepares stripes on the device.
struct DeviceThreadContext {
  DeviceThreadContext();

  ~DeviceThreadContext();

  DeviceThreadContext(const DeviceThreadContext&) = delete;
  DeviceThreadContext& operator=(const DeviceThreadContext&) = delete;
  DeviceThreadContext(DeviceThreadContext&&) = delete;
  DeviceThreadContext& operator=(DeviceThreadContext&&) = delete;

  cudaStream_t stream{};
  /// Mark the start and end of the copy to the device and the end of the
  /// walk.
  cudaEvent_t started{};
  cudaEvent_t copied{};
  cudaEvent_t walked{};
  openzl::GpuDecompressor decompressor{{.memory = decompressionScratch()}};
  /// The arguments and results of the walk of a stripe.
  MappedBuffer walk;
  /// The zstd frames, their statuses and the copies.
  MappedBuffer descriptors;
  /// The arguments and results of the kernels that run after decompression,
  /// e.g. the checks of Parquet pages.
  MappedBuffer checks;
};

/// Waits for the work on a stream when an exception leaves the scope, so that
/// the buffers the work uses are not freed before it is done. Declare it after
/// these buffers.
class StreamUnwindGuard {
 public:
  explicit StreamUnwindGuard(cudaStream_t stream)
      : stream_{stream}, numExceptions_{std::uncaught_exceptions()} {}

  ~StreamUnwindGuard();

  StreamUnwindGuard(const StreamUnwindGuard&) = delete;
  StreamUnwindGuard& operator=(const StreamUnwindGuard&) = delete;
  StreamUnwindGuard(StreamUnwindGuard&&) = delete;
  StreamUnwindGuard& operator=(StreamUnwindGuard&&) = delete;

 private:
  const cudaStream_t stream_;
  // Exceptions in flight when the scope was entered.
  const int numExceptions_;
};

/// Returns the DeviceThreadContext of the calling thread.
DeviceThreadContext& deviceThreadContext();

/// Bytes of 'numFrames' zstd frames and their statuses at the start of
/// DeviceThreadContext::descriptors.
size_t zstdDescriptorBytes(size_t numFrames);

/// Enqueues the decode of 'frames', whose descriptors go to the start of the
/// descriptor buffer, which has zstdDescriptorBytes(). Returns the statuses,
/// in mapped memory, valid after the stream is synchronized. 'temporaries'
/// gets the scratch memory, which must stay allocated until then. Returns
/// nullptr if there are no frames.
const openzl::ZstdFrameStatus* FOLLY_NULLABLE decodeZstd(
    DeviceThreadContext& context,
    const std::vector<openzl::ZstdFrame>& frames,
    std::vector<WaveBufferPtr>& temporaries);

/// Enqueues the copies of 'pieces'. Puts them in the descriptor buffer from
/// 'offset', after the zstd frames.
void batchCopy(
    DeviceThreadContext& context,
    const std::vector<openzl::BatchCopyPiece>& pieces,
    size_t offset);

/// Adds the copy of 'size' bytes to 'pieces', split at kBatchCopyPieceBytes.
void addCopy(
    char* destination,
    const char* source,
    int64_t size,
    std::vector<openzl::BatchCopyPiece>& pieces);

} // namespace facebook::velox::wave
