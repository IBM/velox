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

#include "velox/experimental/openzl/GpuDecompressor.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <folly/CppAttributes.h>
#include <glog/logging.h>

#include "openzl/zl_decompress.h"
#include "velox/common/base/Exceptions.h"
#include "velox/experimental/openzl/BatchCopy.h"
#include "velox/experimental/openzl/DeviceSetup.h"
#include "velox/experimental/openzl/ShapeBuilder.h"
#include "velox/experimental/openzl/ZstdDecode.h"
#include "velox/experimental/openzl/ZstdFrame.h"

namespace facebook::velox::openzl {
namespace {

// Content bytes of the largest zstd block.
constexpr uint64_t kZstdBlockBytes = 128 << 10;

using setup::FrameOffsets;
using setup::FrameRef;
using setup::FrameSetupIn;
using setup::FrameSetupOut;
using setup::FrameStatus;
using setup::SetupTotals;
using setup::ShapeProgram;

bool traceEnabled() {
  static const bool enabled = std::getenv("VELOX_OPENZL_GPU_TRACE") != nullptr;
  return enabled;
}

void checkCuda(cudaError_t err, const char* what) {
  VELOX_CHECK_EQ(
      static_cast<int32_t>(err),
      static_cast<int32_t>(cudaSuccess),
      "OpenZL GPU {}: {}",
      what,
      cudaGetErrorString(err));
}

size_t alignUp(size_t x, size_t a) {
  return (x + a - 1) & ~(a - 1);
}

// Carves consecutive aligned arrays out of one block.
class Carver {
 public:
  size_t add(size_t count, size_t elementBytes) {
    const size_t at = alignUp(size_, 256);
    size_ = at + count * elementBytes;
    return at;
  }

  template <typename T>
  size_t add(size_t count) {
    return add(count, sizeof(T));
  }

  size_t size() const {
    return size_;
  }

 private:
  size_t size_{0};
};

class CudaMallocMemory : public GpuDecompressorMemory {
 public:
  void* FOLLY_NULLABLE allocate(size_t bytes, cudaStream_t stream) override {
    void* ptr = nullptr;
    checkCuda(cudaMallocAsync(&ptr, bytes, stream), "allocate");
    return ptr;
  }

  void free(void* ptr, size_t /*bytes*/, cudaStream_t stream) override {
    checkCuda(cudaFreeAsync(ptr, stream), "free");
  }
};

// A device buffer that is allocated, grown and freed in stream order.
class DeviceBuffer {
 public:
  explicit DeviceBuffer(GpuDecompressorMemory& memory) : memory_{memory} {}

  DeviceBuffer(const DeviceBuffer&) = delete;
  DeviceBuffer& operator=(const DeviceBuffer&) = delete;
  DeviceBuffer(DeviceBuffer&&) = delete;
  DeviceBuffer& operator=(DeviceBuffer&&) = delete;

  // The owner has waited for the work that uses the buffer, and the
  // caller's stream may be gone.
  ~DeviceBuffer() {
    if (data_ == nullptr) {
      return;
    }
    try {
      memory_.free(data_, size_, nullptr);
    } catch (const std::exception& e) {
      LOG(ERROR) << "Failed to free an OpenZL GPU buffer: " << e.what();
    }
  }

  std::byte* get(size_t bytes, cudaStream_t stream) {
    if (bytes > size_ || data_ == nullptr) {
      if (data_ != nullptr) {
        memory_.free(data_, size_, stream);
        data_ = nullptr;
      }
      size_ = std::max<size_t>(bytes, 4096);
      data_ = static_cast<std::byte*>(memory_.allocate(size_, stream));
    }
    return data_;
  }

  // Frees the memory after the work enqueued on 'stream' so far.
  void release(cudaStream_t stream) {
    if (data_ != nullptr) {
      memory_.free(std::exchange(data_, nullptr), size_, stream);
    }
  }

 private:
  GpuDecompressorMemory& memory_;
  std::byte* data_{nullptr};
  size_t size_{0};
};

// Pinned host memory that grows. Only read after a synchronization.
class PinnedBuffer {
 public:
  PinnedBuffer() = default;
  PinnedBuffer(const PinnedBuffer&) = delete;
  PinnedBuffer& operator=(const PinnedBuffer&) = delete;
  PinnedBuffer(PinnedBuffer&&) = delete;
  PinnedBuffer& operator=(PinnedBuffer&&) = delete;

  ~PinnedBuffer() {
    if (data_ != nullptr) {
      cudaFreeHost(data_);
    }
  }

  std::byte* get(size_t bytes) {
    // 'data_' is nullptr with a set 'size_' after a failed allocation.
    if (bytes > size_ || data_ == nullptr) {
      if (data_ != nullptr) {
        checkCuda(cudaFreeHost(std::exchange(data_, nullptr)), "free pinned");
      }
      size_ = std::max<size_t>(bytes + bytes / 4, 4096);
      void* data = nullptr;
      checkCuda(cudaMallocHost(&data, size_), "allocate pinned");
      data_ = static_cast<std::byte*>(data);
    }
    return data_;
  }

  std::byte* data() const {
    return data_;
  }

 private:
  std::byte* data_{nullptr};
  size_t size_{0};
};

// The device arrays and host copies of one run of the setup kernels.
struct SetupPass {
  setup::SetupArgs args{};
  std::vector<FrameSetupOut> outs;
  SetupTotals totals{};
};

} // namespace

class GpuDecompressor::Impl {
 public:
  explicit Impl(GpuDecompressor::Options options)
      : memory_{options.memory != nullptr ? std::move(options.memory) : std::make_shared<CudaMallocMemory>()},
        configureCpuContext_{std::move(options.configureCpuContext)},
        planOnHost_{options.planOnHost},
        planRoomScale_{options.planRoomScale},
        setupBlock_{*memory_},
        decodeBlock_{*memory_},
        shapesBlock_{*memory_} {}

  Impl(const Impl&) = delete;
  Impl& operator=(const Impl&) = delete;
  Impl(Impl&&) = delete;
  Impl& operator=(Impl&&) = delete;

  ~Impl() {
    if (dctx_ != nullptr) {
      ZL_DCtx_free(dctx_);
    }
    if (lastStream_ != nullptr) {
      cudaEventSynchronize(done_);
    }
    for (cudaEvent_t event : {fork_, join_, done_}) {
      if (event != nullptr) {
        cudaEventDestroy(event);
      }
    }
    if (side_ != nullptr) {
      cudaStreamDestroy(side_);
    }
  }

  void decompress(
      std::span<const GpuFrame> frames,
      std::span<size_t> sizes,
      cudaStream_t stream) {
    VELOX_CHECK_EQ(frames.size(), sizes.size());
    if (frames.empty()) {
      return;
    }
    if (!planOnHost_) {
      decompressAsync(frames, stream);
      checkCuda(cudaStreamSynchronize(stream), "decode");
      finish(sizes, stream);
      return;
    }
    startCall(stream);
    try {
      decompressBatch(frames, sizes, stream);
      releaseBlocks(stream);
      checkCuda(cudaEventRecord(done_, stream), "record");
    } catch (...) {
      drain(stream);
      throw;
    }
    lastStream_ = stream;
  }

  void decompressAsync(std::span<const GpuFrame> frames, cudaStream_t stream) {
    VELOX_CHECK(!pending_, "finish() must follow decompressAsync()");
    pendingFrames_.assign(frames.begin(), frames.end());
    pending_ = true;
    if (frames.empty()) {
      return;
    }
    startCall(stream);
    ++stats_.calls;
    pendingRefs_ = makeRefs(frames);
    reserveCapacity(frames);
    try {
      enqueueDevicePlan(stream);
    } catch (...) {
      pending_ = false;
      drain(stream);
      throw;
    }
  }

  void finish(std::span<size_t> sizes, cudaStream_t stream) {
    VELOX_CHECK(pending_, "finish() without decompressAsync()");
    pending_ = false;
    VELOX_CHECK_EQ(sizes.size(), pendingFrames_.size());
    if (pendingFrames_.empty()) {
      return;
    }
    const std::span<const GpuFrame> frames{pendingFrames_};
    try {
      bool learned = false;
      for (;;) {
        readResults();
        const setup::DevicePlan& plan = pendingPlan_;
        if (plan.fits != 0) {
          learnRatios(pendingPass_.totals);
        } else {
          ++stats_.planRetries;
          growCapacity(pendingPass_.totals);
          enqueueDevicePlan(stream);
          checkCuda(cudaStreamSynchronize(stream), "decode");
          continue;
        }
        if (plan.zstdFailed != 0) {
          failZstd(plan.numZstd, stream);
        }
        if (!learned) {
          learned = true;
          if (learnShapes(frames, pendingRefs_, pendingPass_, stream)) {
            ++stats_.setupRetries;
            enqueueDevicePlan(stream);
            checkCuda(cudaStreamSynchronize(stream), "decode");
            continue;
          }
        }
        break;
      }
      if (completeFrames(frames, pendingPass_, sizes, stream)) {
        checkCuda(cudaStreamSynchronize(stream), "cpu outputs");
      }
      releaseBlocks(stream);
      checkCuda(cudaEventRecord(done_, stream), "record");
    } catch (...) {
      drain(stream);
      throw;
    }
    lastStream_ = stream;
  }

  bool learnShapes(std::span<const std::span<const uint8_t>> headers) {
    bool changed = false;
    std::vector<uint32_t> key;
    for (size_t i = 0; i < headers.size(); ++i) {
      changed =
          learnShape(headers[i].data(), headers[i].size(), i, key) || changed;
    }
    return changed;
  }

  setup::ShapeTable shapeTable(cudaStream_t stream) {
    setup::ShapeTable table{};
    uploadShapes(stream, table);
    return table;
  }

  const GpuDecompressorStats& stats() const {
    return stats_;
  }

 private:
  // Waits in @p stream for the previous call, whose buffers this call reuses.
  void startCall(cudaStream_t stream) {
    makeStreams();
    if (lastStream_ != nullptr && lastStream_ != stream) {
      checkCuda(cudaStreamWaitEvent(stream, done_, 0), "wait");
    }
  }

  // Frees the blocks of a call, which can be most of the memory that a
  // decode takes.
  void releaseBlocks(cudaStream_t stream) {
    setupBlock_.release(stream);
    decodeBlock_.release(stream);
  }

  // Drains both streams after a failure, before the caller can release its
  // frame buffers or retry, and frees the blocks of the call. The side stream
  // may not have joined yet. Keeps the original exception if synchronization
  // also reports an error.
  void drain(cudaStream_t stream) {
    const auto sideError =
        side_ != nullptr ? cudaStreamSynchronize(side_) : cudaSuccess;
    const auto streamError = cudaStreamSynchronize(stream);
    if (sideError != cudaSuccess || streamError != cudaSuccess) {
      fprintf(
          stderr,
          "GpuDecompressor: drain after failed decode: %s, %s\n",
          cudaGetErrorString(sideError),
          cudaGetErrorString(streamError));
    }
    try {
      releaseBlocks(stream);
    } catch (const std::exception& e) {
      LOG(ERROR) << "Failed to free the OpenZL GPU buffers of a failed call: "
                 << e.what();
    }
  }

  static std::vector<FrameRef> makeRefs(std::span<const GpuFrame> frames) {
    std::vector<FrameRef> refs(frames.size());
    for (size_t f = 0; f < frames.size(); ++f) {
      VELOX_CHECK_NOT_NULL(
          frames[f].src_d, "OpenZL frame must be in device memory: {}", f);
      refs[f] = {
          .src_d = static_cast<const uint8_t*>(frames[f].src_d),
          .srcSize = frames[f].srcSize,
          .dst_d = static_cast<uint8_t*>(frames[f].dst_d),
          .dstCapacity = frames[f].dstCapacity};
    }
    return refs;
  }

  void decompressBatch(
      std::span<const GpuFrame> frames,
      std::span<size_t> sizes,
      cudaStream_t stream) {
    ++stats_.calls;
    const std::vector<FrameRef> refs = makeRefs(frames);
    SetupPass pass;
    runSetup(refs, stream, pass);
    if (learnShapes(frames, refs, pass, stream)) {
      ++stats_.setupRetries;
      runSetup(refs, stream, pass);
    }
    bool anyGpu = false;
    for (const auto& out : pass.outs) {
      anyGpu = anyGpu || out.status == static_cast<uint32_t>(FrameStatus::Ok);
    }
    if (anyGpu) {
      runDecode(pass, stream);
    }
    completeFrames(frames, pass, sizes, stream);
  }

  // Writes the sizes of the frames that the GPU decoded and decodes the
  // others on the CPU. Returns true if it enqueued the copies of CPU
  // outputs.
  bool completeFrames(
      std::span<const GpuFrame> frames,
      const SetupPass& pass,
      std::span<size_t> sizes,
      cudaStream_t stream) {
    VELOX_CHECK_GE(pass.outs.size(), frames.size());
    std::vector<size_t> others;
    for (size_t f = 0; f < frames.size(); ++f) {
      const auto status = static_cast<FrameStatus>(pass.outs[f].status);
      if (status == FrameStatus::Ok) {
        sizes[f] = pass.outs[f].outputSize;
        continue;
      }
      VELOX_CHECK_NE(
          static_cast<int32_t>(status),
          static_cast<int32_t>(FrameStatus::TooSmall),
          "OpenZL frame decompresses to more bytes than its destination holds: frame {}, {} bytes, destination {} bytes",
          f,
          pass.outs[f].outputSize,
          frames[f].dstCapacity);
      if (traceEnabled()) {
        std::fprintf(
            stderr,
            "openzl gpu: frame %zu to the CPU: %s\n",
            f,
            cpuReason(pass.outs[f]).c_str());
      }
      ++stats_.cpuFramesByReason[cpuReason(pass.outs[f])];
      others.push_back(f);
    }
    stats_.gpuFrames += frames.size() - others.size();
    stats_.cpuFrames += others.size();
    if (others.empty()) {
      return false;
    }
    decodeOnCpu(frames, others, sizes, stream);
    return true;
  }

  // Sets the room of the decode block for a call on @p frames from the most
  // runs, zstd frames, copies and workspace per frame or output byte of the
  // calls so far, with half again as margin. Before the first call, from
  // generous ratios times planRoomScale_. The room
  // also bounds the launches, so a tight one launches fewer idle blocks.
  void reserveCapacity(std::span<const GpuFrame> frames) {
    uint64_t outputBytes = 0;
    uint64_t maxOutput = 0;
    for (const auto& frame : frames) {
      outputBytes += frame.dstCapacity;
      maxOutput = std::max<uint64_t>(maxOutput, frame.dstCapacity);
    }
    pendingOutputBytes_ = outputBytes;
    expectedZstd_ = static_cast<size_t>(
        ratios_.lastZstdPerFrame * static_cast<double>(frames.size()));
    const double scale = ratios_.learned ? 1.0 : planRoomScale_;
    const double n = static_cast<double>(frames.size()) * scale;
    const double bytes = static_cast<double>(outputBytes) * scale;
    const auto room = [](double count) {
      return static_cast<uint64_t>(1.5 * count) + 1;
    };
    // The largest zstd output bound stays at a zstd block when it can, so
    // that the decode can take the paths for frames of one block.
    const uint64_t maxZstdDst = ratios_.learned
        ? (ratios_.maxZstdDst <= kZstdBlockBytes ? kZstdBlockBytes
                                                 : 2 * ratios_.maxZstdDst)
        : static_cast<uint64_t>(2 * scale * static_cast<double>(maxOutput)) + 1;
    capacity_ = {
        .workspaceBytes = room(ratios_.workspacePerByte * bytes) + 4'096,
        .maxZstdDst = maxZstdDst,
        .zstdDstBytes = room(ratios_.zstdDstPerByte * bytes),
        .numFused = static_cast<uint32_t>(room(ratios_.fusedPerFrame * n)),
        // A tight margin: the zstd decode takes its fastest path for small
        // batches only up to a number of frames, padding included.
        .numZstd = ratios_.learned && ratios_.zstdPerFrame == 0
            ? 0
            : static_cast<uint32_t>(1.15 * ratios_.zstdPerFrame * n) + 8,
        .numCopyPieces = static_cast<uint32_t>(
            room(ratios_.piecesPerFrame * n + bytes / kBatchCopyPieceBytes)),
        .unused = 0};
  }

  // Raises the ratios of reserveCapacity() to those of @p totals, so that the
  // room of the next call holds them, and sets the room of a retry.
  void growCapacity(const SetupTotals& totals) {
    learnRatios(totals);
    const auto more = [](uint64_t value) { return value + value / 4 + 16; };
    capacity_.workspaceBytes = std::max<uint64_t>(
        capacity_.workspaceBytes, more(totals.workspaceBytes));
    capacity_.numFused = std::max<uint32_t>(
        capacity_.numFused, static_cast<uint32_t>(more(totals.numFused)));
    capacity_.numZstd = std::max<uint32_t>(
        capacity_.numZstd, static_cast<uint32_t>(more(totals.numZstd)));
    capacity_.maxZstdDst =
        std::max<uint64_t>(capacity_.maxZstdDst, more(totals.maxZstdDst));
    capacity_.zstdDstBytes =
        std::max<uint64_t>(capacity_.zstdDstBytes, more(totals.zstdDstBytes));
    capacity_.numCopyPieces = std::max<uint32_t>(
        capacity_.numCopyPieces,
        static_cast<uint32_t>(more(totals.numCopyPieces)));
  }

  // Raises the per frame and per byte ratios to those of @p totals.
  void learnRatios(const SetupTotals& totals) {
    const double n =
        std::max<double>(1, static_cast<double>(pendingRefs_.size()));
    const double bytes =
        std::max<double>(1, static_cast<double>(pendingOutputBytes_));
    if (!ratios_.learned) {
      ratios_.learned = true;
      ratios_.fusedPerFrame = 0;
      ratios_.zstdPerFrame = 0;
      ratios_.piecesPerFrame = 0;
      ratios_.workspacePerByte = 0;
      ratios_.zstdDstPerByte = 0;
      ratios_.maxZstdDst = 0;
    }
    ratios_.fusedPerFrame =
        std::max(ratios_.fusedPerFrame, totals.numFused / n);
    ratios_.zstdPerFrame = std::max(ratios_.zstdPerFrame, totals.numZstd / n);
    ratios_.piecesPerFrame =
        std::max(ratios_.piecesPerFrame, totals.numCopyPieces / n);
    ratios_.workspacePerByte = std::max(
        ratios_.workspacePerByte,
        static_cast<double>(totals.workspaceBytes) / bytes);
    ratios_.zstdDstPerByte = std::max(
        ratios_.zstdDstPerByte,
        static_cast<double>(totals.zstdDstBytes) / bytes);
    ratios_.maxZstdDst = std::max(ratios_.maxZstdDst, totals.maxZstdDst);
    ratios_.lastZstdPerFrame = totals.numZstd / n;
  }

  // Enqueues the setup, the plan, the emit and the decode of the pending
  // frames with a decode block of capacity_, and the copy of the results to
  // the host. Nothing waits for the device.
  void enqueueDevicePlan(cudaStream_t stream) {
    const size_t n = pendingRefs_.size();
    Carver setupCarver;
    const size_t refsAt = setupCarver.add<FrameRef>(n);
    const size_t framesAt = setupCarver.add<FrameSetupIn>(n);
    const size_t sizesAt = setupCarver.add<uint32_t>(n * setup::kSizesPerFrame);
    const size_t outsAt = setupCarver.add<FrameSetupOut>(n);
    const size_t offsetsAt = setupCarver.add<FrameOffsets>(n);
    const size_t totalsAt = setupCarver.add<SetupTotals>(1);
    const size_t planAt = setupCarver.add<setup::DevicePlan>(1);
    std::byte* const setupBlock = setupBlock_.get(setupCarver.size(), stream);
    setup::ShapeTable table{};
    const ShapeProgram* const shapes = uploadShapes(stream, table);
    pendingPass_.args = {
        .shapes_d = shapes,
        .frames_d =
            reinterpret_cast<const FrameSetupIn*>(setupBlock + framesAt),
        .sizes_d = reinterpret_cast<const uint32_t*>(setupBlock + sizesAt),
        .numFrames = static_cast<uint32_t>(n),
        .outs_d = reinterpret_cast<FrameSetupOut*>(setupBlock + outsAt),
        .offsets_d = reinterpret_cast<FrameOffsets*>(setupBlock + offsetsAt),
        .totals_d = reinterpret_cast<SetupTotals*>(setupBlock + totalsAt),
    };
    auto* const plan =
        reinterpret_cast<setup::DevicePlan*>(setupBlock + planAt);
    const setup::ParseArgs parse{
        .refs_d = reinterpret_cast<const FrameRef*>(setupBlock + refsAt),
        .numFrames = static_cast<uint32_t>(n),
        .table = table,
        .frames_d = reinterpret_cast<FrameSetupIn*>(setupBlock + framesAt),
        .sizes_d = reinterpret_cast<uint32_t*>(setupBlock + sizesAt),
    };
    // From pinned memory, so that the copy does not wait for the device.
    std::byte* const refsHost = refsPinned_.get(n * sizeof(FrameRef));
    std::memcpy(refsHost, pendingRefs_.data(), n * sizeof(FrameRef));
    checkCuda(
        cudaMemcpyAsync(
            setupBlock + refsAt,
            refsHost,
            n * sizeof(FrameRef),
            cudaMemcpyHostToDevice,
            stream),
        "upload frames");
    checkCuda(setup::launchParse(parse, stream), "parse");
    checkCuda(setup::launchFrameSetup(pendingPass_.args, stream), "setup");
    checkCuda(setup::launchSetupScan(pendingPass_.args, stream), "scan");
    checkCuda(
        setup::launchPlan(pendingPass_.args, capacity_, plan, stream), "plan");

    const setup::PlanCapacity& room = capacity_;
    Carver carver;
    const size_t workspaceAt = carver.add<std::byte>(room.workspaceBytes);
    const size_t descsAt = carver.add(room.numFused, setup::fusedDescBytes());
    const size_t nodesAt = carver.add(room.numFused, setup::graphNodeBytes());
    const size_t ticketAt = carver.add<uint32_t>(4);
    const size_t zstdAt = carver.add<ZstdFrame>(room.numZstd);
    const size_t statusesAt = carver.add<ZstdFrameStatus>(room.numZstd);
    const size_t doneAt = carver.add<uint32_t>(room.numZstd + 1);
    const size_t zstdScratch = room.numZstd == 0
        ? 0
        : zstdDecodeScratchBytes(room.numZstd, room.zstdDstBytes);
    const size_t scratchAt = carver.add<std::byte>(zstdScratch);
    const size_t copiesAt = carver.add<BatchCopyPiece>(room.numCopyPieces);
    std::byte* const block = decodeBlock_.get(carver.size(), stream);
    const setup::EmitArgs emit{
        .setup = pendingPass_.args,
        .workspace_d = block + workspaceAt,
        .fusedDescs_d = block + descsAt,
        .graphNodes_d = block + nodesAt,
        .zstd_d = reinterpret_cast<ZstdFrame*>(block + zstdAt),
        .copies_d = reinterpret_cast<BatchCopyPiece*>(block + copiesAt),
        .plan_d = plan,
    };
    auto* const ticket = reinterpret_cast<uint32_t*>(block + ticketAt);
    auto* const done = reinterpret_cast<uint32_t*>(block + doneAt);
    pendingStatuses_ = reinterpret_cast<ZstdFrameStatus*>(block + statusesAt);
    checkCuda(cudaMemsetAsync(ticket, 0, 16, stream), "clear");
    checkCuda(
        cudaMemsetAsync(done, 0, (room.numZstd + 1) * sizeof(uint32_t), stream),
        "clear");
    checkCuda(setup::launchEmit(emit, stream), "emit");
    // As in runDecode(), with the counts of the plan: the early runs beside
    // the zstd frames on the side stream, then the late runs, then the
    // copies.
    checkCuda(cudaEventRecord(fork_, stream), "fork");
    checkCuda(cudaStreamWaitEvent(side_, fork_, 0), "fork");
    checkCuda(
        setup::launchFusedGraphCounted(
            emit.fusedDescs_d,
            emit.graphNodes_d,
            ticket,
            &plan->zero,
            room.numFused,
            false,
            nullptr,
            nullptr,
            stream),
        "early runs");
    if (room.numZstd != 0) {
      checkCuda(
          setup::launchPadZstd(emit.zstd_d, plan, room.numZstd, side_), "pad");
      checkCuda(
          decodeZstdFrames(
              emit.zstd_d,
              room.numZstd,
              room.maxZstdDst,
              room.zstdDstBytes,
              pendingStatuses_,
              block + scratchAt,
              zstdScratch,
              side_,
              nullptr,
              expectedZstd_),
          "zstd");
      checkCuda(
          setup::launchCheckZstd(
              reinterpret_cast<const uint32_t*>(pendingStatuses_), plan, side_),
          "check zstd");
    }
    checkCuda(
        cudaMemsetAsync(done, 1, (room.numZstd + 1) * sizeof(uint32_t), side_),
        "mark");
    checkCuda(cudaEventRecord(join_, side_), "join");
    // The late runs start after the zstd frames, in the order of the
    // stream: persistent blocks that waited for zstd frames could hold the
    // SMs that the zstd kernels need. The zstd check is final by then.
    checkCuda(cudaStreamWaitEvent(stream, join_, 0), "join");
    checkCuda(
        setup::launchFusedGraphCounted(
            emit.fusedDescs_d,
            emit.graphNodes_d,
            ticket + 1,
            &plan->numEarly,
            room.numFused,
            true,
            done,
            &plan->zstdFailed,
            stream),
        "late runs");
    checkCuda(
        launchBatchCopyCounted(
            emit.copies_d, &plan->numCopyPieces, room.numCopyPieces, stream),
        "copy");
    // The results for finish(), which the caller reads after a sync.
    const size_t outsBytes = n * sizeof(FrameSetupOut);
    std::byte* const host = results_.get(
        outsBytes + sizeof(SetupTotals) + sizeof(setup::DevicePlan));
    checkCuda(
        cudaMemcpyAsync(
            host,
            pendingPass_.args.outs_d,
            outsBytes,
            cudaMemcpyDeviceToHost,
            stream),
        "read outs");
    checkCuda(
        cudaMemcpyAsync(
            host + outsBytes,
            setupBlock + totalsAt,
            sizeof(SetupTotals),
            cudaMemcpyDeviceToHost,
            stream),
        "read totals");
    checkCuda(
        cudaMemcpyAsync(
            host + outsBytes + sizeof(SetupTotals),
            plan,
            sizeof(setup::DevicePlan),
            cudaMemcpyDeviceToHost,
            stream),
        "read plan");
    ++stats_.devicePlans;
  }

  // Reads what the device wrote for finish(), after a sync.
  void readResults() {
    const size_t n = pendingRefs_.size();
    const size_t outsBytes = n * sizeof(FrameSetupOut);
    const std::byte* const host = results_.data();
    pendingPass_.outs.resize(n);
    std::memcpy(pendingPass_.outs.data(), host, outsBytes);
    std::memcpy(&pendingPass_.totals, host + outsBytes, sizeof(SetupTotals));
    std::memcpy(
        &pendingPlan_,
        host + outsBytes + sizeof(SetupTotals),
        sizeof(setup::DevicePlan));
  }

  // Throws for the first of the @p numZstd zstd frames of the pending call
  // that failed, after a sync.
  [[noreturn]] void failZstd(uint32_t numZstd, cudaStream_t stream) {
    std::vector<ZstdFrameStatus> statuses(numZstd);
    checkCuda(
        cudaMemcpyAsync(
            statuses.data(),
            pendingStatuses_,
            numZstd * sizeof(ZstdFrameStatus),
            cudaMemcpyDeviceToHost,
            stream),
        "copy zstd statuses");
    checkCuda(cudaStreamSynchronize(stream), "read zstd statuses");
    for (size_t i = 0; i < statuses.size(); ++i) {
      if (statuses[i] != ZstdFrameStatus::kOk) {
        VELOX_FAIL(
            "OpenZL GPU zstd decode failed: payload {}, status {}",
            i,
            zstdFrameStatusName(statuses[i]));
      }
    }
    VELOX_FAIL("OpenZL GPU zstd decode failed");
  }

  void makeStreams() {
    if (side_ != nullptr) {
      return;
    }
    int least = 0;
    int greatest = 0;
    checkCuda(cudaDeviceGetStreamPriorityRange(&least, &greatest), "priority");
    checkCuda(
        cudaStreamCreateWithPriority(&side_, cudaStreamNonBlocking, greatest),
        "side stream");
    for (cudaEvent_t* event : {&fork_, &join_, &done_}) {
      checkCuda(
          cudaEventCreateWithFlags(event, cudaEventDisableTiming), "event");
    }
  }

  // Runs the parse, setup and scan kernels on @p refs and copies their
  // results to the host.
  void runSetup(
      const std::vector<FrameRef>& refs,
      cudaStream_t stream,
      SetupPass& pass) {
    const size_t n = refs.size();
    Carver carver;
    const size_t refsAt = carver.add<FrameRef>(n);
    const size_t framesAt = carver.add<FrameSetupIn>(n);
    const size_t sizesAt = carver.add<uint32_t>(n * setup::kSizesPerFrame);
    const size_t outsAt = carver.add<FrameSetupOut>(n);
    const size_t offsetsAt = carver.add<FrameOffsets>(n);
    const size_t totalsAt = carver.add<SetupTotals>(1);
    std::byte* const block = setupBlock_.get(carver.size(), stream);
    setup::ShapeTable table{};
    const ShapeProgram* const shapes = uploadShapes(stream, table);
    pass.args = {
        .shapes_d = shapes,
        .frames_d = reinterpret_cast<const FrameSetupIn*>(block + framesAt),
        .sizes_d = reinterpret_cast<const uint32_t*>(block + sizesAt),
        .numFrames = static_cast<uint32_t>(n),
        .outs_d = reinterpret_cast<FrameSetupOut*>(block + outsAt),
        .offsets_d = reinterpret_cast<FrameOffsets*>(block + offsetsAt),
        .totals_d = reinterpret_cast<SetupTotals*>(block + totalsAt),
    };
    const setup::ParseArgs parse{
        .refs_d = reinterpret_cast<const FrameRef*>(block + refsAt),
        .numFrames = static_cast<uint32_t>(n),
        .table = table,
        .frames_d = reinterpret_cast<FrameSetupIn*>(block + framesAt),
        .sizes_d = reinterpret_cast<uint32_t*>(block + sizesAt),
    };
    // From pageable memory, the copy returns after staging the bytes.
    checkCuda(
        cudaMemcpyAsync(
            block + refsAt,
            refs.data(),
            n * sizeof(FrameRef),
            cudaMemcpyHostToDevice,
            stream),
        "upload frames");
    checkCuda(setup::launchParse(parse, stream), "parse");
    checkCuda(setup::launchFrameSetup(pass.args, stream), "setup");
    checkCuda(setup::launchSetupScan(pass.args, stream), "scan");
    const size_t outsBytes = n * sizeof(FrameSetupOut);
    std::byte* const host = pinned_.get(outsBytes + sizeof(SetupTotals));
    checkCuda(
        cudaMemcpyAsync(
            host, block + outsAt, outsBytes, cudaMemcpyDeviceToHost, stream),
        "read setup");
    checkCuda(
        cudaMemcpyAsync(
            host + outsBytes,
            block + totalsAt,
            sizeof(SetupTotals),
            cudaMemcpyDeviceToHost,
            stream),
        "read totals");
    checkCuda(cudaStreamSynchronize(stream), "setup");
    pass.outs.resize(n);
    std::memcpy(pass.outs.data(), host, outsBytes);
    std::memcpy(&pass.totals, host + outsBytes, sizeof(SetupTotals));
  }

  // Builds the programs of the shapes that the parse kernel did not find.
  // Returns true if the shape table changed.
  bool learnShapes(
      std::span<const GpuFrame> frames,
      const std::vector<FrameRef>& refs,
      const SetupPass& pass,
      cudaStream_t stream) {
    VELOX_CHECK_EQ(pass.outs.size(), frames.size());
    VELOX_CHECK_EQ(refs.size(), frames.size());
    std::vector<size_t> fresh;
    for (size_t f = 0; f < frames.size(); ++f) {
      if (pass.outs[f].status == static_cast<uint32_t>(FrameStatus::NewShape)) {
        fresh.push_back(f);
      }
    }
    if (fresh.empty()) {
      return false;
    }
    // The parse kernel found where each frame's chunk header ends.
    const size_t n = frames.size();
    std::vector<FrameSetupIn> ins(n);
    checkCuda(
        cudaMemcpyAsync(
            ins.data(),
            pass.args.frames_d,
            n * sizeof(FrameSetupIn),
            cudaMemcpyDeviceToHost,
            stream),
        "read parse");
    checkCuda(cudaStreamSynchronize(stream), "parse");
    std::vector<size_t> headerBytes(fresh.size());
    std::vector<size_t> stagedAt(fresh.size(), 0);
    size_t staged = 0;
    for (size_t i = 0; i < fresh.size(); ++i) {
      const FrameSetupIn& in = ins[fresh[i]];
      headerBytes[i] = (in.chunk_d - refs[fresh[i]].src_d) + in.headersOffset;
      if (frames[fresh[i]].src_h == nullptr) {
        stagedAt[i] = staged;
        staged += headerBytes[i];
      }
    }
    std::byte* const host = staged == 0 ? nullptr : pinned_.get(staged);
    for (size_t i = 0; i < fresh.size(); ++i) {
      if (frames[fresh[i]].src_h == nullptr) {
        VELOX_CHECK_NOT_NULL(host);
        checkCuda(
            cudaMemcpyAsync(
                host + stagedAt[i],
                frames[fresh[i]].src_d,
                headerBytes[i],
                cudaMemcpyDeviceToHost,
                stream),
            "read header");
      }
    }
    if (staged != 0) {
      checkCuda(cudaStreamSynchronize(stream), "headers");
    }
    bool changed = false;
    std::vector<uint32_t> key;
    for (size_t i = 0; i < fresh.size(); ++i) {
      const GpuFrame& frame = frames[fresh[i]];
      const uint8_t* bytes{nullptr};
      if (frame.src_h != nullptr) {
        bytes = static_cast<const uint8_t*>(frame.src_h);
      } else {
        VELOX_CHECK_NOT_NULL(host);
        bytes = reinterpret_cast<const uint8_t*>(host + stagedAt[i]);
      }
      changed = learnShape(bytes, headerBytes[i], fresh[i], key) || changed;
    }
    return changed;
  }

  // Builds the program of the frame whose first @p headerBytes bytes, frame
  // header through chunk header, are at @p bytes, unless its shape is known.
  // @p frameIndex is for tracing. Returns true if the shape table changed.
  bool learnShape(
      const uint8_t* bytes,
      size_t headerBytes,
      size_t frameIndex,
      std::vector<uint32_t>& key) {
    if (setup::shapeKeyOf(bytes, headerBytes, key, false) != FrameStatus::Ok) {
      return false;
    }
    std::string name(
        reinterpret_cast<const char*>(key.data()),
        key.size() * sizeof(uint32_t));
    if (ids_.count(name) != 0) {
      return false;
    }
    ShapeProgram program{};
    uint16_t id = setup::kUnsupportedShape;
    std::string why;
    const bool built = setup::buildShape(key, program, &why);
    if (traceEnabled()) {
      std::fprintf(
          stderr,
          "openzl gpu: frame %zu new shape %zu: %s\n  key:",
          frameIndex,
          ids_.size(),
          built ? "built" : why.c_str());
      for (const uint32_t w : key) {
        std::fprintf(stderr, " %u", w);
      }
      std::fprintf(stderr, "\n");
      if (built) {
        dumpShape(program);
      }
    }
    if (built && programs_.size() < setup::kUnsupportedShape) {
      id = static_cast<uint16_t>(programs_.size());
      programs_.push_back(program);
      ++stats_.gpuShapes;
    } else if (unsupportedReasons_.size() < setup::kUnsupportedShape) {
      id = static_cast<uint16_t>(
          setup::kUnsupportedShape + unsupportedReasons_.size());
      unsupportedReasons_.push_back(built ? "too many shapes" : why);
    } else {
      id = static_cast<uint16_t>(0xFFFF);
    }
    ++stats_.shapes;
    ids_.emplace(std::move(name), id);
    return addToTable(key, id);
  }

  std::string cpuReason(const FrameSetupOut& out) const {
    const auto status = static_cast<FrameStatus>(out.status);
    if (status != FrameStatus::Unsupported) {
      return "frame status " + std::to_string(out.status);
    }
    if (out.reason >= setup::kRejectedCodec) {
      return "setup rejected codec " +
          std::to_string(out.reason - setup::kRejectedCodec);
    }
    const size_t index = out.reason - setup::kUnsupportedShape;
    if (out.reason >= setup::kUnsupportedShape &&
        index < unsupportedReasons_.size()) {
      return unsupportedReasons_[index];
    }
    return "unsupported";
  }

  static void dumpShape(const ShapeProgram& prog) {
    std::fprintf(
        stderr,
        "  v%u final %u copy %u streams:",
        prog.formatVersion,
        prog.finalStream,
        prog.finalCopy);
    for (uint32_t s = 0; s < prog.numStreams; ++s) {
      std::fprintf(
          stderr,
          " %u:k%u/r%u/p%u",
          s,
          static_cast<uint32_t>(prog.streams[s].kind),
          prog.streams[s].ref,
          prog.streams[s].producer);
    }
    std::fprintf(stderr, "\n  runs:");
    for (uint32_t r = 0; r < prog.numRuns; ++r) {
      const auto& run = prog.runs[r];
      std::fprintf(
          stderr, " [t%u k%u in", run.trid, static_cast<uint32_t>(run.kind));
      for (uint32_t i = 0; i < run.numInputs + run.numOutputs; ++i) {
        std::fprintf(stderr, " %u", prog.io[run.firstIo + i]);
      }
      std::fprintf(stderr, "]");
    }
    std::fprintf(stderr, "\n");
  }

  // Lets the parse kernel find shape @p id by its key @p words.
  bool addToTable(const std::vector<uint32_t>& words, uint16_t id) {
    if (tableShapes_ >= setup::kShapeTableSlots / 2 || words.empty() ||
        words.size() > UINT16_MAX) {
      return false;
    }
    uint64_t hash = setup::kKeyHashSeed;
    for (const uint32_t w : words) {
      hash = setup::hashKeyWord(hash, w);
    }
    if (slots_.empty()) {
      slots_.resize(setup::kShapeTableSlots);
    }
    VELOX_CHECK_EQ(slots_.size(), setup::kShapeTableSlots);
    uint32_t slot = static_cast<uint32_t>(hash) & (setup::kShapeTableSlots - 1);
    VELOX_CHECK_LT(slot, slots_.size());
    while (slots_[slot].keyWords != 0) {
      slot = (slot + 1) & (setup::kShapeTableSlots - 1);
    }
    slots_[slot] = {
        .hash = hash,
        .keyOffset = static_cast<uint32_t>(keys_.size()),
        .keyWords = static_cast<uint16_t>(words.size()),
        .shape = id};
    keys_.insert(keys_.end(), words.begin(), words.end());
    ++tableShapes_;
    dirty_ = true;
    return true;
  }

  // The programs and the shape table on the device, uploaded again in the
  // order of @p stream when they changed. Null if there are none.
  const ShapeProgram* FOLLY_NULLABLE
  uploadShapes(cudaStream_t stream, setup::ShapeTable& table) {
    table = {};
    if (slots_.empty()) {
      return nullptr;
    }
    Carver carver;
    const size_t programsAt =
        carver.add<ShapeProgram>(std::max<size_t>(1, programs_.size()));
    const size_t slotsAt = carver.add<setup::ShapeTableSlot>(slots_.size());
    const size_t keysAt = carver.add<uint32_t>(keys_.size());
    if (dirty_) {
      std::vector<std::byte> image(carver.size());
      std::memcpy(
          image.data() + programsAt,
          programs_.data(),
          programs_.size() * sizeof(ShapeProgram));
      std::memcpy(
          image.data() + slotsAt,
          slots_.data(),
          slots_.size() * sizeof(setup::ShapeTableSlot));
      std::memcpy(
          image.data() + keysAt, keys_.data(), keys_.size() * sizeof(uint32_t));
      shapes_ = shapesBlock_.get(image.size(), stream);
      // From pageable memory, the copy returns after staging the bytes.
      checkCuda(
          cudaMemcpyAsync(
              shapes_,
              image.data(),
              image.size(),
              cudaMemcpyHostToDevice,
              stream),
          "upload shapes");
      dirty_ = false;
    }
    table = {
        .slots_d =
            reinterpret_cast<const setup::ShapeTableSlot*>(shapes_ + slotsAt),
        .keys_d = reinterpret_cast<const uint32_t*>(shapes_ + keysAt)};
    return reinterpret_cast<const ShapeProgram*>(shapes_ + programsAt);
  }

  void checkZstdStatuses(
      std::span<ZstdFrameStatus> statuses,
      const ZstdFrameStatus* statusesDevice,
      cudaStream_t stream) {
    checkCuda(
        cudaMemcpyAsync(
            statuses.data(),
            statusesDevice,
            statuses.size_bytes(),
            cudaMemcpyDeviceToHost,
            side_),
        "copy zstd statuses");
    checkCuda(cudaStreamSynchronize(side_), "read zstd statuses");
    for (size_t i = 0; i < statuses.size(); ++i) {
      if (statuses[i] != ZstdFrameStatus::kOk) {
        // The caller can release its buffers as soon as we throw.
        checkCuda(cudaStreamSynchronize(stream), "finish early runs");
        VELOX_FAIL(
            "OpenZL GPU zstd decode failed: payload {}, status {}",
            i,
            zstdFrameStatusName(statuses[i]));
      }
    }
  }

  // Allocates by the totals, emits the instructions and launches the
  // decode: the early fused runs and the zstd pipeline side by side, then
  // the late fused runs, then the copies of stored outputs.
  void runDecode(const SetupPass& pass, cudaStream_t stream) {
    const SetupTotals& totals = pass.totals;
    const size_t zstdScratch = totals.numZstd == 0
        ? 0
        : zstdDecodeScratchBytes(totals.numZstd, totals.zstdDstBytes);
    auto* const statusesHost = totals.numZstd == 0
        ? nullptr
        : reinterpret_cast<ZstdFrameStatus*>(
              pinned_.get(totals.numZstd * sizeof(ZstdFrameStatus)));
    Carver carver;
    const size_t workspaceAt = carver.add<std::byte>(totals.workspaceBytes);
    const size_t descsAt = carver.add(totals.numFused, setup::fusedDescBytes());
    const size_t nodesAt = carver.add(totals.numFused, setup::graphNodeBytes());
    const size_t ticketAt = carver.add<uint32_t>(4);
    const size_t zstdAt = carver.add<ZstdFrame>(totals.numZstd);
    const size_t statusesAt = carver.add<ZstdFrameStatus>(totals.numZstd);
    // A done mark per zstd frame, then one for the whole pipeline.
    const size_t doneAt = carver.add<uint32_t>(totals.numZstd + 1);
    const size_t scratchAt = carver.add<std::byte>(zstdScratch);
    const size_t copiesAt = carver.add<BatchCopyPiece>(totals.numCopyPieces);
    std::byte* const block = decodeBlock_.get(carver.size(), stream);
    const setup::EmitArgs emit{
        .setup = pass.args,
        .workspace_d = block + workspaceAt,
        .fusedDescs_d = block + descsAt,
        .graphNodes_d = block + nodesAt,
        .zstd_d = reinterpret_cast<ZstdFrame*>(block + zstdAt),
        .copies_d = reinterpret_cast<BatchCopyPiece*>(block + copiesAt),
    };
    auto* const ticket = reinterpret_cast<uint32_t*>(block + ticketAt);
    auto* const done = reinterpret_cast<uint32_t*>(block + doneAt);
    checkCuda(cudaMemsetAsync(ticket, 0, 16, stream), "clear");
    checkCuda(
        cudaMemsetAsync(
            done, 0, (totals.numZstd + 1) * sizeof(uint32_t), stream),
        "clear");
    checkCuda(setup::launchEmit(emit, stream), "emit");
    // The early fused runs wait for nothing in the call: they run beside the
    // zstd pipeline, which has a high priority stream, with a block per run,
    // so that the zstd kernels get SMs as the runs end.
    checkCuda(cudaEventRecord(fork_, stream), "fork");
    checkCuda(cudaStreamWaitEvent(side_, fork_, 0), "fork");
    checkCuda(
        setup::launchFusedGraph(
            emit.fusedDescs_d,
            emit.graphNodes_d,
            ticket,
            totals.numEarly,
            false,
            nullptr,
            stream),
        "early runs");
    if (totals.numZstd != 0) {
      auto* const statusesDevice =
          reinterpret_cast<ZstdFrameStatus*>(block + statusesAt);
      checkCuda(
          decodeZstdFrames(
              emit.zstd_d,
              totals.numZstd,
              totals.maxZstdDst,
              totals.zstdDstBytes,
              statusesDevice,
              block + scratchAt,
              zstdScratch,
              side_,
              done),
          "zstd");
      // Late runs cannot consume output from a failed zstd decode.
      checkZstdStatuses({statusesHost, totals.numZstd}, statusesDevice, stream);
    }
    // Every zstd frame is done after the pipeline, also those of the decode
    // paths that do not mark them.
    checkCuda(
        cudaMemsetAsync(
            done, 1, (totals.numZstd + 1) * sizeof(uint32_t), side_),
        "mark");
    checkCuda(cudaEventRecord(join_, side_), "join");
    // The late runs start after the early ones, each when the zstd frames it
    // reads are done.
    const size_t descBytes = setup::fusedDescBytes();
    const size_t nodeBytes = setup::graphNodeBytes();
    checkCuda(
        setup::launchFusedGraph(
            static_cast<std::byte*>(emit.fusedDescs_d) +
                totals.numEarly * descBytes,
            static_cast<std::byte*>(emit.graphNodes_d) +
                totals.numEarly * nodeBytes,
            ticket + 1,
            totals.numFused - totals.numEarly,
            true,
            done,
            stream),
        "late runs");
    checkCuda(cudaStreamWaitEvent(stream, join_, 0), "join");
    checkCuda(
        launchBatchCopy(emit.copies_d, totals.numCopyPieces, stream), "copy");
  }

  // Decodes the frames @p which with OpenZL on the CPU and copies the
  // outputs to their destinations.
  void decodeOnCpu(
      std::span<const GpuFrame> frames,
      const std::vector<size_t>& which,
      std::span<size_t> sizes,
      cudaStream_t stream) {
    std::vector<std::vector<uint8_t>> copies(which.size());
    bool copied = false;
    for (size_t i = 0; i < which.size(); ++i) {
      const GpuFrame& frame = frames[which[i]];
      if (frame.src_h == nullptr) {
        copies[i].resize(frame.srcSize);
        checkCuda(
            cudaMemcpyAsync(
                copies[i].data(),
                frame.src_d,
                frame.srcSize,
                cudaMemcpyDeviceToHost,
                stream),
            "read frame");
        copied = true;
      }
    }
    if (copied) {
      checkCuda(cudaStreamSynchronize(stream), "read frames");
    }
    if (dctx_ == nullptr) {
      dctx_ = ZL_DCtx_create();
      VELOX_CHECK_NOT_NULL(dctx_);
      if (configureCpuContext_) {
        configureCpuContext_(dctx_);
      }
    }
    std::vector<uint8_t> output;
    for (size_t i = 0; i < which.size(); ++i) {
      const size_t f = which[i];
      const GpuFrame& frame = frames[f];
      const void* const src =
          frame.src_h != nullptr ? frame.src_h : copies[i].data();
      const ZL_Report size = ZL_getDecompressedSize(src, frame.srcSize);
      VELOX_CHECK(
          !ZL_isError(size), "OpenZL frame has no decompressed size: {}", f);
      VELOX_CHECK_LE(
          ZL_validResult(size),
          frame.dstCapacity,
          "OpenZL frame decompresses to more bytes than its destination holds: frame {}",
          f);
      output.resize(ZL_validResult(size));
      const ZL_Report result = ZL_DCtx_decompress(
          dctx_, output.data(), output.size(), src, frame.srcSize);
      VELOX_CHECK(
          !ZL_isError(result),
          "OpenZL frame does not decompress: frame {}: {}",
          f,
          ZL_DCtx_getErrorContextString(dctx_, result));
      sizes[f] = ZL_validResult(result);
      // From pageable memory, the copy returns after staging the bytes.
      checkCuda(
          cudaMemcpyAsync(
              frame.dst_d,
              output.data(),
              sizes[f],
              cudaMemcpyHostToDevice,
              stream),
          "write output");
    }
  }

  std::shared_ptr<GpuDecompressorMemory> memory_;
  std::function<void(ZL_DCtx_s*)> configureCpuContext_;
  const bool planOnHost_;
  const double planRoomScale_;
  // The room of the decode block of the call planned on the device.
  setup::PlanCapacity capacity_{};
  // The most runs, zstd frames and copies per frame and workspace per output
  // byte seen, for the room of the next call. Generous until a call is seen.
  struct {
    bool learned{false};
    double fusedPerFrame{32};
    double zstdPerFrame{4};
    double piecesPerFrame{8};
    double workspacePerByte{2};
    double zstdDstPerByte{2};
    uint64_t maxZstdDst{0};
    // The zstd frames per frame of the last call, for choosing the zstd
    // path by the frames expected rather than by the padded launch.
    double lastZstdPerFrame{0};
  } ratios_;
  size_t expectedZstd_{0};
  uint64_t pendingOutputBytes_{0};
  // The call between decompressAsync() and finish().
  bool pending_{false};
  std::vector<GpuFrame> pendingFrames_;
  std::vector<FrameRef> pendingRefs_;
  SetupPass pendingPass_;
  setup::DevicePlan pendingPlan_{};
  ZstdFrameStatus* pendingStatuses_{nullptr};
  // The frame references to upload and the results to read, in pinned
  // memory so that the copies do not wait for the device.
  PinnedBuffer refsPinned_;
  PinnedBuffer results_;
  DeviceBuffer setupBlock_;
  DeviceBuffer decodeBlock_;
  DeviceBuffer shapesBlock_;
  PinnedBuffer pinned_;
  std::byte* shapes_{nullptr};
  bool dirty_{false};
  std::unordered_map<std::string, uint16_t> ids_;
  std::vector<ShapeProgram> programs_;
  // Why the shapes kUnsupportedShape + i are not decoded on the GPU.
  std::vector<std::string> unsupportedReasons_;
  std::vector<setup::ShapeTableSlot> slots_;
  std::vector<uint32_t> keys_;
  size_t tableShapes_{0};
  cudaStream_t side_{nullptr};
  cudaEvent_t fork_{nullptr};
  cudaEvent_t join_{nullptr};
  cudaEvent_t done_{nullptr};
  cudaStream_t lastStream_{nullptr};
  ZL_DCtx* dctx_{nullptr};
  GpuDecompressorStats stats_;
};

GpuDecompressor::GpuDecompressor() : GpuDecompressor(Options{}) {}

GpuDecompressor::GpuDecompressor(Options options)
    : impl_{std::make_unique<Impl>(std::move(options))} {}

GpuDecompressor::~GpuDecompressor() = default;

void GpuDecompressor::decompress(
    std::span<const GpuFrame> frames,
    std::span<size_t> sizes,
    cudaStream_t stream) {
  impl_->decompress(frames, sizes, stream);
}

void GpuDecompressor::decompressAsync(
    std::span<const GpuFrame> frames,
    cudaStream_t stream) {
  impl_->decompressAsync(frames, stream);
}

void GpuDecompressor::finish(std::span<size_t> sizes, cudaStream_t stream) {
  impl_->finish(sizes, stream);
}

const GpuDecompressorStats& GpuDecompressor::stats() const {
  return impl_->stats();
}

bool GpuDecompressor::learnShapes(
    std::span<const std::span<const uint8_t>> headers) {
  return impl_->learnShapes(headers);
}

setup::ShapeTable GpuDecompressor::shapeTable(cudaStream_t stream) {
  return impl_->shapeTable(stream);
}

} // namespace facebook::velox::openzl
