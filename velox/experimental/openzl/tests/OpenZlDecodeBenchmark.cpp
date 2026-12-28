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

// Measures GpuDecompressor on the OpenZL frames of Nimble files.
//
// The frames come from Nimble files (the positional arguments: files, or
// directories searched for *.nimble), or from a frames file written by an
// earlier run with --write_frames, which needs no Nimble at all. Each batch
// of frames is decoded once on the CPU with ZL_DCtx_decompress, then on the
// GPU once to build its shapes, then --repeats timed times; the best time
// counts and every output is compared with the CPU's.
//
// --profile adds one more GPU call per batch with OPENZL_GPU_GRAPH_TIMING=1,
// which prints the span of the fused codec kernel, the time per codec and
// the slowest runs. --profile_file also writes every run of that call to a
// CSV file (OPENZL_GPU_GRAPH_TIMING_FILE).
//
// Example:
//   openzl_decode_benchmark /data/w1/best_openzl --write_frames=w1_best.zlf
//   openzl_decode_benchmark --frames_file=w1_best.zlf --profile
//       --profile_file=w1_best.csv

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <map>
#include <numeric>
#include <string>
#include <vector>

#include <cuda_runtime.h> // @manual
#include <fmt/format.h>
#include <folly/init/Init.h>
#include <gflags/gflags.h>

#include "openzl/zl_decompress.h"
#include "velox/common/base/Exceptions.h"
#include "velox/common/file/File.h"
#include "velox/common/memory/Memory.h"
#include "velox/dwio/nimble/common/ChunkedStream.h"
#include "velox/dwio/nimble/tablet/TabletReader.h"
#include "velox/experimental/openzl/GpuDecompressor.h"
#include "velox/experimental/openzl/tests/LeafTraversal.h"

DEFINE_int32(stripes, 0, "Stripes to read per file, from the first. 0 for all");
DEFINE_int64(
    batch_bytes,
    256 << 20,
    "Compressed bytes of frames to decode in one GPU call");
DEFINE_int32(repeats, 5, "Timed GPU decodes of each batch; the best counts");
DEFINE_string(
    frames_file,
    "",
    "Decodes the frame groups of this file, one batch per group: u32 groups, "
    "then per group u32 frames, then per frame u32 bytes and the frame");
DEFINE_string(
    write_frames,
    "",
    "Writes the batches read from Nimble files to this frames file");
DEFINE_bool(
    device_only,
    false,
    "Give the decoder no host copies of the frames");
DEFINE_bool(
    plan_on_host,
    false,
    "Plan each call on the host (GpuDecompressor::Options::planOnHost) "
    "instead of on the device");
DEFINE_bool(
    profile,
    false,
    "Decode each batch once more with OPENZL_GPU_GRAPH_TIMING=1");
DEFINE_string(
    profile_file,
    "",
    "With --profile, appends every run of the fused kernel to this CSV file");

namespace facebook::velox::openzl {
namespace {

using Clock = std::chrono::steady_clock;

constexpr uint32_t kOpenZlMagicBase = 0xD7B1A5C0;
constexpr uint32_t kZstdMagic = 0xFD2FB528;

double secondsSince(Clock::time_point start) {
  return std::chrono::duration<double>(Clock::now() - start).count();
}

void checkCuda(cudaError_t error, const char* what) {
  VELOX_CHECK_EQ(
      static_cast<int32_t>(error),
      static_cast<int32_t>(cudaSuccess),
      "CUDA error in {}: {}",
      what,
      cudaGetErrorString(error));
}

double gbPerSecond(int64_t bytes, double seconds) {
  return seconds > 0 ? static_cast<double>(bytes) / seconds / 1e9 : 0.0;
}

// One OpenZL frame and its CPU decode.
struct Frame {
  std::string compressed;
  std::string decoded;
};

struct Totals {
  int64_t frames{0};
  int64_t compressedBytes{0};
  int64_t decodedBytes{0};
  double cpuSeconds{0};
  int64_t matches{0};
  int64_t mismatches{0};
  int64_t failedBatches{0};
  int64_t batches{0};
  double gpuSeconds{0};
  double firstCallSeconds{0};
  // Order-independent sum of the hashes of the decoded frames, to check
  // that two runs decode the same data.
  uint64_t decodedChecksum{0};
  std::map<std::string, int64_t> skipped;
};

// Writes the frame groups of --write_frames.
class FramesWriter {
 public:
  explicit FramesWriter(const std::string& path) {
    if (!path.empty()) {
      file_ = fopen(path.c_str(), "wb");
      VELOX_USER_CHECK_NOT_NULL(file_, "Cannot open --write_frames: {}", path);
      // The group count is rewritten at the end.
      write(0);
    }
  }

  ~FramesWriter() {
    if (file_ != nullptr) {
      fseek(file_, 0, SEEK_SET);
      write(numGroups_);
      fclose(file_);
    }
  }

  void addGroup(const std::vector<Frame>& frames) {
    if (file_ == nullptr) {
      return;
    }
    write(frames.size());
    for (const auto& frame : frames) {
      write(frame.compressed.size());
      VELOX_CHECK_EQ(
          fwrite(frame.compressed.data(), 1, frame.compressed.size(), file_),
          frame.compressed.size());
    }
    ++numGroups_;
  }

 private:
  void write(size_t value) {
    const auto word = static_cast<uint32_t>(value);
    VELOX_CHECK_EQ(fwrite(&word, 4, 1, file_), 1);
  }

  FILE* file_{nullptr};
  uint32_t numGroups_{0};
};

// The frame groups of --frames_file.
std::vector<std::vector<std::string>> readFrameGroups(const std::string& path) {
  FILE* file = fopen(path.c_str(), "rb");
  VELOX_USER_CHECK_NOT_NULL(file, "Cannot open --frames_file: {}", path);
  std::vector<std::vector<std::string>> groups;
  uint32_t numGroups = 0;
  bool ok = fread(&numGroups, 4, 1, file) == 1;
  groups.resize(ok ? numGroups : 0);
  for (auto& group : groups) {
    uint32_t numFrames = 0;
    ok = ok && fread(&numFrames, 4, 1, file) == 1;
    group.resize(ok ? numFrames : 0);
    for (auto& frame : group) {
      uint32_t size = 0;
      ok = ok && fread(&size, 4, 1, file) == 1;
      frame.resize(ok ? size : 0);
      ok = ok && fread(frame.data(), 1, size, file) == size;
    }
  }
  fclose(file);
  VELOX_USER_CHECK(ok, "Truncated --frames_file: {}", path);
  return groups;
}

// Decodes @p frame on the CPU. Returns false on an error.
bool decodeOnCpu(ZL_DCtx* dctx, std::string_view frame, std::string& out) {
  const auto size = ZL_getDecompressedSize(frame.data(), frame.size());
  if (ZL_isError(size)) {
    return false;
  }
  out.resize(ZL_validResult(size));
  const auto report = ZL_DCtx_decompress(
      dctx, out.data(), out.size(), frame.data(), frame.size());
  if (ZL_isError(report)) {
    return false;
  }
  out.resize(ZL_validResult(report));
  return true;
}

// Sets an environment variable for the life of the object.
class ScopedEnv {
 public:
  ScopedEnv(const char* name, const std::string& value) : name_(name) {
    if (!value.empty()) {
      setenv(name_, value.c_str(), 1);
      set_ = true;
    }
  }

  ~ScopedEnv() {
    if (set_) {
      unsetenv(name_);
    }
  }

 private:
  const char* const name_;
  bool set_{false};
};

class Benchmark {
 public:
  Benchmark() : dctx_(ZL_DCtx_create()) {
    checkCuda(
        cudaStreamCreateWithFlags(&stream_, cudaStreamNonBlocking), "stream");
    GpuDecompressor::Options options;
    options.planOnHost = FLAGS_plan_on_host;
    decompressor_ = std::make_unique<GpuDecompressor>(std::move(options));
  }

  ~Benchmark() {
    ZL_DCtx_free(dctx_);
    if (cudaStreamDestroy(stream_) != cudaSuccess) {
      std::cerr << "cudaStreamDestroy failed" << std::endl;
    }
  }

  // Adds the frame at the start of @p leaf, a compressed Nimble leaf, to the
  // batch; decodes the batch when it is full.
  void addLeaf(std::string_view leaf) {
    const size_t limit = std::min<size_t>(leaf.size(), 128);
    for (size_t i = 0; i + 4 <= limit; ++i) {
      uint32_t word;
      std::memcpy(&word, leaf.data() + i, 4);
      if (word == kZstdMagic) {
        totals_.skipped["plain zstd frame"] += 1;
        return;
      }
      if (word < kOpenZlMagicBase || word >= kOpenZlMagicBase + 64) {
        continue;
      }
      const auto frameView = leaf.substr(i);
      Frame frame;
      const auto start = Clock::now();
      if (!decodeOnCpu(dctx_, frameView, frame.decoded)) {
        totals_.skipped["CPU decode failed"] += 1;
        return;
      }
      totals_.cpuSeconds += secondsSince(start);
      frame.compressed = std::string(frameView);
      ++totals_.frames;
      totals_.compressedBytes += static_cast<int64_t>(frame.compressed.size());
      totals_.decodedBytes += static_cast<int64_t>(frame.decoded.size());
      totals_.decodedChecksum += std::hash<std::string>{}(frame.decoded);
      batchBytes_ += static_cast<int64_t>(frame.compressed.size());
      batch_.push_back(std::move(frame));
      if (batchBytes_ >= FLAGS_batch_bytes) {
        flush();
      }
      return;
    }
    totals_.skipped["no frame magic"] += 1;
  }

  // Decodes the frames of the batch, if any.
  void flush() {
    if (!batch_.empty()) {
      writer_.addGroup(batch_);
      decodeOnGpu();
    }
    batch_.clear();
    batchBytes_ = 0;
  }

  void readNimbleFile(const std::string& path, memory::MemoryPool& pool) {
    nimble::TabletReader::Options options;
    options.ioOptions.emplace(&pool).setMetadataIoStats(
        std::make_shared<io::IoStatistics>());
    auto tablet = nimble::TabletReader::create(
        std::make_shared<LocalReadFile>(path), &pool, options);
    const uint32_t numStripes = FLAGS_stripes > 0
        ? std::min<uint32_t>(tablet->stripeCount(), FLAGS_stripes)
        : tablet->stripeCount();
    for (uint32_t stripe = 0; stripe < numStripes; ++stripe) {
      auto stripeId = tablet->stripeIdentifier(stripe);
      std::vector<uint32_t> ids(tablet->streamCount(stripeId));
      std::iota(ids.begin(), ids.end(), 0);
      auto streams = tablet->load(stripeId, {ids.cbegin(), ids.cend()});
      for (auto& stream : streams) {
        if (stream == nullptr) {
          continue;
        }
        nimble::InMemoryChunkedStream chunked{pool, std::move(stream)};
        while (chunked.hasNext()) {
          nimble::sample::traverseEncodings(
              chunked.nextChunk(),
              [&](nimble::EncodingType,
                  nimble::DataType,
                  uint32_t,
                  uint32_t,
                  const std::string&,
                  const std::unordered_map<
                      nimble::tools::EncodingPropertyType,
                      nimble::tools::EncodingProperty>& properties) {
                auto compression = properties.find(
                    nimble::tools::EncodingPropertyType::Compression);
                if (compression != properties.end() &&
                    compression->second.value != "Uncompressed") {
                  addLeaf(
                      properties
                          .find(
                              nimble::tools::EncodingPropertyType::EncodedSize)
                          ->second.data);
                }
                return true;
              });
        }
      }
    }
  }

  void printSummary() const {
    const auto& stats = decompressor_->stats();
    std::cout << fmt::format(
        "OpenZL frames: {} match, {} MISMATCH, {} failed batches of {}\n"
        "decoded {} bytes from {} compressed (ratio {:.2f}); CPU one thread "
        "{:.3f} s, {:.2f} GB/s\n"
        "GPU {:.4f} s, {:.2f} GB/s (best of {} per batch; first calls {:.3f} "
        "s)\n"
        "decoder: {} calls, {} frames on the GPU, {} on the CPU path, {} "
        "shapes ({} on the GPU), {} device plans, {} plan retries\n"
        "decoded checksum {:016x}\n",
        totals_.matches,
        totals_.mismatches,
        totals_.failedBatches,
        totals_.batches,
        totals_.decodedBytes,
        totals_.compressedBytes,
        totals_.compressedBytes > 0
            ? static_cast<double>(totals_.decodedBytes) /
                static_cast<double>(totals_.compressedBytes)
            : 0.0,
        totals_.cpuSeconds,
        gbPerSecond(totals_.decodedBytes, totals_.cpuSeconds),
        totals_.gpuSeconds,
        gbPerSecond(totals_.decodedBytes, totals_.gpuSeconds),
        FLAGS_repeats,
        totals_.firstCallSeconds,
        stats.calls,
        stats.gpuFrames,
        stats.cpuFrames,
        stats.shapes,
        stats.gpuShapes,
        stats.devicePlans,
        stats.planRetries,
        totals_.decodedChecksum);
    for (const auto& [reason, count] : stats.cpuFramesByReason) {
      std::cout << fmt::format(
          "frames on the CPU path: {} {}\n", count, reason);
    }
    for (const auto& [reason, count] : totals_.skipped) {
      std::cout << fmt::format("skipped leaves: {} {}\n", count, reason);
    }
  }

 private:
  // Decodes the batch on the GPU: once to learn new shapes, then the timed
  // repeats, then once profiled with --profile; then compares the outputs
  // with the CPU decodes.
  void decodeOnGpu() {
    const size_t numFrames = batch_.size();
    std::vector<size_t> inOffsets(numFrames);
    std::vector<size_t> outOffsets(numFrames);
    size_t inBytes = 0;
    size_t outBytes = 0;
    int64_t decodedBytes = 0;
    for (size_t i = 0; i < numFrames; ++i) {
      inOffsets[i] = inBytes;
      inBytes += (batch_[i].compressed.size() + 15) & ~size_t{15};
      outOffsets[i] = outBytes;
      outBytes += (batch_[i].decoded.size() + 15) & ~size_t{15};
      decodedBytes += static_cast<int64_t>(batch_[i].decoded.size());
    }
    void* in = nullptr;
    void* out = nullptr;
    checkCuda(cudaMalloc(&in, std::max<size_t>(inBytes, 1)), "cudaMalloc");
    checkCuda(cudaMalloc(&out, std::max<size_t>(outBytes, 1)), "cudaMalloc");
    auto* const inDevice = static_cast<std::byte*>(in);
    auto* const outDevice = static_cast<std::byte*>(out);
    std::vector<GpuFrame> gpuFrames(numFrames);
    for (size_t i = 0; i < numFrames; ++i) {
      checkCuda(
          cudaMemcpy(
              inDevice + inOffsets[i],
              batch_[i].compressed.data(),
              batch_[i].compressed.size(),
              cudaMemcpyHostToDevice),
          "upload");
      gpuFrames[i] = {
          .src_d = inDevice + inOffsets[i],
          .src_h = FLAGS_device_only ? nullptr : batch_[i].compressed.data(),
          .srcSize = batch_[i].compressed.size(),
          .dst_d = outDevice + outOffsets[i],
          .dstCapacity = batch_[i].decoded.size(),
      };
    }
    std::vector<size_t> sizes(numFrames);
    ++totals_.batches;
    try {
      checkCuda(cudaMemset(outDevice, 0xEE, outBytes), "clear");
      auto start = Clock::now();
      decode(gpuFrames, sizes);
      totals_.firstCallSeconds += secondsSince(start);
      double best = 1e30;
      for (int repeat = 0; repeat < FLAGS_repeats; ++repeat) {
        start = Clock::now();
        decode(gpuFrames, sizes);
        best = std::min(best, secondsSince(start));
      }
      if (FLAGS_repeats > 0) {
        totals_.gpuSeconds += best;
        std::cout << fmt::format(
                         "batch {}: {} frames, {} bytes decoded, {:.4f} s, "
                         "{:.2f} GB/s",
                         totals_.batches - 1,
                         numFrames,
                         decodedBytes,
                         best,
                         gbPerSecond(decodedBytes, best))
                  << std::endl;
      }
      if (FLAGS_profile) {
        ScopedEnv timing("OPENZL_GPU_GRAPH_TIMING", "1");
        ScopedEnv timingFile(
            "OPENZL_GPU_GRAPH_TIMING_FILE", FLAGS_profile_file);
        decode(gpuFrames, sizes);
      }
      compare(gpuFrames, sizes);
    } catch (const std::exception& e) {
      ++totals_.failedBatches;
      std::cerr << "GPU batch of " << numFrames
                << " frames failed: " << e.what() << std::endl;
    }
    checkCuda(cudaFree(in), "free");
    checkCuda(cudaFree(out), "free");
  }

  void decode(std::vector<GpuFrame>& gpuFrames, std::vector<size_t>& sizes) {
    decompressor_->decompress(gpuFrames, sizes, stream_);
    checkCuda(cudaStreamSynchronize(stream_), "decode");
  }

  void compare(
      const std::vector<GpuFrame>& gpuFrames,
      const std::vector<size_t>& sizes) {
    std::string decoded;
    for (size_t i = 0; i < batch_.size(); ++i) {
      decoded.resize(batch_[i].decoded.size());
      checkCuda(
          cudaMemcpy(
              decoded.data(),
              gpuFrames[i].dst_d,
              decoded.size(),
              cudaMemcpyDeviceToHost),
          "download");
      if (sizes[i] == batch_[i].decoded.size() &&
          decoded == batch_[i].decoded) {
        ++totals_.matches;
      } else {
        ++totals_.mismatches;
      }
    }
  }

  ZL_DCtx* const dctx_;
  cudaStream_t stream_{nullptr};
  std::unique_ptr<GpuDecompressor> decompressor_;
  FramesWriter writer_{FLAGS_write_frames};
  std::vector<Frame> batch_;
  int64_t batchBytes_{0};
  Totals totals_;
};

// The Nimble files named by @p argument: the file, or the *.nimble files
// under the directory, sorted.
std::vector<std::string> nimbleFiles(const std::string& argument) {
  if (!std::filesystem::is_directory(argument)) {
    return {argument};
  }
  std::vector<std::string> files;
  for (const auto& entry :
       std::filesystem::recursive_directory_iterator(argument)) {
    if (entry.is_regular_file() && entry.path().extension() == ".nimble") {
      files.push_back(entry.path().string());
    }
  }
  std::sort(files.begin(), files.end());
  return files;
}

} // namespace
} // namespace facebook::velox::openzl

int main(int argc, char** argv) {
  using namespace facebook::velox;
  namespace zl = facebook::velox::openzl;
  folly::Init init{&argc, &argv};
  memory::initializeMemoryManager(memory::MemoryManager::Options{});
  auto pool = memory::memoryManager()->addLeafPool();
  zl::Benchmark benchmark;
  if (!FLAGS_frames_file.empty()) {
    for (const auto& group : zl::readFrameGroups(FLAGS_frames_file)) {
      for (const auto& frame : group) {
        benchmark.addLeaf(frame);
      }
      benchmark.flush();
    }
  }
  for (int i = 1; i < argc; ++i) {
    for (const auto& file : zl::nimbleFiles(argv[i])) {
      benchmark.readNimbleFile(file, *pool);
    }
  }
  benchmark.flush();
  benchmark.printSummary();
  return 0;
}
