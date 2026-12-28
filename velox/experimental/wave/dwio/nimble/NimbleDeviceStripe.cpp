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

#include "velox/experimental/wave/dwio/nimble/NimbleDeviceStripe.h"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <span>

#include <cuda_runtime_api.h>
#include <fmt/format.h>
#include <gflags/gflags.h>

#include "velox/common/base/BitUtil.h"
#include "velox/common/base/Exceptions.h"
#include "velox/dwio/nimble/common/Types.h"
#include "velox/experimental/openzl/BatchCopy.h"
#include "velox/experimental/openzl/GpuDecompressor.h"
#include "velox/experimental/openzl/ZstdDecode.h"
#include "velox/experimental/wave/dwio/DeviceDecompression.h"
#include "velox/experimental/wave/dwio/nimble/NimbleExtract.h"

DEFINE_double(
    wave_nimble_compact_fraction,
    0.5,
    "When the compressed payloads of a Nimble stripe decompressed on the "
    "device are at least this fraction of the stripe, the other bytes are "
    "copied to a new buffer and the copy of the stripe is freed");

namespace facebook::velox::wave {

namespace {

using nimble_extract::ExtractCounts;
using nimble_extract::ExtractedNode;
using nimble_extract::ExtractedPayload;
using nimble_extract::ExtractError;
using nimble_extract::ExtractStream;

static_assert(
    static_cast<uint8_t>(nimble::CompressionType::Zstd) == 1 &&
    static_cast<uint8_t>(nimble::CompressionType::MetaInternal) == 2 &&
    static_cast<uint8_t>(nimble::CompressionType::OpenZL) == 4);

// Alignment of the decompressed payloads and of the streams in a compacted
// buffer.
constexpr int64_t kAlignment = 16;

// The Nimble walk state of a thread: the counts of the walk and the room for
// its results, which grows when they do not fit.
struct NimbleWalkState {
  NimbleWalkState() {
    checkCuda(
        cudaMalloc(
            reinterpret_cast<void**>(&countsDevice), sizeof(ExtractCounts)),
        "cudaMalloc");
    counts.ensure(sizeof(ExtractCounts));
  }

  ~NimbleWalkState() {
    cudaFree(countsDevice);
  }

  NimbleWalkState(const NimbleWalkState&) = delete;
  NimbleWalkState& operator=(const NimbleWalkState&) = delete;
  NimbleWalkState(NimbleWalkState&&) = delete;
  NimbleWalkState& operator=(NimbleWalkState&&) = delete;

  ExtractCounts* countsDevice{nullptr};
  // The counts for the host.
  MappedBuffer counts;
  int32_t maxPayloads{1'024};
  int32_t maxHeaderBytes{16 << 10};
  int32_t maxNodes{4'096};
};

NimbleWalkState& nimbleWalkState() {
  thread_local std::unique_ptr<NimbleWalkState> state =
      std::make_unique<NimbleWalkState>();
  return *state;
}

// What the walk returns.
struct Extraction {
  std::vector<ExtractedPayload> payloads;
  std::vector<ExtractedNode> nodes;
  // The copied OpenZL headers, in the mapped buffer of the thread.
  const char* headers{nullptr};
};

// Throws for a stream that the device cannot decode.
void checkWalk(ExtractError error, uint8_t encoding, int32_t stream) {
  switch (error) {
    case ExtractError::kNone:
      return;
    case ExtractError::kChunkCompression:
      VELOX_NYI("Compressed Nimble chunks are not supported on GPU");
    case ExtractError::kCodec:
      VELOX_NYI(
          "Nimble compression not decompressible on GPU: {}",
          nimble::toString(static_cast<nimble::CompressionType>(encoding)));
    case ExtractError::kUnknownEncoding:
      VELOX_NYI(
          "Nimble encoding not supported on GPU: {}",
          static_cast<int32_t>(encoding));
    case ExtractError::kCorrupt:
      VELOX_USER_FAIL("Corrupt Nimble stream: {}", stream);
    case ExtractError::kFrame:
      VELOX_USER_FAIL(
          "OpenZL frame without a decompressed size or corrupt in stream: {}",
          stream);
    case ExtractError::kTooDeep:
      VELOX_NYI("Nimble encodings nested too deep for GPU");
  }
  VELOX_UNREACHABLE();
}

// Walks the streams of the stripe at 'stripe' on the device and waits for the
// results. Reruns with more space if the results did not fit. Throws if a
// stream cannot be decoded on the device.
Extraction walkStreams(
    DeviceThreadContext& context,
    NimbleWalkState& state,
    const char* stripe,
    const std::vector<DeviceStripeInput>& inputs,
    DeviceStripeStats& stats) {
  const auto numStreams = static_cast<int32_t>(inputs.size());
  for (;;) {
    const size_t streamsBytes = sizeof(ExtractStream) * numStreams;
    const size_t errorsOffset = streamsBytes;
    const size_t errorEncodingsOffset = errorsOffset + numStreams;
    const size_t payloadsOffset =
        bits::roundUp(errorEncodingsOffset + numStreams, sizeof(int64_t));
    const size_t nodesOffset =
        payloadsOffset + sizeof(ExtractedPayload) * state.maxPayloads;
    const size_t headersOffset =
        nodesOffset + sizeof(ExtractedNode) * state.maxNodes;
    context.walk.ensure(headersOffset + state.maxHeaderBytes);
    auto* streams = context.walk.host<ExtractStream>(0);
    for (auto i = 0; i < numStreams; ++i) {
      streams[i] = {inputs[i].offset, inputs[i].size};
    }
    nimble_extract::ExtractParams params;
    params.stripe = stripe;
    params.streams = context.walk.device<ExtractStream>(0);
    params.numStreams = numStreams;
    params.shapeTable = context.decompressor.shapeTable(context.stream);
    params.payloads = context.walk.device<ExtractedPayload>(payloadsOffset);
    params.maxPayloads = state.maxPayloads;
    params.headers = context.walk.device(headersOffset);
    params.maxHeaderBytes = state.maxHeaderBytes;
    params.nodes = context.walk.device<ExtractedNode>(nodesOffset);
    params.maxNodes = state.maxNodes;
    params.errors = context.walk.device<uint8_t>(errorsOffset);
    params.errorEncodings = context.walk.device<uint8_t>(errorEncodingsOffset);
    params.counts = state.countsDevice;
    checkCuda(
        cudaMemsetAsync(
            state.countsDevice, 0, sizeof(ExtractCounts), context.stream),
        "cudaMemsetAsync");
    nimble_extract::launchExtract(params, context.stream);
    auto* counts = state.counts.host<ExtractCounts>(0);
    checkCuda(
        cudaMemcpyAsync(
            counts,
            state.countsDevice,
            sizeof(ExtractCounts),
            cudaMemcpyDeviceToHost,
            context.stream),
        "cudaMemcpyAsync");
    checkCuda(cudaEventRecord(context.walked, context.stream), "record");
    checkCuda(cudaStreamSynchronize(context.stream), "cudaStreamSynchronize");
    const auto* errors = context.walk.host<uint8_t>(errorsOffset);
    const auto* errorEncodings =
        context.walk.host<uint8_t>(errorEncodingsOffset);
    for (auto i = 0; i < numStreams; ++i) {
      checkWalk(static_cast<ExtractError>(errors[i]), errorEncodings[i], i);
    }
    if (counts->numPayloads > state.maxPayloads ||
        counts->numHeaderBytes > state.maxHeaderBytes ||
        counts->numNodes > state.maxNodes) {
      state.maxPayloads = std::max(
          state.maxPayloads, counts->numPayloads + counts->numPayloads / 4);
      state.maxHeaderBytes = std::max(
          state.maxHeaderBytes,
          counts->numHeaderBytes + counts->numHeaderBytes / 4);
      state.maxNodes =
          std::max(state.maxNodes, counts->numNodes + counts->numNodes / 4);
      ++stats.numRetries;
      continue;
    }
    Extraction result;
    const auto* payloads = context.walk.host<ExtractedPayload>(payloadsOffset);
    result.payloads.assign(payloads, payloads + counts->numPayloads);
    const auto* nodes = context.walk.host<ExtractedNode>(nodesOffset);
    result.nodes.assign(nodes, nodes + counts->numNodes);
    result.headers = context.walk.host(headersOffset);
    return result;
  }
}

// True if 'extra' of a node with 'encoding' is the index of a node.
bool extraIsNode(uint8_t encoding) {
  const auto kind = static_cast<WaveEncoding>(encoding);
  return kind == WaveEncoding::kDelta ||
      kind == WaveEncoding::kBlockBitPacking ||
      kind == WaveEncoding::kBlockBitPackingV2;
}

// Makes the trees of the streams of 'inputs' from the nodes of their chunks,
// each chunk's nodes after those of the chunks before it.
std::vector<std::shared_ptr<const EncodedStream>> makeTrees(
    const std::vector<ExtractedNode>& records,
    const std::vector<DeviceStripeInput>& inputs) {
  std::vector<std::vector<std::vector<EncodingNode>>> chunks(inputs.size());
  for (const auto& record : records) {
    VELOX_CHECK_LT(record.stream, chunks.size());
    auto& streamChunks = chunks[record.stream];
    if (streamChunks.size() <= record.chunk) {
      streamChunks.resize(record.chunk + 1);
    }
    auto& nodes = streamChunks[record.chunk];
    if (nodes.size() <= record.index) {
      nodes.resize(record.index + 1);
    }
    nodes[record.index] = record.node;
  }
  std::vector<std::shared_ptr<const EncodedStream>> trees(inputs.size());
  for (auto i = 0; i < inputs.size(); ++i) {
    auto tree = std::make_shared<EncodedStream>();
    tree->streamSize = inputs[i].size;
    for (const auto& nodes : chunks[i]) {
      VELOX_CHECK(!nodes.empty(), "A Nimble chunk without nodes");
      const auto base = static_cast<int32_t>(tree->nodes.size());
      for (auto node : nodes) {
        for (auto& child : node.children) {
          if (child >= 0) {
            child += base;
          }
        }
        if (extraIsNode(node.encoding) && node.extra >= 0) {
          node.extra += base;
        }
        tree->nodes.push_back(node);
      }
      tree->chunks.push_back(
          ChunkDesc{.firstRow = 0, .root = base, .shape = 0, .padding = 0});
    }
    trees[i] = std::move(tree);
  }
  return trees;
}

// Teaches the decompressor the shapes of the OpenZL payloads whose headers the
// walk copied out.
void learnShapes(
    DeviceThreadContext& context,
    const Extraction& extraction,
    DeviceStripeStats& stats) {
  std::vector<std::span<const uint8_t>> headers;
  for (const auto& payload : extraction.payloads) {
    if (payload.headerOffset < 0) {
      continue;
    }
    headers.emplace_back(
        reinterpret_cast<const uint8_t*>(
            extraction.headers + payload.headerOffset),
        payload.headerSize);
  }
  if (!headers.empty()) {
    stats.numNewShapes += static_cast<int64_t>(headers.size());
    context.decompressor.learnShapes(headers);
  }
}

// The compressed payloads of a stream and where they decompress to, relative
// to the start of the decompressed buffer.
struct StreamPayloads {
  std::vector<ExtractedPayload> compressed;
  std::vector<int64_t> destinations;
};

// Appends to 'ranges' the ranges of a stream of 'size' bytes with
// 'payloads': the compressed payloads at their destinations under
// 'decompressed' and the bytes between them at 'raw(offset)'.
template <typename RawAddress>
void addRanges(
    const StreamPayloads& payloads,
    int64_t size,
    const char* decompressed,
    RawAddress raw,
    std::vector<DeviceRange>& ranges) {
  int64_t position = 0;
  for (auto i = 0; i < payloads.compressed.size(); ++i) {
    const auto& payload = payloads.compressed[i];
    if (payload.offset > position) {
      ranges.push_back(
          {position, payload.offset - position, raw(position), false});
    }
    ranges.push_back(
        {payload.offset,
         payload.size,
         decompressed + payloads.destinations[i],
         true});
    position = payload.offset + payload.size;
  }
  if (position < size) {
    ranges.push_back({position, size - position, raw(position), false});
  }
}

// Returns the range of a stream of 'size' bytes that is at 'device' as in the
// file.
std::shared_ptr<const std::vector<DeviceRange>> rawRanges(
    int64_t size,
    const char* device) {
  return std::make_shared<const std::vector<DeviceRange>>(
      std::vector<DeviceRange>{{0, size, device, false}});
}

} // namespace

void DeviceStripeStats::clear() {
  for (auto* counter : {&numStripes,        &numUncompressed,
                        &numKeepCopy,       &numCompact,
                        &numStreams,        &numZstdPayloads,
                        &numOpenZlPayloads, &numUncompressedPayloads,
                        &numStoredPayloads, &numCpuOpenZlPayloads,
                        &numNodes,          &numNewShapes,
                        &numRetries,        &stripeBytes,
                        &compressedBytes,   &decompressedBytes,
                        &extractMicros,     &copyMicros,
                        &walkMicros,        &syncMicros,
                        &decompressMicros}) {
    *counter = 0;
  }
}

std::string DeviceStripeStats::toString() const {
  return fmt::format(
      "stripes {} (uncompressed {}, keep copy {}, compact {}), streams {}, "
      "nodes {}, payloads zstd {} openzl {} (on CPU {}) uncompressed {} stored {}, new "
      "shapes {}, "
      "retries {}, bytes stripe {} compressed {} decompressed {}, us extract "
      "{} (copy {} walk {} sync {}) decompress {}",
      numStripes.load(),
      numUncompressed.load(),
      numKeepCopy.load(),
      numCompact.load(),
      numStreams.load(),
      numNodes.load(),
      numZstdPayloads.load(),
      numOpenZlPayloads.load(),
      numCpuOpenZlPayloads.load(),
      numUncompressedPayloads.load(),
      numStoredPayloads.load(),
      numNewShapes.load(),
      numRetries.load(),
      stripeBytes.load(),
      compressedBytes.load(),
      decompressedBytes.load(),
      extractMicros.load(),
      copyMicros.load(),
      walkMicros.load(),
      syncMicros.load(),
      decompressMicros.load());
}

DeviceStripeStats& deviceStripeStats() {
  static DeviceStripeStats stats;
  return stats;
}

DeviceStripe decompressStripeOnDevice(
    WaveBufferPtr pinned,
    int64_t pinnedSize,
    const std::vector<DeviceStripeInput>& inputs) {
  auto& context = deviceThreadContext();
  auto& stats = deviceStripeStats();
  const auto numStreams = static_cast<int32_t>(inputs.size());
  ++stats.numStripes;
  stats.numStreams += numStreams;
  stats.stripeBytes += pinnedSize;

  DeviceStripe result;
  result.streams.resize(numStreams);
  for (auto i = 0; i < numStreams; ++i) {
    result.streams[i].offset = inputs[i].offset;
  }
  auto copy = deviceStripeArena().allocate<char>(pinnedSize);
  char* copyDevice = copy->as<char>();
  std::vector<WaveBufferPtr> temporaries;
  const StreamUnwindGuard guard{context.stream};
  const auto extractStart = std::chrono::steady_clock::now();
  checkCuda(cudaEventRecord(context.started, context.stream), "record");
  checkCuda(
      cudaMemcpyAsync(
          copyDevice,
          pinned->as<char>(),
          pinnedSize,
          cudaMemcpyHostToDevice,
          context.stream),
      "cudaMemcpyAsync");
  checkCuda(cudaEventRecord(context.copied, context.stream), "record");
  const auto extraction =
      walkStreams(context, nimbleWalkState(), copyDevice, inputs, stats);
  // The walk waited for the copy. The host plans from what the walk returned.
  pinned.reset();
  const auto trees = makeTrees(extraction.nodes, inputs);
  stats.numNodes += static_cast<int64_t>(extraction.nodes.size());
  for (auto i = 0; i < numStreams; ++i) {
    result.streams[i].tree = trees[i];
  }
  const auto extractMicros = microsSince(extractStart);
  stats.extractMicros += extractMicros;
  float copyMillis = 0;
  float walkMillis = 0;
  checkCuda(
      cudaEventElapsedTime(&copyMillis, context.started, context.copied),
      "cudaEventElapsedTime");
  checkCuda(
      cudaEventElapsedTime(&walkMillis, context.copied, context.walked),
      "cudaEventElapsedTime");
  const auto copyMicros = static_cast<int64_t>(copyMillis * 1'000);
  const auto walkMicros = static_cast<int64_t>(walkMillis * 1'000);
  stats.copyMicros += copyMicros;
  stats.walkMicros += walkMicros;
  stats.syncMicros +=
      std::max<int64_t>(0, extractMicros - copyMicros - walkMicros);

  const auto decompressStart = std::chrono::steady_clock::now();
  learnShapes(context, extraction, stats);
  std::vector<StreamPayloads> payloads(numStreams);
  for (const auto& payload : extraction.payloads) {
    if (payload.compression == 0) {
      ++stats.numUncompressedPayloads;
      continue;
    }
    payloads[payload.stream].compressed.push_back(payload);
  }
  int64_t compressedBytes = 0;
  int64_t decompressedBytes = 0;
  for (auto i = 0; i < numStreams; ++i) {
    auto& stream = payloads[i];
    std::sort(
        stream.compressed.begin(),
        stream.compressed.end(),
        [](const auto& lhs, const auto& rhs) {
          return lhs.offset < rhs.offset;
        });
    for (const auto& payload : stream.compressed) {
      compressedBytes += payload.size;
      stream.destinations.push_back(decompressedBytes);
      decompressedBytes += static_cast<int64_t>(bits::roundUp(
          payload.decompressedSize + HostStripe::kStreamPadding, kAlignment));
    }
  }
  if (compressedBytes == 0) {
    ++stats.numUncompressed;
    for (auto i = 0; i < numStreams; ++i) {
      result.streams[i].ranges =
          rawRanges(inputs[i].size, copyDevice + inputs[i].offset);
    }
    result.policy = DeviceStripePolicy::kUncompressed;
    result.buffer = std::move(copy);
    return result;
  }
  stats.compressedBytes += compressedBytes;
  stats.decompressedBytes += decompressedBytes;

  result.decompressed = deviceStripeArena().allocate<char>(decompressedBytes);
  char* decompressed = result.decompressed->as<char>();
  std::vector<openzl::BatchCopyPiece> pieces;
  std::vector<openzl::GpuFrame> openzlFrames;
  std::vector<int64_t> openzlSizes;
  std::vector<openzl::ZstdFrame> zstdFrames;
  for (auto i = 0; i < numStreams; ++i) {
    const auto& stream = payloads[i];
    for (auto j = 0; j < stream.compressed.size(); ++j) {
      const auto& payload = stream.compressed[j];
      const int64_t source = inputs[i].offset + payload.offset;
      char* destination = decompressed + stream.destinations[j];
      if (payload.compression == nimble_extract::kMetaInternalStored) {
        addCopy(destination, copyDevice + source + 1, payload.size - 1, pieces);
        ++stats.numStoredPayloads;
        continue;
      }
      if (payload.compression ==
          static_cast<uint8_t>(nimble::CompressionType::OpenZL)) {
        openzlFrames.push_back(
            {copyDevice + source,
             nullptr,
             static_cast<size_t>(payload.size - payload.trailerSize),
             destination,
             static_cast<size_t>(payload.decompressedSize)});
        openzlSizes.push_back(payload.decompressedSize);
      } else {
        // A Zstd payload starts with Nimble's uint32 decompressed size. A
        // MetaInternal payload left after the walk is a bare zstd frame.
        const int64_t prefix = payload.compression ==
                static_cast<uint8_t>(nimble::CompressionType::Zstd)
            ? 4
            : 0;
        zstdFrames.push_back(
            {reinterpret_cast<const uint8_t*>(copyDevice + source + prefix),
             static_cast<size_t>(payload.size - prefix),
             reinterpret_cast<uint8_t*>(destination),
             static_cast<size_t>(payload.decompressedSize),
             false});
      }
    }
  }
  stats.numOpenZlPayloads += static_cast<int64_t>(openzlFrames.size());
  stats.numZstdPayloads += static_cast<int64_t>(zstdFrames.size());
  const bool compact = static_cast<double>(compressedBytes) >=
      FLAGS_wave_nimble_compact_fraction * static_cast<double>(pinnedSize);
  if (compact) {
    // The bytes outside the compressed payloads go to a new buffer, each
    // stream followed by padding.
    std::vector<int64_t> starts(numStreams);
    int64_t compactBytes = 0;
    for (auto i = 0; i < numStreams; ++i) {
      starts[i] = compactBytes;
      int64_t rawBytes = inputs[i].size;
      for (const auto& payload : payloads[i].compressed) {
        rawBytes -= payload.size;
      }
      compactBytes += static_cast<int64_t>(
          bits::roundUp(rawBytes + HostStripe::kStreamPadding, kAlignment));
    }
    result.buffer = deviceStripeArena().allocate<char>(compactBytes);
    char* target = result.buffer->as<char>();
    checkCuda(
        cudaMemsetAsync(target, 0, compactBytes, context.stream),
        "cudaMemsetAsync");
    for (auto i = 0; i < numStreams; ++i) {
      const char* source = copyDevice + inputs[i].offset;
      char* streamTarget = target + starts[i];
      result.streams[i].offset = starts[i];
      if (payloads[i].compressed.empty()) {
        addCopy(streamTarget, source, inputs[i].size, pieces);
        result.streams[i].ranges = rawRanges(inputs[i].size, streamTarget);
        continue;
      }
      // The raw ranges are placed one after the other.
      auto ranges = std::make_shared<std::vector<DeviceRange>>();
      addRanges(
          payloads[i],
          inputs[i].size,
          decompressed,
          [](int64_t /*offset*/) -> const char* { return nullptr; },
          *ranges);
      int64_t rawPosition = 0;
      for (auto& range : *ranges) {
        if (range.compressed) {
          continue;
        }
        range.device = streamTarget + rawPosition;
        addCopy(
            streamTarget + rawPosition,
            source + range.streamOffset,
            range.size,
            pieces);
        rawPosition += range.size;
      }
      result.streams[i].ranges = std::move(ranges);
    }
    result.policy = DeviceStripePolicy::kCompact;
    ++stats.numCompact;
  } else {
    for (auto i = 0; i < numStreams; ++i) {
      const char* source = copyDevice + inputs[i].offset;
      if (payloads[i].compressed.empty()) {
        result.streams[i].ranges = rawRanges(inputs[i].size, source);
        continue;
      }
      auto ranges = std::make_shared<std::vector<DeviceRange>>();
      addRanges(
          payloads[i],
          inputs[i].size,
          decompressed,
          [&](int64_t offset) { return source + offset; },
          *ranges);
      result.streams[i].ranges = std::move(ranges);
    }
    result.buffer = copy;
    result.policy = DeviceStripePolicy::kKeepCopy;
    ++stats.numKeepCopy;
  }

  // Sized once: the device reads the descriptors until the stream is
  // synchronized.
  const size_t zstdBytes = zstdDescriptorBytes(zstdFrames.size());
  context.descriptors.ensure(
      zstdBytes + sizeof(openzl::BatchCopyPiece) * pieces.size());
  batchCopy(context, pieces, zstdBytes);
  const auto* zstdStatuses = decodeZstd(context, zstdFrames, temporaries);
  // The decompressor plans on the device, so the stripe waits for the device
  // once, here, for the zstd payloads, the OpenZL payloads and the
  // compaction.
  const auto cpuFrames = context.decompressor.stats().cpuFrames;
  context.decompressor.decompressAsync(openzlFrames, context.stream);
  checkCuda(cudaStreamSynchronize(context.stream), "cudaStreamSynchronize");
  std::vector<size_t> sizes(openzlFrames.size());
  context.decompressor.finish(sizes, context.stream);
  stats.numCpuOpenZlPayloads +=
      static_cast<int64_t>(context.decompressor.stats().cpuFrames - cpuFrames);
  for (auto i = 0; i < sizes.size(); ++i) {
    VELOX_CHECK_EQ(
        sizes[i], openzlSizes[i], "OpenZL payload decompressed to wrong size");
  }
  for (auto i = 0; i < zstdFrames.size(); ++i) {
    VELOX_CHECK_EQ(
        static_cast<int32_t>(zstdStatuses[i]),
        static_cast<int32_t>(openzl::ZstdFrameStatus::kOk),
        "Corrupt zstd payload");
  }
  stats.decompressMicros += microsSince(decompressStart);
  return result;
}

} // namespace facebook::velox::wave
