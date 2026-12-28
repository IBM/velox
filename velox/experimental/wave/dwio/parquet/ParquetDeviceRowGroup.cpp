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

#include "velox/experimental/wave/dwio/parquet/ParquetDeviceRowGroup.h"

#include <algorithm>
#include <chrono>

#include <fmt/format.h>
#include <gflags/gflags.h>

#include "velox/common/base/BitUtil.h"
#include "velox/experimental/wave/dwio/HostStripe.h"

DEFINE_double(
    wave_parquet_compact_fraction,
    0.5,
    "When the compressed column chunks of a Parquet row group prepared on the "
    "device are at least this fraction of the row group, the uncompressed "
    "chunks are copied next to the decompressed pages and the copy of the row "
    "group is freed");

namespace facebook::velox::wave {

namespace {

using parquet_pages::PageCheck;
using parquet_pages::PageCheckFlags;
using parquet_pages::PageCheckResult;
using parquet_pages::PageError;
using parquet_pages::PageRecord;
using parquet_pages::PageType;
using parquet_pages::WalkChunk;
using parquet_pages::WalkResult;

// Alignment of the streams in the decompressed buffer.
constexpr int64_t kAlignment = 16;

// Bytes after each decompressed part. Bit unpacking may read a few bytes past
// the end.
constexpr int64_t kPartPadding = 8;

// Throws for a page that the walk or the check of 'input' found invalid.
[[noreturn]] void failPage(PageError error, const DeviceChunkInput& input) {
  const auto& name = input.column->type->name_;
  switch (error) {
    case PageError::kBadHeader:
      VELOX_USER_FAIL("Invalid Parquet page header in column: {}", name);
    case PageError::kBadPageSize:
      VELOX_USER_FAIL("Invalid Parquet page size in column: {}", name);
    case PageError::kBadLevels:
      VELOX_USER_FAIL(
          "Truncated or invalid Parquet levels in column: {}", name);
    case PageError::kBadValues:
      VELOX_USER_FAIL(
          "Truncated or invalid Parquet values in column: {}", name);
    case PageError::kOk:
      break;
  }
  VELOX_UNREACHABLE();
}

// The page records of each chunk.
struct Walk {
  std::vector<std::vector<PageRecord>> records;
};

// Walks the page headers of the chunks of the row group at 'rowGroup' on the
// device and waits for the results. Reruns with more room for the chunks
// whose records did not fit. Throws if a page header is invalid.
Walk walkPages(
    DeviceThreadContext& context,
    const char* rowGroup,
    const std::vector<DeviceChunkInput>& inputs,
    ParquetDeviceStats& stats) {
  const auto numChunks = static_cast<int32_t>(inputs.size());
  std::vector<int32_t> maxRecords(numChunks);
  for (auto i = 0; i < numChunks; ++i) {
    // A guess of 64KB per page. Pages are usually larger.
    maxRecords[i] = static_cast<int32_t>(8 + inputs[i].size / (64 << 10));
  }
  for (;;) {
    const size_t resultsOffset =
        bits::roundUp(sizeof(WalkChunk) * numChunks, sizeof(int64_t));
    const size_t recordsOffset = bits::roundUp(
        resultsOffset + sizeof(WalkResult) * numChunks, sizeof(int64_t));
    int64_t numRecords = 0;
    for (const auto max : maxRecords) {
      numRecords += max;
    }
    context.walk.ensure(recordsOffset + sizeof(PageRecord) * numRecords);
    auto* chunks = context.walk.host<WalkChunk>(0);
    int32_t firstRecord = 0;
    for (auto i = 0; i < numChunks; ++i) {
      chunks[i] = {
          reinterpret_cast<const uint8_t*>(rowGroup + inputs[i].offset),
          inputs[i].size,
          inputs[i].numEntries,
          firstRecord,
          maxRecords[i]};
      firstRecord += maxRecords[i];
    }
    parquet_pages::launchWalk(
        context.walk.device<WalkChunk>(0),
        numChunks,
        context.walk.device<PageRecord>(recordsOffset),
        context.walk.device<WalkResult>(resultsOffset),
        context.stream);
    checkCuda(cudaEventRecord(context.walked, context.stream), "record");
    checkCuda(cudaStreamSynchronize(context.stream), "cudaStreamSynchronize");
    const auto* results = context.walk.host<WalkResult>(resultsOffset);
    bool retry = false;
    for (auto i = 0; i < numChunks; ++i) {
      if (results[i].error != static_cast<int32_t>(PageError::kOk)) {
        failPage(static_cast<PageError>(results[i].error), inputs[i]);
      }
      if (results[i].numRecords > maxRecords[i]) {
        maxRecords[i] = results[i].numRecords;
        retry = true;
      }
    }
    if (retry) {
      ++stats.numRetries;
      continue;
    }
    Walk walk;
    walk.records.resize(numChunks);
    const auto* records = context.walk.host<PageRecord>(recordsOffset);
    for (auto i = 0; i < numChunks; ++i) {
      const auto* first = records + chunks[i].firstRecord;
      walk.records[i].assign(first, first + results[i].numRecords);
    }
    return walk;
  }
}

// A decompression or a copy that makes part of the stream of a chunk. Offsets
// are from the start of the chunk and from the start of the stream.
struct PartSource {
  bool decompress;
  int64_t source;
  int64_t sourceSize;
  int64_t destination;
  int64_t size;
};

// Lays out the pages of chunks in the decompressed buffer: each compressed
// page body decompressed and each uncompressed part of a page copied, one
// after the other.
class StreamLayout {
 public:
  // Returns the offset of 'size' bytes made from 'sourceSize' bytes at
  // 'source' in the chunk.
  int64_t
  add(bool decompress, int64_t source, int64_t sourceSize, int64_t size) {
    const auto destination = position_;
    position_ =
        static_cast<int64_t>(bits::roundUp(position_ + size + kPartPadding, 8));
    if (size > 0) {
      parts_.push_back({decompress, source, sourceSize, destination, size});
    }
    return destination;
  }

  int64_t size() const {
    return position_;
  }

  const std::vector<PartSource>& parts() const {
    return parts_;
  }

 private:
  int64_t position_{0};
  std::vector<PartSource> parts_;
};

// Returns true if [begin, begin + size) is inside [0, end).
bool inside(int64_t begin, int64_t size, int64_t end) {
  return begin >= 0 && size >= 0 && begin + size <= end;
}

// Lays out the page with 'record' of the chunk of 'input'. If 'layout' is
// set, the chunk is compressed and its stream is made by 'layout'. Otherwise
// the stream is the chunk as read. Returns false if the page does not fit in
// the chunk.
bool layOutPage(
    const DeviceChunkInput& input,
    const PageRecord& record,
    StreamLayout* layout,
    ParquetPage& page) {
  page.header = record;
  const auto type = static_cast<PageType>(record.type);
  const int64_t body = record.bodyOffset;
  const int64_t bodyEnd = body + record.compressedSize;
  if (type == PageType::kIndex ||
      (type == PageType::kDictionary && !input.readValues)) {
    return true;
  }
  if (record.uncompressedSize < 0) {
    return false;
  }
  if (type == PageType::kDictionary || type == PageType::kData) {
    if (layout != nullptr) {
      page.valuesOffset = layout->add(
          true, body, record.compressedSize, record.uncompressedSize);
    } else {
      page.valuesOffset = body;
      if (!inside(body, record.uncompressedSize, bodyEnd)) {
        return false;
      }
    }
    page.pageEnd = page.valuesOffset + record.uncompressedSize;
    if (type == PageType::kData) {
      page.repetitionBegin = page.valuesOffset;
      page.repetitionEnd = page.pageEnd;
      page.definitionBegin = page.valuesOffset;
      page.definitionEnd = page.pageEnd;
      page.levelsInBody = input.column->type->maxDefine_ > 0;
    }
    return true;
  }
  const int64_t levelBytes =
      static_cast<int64_t>(record.repetitionBytes) + record.definitionBytes;
  const int64_t valuesSize = record.uncompressedSize - levelBytes;
  if (record.repetitionBytes < 0 || record.definitionBytes < 0 ||
      levelBytes > record.compressedSize || valuesSize < 0) {
    return false;
  }
  const int64_t levels = layout != nullptr
      ? layout->add(false, body, levelBytes, levelBytes)
      : body;
  page.repetitionBegin = levels;
  page.repetitionEnd = levels + record.repetitionBytes;
  page.definitionBegin = page.repetitionEnd;
  page.definitionEnd = page.definitionBegin + record.definitionBytes;
  page.valuesOffset = 0;
  if (input.readValues) {
    const int64_t valuesSource = body + levelBytes;
    const int64_t valuesSourceSize = record.compressedSize - levelBytes;
    if (layout == nullptr) {
      page.valuesOffset = valuesSource;
      if (!inside(valuesSource, valuesSize, bodyEnd)) {
        return false;
      }
    } else if (record.isCompressed) {
      page.valuesOffset =
          layout->add(true, valuesSource, valuesSourceSize, valuesSize);
    } else {
      if (valuesSize > valuesSourceSize) {
        return false;
      }
      page.valuesOffset =
          layout->add(false, valuesSource, valuesSize, valuesSize);
    }
  }
  page.pageEnd = page.valuesOffset + valuesSize;
  return true;
}

// True if the pages of 'input' need a check: all data pages, and the
// dictionary page if the values are read.
bool needsCheck(const DeviceChunkInput& input, const ParquetPage& page) {
  const auto type = static_cast<PageType>(page.header.type);
  return type == PageType::kData || type == PageType::kDataV2 ||
      (type == PageType::kDictionary && input.readValues);
}

// Sets the levels and the non-null count that the check found.
void applyCheck(const PageCheckResult& result, ParquetPage& page) {
  if (page.levelsInBody) {
    page.repetitionBegin = result.repetitionBegin;
    page.repetitionEnd = result.repetitionEnd;
    page.definitionBegin = result.definitionBegin;
    page.definitionEnd = result.definitionEnd;
    page.valuesOffset = result.valuesOffset;
    page.levelsInBody = false;
  }
  page.numNonNulls = result.numNonNulls;
}

} // namespace

void ParquetDeviceStats::clear() {
  for (auto* counter :
       {&numRowGroups,
        &numUncompressed,
        &numKeepCopy,
        &numCompact,
        &numChunks,
        &numPages,
        &numZstdPages,
        &numRetries,
        &rowGroupBytes,
        &compressedBytes,
        &decompressedBytes,
        &walkMicros,
        &decompressMicros}) {
    *counter = 0;
  }
}

std::string ParquetDeviceStats::toString() const {
  return fmt::format(
      "row groups {} (uncompressed {}, keep copy {}, compact {}), chunks {}, "
      "pages {} (zstd {}), "
      "retries {}, bytes row group {} compressed {} decompressed {}, us walk {} "
      "decompress {}",
      numRowGroups.load(),
      numUncompressed.load(),
      numKeepCopy.load(),
      numCompact.load(),
      numChunks.load(),
      numPages.load(),
      numZstdPages.load(),
      numRetries.load(),
      rowGroupBytes.load(),
      compressedBytes.load(),
      decompressedBytes.load(),
      walkMicros.load(),
      decompressMicros.load());
}

ParquetDeviceStats& parquetDeviceStats() {
  static ParquetDeviceStats stats;
  return stats;
}

ParquetDeviceRowGroup prepareRowGroupOnDevice(
    WaveBufferPtr pinned,
    int64_t pinnedSize,
    const std::vector<DeviceChunkInput>& inputs) {
  auto& stats = parquetDeviceStats();
  ++stats.numRowGroups;
  for (const auto& input : inputs) {
    if (input.codec != common::CompressionKind_NONE &&
        input.codec != common::CompressionKind_ZSTD) {
      VELOX_NYI(
          "Parquet compression not decompressible on GPU: {}",
          common::compressionKindToString(input.codec));
    }
  }
  const auto numChunks = static_cast<int32_t>(inputs.size());
  stats.numChunks += numChunks;
  stats.rowGroupBytes += pinnedSize;
  auto& context = deviceThreadContext();

  auto copy = deviceStripeArena().allocate<char>(pinnedSize);
  char* copyDevice = copy->as<char>();
  ParquetDeviceRowGroup result;
  std::vector<WaveBufferPtr> temporaries;
  const StreamUnwindGuard guard{context.stream};
  const auto walkStart = std::chrono::steady_clock::now();
  checkCuda(
      cudaMemcpyAsync(
          copyDevice,
          pinned->as<char>(),
          pinnedSize,
          cudaMemcpyHostToDevice,
          context.stream),
      "cudaMemcpyAsync");
  auto walk = walkPages(context, copyDevice, inputs, stats);
  stats.walkMicros += microsSince(walkStart);
  // The walk waited for the copy. The host lays out the pages from the
  // records.
  pinned.reset();

  const auto decompressStart = std::chrono::steady_clock::now();
  result.chunks.resize(numChunks);
  std::vector<StreamLayout> layouts(numChunks);
  int64_t compressedBytes = 0;
  for (auto i = 0; i < numChunks; ++i) {
    const auto& input = inputs[i];
    const bool compressed = input.codec != common::CompressionKind_NONE;
    auto& chunk = result.chunks[i];
    chunk.pages.resize(walk.records[i].size());
    stats.numPages += static_cast<int64_t>(walk.records[i].size());
    for (auto j = 0; j < walk.records[i].size(); ++j) {
      if (!layOutPage(
              input,
              walk.records[i][j],
              compressed ? &layouts[i] : nullptr,
              chunk.pages[j])) {
        failPage(PageError::kBadPageSize, input);
      }
    }
    if (compressed) {
      compressedBytes += input.size;
    }
  }

  const bool compact = compressedBytes > 0 &&
      static_cast<double>(compressedBytes) >=
          FLAGS_wave_parquet_compact_fraction * static_cast<double>(pinnedSize);
  // The streams in the decompressed buffer: the compressed chunks and, with
  // kCompact, the others.
  int64_t decompressedBytes = 0;
  for (auto i = 0; i < numChunks; ++i) {
    auto& chunk = result.chunks[i];
    const bool compressed = inputs[i].codec != common::CompressionKind_NONE;
    if (!compressed && !compact) {
      chunk.offset = inputs[i].offset;
      chunk.size = inputs[i].size;
      continue;
    }
    chunk.inDecompressed = true;
    chunk.offset = decompressedBytes;
    chunk.size = compressed ? layouts[i].size() : inputs[i].size;
    decompressedBytes += static_cast<int64_t>(
        bits::roundUp(chunk.size + HostStripe::kStreamPadding, kAlignment));
  }

  std::vector<openzl::ZstdFrame> frames;
  std::vector<openzl::BatchCopyPiece> pieces;
  char* decompressed = nullptr;
  if (decompressedBytes > 0) {
    result.decompressed = deviceStripeArena().allocate<char>(decompressedBytes);
    decompressed = result.decompressed->as<char>();
    checkCuda(
        cudaMemsetAsync(decompressed, 0, decompressedBytes, context.stream),
        "cudaMemsetAsync");
  }
  for (auto i = 0; i < numChunks; ++i) {
    const auto& chunk = result.chunks[i];
    if (!chunk.inDecompressed) {
      continue;
    }
    const char* source = copyDevice + inputs[i].offset;
    char* target = decompressed + chunk.offset;
    if (inputs[i].codec == common::CompressionKind_NONE) {
      addCopy(target, source, inputs[i].size, pieces);
      continue;
    }
    for (const auto& part : layouts[i].parts()) {
      if (!part.decompress) {
        addCopy(
            target + part.destination, source + part.source, part.size, pieces);
        continue;
      }
      frames.push_back(
          {reinterpret_cast<const uint8_t*>(source + part.source),
           static_cast<size_t>(part.sourceSize),
           reinterpret_cast<uint8_t*>(target + part.destination),
           static_cast<size_t>(part.size),
           false});
    }
  }
  stats.numZstdPages += static_cast<int64_t>(frames.size());
  if (compressedBytes > 0) {
    stats.compressedBytes += compressedBytes;
    stats.decompressedBytes += decompressedBytes;
  }

  // The checks run on the streams as the decoders see them.
  std::vector<PageCheck> checks;
  std::vector<std::pair<int32_t, int32_t>> checked;
  for (auto i = 0; i < numChunks; ++i) {
    const auto& chunk = result.chunks[i];
    const auto* base = reinterpret_cast<const uint8_t*>(
        (chunk.inDecompressed ? decompressed : copyDevice) + chunk.offset);
    for (auto j = 0; j < chunk.pages.size(); ++j) {
      const auto& page = chunk.pages[j];
      if (!needsCheck(inputs[i], page)) {
        continue;
      }
      checks.push_back(
          makePageCheck(*inputs[i].column, inputs[i].readValues, page, base));
      checked.emplace_back(i, j);
    }
  }

  // Sized once: the device reads the descriptors until the stream is
  // synchronized.
  const size_t zstdBytes = zstdDescriptorBytes(frames.size());
  context.descriptors.ensure(
      zstdBytes + sizeof(openzl::BatchCopyPiece) * pieces.size());
  const size_t checkResultsOffset =
      bits::roundUp(sizeof(PageCheck) * checks.size(), sizeof(int64_t));
  context.checks.ensure(
      checkResultsOffset + sizeof(PageCheckResult) * checks.size());
  batchCopy(context, pieces, zstdBytes);
  const auto* zstdStatuses = decodeZstd(context, frames, temporaries);
  if (!checks.empty()) {
    memcpy(
        context.checks.host(0),
        checks.data(),
        sizeof(PageCheck) * checks.size());
    parquet_pages::launchCheck(
        context.checks.device<PageCheck>(0),
        static_cast<int32_t>(checks.size()),
        context.checks.device<PageCheckResult>(checkResultsOffset),
        context.stream);
  }
  checkCuda(cudaStreamSynchronize(context.stream), "cudaStreamSynchronize");
  stats.decompressMicros += microsSince(decompressStart);
  for (auto i = 0; i < frames.size(); ++i) {
    if (zstdStatuses[i] != openzl::ZstdFrameStatus::kOk) {
      VELOX_USER_FAIL("Corrupt or unsupported zstd Parquet page");
    }
  }
  const auto* checkResults =
      context.checks.host<PageCheckResult>(checkResultsOffset);
  for (auto k = 0; k < checks.size(); ++k) {
    if (checkResults[k].error != static_cast<int32_t>(PageError::kOk)) {
      failPage(
          static_cast<PageError>(checkResults[k].error),
          inputs[checked[k].first]);
    }
    const auto [chunk, page] = checked[k];
    applyCheck(checkResults[k], result.chunks[chunk].pages[page]);
  }

  if (compressedBytes == 0) {
    result.policy = DeviceStripePolicy::kUncompressed;
    result.copy = std::move(copy);
    ++stats.numUncompressed;
  } else if (compact) {
    result.policy = DeviceStripePolicy::kCompact;
    ++stats.numCompact;
  } else {
    result.policy = DeviceStripePolicy::kKeepCopy;
    result.copy = std::move(copy);
    ++stats.numKeepCopy;
  }
  return result;
}

} // namespace facebook::velox::wave
