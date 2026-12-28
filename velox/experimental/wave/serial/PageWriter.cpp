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

#include "velox/experimental/wave/serial/PageWriter.h"

#include <folly/container/F14Map.h>

#include <utility>

#include "velox/common/base/BitUtil.h"
#include "velox/experimental/wave/serial/PageKernels.h"

namespace facebook::velox::wave {

namespace {

int32_t defaultMaxSegments(const PageWriterOptions& options) {
  if (options.maxSegments > 0) {
    return options.maxSegments;
  }
  return std::max(64, options.rowsPerPage / 4);
}

PageChunkPool& pool(const WaveBufferPtr& buffer) {
  return *buffer->as<PageChunkPool>();
}

// Retries of one append. Each places at least the first group of rejected
// rows of each destination on a new page or gives the page new chunks.
constexpr int32_t kMaxLaunches = 10'000;

// Returns true if appends to 'header' found the chunk pool empty. Makes the
// chunks they did not get claimable again.
bool releaseMissedChunks(PageHeader& header) {
  bool missed = false;
  for (int32_t chunk = 0; chunk < kMaxPageChunks; ++chunk) {
    if (header.chunkClaim[chunk] == 3) {
      header.chunkClaim[chunk] = 0;
      missed = true;
    }
  }
  return missed;
}

} // namespace

PageWriter::PageWriter(
    RowTypePtr type,
    int32_t numDestinations,
    PageWriterOptions options,
    GpuArena& arena)
    : options_(options),
      numDestinations_(numDestinations),
      arena_(arena),
      layout_(
          std::move(type),
          options.rowsPerPage,
          defaultMaxSegments(options)),
      openPages_(numDestinations),
      closedPages_(numDestinations) {
  VELOX_CHECK_GT(numDestinations_, 0);
  VELOX_CHECK_GT(options_.poolChunks, 0);
  VELOX_CHECK_GE(options_.chunkBytes, kPageStreamAlignment);
  pagePointers_ = arena_.allocate<PageHeader*>(numDestinations_);
  poolBuffer_ = arena_.allocateBytes(
      sizeof(PageChunkPool) + sizeof(char*) * options_.poolChunks);
  auto& chunkPool = pool(poolBuffer_);
  chunkPool.chunks = reinterpret_cast<char**>(&chunkPool + 1);
  chunkPool.numChunks = options_.poolChunks;
  chunkPool.chunkBytes = options_.chunkBytes;
  chunkPool.next = 0;
  for (int32_t i = 0; i < options_.poolChunks; ++i) {
    poolChunks_.push_back(arena_.allocateBytes(options_.chunkBytes));
    chunkPool.chunks[i] = poolChunks_.back()->as<char>();
  }
}

void PageWriter::openPage(int32_t destination, uint64_t minChunkBytes) {
  auto page = std::make_shared<SerializedPage>();
  page->fixed = arena_.allocateBytes(layout_.fixedBytes());
  auto& header = *page->fixed->as<PageHeader>();
  layout_.initHeader(header);
  if (layout_.numStreams() > 0) {
    const auto bytes = bits::roundUp(
        std::max<uint64_t>(options_.chunkBytes, minChunkBytes),
        kPageStreamAlignment);
    VELOX_CHECK_LE(
        bytes,
        kMaxPageChunkBytes,
        "Rows of one destination do not fit in a chunk of a Wave page");
    page->chunks.push_back(arena_.allocateBytes(bytes));
    header.chunks[0] = page->chunks[0]->as<char>();
    header.chunkCapacity[0] = static_cast<uint32_t>(bytes);
    header.chunkClaim[0] = 2;
  }
  pagePointers_->as<PageHeader*>()[destination] = &header;
  openPages_[destination] = std::move(page);
}

void PageWriter::closePage(int32_t destination) {
  auto& page = openPages_[destination];
  if (page && page->numRows() > 0) {
    closedPages_[destination].push_back(std::move(page));
  }
  page = nullptr;
}

bool PageWriter::isNearlyFull(const SerializedPage& page) const {
  const auto& header = page.header();
  const auto chunk = static_cast<int32_t>(header.heapWord >> kHeapChunkShift);
  if (options_.targetPageBytes > 0 &&
      page.numBytes(layout_) >= options_.targetPageBytes) {
    return true;
  }
  return static_cast<double>(header.rowCounter) >=
      options_.closeFraction * static_cast<double>(header.capacity) ||
      static_cast<double>(header.segmentCounter) >=
      options_.closeFraction * static_cast<double>(header.maxSegments) ||
      chunk >= kMaxPageChunks - 2;
}

void PageWriter::adoptChunks() {
  auto& chunkPool = pool(poolBuffer_);
  const auto numTaken = static_cast<int32_t>(std::min<unsigned long long>(
      chunkPool.next, static_cast<unsigned long long>(chunkPool.numChunks)));
  if (numTaken == 0) {
    return;
  }
  folly::F14FastMap<const char*, int32_t> taken;
  for (int32_t i = 0; i < numTaken; ++i) {
    taken[chunkPool.chunks[i]] = i;
  }
  for (auto& page : openPages_) {
    if (!page) {
      continue;
    }
    const auto& header = page->header();
    for (auto chunk = static_cast<int32_t>(page->chunks.size());
         chunk < kMaxPageChunks && header.chunkClaim[chunk] == 2;
         ++chunk) {
      auto it = taken.find(header.chunks[chunk]);
      VELOX_CHECK(it != taken.end());
      page->chunks.push_back(poolChunks_[it->second]);
    }
  }
  for (int32_t i = 0; i < numTaken; ++i) {
    poolChunks_[i] = arena_.allocateBytes(options_.chunkBytes);
    chunkPool.chunks[i] = poolChunks_[i]->as<char>();
  }
  chunkPool.next = 0;
}

void PageWriter::append(
    const WaveVector& input,
    const int32_t* destinations,
    Stream& stream) {
  VELOX_CHECK(input.type()->equivalent(*layout_.type()));
  Operand root{};
  input.toOperand(&root);
  append(root.children, input.size(), destinations, stream);
}

void PageWriter::append(
    const Operand* columns,
    int32_t numRows,
    const int32_t* destinations,
    Stream& stream) {
  if (numRows == 0) {
    return;
  }
  for (int32_t destination = 0; destination < numDestinations_; ++destination) {
    if (!openPages_[destination]) {
      openPage(destination, 0);
    }
  }
  auto rowState = arena_.allocate<uint8_t>(numRows);

  PageWriteParams params{};
  params.nodes = layout_.deviceNodes(arena_);
  params.numNodes = static_cast<int32_t>(layout_.nodes().size());
  params.numStreams = layout_.numStreams();
  params.columns = columns;
  params.destinations = destinations;
  params.rowState = rowState->as<uint8_t>();
  params.numRows = numRows;
  params.isRetry = 0;
  params.pages = pagePointers_->as<PageHeader*>();
  params.pool = &pool(poolBuffer_);
  for (int32_t launch = 0;; ++launch) {
    VELOX_CHECK_LT(launch, kMaxLaunches, "Rows do not fit in Wave pages");
    launchPageWrite(params, stream);
    stream.wait();
    ++numLaunches_;
    adoptChunks();
    unsigned long long numNoSpace = 0;
    for (int32_t destination = 0; destination < numDestinations_;
         ++destination) {
      auto& page = *openPages_[destination];
      auto& header = *page.fixed->as<PageHeader>();
      numNoSpace += header.numNoSpace;
      const bool nearlyFull = isNearlyFull(page);
      if (header.numNoSpace == 0 && !nearlyFull) {
        continue;
      }
      // The pool is refilled, so the rejected rows can go to the same page
      // unless a group of them is larger than a pool chunk.
      const bool fitsPoolChunk = header.maxRejectedBytes <=
          static_cast<unsigned long long>(options_.chunkBytes);
      if (!nearlyFull && fitsPoolChunk && releaseMissedChunks(header)) {
        header.numNoSpace = 0;
        header.maxRejectedBytes = 0;
        continue;
      }
      const auto minChunkBytes = header.maxRejectedBytes;
      closePage(destination);
      openPage(destination, minChunkBytes);
    }
    if (numNoSpace == 0) {
      return;
    }
    params.isRetry = 1;
  }
}

void PageWriter::flush() {
  for (int32_t destination = 0; destination < numDestinations_; ++destination) {
    closePage(destination);
  }
}

std::vector<SerializedPagePtr> PageWriter::takePages(int32_t destination) {
  return std::exchange(closedPages_[destination], {});
}

} // namespace facebook::velox::wave
