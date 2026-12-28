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

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <type_traits>

#include "velox/common/base/BitUtil.h"
#include "velox/dwio/nimble/common/FixedBitArray.h"
#include "velox/dwio/nimble/common/OrderedInteger.h"
#include "velox/dwio/nimble/common/Vector.h"
#include "velox/dwio/nimble/encodings/DeltaBlockEncoding.h"
#include "velox/dwio/nimble/encodings/common/EncodingPrimitives.h"
#include "velox/dwio/nimble/encodings/views/EncodingView.h"

namespace facebook::nimble {

/// Reads a DeltaBlock stream. Each read adds the deltas from the checkpoint
/// before its first row, which is the start of its block. lowerBound() searches
/// the checkpoints in its range, then adds the deltas of the rest of the range
/// once in order. With Encoding::Options::cacheEncodingView, the view decodes
/// the stream once when it is created and keeps the value of every 32nd row as
/// a checkpoint. This costs microseconds for 8,192 rows, which only a view that
/// serves many reads repays.
template <typename T>
class DeltaBlockEncodingView final : public TypedEncodingView<T> {
 public:
  using physicalType = typename TypedEncodingView<T>::physicalType;

  DeltaBlockEncodingView(
      std::string_view data,
      velox::memory::MemoryPool* pool,
      const Encoding::Options& options)
      : TypedEncodingView<T>{data, pool, options},
        blockBases_{this->template getVectorBuffer<physicalType>()},
        bitWidths_{this->template getVectorBuffer<uint8_t>()},
        blockOffsets_{this->template getVectorBuffer<uint32_t>()},
        cachedCheckpoints_{this->template getVectorBuffer<physicalType>()} {
    static_assert(
        std::is_integral_v<T> && !std::is_same_v<T, bool>,
        "DeltaBlockEncodingView only supports non-bool integral types.");

    NIMBLE_CHECK_EQ(this->encodingType_, EncodingType::DeltaBlock);
    bind(data);
  }

  ~DeltaBlockEncodingView() override {
    this->releaseVectorBuffer(cachedCheckpoints_);
    this->releaseVectorBuffer(blockOffsets_);
    this->releaseVectorBuffer(bitWidths_);
    this->releaseVectorBuffer(blockBases_);
  }

 private:
  bool rebindImpl(std::string_view data) final {
    bind(data);
    return true;
  }

  // Reads the block size and the base, bit width and offset of each block of
  // 'data', the encoding that the view is created over or rebound to. Takes a
  // new id, so that the read cache of a thread that read the previous encoding
  // starts over even when the packed data of 'data' lies at the same address.
  void bind(std::string_view data) {
    viewId_ = nextViewId();
    const auto header = DeltaBlockEncoding<T>::parseHeader(
        data.substr(this->dataOffset_), this->rowCount_);
    blockSize_ = header.blockSize;
    numBlocks_ = header.numBlocks;
    DeltaBlockEncoding<T>::readBlocks(
        header, blockBases_, bitWidths_, blockOffsets_);
    packedData_ = header.packedData.data();
    checkpoints_ = blockBases_.data();
    checkpointStride_ = blockSize_;
    // A stride that divides the block size keeps the rows between two
    // checkpoints in one block.
    if (this->options_.cacheEncodingView &&
        blockSize_ > kCachedCheckpointStride &&
        blockSize_ % kCachedCheckpointStride == 0) {
      addCachedCheckpoints();
    }
  }

  // Decodes every row once and keeps the value of every
  // kCachedCheckpointStride rows, which then serve as the checkpoints.
  void addCachedCheckpoints() {
    cachedCheckpoints_.resize(
        velox::bits::divRoundUp(this->rowCount_, kCachedCheckpointStride));
    for (uint32_t blockIndex = 0; blockIndex < numBlocks_; ++blockIndex) {
      const uint32_t blockStart = blockIndex * blockSize_;
      const uint32_t numRows = blockRowCount(blockIndex);
      const auto deltas = blockDeltas(blockIndex);
      uint64_t ordered = toOrdered<T>(blockBases_[blockIndex]);
      for (uint32_t position = 0; position < numRows;
           position += kCachedCheckpointStride) {
        if (position > 0) {
          ordered +=
              sumDeltas(deltas, position - kCachedCheckpointStride, position);
        }
        cachedCheckpoints_[(blockStart + position) / kCachedCheckpointStride] =
            fromOrdered<T>(ordered);
      }
    }
    checkpoints_ = cachedCheckpoints_.data();
    checkpointStride_ = kCachedCheckpointStride;
  }

  // Monotonic per-instantiation id. A freed view's address can be reused by a
  // new view, so the pointer is not a safe key for the shared thread-local
  // cache; a never-reused id, which the view takes at each binding,
  // disambiguates views and their bindings.
  static uint64_t nextViewId() {
    static std::atomic_uint64_t counter{1};
    return counter.fetch_add(1, std::memory_order_relaxed);
  }

  // The last row that a thread read and its value, from which the thread reads
  // the rows that follow it up to the next checkpoint.
  struct ReadCache {
    uint64_t viewId{0};
    uint32_t row{0};
    uint64_t ordered{0};
  };

  uint32_t blockRowCount(uint32_t blockIndex) const {
    return DeltaBlockEncoding<T>::blockRowCount(
        this->rowCount_, blockSize_, blockIndex);
  }

  // Returns the deltas of a block. Delta i leads from row i of the block to the
  // next one. A block of equal values stores none, and its deltas have 0 bits.
  FixedBitArray blockDeltas(uint32_t blockIndex) const {
    const uint8_t bitWidth = bitWidths_[blockIndex];
    if (bitWidth == 0) {
      return {};
    }
    return FixedBitArray{
        {packedData_ + blockOffsets_[blockIndex],
         FixedBitArray::bufferSize(blockRowCount(blockIndex) - 1, bitWidth)},
        bitWidth};
  }

  // Returns the sum of the deltas [begin, end) of 'deltas'. Unpacks them in
  // chunks, as the decoder does, which is much faster than a get() of each.
  static uint64_t
  sumDeltas(const FixedBitArray& deltas, uint32_t begin, uint32_t end) {
    if (deltas.bitWidth() == 0) {
      return 0;
    }
    uint64_t sum{0};
    // The set-up of a chunk costs more than a few get() calls.
    constexpr uint32_t kMinChunkedDeltas{8};
    if (end - begin < kMinChunkedDeltas) {
      for (uint32_t delta = begin; delta < end; ++delta) {
        sum += deltas.get(delta);
      }
      return sum;
    }
    constexpr uint32_t kChunkSize{64};
    // bulkGetWithBaseline() fills each chunk before it is summed.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init)
    std::array<uint64_t, kChunkSize> chunk;
    for (uint32_t offset = begin; offset < end; offset += kChunkSize) {
      const auto size = std::min(kChunkSize, end - offset);
      deltas.bulkGetWithBaseline(offset, size, chunk.data(), uint64_t{0});
      for (uint32_t i = 0; i < size; ++i) {
        sum += chunk[i];
      }
    }
    return sum;
  }

  // Returns the ordered value of 'row', from the checkpoint before it.
  uint64_t orderedAt(uint32_t row, const FixedBitArray& deltas) const {
    const uint32_t checkpoint = row / checkpointStride_;
    const uint32_t blockStart = row - row % blockSize_;
    return toOrdered<T>(checkpoints_[checkpoint]) +
        sumDeltas(
               deltas,
               checkpoint * checkpointStride_ - blockStart,
               row - blockStart);
  }

  T readTypedAt(uint32_t index) const final {
    NIMBLE_CHECK_LT(index, this->rowCount_);
    static thread_local ReadCache cache;
    const uint32_t blockIndex = index / blockSize_;
    const auto deltas = blockDeltas(blockIndex);
    if (cache.viewId == viewId_ && cache.row <= index &&
        cache.row / checkpointStride_ == index / checkpointStride_) {
      const uint32_t blockStart = blockIndex * blockSize_;
      cache.ordered +=
          sumDeltas(deltas, cache.row - blockStart, index - blockStart);
    } else {
      cache.viewId = viewId_;
      cache.ordered = orderedAt(index, deltas);
    }
    cache.row = index;
    return static_cast<T>(fromOrdered<T>(cache.ordered));
  }

  // Decodes each block of the range with chunked unpacks of its deltas, as
  // the decoder does, instead of one get() per row.
  void readPhysical(uint32_t offset, uint32_t length, physicalType* output)
      const final {
    this->checkReadRange(offset, length);
    const uint32_t end = offset + length;
    while (offset < end) {
      const uint32_t blockIndex = offset / blockSize_;
      const uint32_t blockStart = blockIndex * blockSize_;
      const uint32_t rangeEnd =
          std::min(end, blockStart + blockRowCount(blockIndex));
      const auto deltas = blockDeltas(blockIndex);
      uint64_t ordered = orderedAt(offset, deltas);
      if (deltas.bitWidth() == 0) {
        output =
            std::fill_n(output, rangeEnd - offset, fromOrdered<T>(ordered));
        offset = rangeEnd;
        continue;
      }
      *output++ = fromOrdered<T>(ordered);
      constexpr uint32_t kChunkSize{64};
      // bulkGetWithBaseline() fills each chunk before it is read.
      // NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init)
      std::array<uint64_t, kChunkSize> chunk;
      for (uint32_t delta = offset - blockStart;
           delta + 1 < rangeEnd - blockStart;) {
        const auto size =
            std::min(kChunkSize, rangeEnd - blockStart - 1 - delta);
        deltas.bulkGetWithBaseline(delta, size, chunk.data(), uint64_t{0});
        for (uint32_t i = 0; i < size; ++i) {
          ordered += chunk[i];
          *output++ = fromOrdered<T>(ordered);
        }
        delta += size;
      }
      offset = rangeEnd;
    }
  }

  // Searches the checkpoints inside the range, which the non-decreasing values
  // of the range order, for the last one below 'value', then adds the deltas
  // from there, or from 'begin', up to the first value at least 'value' or the
  // next checkpoint. A stream orders the values of each block, not the bases of
  // all blocks, so only the checkpoints inside the range are searched.
  uint32_t typedLowerBound(uint32_t begin, uint32_t end, T value, T& found)
      const final {
    const auto target = toOrdered<T>(static_cast<physicalType>(value));
    const uint32_t stride = checkpointStride_;
    // Checkpoints in (begin, end): [firstCheckpoint, endCheckpoint).
    const uint32_t firstCheckpoint = begin / stride + 1;
    const uint32_t endCheckpoint = (end - 1) / stride + 1;
    uint32_t low{firstCheckpoint};
    uint32_t high{endCheckpoint};
    while (low < high) {
      const uint32_t middle = low + (high - low) / 2;
      if (toOrdered<T>(checkpoints_[middle]) < target) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    // The first row at least 'value' is at most the row of checkpoint 'low',
    // if in the range, and past the row of the checkpoint before it.
    const uint32_t scanBegin =
        low > firstCheckpoint ? (low - 1) * stride : begin;
    const uint32_t scanEnd = low < endCheckpoint ? low * stride : end;
    const uint32_t blockIndex = scanBegin / blockSize_;
    const uint32_t blockStart = blockIndex * blockSize_;
    const auto deltas = blockDeltas(blockIndex);
    uint64_t ordered = orderedAt(scanBegin, deltas);
    uint32_t row{scanBegin};
    if (deltas.bitWidth() == 0) {
      if (ordered < target) {
        row = scanEnd;
      }
    } else {
      // Unpacks only the deltas to rows in the scan, in chunks, so the scan
      // never reads past the deltas of the block.
      constexpr uint32_t kChunkSize{64};
      // bulkGetWithBaseline() fills each chunk before it is read.
      // NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init)
      std::array<uint64_t, kChunkSize> chunk;
      while (ordered < target) {
        if (row + 1 == scanEnd) {
          row = scanEnd;
          break;
        }
        const auto numDeltas = std::min(kChunkSize, scanEnd - 1 - row);
        deltas.bulkGetWithBaseline(
            row - blockStart, numDeltas, chunk.data(), uint64_t{0});
        uint32_t i{0};
        while (i < numDeltas && ordered < target) {
          ordered += chunk[i++];
        }
        row += i;
      }
    }
    if (row < scanEnd) {
      found = static_cast<T>(fromOrdered<T>(ordered));
    } else if (scanEnd < end) {
      found = static_cast<T>(checkpoints_[low]);
    }
#ifndef NDEBUG
    // As the default search, checks the ends of the range, which a sorted
    // range orders as the result does.
    if (row > begin) {
      NIMBLE_DCHECK_LT(
          readTypedAt(begin),
          value,
          "lowerBound range must be non-decreasing.");
    }
    if (row < end) {
      NIMBLE_DCHECK_GE(
          readTypedAt(end - 1),
          value,
          "lowerBound range must be non-decreasing.");
    }
#endif
    return row;
  }

  // Rows between the checkpoints that a view with cacheEncodingView keeps.
  static constexpr uint32_t kCachedCheckpointStride{32};

  uint64_t viewId_{0};
  uint16_t blockSize_{0};
  uint32_t numBlocks_{0};
  Vector<physicalType> blockBases_;
  Vector<uint8_t> bitWidths_;
  Vector<uint32_t> blockOffsets_;
  // Value of every kCachedCheckpointStride rows. Empty without
  // cacheEncodingView.
  Vector<physicalType> cachedCheckpoints_;
  // The values that reads start from: cachedCheckpoints_ when set, blockBases_
  // otherwise, and the rows between them.
  const physicalType* checkpoints_{nullptr};
  uint32_t checkpointStride_{0};
  const char* packedData_{nullptr};
};

} // namespace facebook::nimble
