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
#include <cstdint>
#include <cstring>

#include "velox/dwio/nimble/common/Varint.h"
#include "velox/dwio/nimble/common/Vector.h"
#include "velox/dwio/nimble/encodings/HuffmanEncoding.h"
#include "velox/dwio/nimble/encodings/common/EncodingPrimitives.h"
#include "velox/dwio/nimble/encodings/views/EncodingView.h"

namespace facebook::nimble {

/// Reads a Huffman stream. Each read decodes from the checkpoint before its
/// first row, 8 stream bytes at a time, and checks the stream bounds once per
/// load instead of once per symbol. lowerBound() searches the checkpoints in
/// its range, then decodes the rest of the range once in order. With
/// Encoding::Options::cacheEncodingView, the view decodes the stream once when
/// it is created and keeps a checkpoint every 32 rows, 4 bytes per 32 rows,
/// instead of the stream's every 256, and, when the code is short enough for
/// that to pay off, extends its decode table so that skips to the first row of
/// a read pass every whole symbol of a lookahead at once. This costs tens of
/// microseconds for 8,192 rows, which only a view that serves many reads
/// repays.
template <typename T>
class HuffmanEncodingView final : public TypedEncodingView<T> {
 public:
  using physicalType = typename TypedEncodingView<T>::physicalType;

  HuffmanEncodingView(
      std::string_view data,
      velox::memory::MemoryPool* pool,
      const Encoding::Options& options)
      : TypedEncodingView<T>{data, pool, options},
        alphabet_{this->template getVectorBuffer<physicalType>()},
        decodeTable_{this->template getVectorBuffer<Decoder::Entry>()},
        checkpoints_{this->template getVectorBuffer<uint32_t>()},
        cachedCheckpoints_{this->template getVectorBuffer<uint32_t>()} {
    static_assert(
        std::is_integral_v<physicalType> &&
        !std::is_same_v<physicalType, bool>);
    static_assert(
        HuffmanEncoding<T>::kMaxSymbols <=
        (uint64_t{1} << (32 - Decoder::kSymbolShift)));
    NIMBLE_CHECK_EQ(this->encodingType_, EncodingType::Huffman);

    const char* pos = data.data() + this->dataOffset_;
    const uint32_t symbolCount = varint::readVarint32(&pos);
    tableLog_ = static_cast<uint8_t>(encoding::readChar(pos));
    NIMBLE_CHECK_GE(symbolCount, 2);
    NIMBLE_CHECK_LE(symbolCount, HuffmanEncoding<T>::kMaxSymbols);
    NIMBLE_CHECK_LE(tableLog_, HuffmanEncoding<T>::kMaxCodeBits);

    alphabet_.resize(symbolCount);
    std::memcpy(alphabet_.data(), pos, symbolCount * sizeof(physicalType));
    pos += symbolCount * sizeof(physicalType);

    const auto* lengths = reinterpret_cast<const uint8_t*>(pos);
    pos += symbolCount;
    Decoder::buildTable(lengths, symbolCount, tableLog_, decodeTable_);

    // This takes up to 2^(kMaxCodeBits + 1) steps, which only a view that stays
    // for many reads, as cacheEncodingView asks, repays.
    if (options.cacheEncodingView &&
        multiSymbolSkipsPayOff(lengths, symbolCount)) {
      addMultiSymbolSkips();
    }

    const uint32_t checkpointCount = varint::readVarint32(&pos);
    NIMBLE_CHECK_EQ(
        checkpointCount,
        velox::bits::divRoundUp(this->rowCount_, kCheckpointStride));
    checkpoints_.resize(checkpointCount);
    uint32_t bitOffset = 0;
    for (uint32_t checkpoint = 0; checkpoint < checkpointCount; ++checkpoint) {
      bitOffset += varint::readVarint32(&pos);
      checkpoints_[checkpoint] = bitOffset;
    }
    viewCheckpoints_ = checkpoints_.data();
    const uint32_t bitstreamBytes = varint::readVarint32(&pos);
    NIMBLE_CHECK_EQ(pos + bitstreamBytes, data.data() + data.size());
    decoder_ = Decoder{
        decodeTable_.data(),
        tableLog_,
        reinterpret_cast<const uint8_t*>(pos),
        bitstreamBytes};
    if (options.cacheEncodingView) {
      addCachedCheckpoints();
    }
  }

  ~HuffmanEncodingView() override {
    this->releaseVectorBuffer(cachedCheckpoints_);
    this->releaseVectorBuffer(checkpoints_);
    this->releaseVectorBuffer(decodeTable_);
    this->releaseVectorBuffer(alphabet_);
  }

 private:
  using Decoder = detail::HuffmanDecoder;

  static constexpr uint32_t kCheckpointStride{
      HuffmanEncoding<T>::kCheckpointStride};

  // Returns whether multi-symbol skips pass at least 2 symbols per lookup on
  // average, by the distribution that the code lengths imply: each symbol of an
  // L-bit code takes 2^-L of the rows. Codes as long as the lookahead, such as
  // those of a large alphabet, gain nothing from them.
  bool multiSymbolSkipsPayOff(const uint8_t* lengths, uint32_t symbolCount)
      const {
    uint64_t weight{0};
    uint64_t weightedLength{0};
    for (uint32_t symbol = 0; symbol < symbolCount; ++symbol) {
      const uint64_t symbolWeight = uint64_t{1}
          << (tableLog_ - lengths[symbol]);
      weight += symbolWeight;
      weightedLength += symbolWeight * lengths[symbol];
    }
    return tableLog_ * weight >= 2 * weightedLength;
  }

  // Adds to each decode table entry the number and the total length of the
  // whole symbols in its lookahead. Derives them for lookaheads of w bits from
  // those of w - length bits, the bits after the first symbol, so the work is
  // 2^(tableLog_ + 1) steps, not one per symbol of each lookahead. A lookahead
  // that starts no code gets 1 symbol of 0 bits, so that a skip counts it and
  // finds the invalid code.
  void addMultiSymbolSkips() {
    // The whole symbols of the lookahead v < 2^w of w bits, at index 2^w + v:
    // their number in the low byte, their total length in the high byte.
    // Each width fills its entries before the next width reads them.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init)
    std::array<uint16_t, 2u << Decoder::kMaxCodeBits> wholeSymbols;
    wholeSymbols[1] = 0;
    for (uint32_t width = 1; width <= tableLog_; ++width) {
      for (uint32_t lookahead = 0; lookahead < (1u << width); ++lookahead) {
        const auto length = Decoder::lengthOf(decodeTable_[lookahead]);
        uint16_t symbols{0};
        if (length != 0 && length <= width) {
          symbols = static_cast<uint16_t>(
              wholeSymbols[(1u << (width - length)) + (lookahead >> length)] +
              1 + (length << 8));
        }
        wholeSymbols[(1u << width) + lookahead] = symbols;
      }
    }
    for (uint32_t lookahead = 0; lookahead < decodeTable_.size(); ++lookahead) {
      const uint16_t symbols = Decoder::lengthOf(decodeTable_[lookahead]) == 0
          ? 1
          : wholeSymbols[(1u << tableLog_) + lookahead];
      decodeTable_[lookahead] |=
          ((symbols & 0xff) << Decoder::kNumWholeSymbolsShift) |
          ((symbols >> 8) << Decoder::kWholeSymbolBitsShift);
    }
    hasMultiSymbolSkips_ = true;
  }

  // Returns the bit offset past 'count' symbols from 'bitOffset'.
  uint32_t skip(uint32_t bitOffset, uint32_t count) const {
    return hasMultiSymbolSkips_
        ? decoder_.template skip</*kMultiSymbolSkips=*/true>(bitOffset, count)
        : decoder_.template skip</*kMultiSymbolSkips=*/false>(bitOffset, count);
  }

  // Decodes every row once and keeps the bit offset of every
  // kCachedCheckpointStride rows, which then serve as the checkpoints of the
  // view, from those of the stream. Checks the stream in full.
  void addCachedCheckpoints() {
    cachedCheckpoints_.resize(
        velox::bits::divRoundUp(this->rowCount_, kCachedCheckpointStride));
    for (uint32_t checkpoint = 0; checkpoint < checkpoints_.size();
         ++checkpoint) {
      uint32_t bitOffset = checkpoints_[checkpoint];
      const uint32_t rowEnd =
          std::min(this->rowCount_, (checkpoint + 1) * kCheckpointStride);
      for (uint32_t row = checkpoint * kCheckpointStride; row < rowEnd;
           row += kCachedCheckpointStride) {
        cachedCheckpoints_[row / kCachedCheckpointStride] = bitOffset;
        bitOffset =
            skip(bitOffset, std::min(kCachedCheckpointStride, rowEnd - row));
      }
    }
    viewCheckpoints_ = cachedCheckpoints_.data();
    viewCheckpointStride_ = kCachedCheckpointStride;
  }

  // Returns the bit offset of the symbol of 'row', a row of the view.
  uint32_t bitOffsetOf(uint32_t row) const {
    const uint32_t checkpoint = row / viewCheckpointStride_;
    return skip(
        viewCheckpoints_[checkpoint], row - checkpoint * viewCheckpointStride_);
  }

  // Returns the value of the symbol at 'bitOffset'.
  T valueAtBitOffset(uint32_t bitOffset) const {
    uint32_t symbol{0};
    decoder_.decode(bitOffset, 1, [&](uint32_t decoded) {
      symbol = decoded;
      return false;
    });
    return detail::castFromPhysicalType<T>(alphabet_[symbol]);
  }

  T readTypedAt(uint32_t index) const final {
    NIMBLE_CHECK_LT(index, this->rowCount_);
    return valueAtBitOffset(bitOffsetOf(index));
  }

  void readPhysical(uint32_t offset, uint32_t length, physicalType* output)
      const final {
    this->checkReadRange(offset, length);
    if (length == 0) {
      return;
    }
    const physicalType* alphabet = alphabet_.data();
    decoder_.decode(bitOffsetOf(offset), length, [&](uint32_t symbol) {
      *output++ = alphabet[symbol];
      return true;
    });
  }

  // Searches the checkpoints inside the range, which a decode of one symbol
  // reads each, for the last one whose value is below 'value', then decodes
  // the range once in order from there, or from 'begin', up to the first value
  // at least 'value' or the next checkpoint.
  uint32_t typedLowerBound(uint32_t begin, uint32_t end, T value, T& found)
      const final {
    const uint32_t stride = viewCheckpointStride_;
    // Checkpoints in (begin, end): [firstCheckpoint, endCheckpoint).
    const uint32_t firstCheckpoint = begin / stride + 1;
    const uint32_t endCheckpoint = (end - 1) / stride + 1;
    uint32_t low{firstCheckpoint};
    uint32_t high{endCheckpoint};
    T highValue{};
    while (low < high) {
      const uint32_t middle = low + (high - low) / 2;
      const auto middleValue = valueAtBitOffset(viewCheckpoints_[middle]);
      if (middleValue < value) {
        low = middle + 1;
      } else {
        highValue = middleValue;
        high = middle;
      }
    }
    // The first row at least 'value' is at most the row of checkpoint 'low',
    // and past the row of the checkpoint before it, if in the range.
    const uint32_t scanBegin =
        low > firstCheckpoint ? (low - 1) * stride : begin;
    const uint32_t scanEnd = low < endCheckpoint ? low * stride : end;
    const uint32_t scanBitOffset = scanBegin % stride == 0
        ? viewCheckpoints_[scanBegin / stride]
        : bitOffsetOf(scanBegin);
    uint32_t row{scanBegin};
    bool foundRow{false};
    const physicalType* alphabet = alphabet_.data();
    decoder_.decode(scanBitOffset, scanEnd - scanBegin, [&](uint32_t symbol) {
      const auto rowValue = detail::castFromPhysicalType<T>(alphabet[symbol]);
      if (rowValue < value) {
        ++row;
        return true;
      }
      found = rowValue;
      foundRow = true;
      return false;
    });
    if (!foundRow && scanEnd < end) {
      found = highValue;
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

  Vector<physicalType> alphabet_;
  Vector<Decoder::Entry> decodeTable_;
  Vector<uint32_t> checkpoints_;
  // Bit offset of every kCachedCheckpointStride rows. Empty without
  // cacheEncodingView.
  Vector<uint32_t> cachedCheckpoints_;
  // The checkpoints that reads start from: cachedCheckpoints_ when set,
  // checkpoints_ otherwise, and the rows between them.
  const uint32_t* viewCheckpoints_{nullptr};
  uint32_t viewCheckpointStride_{kCheckpointStride};
  uint8_t tableLog_{0};
  // Decodes the stream with decodeTable_.
  Decoder decoder_;
  // Whether the decode table holds what addMultiSymbolSkips() adds.
  bool hasMultiSymbolSkips_{false};
};

} // namespace facebook::nimble
