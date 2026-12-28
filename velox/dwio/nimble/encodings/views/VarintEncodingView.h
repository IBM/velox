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
#include <cstring>
#include <span>

#include "velox/dwio/nimble/common/Varint.h"
#include "velox/dwio/nimble/common/Vector.h"
#include "velox/dwio/nimble/encodings/views/EncodingView.h"

namespace facebook::nimble {

/// Reads a Varint stream. With Encoding::Options::cacheEncodingView, the view
/// decodes every value when it is created, 4 or 8 bytes per row. Otherwise each
/// read skips the varints of the rows before its first one, without decoding
/// them, and decodes its rows in place, and lowerBound() decodes its range once
/// in order.
template <typename T>
class VarintEncodingView final : public TypedEncodingView<T> {
 public:
  using physicalType = typename TypedEncodingView<T>::physicalType;

  VarintEncodingView(const VarintEncodingView&) = delete;
  VarintEncodingView& operator=(const VarintEncodingView&) = delete;
  VarintEncodingView(VarintEncodingView&&) = delete;
  VarintEncodingView& operator=(VarintEncodingView&&) = delete;

  VarintEncodingView(
      std::string_view data,
      velox::memory::MemoryPool* pool,
      const Encoding::Options& options)
      : TypedEncodingView<T>{data, pool, options},
        values_{this->template getVectorBuffer<physicalType>()} {
    NIMBLE_CHECK_EQ(this->encodingType_, EncodingType::Varint);
    bind(data);
  }

  ~VarintEncodingView() override {
    this->releaseVectorBuffer(values_);
  }

 private:
  bool rebindImpl(std::string_view data) final {
    bind(data);
    return true;
  }

  // Checks the payload of 'data', the encoding that the view is created over
  // or rebound to, and decodes every value with cacheEncodingView.
  void bind(std::string_view data) {
    // Decoders read each varint up to its last byte, so a non-empty payload
    // must follow the baseline and end with one.
    NIMBLE_CHECK_FILE_GE(
        data.size(),
        this->dataOffset_ + sizeof(physicalType) +
            (this->rowCount_ > 0 ? 1 : 0),
        "Varint payload is truncated");
    if (this->rowCount_ > 0) {
      NIMBLE_CHECK_FILE_EQ(
          static_cast<uint8_t>(data.back()) & 0x80,
          0,
          "Varint payload is truncated");
    }
    std::memcpy(&baseline_, data.data() + this->dataOffset_, sizeof(baseline_));
    varints_ = data.data() + this->dataOffset_ + sizeof(baseline_);
    if (!this->options_.cacheEncodingView) {
      values_.clear();
      return;
    }
    values_.resize(this->rowCount_);
    decode(varints_, this->rowCount_, values_.data());
  }

  // Decodes 'numRows' values from 'pos' and returns the position past them.
  const char* decode(const char* pos, uint32_t numRows, physicalType* output)
      const {
    if constexpr (isFourByteIntegralType<physicalType>()) {
      pos = varint::bulkVarintDecode32(numRows, pos, output);
    } else {
      pos = varint::bulkVarintDecode64(numRows, pos, output);
    }
    if (baseline_ != 0) {
      for (uint32_t i = 0; i < numRows; ++i) {
        output[i] += baseline_;
      }
    }
    return pos;
  }

  // Decodes the value at 'pos' and moves 'pos' past it.
  physicalType decodeNext(const char*& pos) const {
    if constexpr (isFourByteIntegralType<physicalType>()) {
      return baseline_ + varint::readVarint32(&pos);
    } else {
      return baseline_ + varint::readVarint64(&pos);
    }
  }

  T readTypedAt(uint32_t index) const final {
    NIMBLE_CHECK_LT(index, this->rowCount_);
    if (!this->options_.cacheEncodingView) {
      const char* pos = varint::bulkVarintSkip(index, varints_);
      return detail::castFromPhysicalType<T>(decodeNext(pos));
    }
    return detail::castFromPhysicalType<T>(values_[index]);
  }

  void readPhysical(uint32_t offset, uint32_t length, physicalType* output)
      const final {
    this->checkReadRange(offset, length);
    if (!this->options_.cacheEncodingView) {
      decode(varint::bulkVarintSkip(offset, varints_), length, output);
      return;
    }
    std::copy(
        values_.data() + offset, values_.data() + offset + length, output);
  }

  // Without cacheEncodingView, decodes the stream once up to the largest index
  // instead of once per index, which matters for a view read once per row,
  // such as an ALP Dictionary alphabet.
  void readPhysicalAt(std::span<const uint32_t> indices, physicalType* output)
      const final {
    if (indices.empty()) {
      return;
    }
    const auto maxIndex = this->checkReadIndices(indices);
    if (this->options_.cacheEncodingView) {
      for (size_t i{0}; i < indices.size(); ++i) {
        output[i] = values_[indices[i]];
      }
      return;
    }
    if (indices.size() == 1) {
      readPhysical(maxIndex, 1, output);
      return;
    }
    ScopedVector<physicalType> decoded{
        maxIndex + 1, this->pool_, this->options_.bufferPool};
    decode(varints_, maxIndex + 1, decoded.data());
    for (size_t i{0}; i < indices.size(); ++i) {
      output[i] = decoded[indices[i]];
    }
  }

  // Searches the decoded values with cacheEncodingView. Otherwise skips to
  // 'begin' and decodes the range once in order up to the first value at least
  // 'value', instead of skipping from the first row for each probe of a binary
  // search.
  uint32_t typedLowerBound(uint32_t begin, uint32_t end, T value, T& found)
      const final {
    const auto below = [&](physicalType rowValue) {
      return detail::castFromPhysicalType<T>(rowValue) < value;
    };
    if (this->options_.cacheEncodingView) {
      const auto* it = std::partition_point(
          values_.data() + begin, values_.data() + end, below);
      if (it != values_.data() + end) {
        found = detail::castFromPhysicalType<T>(*it);
      }
      return static_cast<uint32_t>(it - values_.data());
    }
    const char* pos = varint::bulkVarintSkip(begin, varints_);
    uint32_t row{begin};
    // Decodes the first rows one at a time, which finds the row of a short
    // search sooner than the decode of a block.
    constexpr uint32_t kSingleRows{8};
    for (const uint32_t singleEnd = begin + std::min(kSingleRows, end - begin);
         row < singleEnd;
         ++row) {
      const auto rowValue = decodeNext(pos);
      if (!below(rowValue)) {
        found = detail::castFromPhysicalType<T>(rowValue);
        return row;
      }
    }
    constexpr uint32_t kBlockRows{64};
    // decode() fills each block before it is searched.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init)
    std::array<physicalType, kBlockRows> block;
    while (row < end) {
      const auto numRows = std::min(kBlockRows, end - row);
      pos = decode(pos, numRows, block.data());
      if (!below(block[numRows - 1])) {
        const auto* it =
            std::partition_point(block.data(), block.data() + numRows, below);
        found = detail::castFromPhysicalType<T>(*it);
        return row + static_cast<uint32_t>(it - block.data());
      }
      row += numRows;
    }
    return end;
  }

  // The smallest value, which the varints store the distance from.
  physicalType baseline_{0};
  // The varints of all rows, in row order.
  const char* varints_{nullptr};
  // Holds every decoded value. Empty without cacheEncodingView.
  Vector<physicalType> values_;
};

} // namespace facebook::nimble
