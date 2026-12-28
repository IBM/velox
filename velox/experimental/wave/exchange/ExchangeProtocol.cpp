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

#include "velox/experimental/wave/exchange/ExchangeProtocol.h"

#include <cstring>
#include <limits>

#include "velox/common/base/Exceptions.h"
#include "velox/experimental/wave/serial/PageFormat.h"

namespace facebook::velox::wave::exchange {

namespace {

// Appends the bytes of 'value'.
template <typename T>
void append(std::vector<uint8_t>& out, T value) {
  const auto offset = out.size();
  out.resize(offset + sizeof(T));
  std::memcpy(out.data() + offset, &value, sizeof(T));
}

void appendVector(std::vector<uint8_t>& out, const std::vector<int64_t>& data) {
  append<uint64_t>(out, data.size());
  for (const auto value : data) {
    append<int64_t>(out, value);
  }
}

// Reads values from a message, checking that they are within it.
class Reader {
 public:
  Reader(const uint8_t* data, size_t size) : data_(data), size_(size) {}

  template <typename T>
  T read() {
    VELOX_CHECK_LE(
        position_ + sizeof(T), size_, "Truncated Wave exchange metadata");
    T value;
    std::memcpy(&value, data_ + position_, sizeof(T));
    position_ += sizeof(T);
    return value;
  }

  std::vector<int64_t> readVector() {
    const auto count = read<uint64_t>();
    VELOX_CHECK_LE(
        count,
        (size_ - position_) / sizeof(int64_t),
        "Truncated Wave exchange metadata");
    std::vector<int64_t> values(count);
    for (auto& value : values) {
      value = read<int64_t>();
    }
    return values;
  }

  size_t position() const {
    return position_;
  }

 private:
  const uint8_t* const data_;
  const size_t size_;
  size_t position_{0};
};

void validatePageMetadata(const PageMetadata& metadata) {
  if (metadata.atEnd) {
    VELOX_CHECK_EQ(metadata.numRows, 0, "Unexpected rows at end of exchange");
    VELOX_CHECK(
        metadata.bufferBytes.empty(), "Unexpected buffers at end of exchange");
    return;
  }

  VELOX_CHECK_GT(metadata.numRows, 0, "Wave exchange page must have rows");
  VELOX_CHECK_LE(
      metadata.numRows, kShuffleRowsPerPage, "Too many rows in exchange page");
  const auto& bufferBytes = metadata.bufferBytes;
  VELOX_CHECK(!bufferBytes.empty(), "Wave exchange page has no fixed buffer");
  VELOX_CHECK_LE(
      bufferBytes.size() - 1, kMaxPageChunks, "Too many exchange page chunks");
  VELOX_CHECK_GE(
      bufferBytes.front(),
      static_cast<int64_t>(sizeof(PageHeader)),
      "Wave exchange fixed buffer is smaller than its header");
  // PageLayout uses signed 32-bit offsets; chunk fills use unsigned 32 bits.
  VELOX_CHECK_LE(
      bufferBytes.front(),
      std::numeric_limits<int32_t>::max(),
      "Wave exchange fixed buffer is too large");
  for (size_t i = 1; i < bufferBytes.size(); ++i) {
    const int64_t maxChunkBytes =
        i == 1 ? std::numeric_limits<uint32_t>::max() : kShuffleChunkBytes;
    VELOX_CHECK_GE(bufferBytes[i], 0, "Negative Wave exchange chunk size");
    VELOX_CHECK_LE(
        bufferBytes[i], maxChunkBytes, "Wave exchange chunk is too large");
  }
}

} // namespace

std::vector<uint8_t> PageMetadata::serialize() const {
  std::vector<uint8_t> out;
  append<uint32_t>(out, kMagicNumber);
  // The total size, set at the end.
  append<uint32_t>(out, 0);
  append<int32_t>(out, numRows);
  append<uint8_t>(out, atEnd ? 1 : 0);
  appendVector(out, bufferBytes);
  appendVector(out, remainingBytes);
  VELOX_CHECK_LE(out.size(), kMaxMetadataBytes);
  const auto totalSize = static_cast<uint32_t>(out.size());
  std::memcpy(out.data() + sizeof(uint32_t), &totalSize, sizeof(totalSize));
  return out;
}

PageMetadata PageMetadata::deserialize(const uint8_t* data, size_t size) {
  VELOX_CHECK_LE(size, kMaxMetadataBytes, "Wave exchange metadata too long");
  Reader reader(data, size);
  VELOX_CHECK_EQ(
      reader.read<uint32_t>(), kMagicNumber, "Bad Wave exchange metadata");
  const auto totalSize = reader.read<uint32_t>();
  VELOX_CHECK_EQ(totalSize, size, "Wave exchange metadata size mismatch");
  PageMetadata metadata;
  metadata.numRows = reader.read<int32_t>();
  metadata.atEnd = reader.read<uint8_t>() != 0;
  metadata.bufferBytes = reader.readVector();
  metadata.remainingBytes = reader.readVector();
  VELOX_CHECK_EQ(reader.position(), size, "Wave exchange metadata too long");
  validatePageMetadata(metadata);
  return metadata;
}

} // namespace facebook::velox::wave::exchange
