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

#include "velox/dwio/nimble/selective/EncodedValuesDecoder.h"

#include <algorithm>

#include "velox/common/base/BitUtil.h"
#include "velox/dwio/nimble/common/Exceptions.h"
#include "velox/dwio/nimble/common/Types.h"
#include "velox/dwio/nimble/encodings/common/EncodingFactory.h"
#include "velox/dwio/nimble/encodings/common/EncodingPrefix.h"

namespace facebook::nimble {

using namespace facebook::velox;

template <typename T>
EncodedValuesDecoder<T>::EncodedValuesDecoder(
    EncodedStream stream,
    const Encoding::Options& options,
    memory::MemoryPool& pool)
    : options_{options}, pool_{&pool} {
  setStream(std::move(stream));
}

template <typename T>
void EncodedValuesDecoder<T>::setStream(EncodedStream stream) {
  options_.sharedDictionaryAlphabet = std::move(stream.dictionaryAlphabet);

  // Each chunk's rows follow the previous chunk's.
  uint32_t firstRow{0};
  for (auto& buffer : stream.chunks) {
    const auto numRows = EncodingPrefix::readRowCount(
        std::string_view{buffer->as<char>(), buffer->size()},
        options_.useVarintRowCount);
    chunks_.push_back(
        Chunk{
            .buffer = std::move(buffer),
            .firstRow = firstRow,
            .numRows = numRows});
    firstRow += numRows;
  }
}

template <typename T>
void EncodedValuesDecoder<T>::reset(EncodedStream stream) {
  // The open encoding of the last chunk, if the new stream starts in it.
  std::unique_ptr<Encoding> encoding;
  uint32_t position{0};
  if (!chunks_.empty() && !stream.chunks.empty() &&
      chunks_.back().buffer == stream.chunks.front()) {
    encoding = std::move(chunks_.back().encoding);
    position = chunks_.back().position;
  }

  // Replace the chunks, and keep that encoding open in the first.
  chunks_.clear();
  kept_ = KeptRows{};
  setStream(std::move(stream));
  if (encoding != nullptr) {
    chunks_.front().encoding = std::move(encoding);
    chunks_.front().position = position;
  }
}

template <typename T>
void EncodedValuesDecoder<T>::decode(
    RowRange rows,
    T* values,
    uint64_t* nulls,
    bool keep) {
  // The rows must be within the stream's chunks.
  if (chunks_.empty()) {
    NIMBLE_CHECK_EQ(rows.numRows(), 0, "A stream without chunks has no rows");
  } else {
    NIMBLE_CHECK_LE(
        rows.endRow,
        chunks_.back().firstRow + chunks_.back().numRows,
        "Rows must be within the stream's chunks");
  }

  // Rows requested again are copied.
  if (rows.empty() || copyKept(rows, values, nulls)) {
    return;
  }

  // Decode the part of the rows in each chunk, from the one holding the first.
  auto chunk = std::upper_bound(
                   chunks_.begin(),
                   chunks_.end(),
                   rows.startRow,
                   [](uint32_t row, const Chunk& chunk) {
                     return row < chunk.firstRow;
                   }) -
      1;
  uint32_t numDecoded{0};
  while (numDecoded < rows.numRows()) {
    const auto offset = rows.startRow + numDecoded - chunk->firstRow;
    const auto count =
        std::min(chunk->numRows - offset, rows.numRows() - numDecoded);
    decodeChunk(*chunk, offset, count, values, nulls, numDecoded);
    numDecoded += count;
    ++chunk;
  }

  if (keep) {
    this->keep(rows, values, nulls);
  }
}

template <typename T>
void EncodedValuesDecoder<T>::decodeChunk(
    Chunk& chunk,
    uint32_t offset,
    uint32_t count,
    T* values,
    uint64_t* nulls,
    uint32_t outputOffset) {
  // Open the chunk, or open it again for a read behind its position. Encodings
  // of numeric values allocate no string buffers.
  if (chunk.encoding == nullptr || chunk.position > offset) {
    chunk.encoding = EncodingFactory{options_}.create(
        *pool_,
        std::string_view{
            chunk.buffer->template as<char>(), chunk.buffer->size()},
        [](uint32_t /*size*/) -> void* {
          NIMBLE_UNREACHABLE("Numeric encodings allocate no string buffers");
        });
    chunk.position = 0;
    ++stats_.numOpens;

    // The encoding writes values of its own width.
    NIMBLE_CHECK_EQ(
        chunk.encoding->dataType(),
        TypeTraits<T>::dataType,
        "A chunk must have the decoder's data type");
  }
  chunk.encoding->skip(offset - chunk.position);

  // Decode, with the nulls when asked. Nulls may start inside a word.
  if (nulls == nullptr) {
    chunk.encoding->materialize(count, values + outputOffset);
  } else {
    const auto numNonNulls = chunk.encoding->materializeNullable(
        count,
        values,
        [nulls] { return nulls; },
        /*scatterOutputBitmap=*/nullptr,
        outputOffset);
    if (numNonNulls == count) {
      bits::fillBits(
          nulls,
          static_cast<int32_t>(outputOffset),
          static_cast<int32_t>(outputOffset + count),
          bits::kNotNull);
    }
  }
  chunk.position = offset + count;
  stats_.numDecodedValues += count;
}

template <typename T>
bool EncodedValuesDecoder<T>::copyKept(
    RowRange rows,
    T* values,
    uint64_t* nulls) {
  if (!kept_.rows.contains(rows) || kept_.rows.empty()) {
    return false;
  }
  if (nulls != nullptr && !kept_.nullsDecoded) {
    return false;
  }

  // Copy the values, and the nulls when asked: all set when none was kept.
  const auto start = rows.startRow - kept_.rows.startRow;
  std::copy_n(kept_.values.data() + start, rows.numRows(), values);
  if (nulls != nullptr) {
    if (kept_.nulls.empty()) {
      bits::fillBits(
          nulls, 0, static_cast<int32_t>(rows.numRows()), bits::kNotNull);
    } else {
      bits::copyBits(kept_.nulls.data(), start, nulls, 0, rows.numRows());
    }
  }
  stats_.numCopiedValues += rows.numRows();
  return true;
}

template <typename T>
void EncodedValuesDecoder<T>::keep(
    RowRange rows,
    const T* values,
    const uint64_t* nulls) {
  kept_.rows = rows;
  kept_.values.assign(values, values + rows.numRows());

  // Keep the nulls only when some value is null.
  kept_.nullsDecoded = nulls != nullptr;
  kept_.nulls.clear();
  if (nulls != nullptr &&
      !bits::isAllSet(nulls, 0, static_cast<int32_t>(rows.numRows()))) {
    kept_.nulls.resize(bits::nwords(rows.numRows()));
    bits::copyBits(nulls, 0, kept_.nulls.data(), 0, rows.numRows());
  }
}

template class EncodedValuesDecoder<int8_t>;
template class EncodedValuesDecoder<int16_t>;
template class EncodedValuesDecoder<int32_t>;
template class EncodedValuesDecoder<int64_t>;
template class EncodedValuesDecoder<uint8_t>;
template class EncodedValuesDecoder<uint16_t>;
template class EncodedValuesDecoder<uint32_t>;
template class EncodedValuesDecoder<uint64_t>;
template class EncodedValuesDecoder<float>;
template class EncodedValuesDecoder<double>;

} // namespace facebook::nimble
