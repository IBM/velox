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

#include "velox/dwio/nimble/selective/EncodedStreamReader.h"

#include <algorithm>
#include <cstring>
#include <limits>

#include "velox/dwio/nimble/common/ChunkHeader.h"
#include "velox/dwio/nimble/common/Exceptions.h"
#include "velox/dwio/nimble/compression/Compression.h"
#include "velox/dwio/nimble/encodings/common/EncodingPrefix.h"

namespace facebook::nimble {

using namespace facebook::velox;

EncodedStreamReader::EncodedStreamReader(
    std::unique_ptr<dwio::common::SeekableInputStream> input,
    DictionaryAlphabetLoader dictionaryAlphabetLoader,
    bool useVarintRowCount,
    memory::MemoryPool& pool)
    : input_{std::move(input)},
      dictionaryAlphabetLoader_{std::move(dictionaryAlphabetLoader)},
      useVarintRowCount_{useVarintRowCount},
      pool_{&pool} {}

void EncodedStreamReader::skipTo(int64_t position) {
  NIMBLE_CHECK_GE(position, position_, "Encoded stream cannot seek back");
  advance(position - position_, /*stream=*/nullptr);
}

EncodedStream EncodedStreamReader::read(int64_t numValues) {
  EncodedStream stream;
  advance(numValues, &stream);

  // A shared dictionary is loaded with the first values read, not skipped.
  if (dictionaryAlphabetLoader_ && !stream.chunks.empty()) {
    dictionaryAlphabet_ = dictionaryAlphabetLoader_();
    dictionaryAlphabetLoader_ = nullptr;
  }
  stream.dictionaryAlphabet = dictionaryAlphabet_;
  return stream;
}

void EncodedStreamReader::advance(int64_t numValues, EncodedStream* stream) {
  while (numValues > 0) {
    // Open the next chunk once the current one is consumed.
    if (chunk_ == nullptr || chunkOffset_ == chunkSize_) {
      loadNextChunk();
    }

    // Take what the chunk has. The rows start at the first chunk's offset.
    const auto count = static_cast<uint32_t>(
        std::min<int64_t>(numValues, chunkSize_ - chunkOffset_));
    if (stream != nullptr) {
      if (stream->chunks.empty()) {
        stream->rows = RowRange{chunkOffset_, chunkOffset_};
      }
      stream->chunks.push_back(chunk_);
      NIMBLE_CHECK_LE(
          count,
          std::numeric_limits<uint32_t>::max() - stream->rows.endRow,
          "Encoded stream run is too long");
      stream->rows.endRow += count;
    }

    // Move past the values taken.
    chunkOffset_ += count;
    position_ += count;
    numValues -= count;
  }
}

void EncodedStreamReader::loadNextChunk() {
  NIMBLE_CHECK_FILE(input_ != nullptr, "Stream without data has values");

  // The header gives the chunk's length and compression.
  char header[kChunkHeaderSize];
  readBytes(header, kChunkHeaderSize);
  const char* headerPosition = header;
  const auto [length, compressionType] = readChunkHeader(headerPosition);

  // Keep the chunk's encoding in a buffer of its own.
  BufferPtr chunk;
  switch (compressionType) {
    case CompressionType::Uncompressed:
      chunk = AlignedBuffer::allocate<char>(length, pool_);
      readBytes(chunk->asMutable<char>(), length);
      break;
    case CompressionType::Zstd:
    case CompressionType::Lz4: {
      BufferPtr compressed;
      chunk = Compression::uncompress(
          *pool_,
          compressionType,
          DataType::String,
          nextBytes(length, compressed),
          /*decompressCounter=*/nullptr);
      break;
    }
    default:
      NIMBLE_UNSUPPORTED("Unsupported compression type: {}", compressionType);
  }

  // The encoding's prefix gives its number of values.
  const auto numValues = EncodingPrefix::readRowCount(
      std::string_view{chunk->as<char>(), chunk->size()}, useVarintRowCount_);
  NIMBLE_CHECK_FILE_GT(numValues, 0, "Encoded chunk has no values");

  chunk_ = std::move(chunk);
  chunkSize_ = numValues;
  chunkOffset_ = 0;
}

std::string_view EncodedStreamReader::nextBytes(
    uint32_t size,
    BufferPtr& holder) {
  // The bytes are all in the current input buffer.
  if (inputSize_ >= size) {
    const std::string_view bytes{inputData_, size};
    inputData_ += size;
    inputSize_ -= size;
    return bytes;
  }

  // They span input buffers: gather them.
  holder = AlignedBuffer::allocate<char>(size, pool_);
  readBytes(holder->asMutable<char>(), size);
  return std::string_view{holder->as<char>(), size};
}

void EncodedStreamReader::readBytes(char* destination, size_t size) {
  while (size > 0) {
    // Refill from the stream once the current buffer is used up.
    if (inputSize_ == 0) {
      const void* buffer{nullptr};
      int bufferSize{0};
      NIMBLE_CHECK_FILE(
          input_->Next(&buffer, &bufferSize), "Encoded stream is truncated");
      inputData_ = static_cast<const char*>(buffer);
      inputSize_ = bufferSize;
    }

    // Copy what the buffer has.
    const auto numBytes = std::min(size, inputSize_);
    std::memcpy(destination, inputData_, numBytes);
    destination += numBytes;
    size -= numBytes;
    inputData_ += numBytes;
    inputSize_ -= numBytes;
  }
}

} // namespace facebook::nimble
