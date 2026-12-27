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

#include <cstdint>
#include <memory>
#include <string_view>

#include "velox/dwio/common/SeekableInputStream.h"
#include "velox/dwio/nimble/selective/CustomColumnDecoder.h"
#include "velox/dwio/nimble/selective/ReaderBase.h"

namespace facebook::nimble {

/// Reads the chunks of a stream in order and hands out the chunks that hold
/// runs of values, without decoding them. Each chunk is decompressed once into
/// a buffer of its own, which every run in the chunk shares. Input buffers are
/// reused by the stream, so a chunk is copied out of them even when it is not
/// compressed.
class EncodedStreamReader {
 public:
  /// 'input' is null when the stripe has no data for the stream. Chunks are
  /// allocated from 'pool'.
  EncodedStreamReader(
      std::unique_ptr<velox::dwio::common::SeekableInputStream> input,
      DictionaryAlphabetLoader dictionaryAlphabetLoader,
      bool useVarintRowCount,
      velox::memory::MemoryPool& pool);

  /// Returns the position in the stream of the next value.
  int64_t position() const {
    return position_;
  }

  /// Skips values up to 'position', which must not be behind the current one.
  void skipTo(int64_t position);

  /// Returns the chunks that hold the next 'numValues' values, and the values'
  /// rows as a half-open range measured from the start of the first chunk.
  EncodedStream read(int64_t numValues);

 private:
  // Moves past 'numValues' values, appending the chunks that hold them to
  // 'stream' when it is not null.
  void advance(int64_t numValues, EncodedStream* stream);

  // Reads the next chunk header and the chunk it describes.
  void loadNextChunk();

  // Returns a contiguous view of the next 'size' bytes. Copies them into
  // 'holder' when they span input buffers. A view into the input buffer is
  // valid only until the next refill.
  std::string_view nextBytes(uint32_t size, velox::BufferPtr& holder);

  // Copies the next 'size' bytes to 'destination'.
  void readBytes(char* destination, size_t size);

  const std::unique_ptr<velox::dwio::common::SeekableInputStream> input_;
  DictionaryAlphabetLoader dictionaryAlphabetLoader_;
  const bool useVarintRowCount_;
  velox::memory::MemoryPool* const pool_;

  // Unread bytes of the current input buffer.
  const char* inputData_{nullptr};
  size_t inputSize_{0};

  std::shared_ptr<const SharedDictionaryAlphabet> dictionaryAlphabet_;

  // The chunk holding the next value, its number of values, and the next
  // value's offset in it.
  velox::BufferPtr chunk_;
  uint32_t chunkSize_{0};
  uint32_t chunkOffset_{0};

  int64_t position_{0};
};

} // namespace facebook::nimble
