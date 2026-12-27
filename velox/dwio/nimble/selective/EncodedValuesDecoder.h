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
#include <vector>

#include "velox/dwio/nimble/encodings/common/Encoding.h"
#include "velox/dwio/nimble/selective/CustomColumnDecoder.h"

namespace facebook::nimble {

/// Decodes rows of one EncodedStream for one consumer, such as the decoder of
/// one column in one batch, so that no value is decoded twice:
///
/// - Keeps the encoding of each chunk it reads open at its position, so a read
///   at or after that position continues it. A read before it reopens the
///   chunk.
/// - Keeps the values of a read when asked to, so that reading those rows
///   again copies them. Rows of a deduplicated ARRAY column share their run's
///   elements, so their consumer reads the same elements once per row.
///
/// Keeps every chunk it opens until it is destroyed or reset. Not thread-safe.
///
/// 'T' is the type the values are decoded to: a numeric C++ type, such as
/// int64_t for BIGINT elements, or uint32_t for array lengths.
template <typename T>
class EncodedValuesDecoder {
 public:
  /// Counts of the work done, to verify that no value is decoded twice.
  struct Stats {
    /// Number of times a chunk's encoding was opened.
    uint64_t numOpens{0};

    /// Number of values decoded from encodings, skipped ones excluded.
    uint64_t numDecodedValues{0};

    /// Number of values copied from kept rows instead of decoded.
    uint64_t numCopiedValues{0};
  };

  /// Decodes rows of 'stream' with 'options', which give the encodings' row
  /// count format. The stream gives its shared dictionary. The encodings
  /// allocate from 'pool'.
  EncodedValuesDecoder(
      EncodedStream stream,
      const Encoding::Options& options,
      velox::memory::MemoryPool& pool);

  /// Decodes 'rows' of the stream, numbered as EncodedStream::rows from the
  /// start of the first chunk, into values[0, rows.numRows()). The rows may
  /// span chunks. Sets nulls bits [0, rows.numRows()) when 'nulls' is not
  /// null, a set bit for a non-null value. A null value is left as is in
  /// 'values'. When 'keep' is true, also keeps the values, replacing any kept
  /// before, so that a later read within 'rows' copies them.
  void decode(RowRange rows, T* values, uint64_t* nulls, bool keep);

  /// Replaces the stream with 'stream', the rows that follow it, as the next
  /// batch of a column has them. Drops the kept values. When 'stream' starts in
  /// the last chunk of the old stream, keeps that chunk open, so that reading
  /// on from where the old stream ended doesn't open it again.
  void reset(EncodedStream stream);

  const Stats& stats() const {
    return stats_;
  }

 private:
  // A chunk, its first row in the stream, and its open encoding with the
  // position in the chunk of its next value.
  struct Chunk {
    velox::BufferPtr buffer;
    uint32_t firstRow{0};
    uint32_t numRows{0};
    std::unique_ptr<Encoding> encoding;
    uint32_t position{0};
  };

  // The values of rows kept for later reads, and their nulls when any is
  // null.
  struct KeptRows {
    RowRange rows;
    std::vector<T> values;
    std::vector<uint64_t> nulls;

    // Whether the nulls were decoded. A read that asks for nulls decodes
    // again when they were not.
    bool nullsDecoded{false};
  };

  // Copies the values of 'rows' from 'kept_' if it holds them. Returns whether
  // it did.
  bool copyKept(RowRange rows, T* values, uint64_t* nulls);

  // Decodes rows [offset, offset + count) of 'chunk' into 'values' from
  // 'outputOffset' on, and their nulls into the bits of 'nulls' from
  // 'outputOffset' on when not null.
  void decodeChunk(
      Chunk& chunk,
      uint32_t offset,
      uint32_t count,
      T* values,
      uint64_t* nulls,
      uint32_t outputOffset);

  // Keeps the values just decoded for 'rows'.
  void keep(RowRange rows, const T* values, const uint64_t* nulls);

  // Sets the chunks of 'stream', and its shared dictionary.
  void setStream(EncodedStream stream);

  Encoding::Options options_;
  velox::memory::MemoryPool* const pool_;
  std::vector<Chunk> chunks_;

  KeptRows kept_;
  Stats stats_;
};

} // namespace facebook::nimble
