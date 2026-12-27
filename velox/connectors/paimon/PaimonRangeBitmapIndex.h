/*
 * Copyright (c) Facebook, Inc. and its affiliates.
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
#include <span>
#include <string>
#include <vector>

#include "velox/connectors/paimon/PaimonColumnIndex.h"
#include "velox/connectors/paimon/PaimonInsertTableHandle.h"
#include "velox/connectors/paimon/PaimonRowKeys.h"

namespace facebook::velox::connector::paimon {

/// The sorted values and the position of the value of each row among them, as
/// Paimon Java's RangeBitmapFileIndex writes them: a dictionary of the values
/// in chunks, and a bit-sliced index of the position in the dictionary of the
/// value of each row.
class PaimonRangeBitmapIndex : public PaimonColumnIndex {
 public:
  /// Range bitmap index 'index' of values of 'type', of Paimon precision
  /// 'timestampPrecision' for a TIMESTAMP, in buffers of 'pool'.
  PaimonRangeBitmapIndex(
      const PaimonInsertTableHandle::WriteOptions::FileIndex& index,
      const Type& type,
      int32_t timestampPrecision,
      memory::MemoryPool* pool);

  void add(const DecodedVector& values, std::span<const vector_size_t> rows)
      override;

  /// RangeBitmap.Appender.serialize. Numbers are big endian, with their sizes
  /// in bytes below:
  ///
  ///   +----------------------------------------------------------+
  ///   | size of the header (4)                                   |
  ///   | version 1 (1) | number of rows (4)                       |  header
  ///   | number of values (4)                                     |
  ///   | smallest value | largest value, unless there are none    |
  ///   | size of the dictionary (4)                               |
  ///   +----------------------------------------------------------+
  ///   | dictionary of the values in the order of Java's          |
  ///   |   comparator: serializeDictionary()                      |
  ///   +----------------------------------------------------------+
  ///   | bit-sliced index of the position in the dictionary of    |
  ///   |   the value of each row: serializeCodes()                |
  ///   +----------------------------------------------------------+
  std::string serialize() override;

 private:
  // Version of the index, RangeBitmap.CURRENT_VERSION.
  static constexpr char kVersion{1};

  // Version of the dictionary, ChunkedDictionary.CURRENT_VERSION.
  static constexpr char kDictionaryVersion{1};

  // Version of a chunk of the dictionary, the CURRENT_VERSION of
  // FixedLengthChunk and VariableLengthChunk.
  static constexpr char kChunkVersion{1};

  // Version of the bit-sliced index of the codes of the rows,
  // BitSliceIndexBitmap.CURRENT_VERSION.
  static constexpr char kCodesVersion{1};

  // A chunk of the dictionary: FixedLengthChunk, or VariableLengthChunk of
  // strings, which has the offset of each value after the first.
  struct Chunk {
    // Position of the first value of the chunk in the dictionary.
    uint32_t firstCode{0};
    // Number of the values after the first, and their offsets and bytes.
    int32_t numValues{0};
    std::string offsets{};
    std::string values{};
  };

  // Adds the value of 'key' to 'chunk' unless its values after the first would
  // take more than 'chunkSize_' bytes, as tryAdd of FixedLengthChunk and
  // VariableLengthChunk does. Returns whether it added the value.
  // VariableLengthChunk also limits the offsets of the values to 'chunkSize_'
  // bytes, which the limit of the values implies: each value takes at least
  // the 4 bytes of its offset.
  bool tryAdd(uint32_t key, Chunk& chunk) const;

  // ChunkedDictionary.Appender.serialize of the keys 'sorted'. Numbers are big
  // endian, with their sizes in bytes below:
  //
  //   +----------------------------------------------------------+
  //   | size of the header (4)                                   |
  //   | version 1 (1) | number of chunks (4)                     |  header
  //   | size of the chunk offsets (4) | size of the chunks (4)   |
  //   +----------------------------------------------------------+
  //   | offset of each chunk in the chunks (4)                   |
  //   +----------------------------------------------------------+
  //   | chunks: the head of each chunk, below                    |
  //   +----------------------------------------------------------+
  //   | the values after the first of each chunk, below          |
  //   +----------------------------------------------------------+
  //
  // A chunk of strings, VariableLengthChunk, finds its values after the first
  // by their offsets, as strings differ in size:
  //
  //   +----------------------------------------------------------+
  //   | version 1 (1) | first value | position of the value (4)  |  head
  //   | offset of its values after the first in the values (4)   |
  //   | number of its values after the first (4)                 |
  //   | size of their offsets (4) | size of the values (4)       |
  //   +----------------------------------------------------------+
  //   | offset of each value in the values (4) | the values      |  values
  //   +----------------------------------------------------------+
  //
  // A chunk of other values, FixedLengthChunk, holds values of one size, so it
  // finds its value i after the first at i times the size of a value:
  //
  //   +----------------------------------------------------------+
  //   | version 1 (1) | first value | position of the value (4)  |  head
  //   | offset of its values after the first in the values (4)   |
  //   | number of its values after the first (4)                 |
  //   | size of the values (4) | size of a value (4)             |
  //   +----------------------------------------------------------+
  //   | the values                                               |  values
  //   +----------------------------------------------------------+
  std::string serializeDictionary(const std::vector<uint32_t>& sorted) const;

  // BitSliceIndexBitmap.Appender.serialize of the code of each row: the
  // position in the dictionary of the value of the row, 'codes' of its key.
  // Numbers are big endian, with their sizes in bytes below:
  //
  //   +----------------------------------------------------------+
  //   | size of the header (4)                                   |
  //   | version 1 (1) | number of slices (1)                     |  header
  //   | size of the bitmap of the rows of values (4)             |
  //   | size of the slice starts and sizes (4)                   |
  //   | start (4) and size (4) of each slice in the slices       |
  //   +----------------------------------------------------------+
  //   | bitmap of the rows of values, the non-null rows          |
  //   +----------------------------------------------------------+
  //   | slices: the bitmap of the rows of each bit of the codes, |
  //   |   lowest first                                           |
  //   +----------------------------------------------------------+
  //
  // Java makes a slice of each bit of the largest code as a long, and at least
  // one, so 64 when there are no values.
  std::string serializeCodes(const std::vector<uint32_t>& codes) const;

  // The 'chunk-size' option: the most bytes of the values that a chunk of the
  // dictionary holds after its first value.
  const int32_t chunkSize_;
  // Keys of the rows.
  PaimonRowKeys keys_;
};

} // namespace facebook::velox::connector::paimon
