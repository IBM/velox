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
#include "velox/connectors/paimon/PaimonRangeBitmapIndex.h"

#include <algorithm>
#include <bit>
#include <numeric>

#include "velox/common/base/Exceptions.h"
#include "velox/connectors/paimon/PaimonJava.h"
#include "velox/connectors/paimon/PaimonRoaringBitmap.h"

namespace facebook::velox::connector::paimon {

PaimonRangeBitmapIndex::PaimonRangeBitmapIndex(
    const PaimonInsertTableHandle::WriteOptions::FileIndex& index,
    const Type& type,
    int32_t timestampPrecision,
    memory::MemoryPool* pool)
    : chunkSize_(index.rangeBitmapChunkSize),
      keys_(type, timestampPrecision, pool) {
  VELOX_CHECK_GE(chunkSize_, 0);
}

void PaimonRangeBitmapIndex::add(
    const DecodedVector& values,
    std::span<const vector_size_t> rows) {
  keys_.add(values, rows);
}

std::string PaimonRangeBitmapIndex::serialize() {
  // TODO: Allocate the vectors here and in serializeCodes(), which hold a
  // value for each key or row, from the memory pool as Velox buffers, so
  // that the pool tracks their memory.
  const auto numKeys = keys_.numKeys();
  std::vector<uint32_t> sorted(numKeys);
  std::iota(sorted.begin(), sorted.end(), 0);
  std::sort(sorted.begin(), sorted.end(), [&](uint32_t left, uint32_t right) {
    return keys_.compareKeys(left, right) < 0;
  });
  // The position of each key in 'sorted'.
  std::vector<uint32_t> codes(numKeys);
  for (uint32_t code = 0; code < numKeys; ++code) {
    codes[sorted[code]] = code;
  }
  const auto dictionary = serializeDictionary(sorted);
  std::string header;
  header.push_back(kVersion);
  PaimonJava::appendBigEndian(static_cast<int32_t>(keys_.numRows()), header);
  PaimonJava::appendBigEndian(static_cast<int32_t>(numKeys), header);
  if (numKeys > 0) {
    keys_.appendKey(sorted.front(), header);
    keys_.appendKey(sorted.back(), header);
  }
  PaimonJava::appendBigEndian(static_cast<int32_t>(dictionary.size()), header);
  std::string bytes;
  PaimonJava::appendBigEndian(static_cast<int32_t>(header.size()), bytes);
  bytes += header;
  bytes += dictionary;
  bytes += serializeCodes(codes);
  return bytes;
}

bool PaimonRangeBitmapIndex::tryAdd(uint32_t key, Chunk& chunk) const {
  if (keys_.keySize(key) >
      int64_t{chunkSize_} - static_cast<int64_t>(chunk.values.size())) {
    return false;
  }
  if (keys_.keyKind() == TypeKind::VARCHAR) {
    PaimonJava::appendBigEndian(
        static_cast<int32_t>(chunk.values.size()), chunk.offsets);
  }
  keys_.appendKey(key, chunk.values);
  ++chunk.numValues;
  return true;
}

std::string PaimonRangeBitmapIndex::serializeDictionary(
    const std::vector<uint32_t>& sorted) const {
  int32_t numChunks{0};
  std::string offsets;
  std::string chunks;
  std::string values;
  Chunk chunk;
  // Appends the head of 'chunk' to 'chunks', and its values after the first
  // to 'values'.
  const auto appendChunk = [&]() {
    const auto firstKey = sorted[chunk.firstCode];
    PaimonJava::appendBigEndian(static_cast<int32_t>(chunks.size()), offsets);
    chunks.push_back(kChunkVersion);
    keys_.appendKey(firstKey, chunks);
    PaimonJava::appendBigEndian(static_cast<int32_t>(chunk.firstCode), chunks);
    PaimonJava::appendBigEndian(static_cast<int32_t>(values.size()), chunks);
    PaimonJava::appendBigEndian(chunk.numValues, chunks);
    if (keys_.keyKind() == TypeKind::VARCHAR) {
      PaimonJava::appendBigEndian(
          static_cast<int32_t>(chunk.offsets.size()), chunks);
      PaimonJava::appendBigEndian(
          static_cast<int32_t>(chunk.values.size()), chunks);
    } else {
      PaimonJava::appendBigEndian(
          static_cast<int32_t>(chunk.values.size()), chunks);
      PaimonJava::appendBigEndian(keys_.keySize(firstKey), chunks);
    }
    values += chunk.offsets;
    values += chunk.values;
    ++numChunks;
  };
  // As ChunkedDictionary.Appender.append does: a chunk keeps its first value
  // in its head and the values after it in 'values'. The first value, of
  // code 0, starts the first chunk. Each later value, of a code above 0,
  // goes after the values of the open chunk if they still fit 'chunkSize_'
  // bytes, or else closes that chunk and starts the next one. A chunk size
  // of 0 makes each value start its own chunk.
  for (uint32_t code = 0; code < sorted.size(); ++code) {
    if (code > 0) {
      if (tryAdd(sorted[code], chunk)) {
        continue;
      }
      appendChunk();
    }
    chunk = {.firstCode = code, .numValues = 0, .offsets = {}, .values = {}};
  }
  if (!sorted.empty()) {
    appendChunk();
  }
  // The version, the number of chunks, and the sizes of the chunk offsets
  // and of the chunks.
  constexpr int32_t kHeaderSize{1 + 4 + 4 + 4};
  std::string bytes;
  PaimonJava::appendBigEndian(kHeaderSize, bytes);
  bytes.push_back(kDictionaryVersion);
  PaimonJava::appendBigEndian(numChunks, bytes);
  PaimonJava::appendBigEndian(static_cast<int32_t>(offsets.size()), bytes);
  PaimonJava::appendBigEndian(static_cast<int32_t>(chunks.size()), bytes);
  bytes += offsets;
  bytes += chunks;
  bytes += values;
  return bytes;
}

std::string PaimonRangeBitmapIndex::serializeCodes(
    const std::vector<uint32_t>& codes) const {
  const auto maxCode = static_cast<int64_t>(codes.size()) - 1;
  const auto numSlices = std::max<int32_t>(
      static_cast<int32_t>(std::bit_width(static_cast<uint64_t>(maxCode))), 1);
  std::vector<uint32_t> rows;
  rows.reserve(keys_.numRows());
  for (uint32_t row = 0; row < keys_.numRows(); ++row) {
    if (keys_.keyOf(row) != PaimonRowKeys::kNullKey) {
      rows.push_back(row);
    }
  }
  std::string indexes;
  std::string slices;
  std::vector<uint32_t> sliceRows;
  sliceRows.reserve(rows.size());
  for (int32_t bit = 0; bit < numSlices; ++bit) {
    sliceRows.clear();
    for (const auto row : rows) {
      if (((uint64_t{codes[keys_.keyOf(row)]} >> bit) & 1) != 0) {
        sliceRows.push_back(row);
      }
    }
    const auto slice = PaimonRoaringBitmap::serialize32(sliceRows);
    PaimonJava::appendBigEndian(static_cast<int32_t>(slices.size()), indexes);
    PaimonJava::appendBigEndian(static_cast<int32_t>(slice.size()), indexes);
    slices += slice;
  }
  const auto valueRows = PaimonRoaringBitmap::serialize32(rows);
  // The version, the number of slices, the sizes of the bitmap of the rows
  // of values and of the slice starts and sizes, then those starts and sizes.
  const auto headerSize = static_cast<int32_t>(1 + 1 + 4 + 4 + indexes.size());
  std::string bytes;
  PaimonJava::appendBigEndian(headerSize, bytes);
  bytes.push_back(kCodesVersion);
  bytes.push_back(static_cast<char>(numSlices));
  PaimonJava::appendBigEndian(static_cast<int32_t>(valueRows.size()), bytes);
  PaimonJava::appendBigEndian(static_cast<int32_t>(indexes.size()), bytes);
  bytes += indexes;
  bytes += valueRows;
  bytes += slices;
  return bytes;
}

} // namespace facebook::velox::connector::paimon
