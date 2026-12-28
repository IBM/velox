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

#include "velox/experimental/wave/dwio/parquet/ParquetDevicePages.h"

#include <cuda_runtime.h>

namespace facebook::velox::wave::parquet_pages {

namespace {

constexpr int32_t kBlockSize = 128;
constexpr int64_t kMaxInt32 = 0x7fffffff;

// Reads bytes up to 'end'. Each read that would pass 'end' or that finds
// invalid input clears 'ok' and returns 0.
struct ByteReader {
  const uint8_t* position;
  const uint8_t* end;
  bool ok{true};

  __device__ uint8_t byte() {
    if (position >= end) {
      ok = false;
      return 0;
    }
    return *position++;
  }

  __device__ void skip(int64_t numBytes) {
    if (numBytes < 0 || numBytes > end - position) {
      ok = false;
      position = end;
      return;
    }
    position += numBytes;
  }

  // ULEB128 of at most 10 bytes.
  __device__ uint64_t varint() {
    uint64_t value = 0;
    for (int32_t shift = 0; shift < 70; shift += 7) {
      const auto next = byte();
      if (!ok) {
        return 0;
      }
      value |= static_cast<uint64_t>(next & 0x7f) << shift;
      if ((next & 0x80) == 0) {
        return value;
      }
    }
    ok = false;
    return 0;
  }

  __device__ int64_t zigzag() {
    const auto value = varint();
    return static_cast<int64_t>(value >> 1) ^ -static_cast<int64_t>(value & 1);
  }

  __device__ uint32_t u32() {
    if (end - position < 4) {
      ok = false;
      position = end;
      return 0;
    }
    const uint32_t value = position[0] | (position[1] << 8) |
        (position[2] << 16) | (static_cast<uint32_t>(position[3]) << 24);
    position += 4;
    return value;
  }
};

// Thrift compact protocol types.
constexpr uint8_t kBoolTrue = 1;
constexpr uint8_t kBoolFalse = 2;
constexpr uint8_t kByte = 3;
constexpr uint8_t kI16 = 4;
constexpr uint8_t kI32 = 5;
constexpr uint8_t kI64 = 6;
constexpr uint8_t kDouble = 7;
constexpr uint8_t kBinary = 8;
constexpr uint8_t kList = 9;
constexpr uint8_t kSet = 10;
constexpr uint8_t kMap = 11;
constexpr uint8_t kStruct = 12;

constexpr int32_t kMaxDepth = 16;

// Reads the header of the next field of a struct. Returns false at the end
// of the struct.
__device__ bool
fieldHeader(ByteReader& reader, int16_t& lastId, int16_t& id, uint8_t& type) {
  const auto header = reader.byte();
  if (!reader.ok || header == 0) {
    return false;
  }
  type = header & 0xf;
  const auto delta = header >> 4;
  id = delta == 0 ? static_cast<int16_t>(reader.zigzag())
                  : static_cast<int16_t>(lastId + delta);
  lastId = id;
  return reader.ok;
}

__device__ void skipValue(ByteReader& reader, uint8_t type, int32_t depth);

// Skips an element of a list, set or map, where a bool takes a byte.
__device__ void skipElement(ByteReader& reader, uint8_t type, int32_t depth) {
  if (type == kBoolTrue || type == kBoolFalse) {
    reader.skip(1);
    return;
  }
  skipValue(reader, type, depth);
}

// Skips a value of 'type'. A bool field has its value in its header.
__device__ void skipValue(ByteReader& reader, uint8_t type, int32_t depth) {
  if (depth > kMaxDepth) {
    reader.ok = false;
    return;
  }
  switch (type) {
    case kBoolTrue:
    case kBoolFalse:
      return;
    case kByte:
      reader.skip(1);
      return;
    case kI16:
    case kI32:
    case kI64:
      reader.varint();
      return;
    case kDouble:
      reader.skip(8);
      return;
    case kBinary:
      reader.skip(static_cast<int64_t>(reader.varint()));
      return;
    case kList:
    case kSet: {
      const auto header = reader.byte();
      int64_t size = header >> 4;
      if (size == 15) {
        size = static_cast<int64_t>(reader.varint());
      }
      const uint8_t elementType = header & 0xf;
      for (int64_t i = 0; i < size && reader.ok; ++i) {
        skipElement(reader, elementType, depth + 1);
      }
      return;
    }
    case kMap: {
      const auto size = static_cast<int64_t>(reader.varint());
      if (size == 0) {
        return;
      }
      const auto types = reader.byte();
      for (int64_t i = 0; i < size && reader.ok; ++i) {
        skipElement(reader, types >> 4, depth + 1);
        skipElement(reader, types & 0xf, depth + 1);
      }
      return;
    }
    case kStruct: {
      int16_t lastId = 0;
      int16_t id;
      uint8_t fieldType;
      while (fieldHeader(reader, lastId, id, fieldType)) {
        skipValue(reader, fieldType, depth + 1);
      }
      return;
    }
    default:
      reader.ok = false;
  }
}

// Reads an i32 field. Fails if the field is of another type.
__device__ int32_t readI32(ByteReader& reader, uint8_t type) {
  if (type != kI32) {
    reader.ok = false;
    return 0;
  }
  const auto value = reader.zigzag();
  if (value < -kMaxInt32 - 1 || value > kMaxInt32) {
    reader.ok = false;
  }
  return static_cast<int32_t>(value);
}

// Reads an i32 field that holds an enum value of at most 255.
__device__ uint8_t readEnum(ByteReader& reader, uint8_t type) {
  const auto value = readI32(reader, type);
  if (value < 0 || value > 255) {
    reader.ok = false;
  }
  return static_cast<uint8_t>(value);
}

// DataPageHeader.
__device__ void readDataHeader(ByteReader& reader, PageRecord& record) {
  int16_t lastId = 0;
  int16_t id;
  uint8_t type;
  while (fieldHeader(reader, lastId, id, type)) {
    switch (id) {
      case 1:
        record.numValues = readI32(reader, type);
        break;
      case 2:
        record.encoding = readEnum(reader, type);
        break;
      case 3:
        record.definitionEncoding = readEnum(reader, type);
        break;
      case 4:
        record.repetitionEncoding = readEnum(reader, type);
        break;
      default:
        skipValue(reader, type, 1);
    }
  }
}

// DictionaryPageHeader.
__device__ void readDictionaryHeader(ByteReader& reader, PageRecord& record) {
  int16_t lastId = 0;
  int16_t id;
  uint8_t type;
  while (fieldHeader(reader, lastId, id, type)) {
    switch (id) {
      case 1:
        record.numValues = readI32(reader, type);
        break;
      case 2:
        record.encoding = readEnum(reader, type);
        break;
      default:
        skipValue(reader, type, 1);
    }
  }
}

// DataPageHeaderV2.
__device__ void readDataHeaderV2(ByteReader& reader, PageRecord& record) {
  int16_t lastId = 0;
  int16_t id;
  uint8_t type;
  while (fieldHeader(reader, lastId, id, type)) {
    switch (id) {
      case 1:
        record.numValues = readI32(reader, type);
        break;
      case 2:
        record.numNulls = readI32(reader, type);
        break;
      case 4:
        record.encoding = readEnum(reader, type);
        break;
      case 5:
        record.definitionBytes = readI32(reader, type);
        break;
      case 6:
        record.repetitionBytes = readI32(reader, type);
        break;
      case 7:
        if (type != kBoolTrue && type != kBoolFalse) {
          reader.ok = false;
        }
        record.isCompressed = type == kBoolTrue;
        break;
      default:
        skipValue(reader, type, 1);
    }
  }
}

// Reads the PageHeader at the reader into 'record'. Returns false if it is
// invalid or misses a required field.
__device__ bool readPageHeader(ByteReader& reader, PageRecord& record) {
  record = PageRecord{};
  record.isCompressed = 1;
  bool hasType = false;
  bool hasUncompressedSize = false;
  bool hasCompressedSize = false;
  int16_t lastId = 0;
  int16_t id;
  uint8_t type;
  while (fieldHeader(reader, lastId, id, type)) {
    switch (id) {
      case 1:
        record.type = readEnum(reader, type);
        hasType = true;
        break;
      case 2:
        record.uncompressedSize = readI32(reader, type);
        hasUncompressedSize = true;
        break;
      case 3:
        record.compressedSize = readI32(reader, type);
        hasCompressedSize = true;
        break;
      case 5:
        if (type != kStruct) {
          reader.ok = false;
          break;
        }
        readDataHeader(reader, record);
        record.headers |= PageHeaders::kData;
        break;
      case 7:
        if (type != kStruct) {
          reader.ok = false;
          break;
        }
        readDictionaryHeader(reader, record);
        record.headers |= PageHeaders::kDictionary;
        break;
      case 8:
        if (type != kStruct) {
          reader.ok = false;
          break;
        }
        readDataHeaderV2(reader, record);
        record.headers |= PageHeaders::kDataV2;
        break;
      default:
        skipValue(reader, type, 1);
    }
  }
  return reader.ok && hasType && hasUncompressedSize && hasCompressedSize &&
      record.type <= static_cast<uint8_t>(PageType::kDataV2);
}

// One thread per chunk. Each header gives where the next one is.
__global__ void walkKernel(
    const WalkChunk* chunks,
    int32_t numChunks,
    PageRecord* records,
    WalkResult* results) {
  const auto index = blockIdx.x * blockDim.x + threadIdx.x;
  if (index >= numChunks) {
    return;
  }
  const auto chunk = chunks[index];
  WalkResult result{0, static_cast<int32_t>(PageError::kOk)};
  int64_t offset = 0;
  int64_t numEntries = 0;
  while (offset < chunk.size && numEntries < chunk.numEntries) {
    ByteReader reader{chunk.data + offset, chunk.data + chunk.size};
    PageRecord record;
    if (!readPageHeader(reader, record)) {
      result.error = static_cast<int32_t>(PageError::kBadHeader);
      break;
    }
    record.bodyOffset = reader.position - chunk.data;
    if (record.compressedSize < 0 ||
        record.bodyOffset + record.compressedSize > chunk.size) {
      result.error = static_cast<int32_t>(PageError::kBadPageSize);
      break;
    }
    if (record.type == static_cast<uint8_t>(PageType::kData) ||
        record.type == static_cast<uint8_t>(PageType::kDataV2)) {
      numEntries += record.numValues;
    }
    if (result.numRecords < chunk.maxRecords) {
      records[chunk.firstRecord + result.numRecords] = record;
    }
    ++result.numRecords;
    offset = record.bodyOffset + record.compressedSize;
  }
  results[index] = result;
}

// Takes the u32 length and the bytes of a run of levels of a page v1.
__device__ bool takeLevelRun(
    ByteReader& reader,
    int64_t& begin,
    int64_t& end,
    const uint8_t* base) {
  const auto length = reader.u32();
  begin = reader.position - base;
  reader.skip(length);
  end = reader.position - base;
  return reader.ok;
}

// Returns the number of 'numEntries' RLE / bit-packed hybrid levels of
// 'bitWidth' bits that are at least 'threshold'. Returns -1 if the runs have
// fewer levels or are invalid.
__device__ int32_t countAtLeast(
    ByteReader reader,
    int32_t numEntries,
    int32_t bitWidth,
    int32_t threshold) {
  int32_t count = 0;
  int32_t remaining = numEntries;
  const int32_t valueBytes = (bitWidth + 7) / 8;
  const uint32_t mask = bitWidth == 32 ? ~0U : (1U << bitWidth) - 1;
  while (remaining > 0) {
    const auto header = reader.varint();
    if (!reader.ok) {
      return -1;
    }
    if ((header & 1) == 0) {
      const auto runLength = header >> 1;
      if (runLength == 0) {
        return -1;
      }
      uint32_t value = 0;
      for (int32_t i = 0; i < valueBytes; ++i) {
        value |= static_cast<uint32_t>(reader.byte()) << (8 * i);
      }
      if (!reader.ok) {
        return -1;
      }
      const auto taken = static_cast<int32_t>(
          runLength < static_cast<uint64_t>(remaining) ? runLength : remaining);
      if (static_cast<int32_t>(value & mask) >= threshold) {
        count += taken;
      }
      remaining -= taken;
      continue;
    }
    const auto numGroups = header >> 1;
    if (numGroups == 0) {
      return -1;
    }
    const uint64_t runValues = numGroups * 8;
    const auto taken = static_cast<int32_t>(
        runValues < static_cast<uint64_t>(remaining) ? runValues : remaining);
    const int64_t neededBytes =
        (static_cast<int64_t>(taken) * bitWidth + 7) / 8;
    if (neededBytes > reader.end - reader.position) {
      return -1;
    }
    const uint8_t* bytes = reader.position;
    for (int32_t i = 0; i < taken; ++i) {
      const int64_t bit = static_cast<int64_t>(i) * bitWidth;
      uint64_t word = 0;
      const int64_t firstByte = bit / 8;
      const int64_t lastByte = (bit + bitWidth - 1) / 8;
      for (int64_t b = firstByte; b <= lastByte; ++b) {
        word |= static_cast<uint64_t>(bytes[b]) << (8 * (b - firstByte));
      }
      const auto value = static_cast<uint32_t>(word >> (bit % 8)) & mask;
      if (static_cast<int32_t>(value) >= threshold) {
        ++count;
      }
    }
    remaining -= taken;
    const int64_t runBytes = static_cast<int64_t>(numGroups) * bitWidth;
    reader.position += runBytes < reader.end - reader.position
        ? runBytes
        : reader.end - reader.position;
  }
  return count;
}

// Checks that 'numValues' BYTE_ARRAY values fill [position, end) exactly.
__device__ bool checkPlainStrings(ByteReader reader, int32_t numValues) {
  for (int32_t i = 0; i < numValues; ++i) {
    const auto length = reader.u32();
    reader.skip(length);
    if (!reader.ok) {
      return false;
    }
  }
  return reader.position == reader.end;
}

// Checks the DELTA_BINARY_PACKED header and the miniblocks of at most
// 'numRows' values. The device decoder takes at most 64 miniblocks per block
// and byte aligned miniblocks.
__device__ bool checkDelta(ByteReader reader, int32_t numRows) {
  const auto blockSize = reader.varint();
  const auto numMiniblocks = reader.varint();
  if (!reader.ok || blockSize == 0 || blockSize > kMaxInt32 ||
      numMiniblocks == 0 || numMiniblocks > 64 ||
      blockSize % numMiniblocks != 0) {
    return false;
  }
  const auto numValues = reader.varint();
  reader.varint();
  if (!reader.ok || numValues > static_cast<uint64_t>(numRows)) {
    return false;
  }
  const auto valuesPerMiniblock = blockSize / numMiniblocks;
  if (valuesPerMiniblock % 8 != 0) {
    return false;
  }
  auto remaining = numValues > 0 ? numValues - 1 : 0;
  while (remaining > 0) {
    reader.varint();
    if (!reader.ok ||
        reader.end - reader.position < static_cast<int64_t>(numMiniblocks)) {
      return false;
    }
    const uint8_t* widths = reader.position;
    reader.position += numMiniblocks;
    const auto inBlock = blockSize < remaining ? blockSize : remaining;
    const auto usedMiniblocks = 1 + (inBlock - 1) / valuesPerMiniblock;
    for (uint64_t i = 0; i < usedMiniblocks; ++i) {
      const uint64_t width = widths[i];
      if (width > 64 || valuesPerMiniblock * width > kMaxInt32) {
        return false;
      }
      reader.skip(static_cast<int64_t>(valuesPerMiniblock * width / 8));
      if (!reader.ok) {
        return false;
      }
    }
    remaining -= inBlock;
  }
  return true;
}

__device__ PageError checkPage(const PageCheck& page, PageCheckResult& result) {
  const uint8_t* base = page.base;
  result.repetitionBegin = 0;
  result.repetitionEnd = 0;
  result.definitionBegin = page.levelsOffset;
  result.definitionEnd = page.levelsEnd;
  result.valuesOffset = page.valuesOffset;
  result.numNonNulls = page.numEntries;
  if (page.flags & PageCheckFlags::kLengthPrefix) {
    ByteReader reader{base + page.levelsOffset, base + page.levelsEnd};
    if ((page.flags & PageCheckFlags::kRepetition) &&
        !takeLevelRun(
            reader, result.repetitionBegin, result.repetitionEnd, base)) {
      return PageError::kBadLevels;
    }
    if (!takeLevelRun(
            reader, result.definitionBegin, result.definitionEnd, base)) {
      return PageError::kBadLevels;
    }
    result.valuesOffset = reader.position - base;
  }
  if (page.flags & PageCheckFlags::kCountNonNulls) {
    result.numNonNulls = countAtLeast(
        ByteReader{base + result.definitionBegin, base + result.definitionEnd},
        page.numEntries,
        page.definitionBitWidth,
        page.maxDefine);
    if (result.numNonNulls < 0) {
      return PageError::kBadLevels;
    }
  }
  const ByteReader values{base + result.valuesOffset, base + page.pageEnd};
  switch (static_cast<ValueCheck>(page.valueCheck)) {
    case ValueCheck::kNone:
      return PageError::kOk;
    case ValueCheck::kPlain:
      if (page.plainBitWidth == 0) {
        return checkPlainStrings(values, result.numNonNulls)
            ? PageError::kOk
            : PageError::kBadValues;
      }
      return (static_cast<int64_t>(result.numNonNulls) * page.plainBitWidth +
              7) / 8 <=
              page.pageEnd - result.valuesOffset
          ? PageError::kOk
          : PageError::kBadValues;
    case ValueCheck::kDelta:
      return checkDelta(values, page.numEntries) ? PageError::kOk
                                                 : PageError::kBadValues;
  }
  return PageError::kBadValues;
}

// One thread per page.
__global__ void checkKernel(
    const PageCheck* pages,
    int32_t numPages,
    PageCheckResult* results) {
  const auto index = blockIdx.x * blockDim.x + threadIdx.x;
  if (index >= numPages) {
    return;
  }
  const auto page = pages[index];
  PageCheckResult result;
  result.error = static_cast<int32_t>(checkPage(page, result));
  results[index] = result;
}

int32_t numBlocks(int32_t numThreads) {
  return (numThreads + kBlockSize - 1) / kBlockSize;
}

} // namespace

void launchWalk(
    const WalkChunk* chunks,
    int32_t numChunks,
    PageRecord* records,
    WalkResult* results,
    cudaStream_t stream) {
  if (numChunks == 0) {
    return;
  }
  walkKernel<<<numBlocks(numChunks), kBlockSize, 0, stream>>>(
      chunks, numChunks, records, results);
}

void launchCheck(
    const PageCheck* pages,
    int32_t numPages,
    PageCheckResult* results,
    cudaStream_t stream) {
  if (numPages == 0) {
    return;
  }
  checkKernel<<<numBlocks(numPages), kBlockSize, 0, stream>>>(
      pages, numPages, results);
}

} // namespace facebook::velox::wave::parquet_pages
