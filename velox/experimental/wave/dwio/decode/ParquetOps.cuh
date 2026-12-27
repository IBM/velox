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

/// Device side access to the Parquet encodings that encoding trees do not
/// share with Nimble: the RLE / bit-packed hybrid encoding of levels and
/// dictionary indices. Must only include headers that are registered for
/// NVRTC (see jit/make_headers.sh).

#include "velox/experimental/wave/dwio/decode/EncodingOps.cuh"

namespace facebook::velox::wave::detail {

/// A run of a hybrid stream: its first value and either its repeated value
/// (info >= 0) or -1 - the byte offset of its bit-packed values from the
/// start of the column data (info < 0).
struct RleBpRun {
  int32_t start;
  int32_t info;
};

/// The run table that prepareRleBpRuns() writes to the aux data of a kRleBp
/// node: the number of runs, the bit width, then the runs and a run whose
/// start is the number of values of all runs.
struct RleBpTable {
  int32_t numRuns;
  int32_t bitWidth;

  __device__ const RleBpRun* runs() const {
    return reinterpret_cast<const RleBpRun*>(this + 1);
  }

  __device__ RleBpRun* runs() {
    return reinterpret_cast<RleBpRun*>(this + 1);
  }

  /// Returns the run that contains value 'row'.
  __device__ int32_t findRun(int32_t row) const {
    const auto* table = runs();
    int32_t low = 0;
    int32_t high = numRuns - 1;
    while (low < high) {
      const int32_t middle = (low + high + 1) / 2;
      if (table[middle].start <= row) {
        low = middle;
      } else {
        high = middle - 1;
      }
    }
    return low;
  }

  /// Returns value 'row' of run 'run'.
  __device__ uint32_t value(const char* base, int32_t run, int32_t row) const {
    const auto& r = runs()[run];
    if (r.info >= 0 || bitWidth == 0) {
      return r.info >= 0 ? static_cast<uint32_t>(r.info) : 0;
    }
    return loadBits<uint32_t>(base + (-1 - r.info), row - r.start, bitWidth);
  }
};

inline __device__ const RleBpTable& rleBpTable(
    const EncodingContext& c,
    const EncodingNode& n) {
  return *reinterpret_cast<const RleBpTable*>(c.aux + n.aux);
}

/// Values of a hybrid stream, e.g. dictionary indices. The run of a row is
/// found by binary search in the run table.
template <typename T>
struct NRleBp {
  template <typename R>
  static __device__ R get(const EncodingContext& c, int32_t node, int32_t row) {
    const auto& table = rleBpTable(c, c.nodes[node]);
    return static_cast<R>(table.value(c.base, table.findRun(row), row));
  }
};

/// Definition levels as a bool encoding of nulls: a row is non-null if its
/// level is at least the 'value' of the node.
struct NLevelBits {
  template <int32_t kBlockSize>
  static __device__ void setBits(
      const EncodingContext& c,
      int32_t node,
      int32_t first,
      int32_t numRows,
      bool polarity,
      uint64_t* bits,
      int32_t* /*temp*/) {
    const auto& n = c.nodes[node];
    const auto& table = rleBpTable(c, n);
    const auto* runs = table.runs();
    const auto threshold = static_cast<uint32_t>(n.value);
    setBitsFrom<kBlockSize>(bits, first, numRows, [&](int32_t lo) {
      const int32_t hi = min(lo + 64, numRows);
      int32_t run = table.findRun(lo);
      uint64_t word = 0;
      for (int32_t row = lo; row < hi; ++row) {
        while (run + 1 < table.numRuns && runs[run + 1].start <= row) {
          ++run;
        }
        const bool nonNull = table.value(c.base, run, row) >= threshold;
        if (nonNull == polarity) {
          word |= 1ULL << (row - lo);
        }
      }
      return word;
    });
  }
};

/// PLAIN BYTE_ARRAY values as StringViews. A value ends 4 bytes before the
/// start of the next, which is after the length of the next.
struct NPlainByteArray {
  template <typename R>
  static __device__ R get(const EncodingContext& c, int32_t node, int32_t row) {
    const auto* offsets =
        reinterpret_cast<const int32_t*>(c.aux + c.nodes[node].aux);
    const int32_t begin = offsets[row];
    return static_cast<R>(
        makeStringView(c.base + begin, offsets[row + 1] - begin - 4));
  }
};

/// Makes the offsets of the values of a kPlainByteArray node. Each length is
/// at the position the length before it gives, so one thread walks them.
template <int32_t kBlockSize>
__device__ void preparePlainByteArray(GpuDecode* op) {
  const auto c = prepareContext(op);
  const auto& n = c.nodes[op->data.encoded.node];
  if (threadIdx.x == 0) {
    auto* offsets =
        reinterpret_cast<int32_t*>(op->data.encoded.column.aux + n.aux);
    const auto* base = reinterpret_cast<const uint8_t*>(c.base);
    int64_t position = n.dataOffset;
    int32_t row = 0;
    while (row < n.numRows && position + 4 <= n.extra) {
      const auto* length = base + position;
      offsets[row++] = static_cast<int32_t>(position + 4);
      position += 4 +
          (length[0] | (length[1] << 8) | (length[2] << 16) |
           (static_cast<uint32_t>(length[3]) << 24));
    }
    offsets[row] = static_cast<int32_t>(position + 4);
  }
  __syncthreads();
}

/// Returns the level of entry 'entry' of the levels of kRleBp node 'node'.
inline __device__ int32_t
levelAt(const EncodingContext& c, int32_t node, int32_t entry) {
  const auto& table = rleBpTable(c, c.nodes[node]);
  return static_cast<int32_t>(table.value(c.base, table.findRun(entry), entry));
}

/// Makes the rank bitmap of the non-null rows of a struct from the
/// definition levels of a leaf below it. A row is non-null if its level is at
/// least the struct's level. If the leaf is below an array or map that the
/// struct is not, the chunks are kLevelLengths nodes and the rows start where
/// their LevelRules say. Otherwise they are kRleBp nodes with an entry per
/// row. Like prepareStructNulls().
template <int32_t kBlockSize>
__device__ void prepareLevelStructNulls(GpuDecode* op) {
  const auto& encoded = op->data.encoded;
  const auto c = prepareContext(op);
  const auto& column = encoded.column;
  const bool repeated =
      c.nodes[column.chunks[0].root].encoding == ParquetEncoding::kLevelLengths;
  const auto& last = column.chunks[column.numChunks - 1];
  const int32_t numRows =
      repeated ? column.streamRows : last.firstRow + c.nodes[last.root].numRows;
  auto* bits =
      reinterpret_cast<uint64_t*>(column.aux + RankBitmap::countBytes(numRows));
  if (repeated) {
    for (auto i = threadIdx.x; i < (numRows + 63) / 64; i += kBlockSize) {
      bits[i] = 0;
    }
    __syncthreads();
  }
  __shared__ int32_t total;
  int32_t rowBase = 0;
  for (auto i = 0; i < column.numChunks; ++i) {
    const auto& chunk = column.chunks[i];
    const auto& page = c.nodes[chunk.root];
    if (!repeated) {
      NLevelBits::setBits<kBlockSize>(
          c, chunk.root, chunk.firstRow, page.numRows, true, bits, op->temp);
      __syncthreads();
      continue;
    }
    const auto rules = LevelRules::unpack(page.value);
    for (int32_t first = 0; first < page.numRows; first += kBlockSize) {
      const auto entry = first + threadIdx.x;
      bool isStart = false;
      int32_t define = 0;
      if (entry < page.numRows &&
          levelAt(c, page.children[0], entry) <= rules.rowRepeat) {
        define = levelAt(c, page.children[1], entry);
        isStart = true;
      }
      const int32_t row = rowBase +
          exclusiveSum<int32_t, kBlockSize>(isStart ? 1 : 0, &total, op->temp);
      if (isStart && row < numRows && define >= rules.nonNullDefine) {
        atomicOr(
            reinterpret_cast<unsigned long long*>(&bits[row >> 6]),
            1ULL << (row & 63));
      }
      rowBase += total;
      __syncthreads();
    }
  }
  rankCounts<kBlockSize>(
      numRows, bits, reinterpret_cast<int32_t*>(column.aux), op->temp);
  __syncthreads();
}

/// Makes the element starts, null flags and element ends of the rows of an
/// array or map from the levels of a leaf below it, one kLevelLengths node
/// per page. The rows and elements are numbered as the LevelRules of the
/// pages say. A row has elements if the definition level of its first entry
/// reaches the element level, else it has none. Below another array or map,
/// 'streamRows' is a bound on the rows and the rows past the last are not
/// set. The layout is that of prepareLengths() with the ends of an array with
/// offsets.
template <int32_t kBlockSize>
__device__ void prepareLevelLengths(GpuDecode* op) {
  const auto& encoded = op->data.encoded;
  const auto c = prepareContext(op);
  const int32_t numRows = encoded.column.streamRows;
  auto* starts = encoded.column.offsets;
  auto* nulls = reinterpret_cast<uint8_t*>(starts + numRows + 1);
  auto* ends = reinterpret_cast<int32_t*>(
      reinterpret_cast<char*>(starts) + lengthsEndsOffset(numRows));
  __shared__ int32_t total;
  __shared__ int32_t elementTotal;
  int32_t rowBase = 0;
  int32_t elementBase = 0;
  for (auto i = 0; i < encoded.column.numChunks; ++i) {
    const auto& chunk = encoded.column.chunks[i];
    const auto& page = c.nodes[chunk.root];
    const auto rules = LevelRules::unpack(page.value);
    for (int32_t first = 0; first < page.numRows; first += kBlockSize) {
      const auto entry = first + threadIdx.x;
      int32_t repeat = 0;
      int32_t define = 0;
      if (entry < page.numRows) {
        repeat = levelAt(c, page.children[0], entry);
        define = levelAt(c, page.children[1], entry);
      }
      const bool isStart = entry < page.numRows && repeat <= rules.rowRepeat;
      const bool isElement =
          entry < page.numRows && repeat <= rules.elementRepeat;
      const int32_t row = rowBase +
          exclusiveSum<int32_t, kBlockSize>(isStart ? 1 : 0, &total, op->temp);
      // The scan reads 'temp' after its last barrier.
      __syncthreads();
      const int32_t element = elementBase +
          exclusiveSum<int32_t, kBlockSize>(
                                  isElement ? 1 : 0, &elementTotal, op->temp);
      if (isStart && row < numRows) {
        starts[row] = element;
        nulls[row] = define >= rules.nonNullDefine ? kNotNull : kNull;
        // Rows with elements end where the next row starts.
        ends[row] = define >= rules.elementDefine ? -1 : element;
      }
      rowBase += total;
      elementBase += elementTotal;
      __syncthreads();
    }
  }
  const int32_t lastRow = min(rowBase, numRows);
  if (threadIdx.x == 0) {
    starts[lastRow] = elementBase;
  }
  __syncthreads();
  for (auto row = threadIdx.x; row < lastRow; row += kBlockSize) {
    if (ends[row] < 0) {
      ends[row] = starts[row + 1];
    }
  }
  __syncthreads();
}

/// Strings at the offsets made by a prepare op, e.g. for
/// DELTA_LENGTH_BYTE_ARRAY: the offset of each string from the start of the
/// column data, then the end of the last.
struct NOffsetStrings {
  template <typename R>
  static __device__ R get(const EncodingContext& c, int32_t node, int32_t row) {
    const auto* offsets =
        reinterpret_cast<const int32_t*>(c.aux + c.nodes[node].aux);
    const int32_t begin = offsets[row];
    return static_cast<R>(
        makeStringView(c.base + begin, offsets[row + 1] - begin));
  }
};

/// BYTE_STREAM_SPLIT values. The values of the page follow each other in
/// each of the byte streams, so their number is the size of the page values
/// over the width. Floats and doubles are read as their bits.
struct NByteStreamSplit {
  template <typename R>
  static __device__ R get(const EncodingContext& c, int32_t node, int32_t row) {
    const auto& n = c.nodes[node];
    const int32_t width = n.bitWidth / 8;
    const int64_t numValues = (n.extra - n.dataOffset) / width;
    const auto* bytes =
        reinterpret_cast<const uint8_t*>(c.base + n.dataOffset) + row;
    uint64_t value = 0;
    for (int32_t i = 0; i < width; ++i) {
      value |= static_cast<uint64_t>(bytes[i * numValues]) << (8 * i);
    }
    return static_cast<R>(value);
  }
};

/// TIMESTAMP values from the integers of 'Values' of 'value' units per
/// second of a kTimestamp node.
template <typename Values>
struct NTimestamp {
  template <typename R>
  static __device__ R get(const EncodingContext& c, int32_t node, int32_t row) {
    const auto& n = c.nodes[node];
    const int64_t units = Values::template get<int64_t>(c, n.children[0], row);
    const int64_t unitsPerSecond = n.value;
    int64_t seconds = units / unitsPerSecond;
    int64_t remainder = units % unitsPerSecond;
    if (remainder < 0) {
      --seconds;
      remainder += unitsPerSecond;
    }
    return R(
        seconds,
        static_cast<uint64_t>(remainder * (1'000'000'000 / unitsPerSecond)));
  }
};

/// INT96 TIMESTAMP values: the nanoseconds of the day in 8 bytes, then the
/// Julian day in 4 bytes.
struct NInt96 {
  template <typename R>
  static __device__ R get(const EncodingContext& c, int32_t node, int32_t row) {
    constexpr int64_t kJulianEpochDay = 2'440'588;
    constexpr int64_t kNanosPerSecond = 1'000'000'000;
    const auto* bytes =
        reinterpret_cast<const uint8_t*>(c.base + c.nodes[node].dataOffset) +
        row * 12;
    uint64_t nanos = 0;
    for (auto i = 0; i < 8; ++i) {
      nanos |= static_cast<uint64_t>(bytes[i]) << (8 * i);
    }
    int32_t day = 0;
    for (auto i = 0; i < 4; ++i) {
      day |= static_cast<int32_t>(bytes[8 + i]) << (8 * i);
    }
    return R(
        (day - kJulianEpochDay) * 86'400 +
            static_cast<int64_t>(nanos / kNanosPerSecond),
        nanos % kNanosPerSecond);
  }
};

/// FIXED_LEN_BYTE_ARRAY decimals of 'bitWidth' / 8 bytes: big-endian two's
/// complement integers, sign extended to R.
struct NFlba {
  template <typename R>
  static __device__ R get(const EncodingContext& c, int32_t node, int32_t row) {
    const auto& n = c.nodes[node];
    const int32_t width = n.bitWidth / 8;
    const auto* bytes =
        reinterpret_cast<const uint8_t*>(c.base + n.dataOffset) + row * width;
    // The sign fills the bits above the value.
    const uint64_t fill = (bytes[0] & 0x80) ? ~0ULL : 0;
    uint64_t low = fill;
    uint64_t high = fill;
    for (auto i = 0; i < width; ++i) {
      high = (high << 8) | (low >> 56);
      low = (low << 8) | bytes[i];
    }
    if constexpr (sizeof(R) == 16) {
      return R(low, static_cast<int64_t>(high));
    } else {
      return static_cast<R>(low);
    }
  }
};

/// Reads the unsigned LEB128 varint of up to 64 bits at 'data' and advances
/// 'data'.
inline __device__ uint64_t readUleb64(const uint8_t*& data) {
  uint64_t result = 0;
  for (int32_t shift = 0; shift < 70; shift += 7) {
    const uint8_t byte = *data++;
    result |= static_cast<uint64_t>(byte & 0x7f) << shift;
    if ((byte & 0x80) == 0) {
      break;
    }
  }
  return result;
}

inline __device__ int64_t unZigzag(uint64_t value) {
  return static_cast<int64_t>(value >> 1) ^ -static_cast<int64_t>(value & 1);
}

/// Decodes the DELTA_BINARY_PACKED values of a kDeltaBinaryPacked or
/// kDeltaLengthByteArray node. One thread reads the header of each block,
/// then the threads unpack the deltas of the block in parallel and add them
/// up with a block-wide scan that carries the last value. Writes the values
/// to 'values' and returns, in thread 0, the position after the last
/// miniblock with values.
template <int32_t kBlockSize>
__device__ const uint8_t* decodeDeltaBinaryPacked(
    const EncodingContext& c,
    const EncodingNode& n,
    int64_t* values,
    int32_t& numValues) {
  constexpr int32_t kMaxMiniblocks = 64;
  __shared__ int64_t carry;
  __shared__ int64_t minDelta;
  __shared__ int32_t blockSize;
  __shared__ int32_t numMiniblocks;
  __shared__ int32_t total;
  __shared__ int32_t blockFirst;
  __shared__ uint8_t widths[kMaxMiniblocks];
  __shared__ int32_t miniblockOffsets[kMaxMiniblocks];
  __shared__ int64_t blockOffset;
  __shared__ int64_t scanTemp[kBlockSize / 32 + 1];
  __shared__ int64_t blockTotal;
  const uint8_t* data = nullptr;
  if (threadIdx.x == 0) {
    data = reinterpret_cast<const uint8_t*>(c.base) + n.dataOffset;
    blockSize = static_cast<int32_t>(readUleb64(data));
    numMiniblocks = static_cast<int32_t>(readUleb64(data));
    total = min(static_cast<int32_t>(readUleb64(data)), n.numRows);
    carry = unZigzag(readUleb64(data));
    if (total > 0) {
      values[0] = carry;
    }
    blockFirst = 1;
  }
  __syncthreads();
  const int32_t valuesPerMiniblock = blockSize / numMiniblocks;
  while (blockFirst < total) {
    if (threadIdx.x == 0) {
      minDelta = unZigzag(readUleb64(data));
      for (auto i = 0; i < numMiniblocks; ++i) {
        widths[i] = data[i];
      }
      data += numMiniblocks;
      // Miniblocks without values have no bytes.
      const int32_t inBlock = min(blockSize, total - blockFirst);
      const int32_t used =
          (inBlock + valuesPerMiniblock - 1) / valuesPerMiniblock;
      int32_t offset = 0;
      for (auto i = 0; i < numMiniblocks; ++i) {
        miniblockOffsets[i] = offset;
        if (i < used) {
          offset += valuesPerMiniblock * widths[i] / 8;
        }
      }
      blockOffset = data - reinterpret_cast<const uint8_t*>(c.base);
      data += offset;
    }
    __syncthreads();
    const auto* blockData = reinterpret_cast<const char*>(c.base) + blockOffset;
    const int32_t inBlock = min(blockSize, total - blockFirst);
    for (int32_t first = 0; first < inBlock; first += kBlockSize) {
      const auto i = first + threadIdx.x;
      int64_t delta = 0;
      if (i < inBlock) {
        const int32_t miniblock = i / valuesPerMiniblock;
        const int32_t width = widths[miniblock];
        delta = minDelta +
            static_cast<int64_t>(
                    width == 0 ? 0
                               : loadBits<uint64_t>(
                                     blockData + miniblockOffsets[miniblock],
                                     i % valuesPerMiniblock,
                                     width));
      }
      const int64_t sum =
          inclusiveSum<int64_t, kBlockSize>(delta, &blockTotal, scanTemp);
      if (i < inBlock) {
        values[blockFirst + i] = carry + sum;
      }
      __syncthreads();
      if (threadIdx.x == 0) {
        carry += blockTotal;
      }
      __syncthreads();
    }
    if (threadIdx.x == 0) {
      blockFirst += blockSize;
    }
    __syncthreads();
  }
  numValues = total;
  return data;
}

/// Makes the values of a kDeltaBinaryPacked node. The arithmetic of INT32
/// values ('bitWidth' 32) wraps around at 32 bits, so their sums are
/// truncated to 32 bits and sign extended.
template <int32_t kBlockSize>
__device__ void prepareDeltaBinaryPacked(GpuDecode* op) {
  const auto c = prepareContext(op);
  const auto& n = c.nodes[op->data.encoded.node];
  auto* values =
      reinterpret_cast<int64_t*>(op->data.encoded.column.aux + n.aux);
  int32_t numValues;
  decodeDeltaBinaryPacked<kBlockSize>(c, n, values, numValues);
  __syncthreads();
  if (n.bitWidth == 32) {
    for (auto i = threadIdx.x; i < numValues; i += kBlockSize) {
      values[i] = static_cast<int32_t>(values[i]);
    }
    __syncthreads();
  }
}

/// Makes the string offsets of a kDeltaLengthByteArray node: decodes the
/// lengths, then adds them up from where the bytes start, after the lengths.
template <int32_t kBlockSize>
__device__ void prepareDeltaLengthByteArray(GpuDecode* op) {
  const auto c = prepareContext(op);
  const auto& n = c.nodes[op->data.encoded.node];
  auto* offsets =
      reinterpret_cast<int32_t*>(op->data.encoded.column.aux + n.aux);
  // The lengths as 64 bits go after the offsets.
  auto* lengths = reinterpret_cast<int64_t*>(
      op->data.encoded.column.aux + n.aux +
      ((n.numRows + 1) * sizeof(int32_t) + 7) / 8 * 8);
  __shared__ int32_t bytesStart;
  int32_t numValues;
  const auto* end =
      decodeDeltaBinaryPacked<kBlockSize>(c, n, lengths, numValues);
  if (threadIdx.x == 0) {
    bytesStart =
        static_cast<int32_t>(end - reinterpret_cast<const uint8_t*>(c.base));
  }
  __syncthreads();
  for (auto i = threadIdx.x; i < numValues; i += kBlockSize) {
    offsets[i] = static_cast<int32_t>(lengths[i]);
  }
  __syncthreads();
  const int32_t totalBytes =
      exclusiveScanInPlace<int32_t, kBlockSize>(offsets, numValues, op->temp);
  for (auto i = threadIdx.x; i < numValues; i += kBlockSize) {
    offsets[i] += bytesStart;
  }
  if (threadIdx.x == 0) {
    offsets[numValues] = bytesStart + totalBytes;
  }
  __syncthreads();
}

/// Reads the unsigned LEB128 varint at 'data' and advances 'data'.
inline __device__ uint32_t readUleb128(const uint8_t*& data) {
  uint32_t result = 0;
  for (int32_t shift = 0; shift < 35; shift += 7) {
    const uint8_t byte = *data++;
    result |= static_cast<uint32_t>(byte & 0x7f) << shift;
    if ((byte & 0x80) == 0) {
      break;
    }
  }
  return result;
}

/// Makes the run table of a kRleBp node from the run headers of the hybrid
/// stream. With RleBpFlags::kLengthPrefix, also sets the 'dataOffset' of the
/// node after the runs. One thread walks the headers; each header's position
/// depends on the length of the run before it.
template <int32_t kBlockSize>
__device__ void prepareRleBpRuns(GpuDecode* op) {
  const auto c = prepareContext(op);
  // The prepare op of the levels of a page v1 sets where the next part of
  // the page starts. The nodes are in device memory written by the host.
  auto* nodes = const_cast<EncodingNode*>(c.nodes);
  const auto& n = nodes[op->data.encoded.node];
  if (threadIdx.x == 0) {
    const auto* data = reinterpret_cast<const uint8_t*>(c.base) + n.dataOffset;
    const auto* end = reinterpret_cast<const uint8_t*>(c.base) + n.extra;
    if (n.flags & RleBpFlags::kLengthPrefix) {
      const uint32_t length = data[0] | (data[1] << 8) | (data[2] << 16) |
          (static_cast<uint32_t>(data[3]) << 24);
      data += 4;
      if (data + length < end) {
        end = data + length;
      }
      if (n.children[0] >= 0) {
        nodes[n.children[0]].dataOffset =
            (data + length) - reinterpret_cast<const uint8_t*>(c.base);
      }
    }
    if (n.flags & RleBpFlags::kSkipOnly) {
      end = data;
    }
    int32_t bitWidth = n.bitWidth;
    if (n.flags & RleBpFlags::kBitWidthByte) {
      bitWidth = *data++;
    }
    auto* table =
        reinterpret_cast<RleBpTable*>(op->data.encoded.column.aux + n.aux);
    auto* runs = table->runs();
    const int32_t valueBytes = (bitWidth + 7) / 8;
    int32_t row = 0;
    int32_t numRuns = 0;
    while (data < end && row < n.numRows) {
      const uint32_t header = readUleb128(data);
      int32_t count;
      if (header & 1) {
        const int32_t groups = static_cast<int32_t>(header >> 1);
        count = groups * 8;
        runs[numRuns].info = -1 -
            static_cast<int32_t>(
                data - reinterpret_cast<const uint8_t*>(c.base));
        data += groups * bitWidth;
      } else {
        count = static_cast<int32_t>(header >> 1);
        uint32_t value = 0;
        for (int32_t i = 0; i < valueBytes; ++i) {
          value |= static_cast<uint32_t>(data[i]) << (8 * i);
        }
        data += valueBytes;
        runs[numRuns].info = static_cast<int32_t>(value);
      }
      if (count == 0) {
        continue;
      }
      runs[numRuns].start = row;
      row += count;
      ++numRuns;
    }
    runs[numRuns].start = row;
    runs[numRuns].info = 0;
    table->numRuns = numRuns;
    table->bitWidth = bitWidth;
  }
  __syncthreads();
}

} // namespace facebook::velox::wave::detail
