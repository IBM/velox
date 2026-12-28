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

#include <cuda_runtime_api.h>

/// Kernels that read the pages of Parquet column chunks on the device, so that
/// the host learns their layout without reading page bytes. The walk parses
/// the Thrift compact PageHeader of each page. After the compressed bodies are
/// decompressed, the check finds the levels of data pages v1, counts the
/// non-null values and checks that the values stay inside their page.
namespace facebook::velox::wave::parquet_pages {

/// Parquet PageType.
enum class PageType : uint8_t {
  kData = 0,
  kIndex = 1,
  kDictionary = 2,
  kDataV2 = 3,
};

/// Bits of PageRecord::headers: the headers the PageHeader has.
struct PageHeaders {
  static constexpr uint8_t kData = 1;
  static constexpr uint8_t kDictionary = 2;
  static constexpr uint8_t kDataV2 = 4;
};

/// A column chunk to walk.
struct WalkChunk {
  /// The chunk on the device.
  const uint8_t* data;
  int64_t size;
  /// The walk stops after the data pages that have this many entries, as the
  /// metadata of the chunk says. The bytes after them are not pages.
  int64_t numEntries;
  /// The records of the chunk start at this index of the records.
  int32_t firstRecord;
  /// Room for records of the chunk.
  int32_t maxRecords;
};

/// The fields of a PageHeader that the reader uses. A field the header does
/// not have is 0, except 'isCompressed', which is 1 by default.
struct PageRecord {
  /// Offset of the page body from the start of the chunk.
  int64_t bodyOffset;
  int32_t compressedSize;
  int32_t uncompressedSize;
  /// Entries of a data page, values of a dictionary page.
  int32_t numValues;
  /// Of a data page v2.
  int32_t numNulls;
  int32_t definitionBytes;
  int32_t repetitionBytes;
  /// PageType.
  uint8_t type;
  /// Parquet Encoding of the values.
  uint8_t encoding;
  /// Of a data page v1.
  uint8_t definitionEncoding;
  uint8_t repetitionEncoding;
  /// Of a data page v2.
  uint8_t isCompressed;
  /// PageHeaders bits.
  uint8_t headers;
};

/// Why a walk or a check stopped. The host then reads the row group on the
/// host, which reports the error.
enum class PageError : int32_t {
  kOk = 0,
  /// A PageHeader is not valid Thrift compact or misses a required field.
  kBadHeader = 1,
  /// A page size is negative or a page extends past the chunk.
  kBadPageSize = 2,
  /// The levels of a page are truncated or invalid.
  kBadLevels = 3,
  /// The values of a page extend past the page, or a DELTA header is not
  /// supported.
  kBadValues = 4,
};

/// What the walk finds in a chunk.
struct WalkResult {
  /// Pages of the chunk. If more than WalkChunk::maxRecords, the records that
  /// did not fit are not written.
  int32_t numRecords;
  /// PageError.
  int32_t error;
};

/// Walks the pages of 'chunks' and writes their records and the result of
/// each chunk. Enqueued on 'stream'.
void launchWalk(
    const WalkChunk* chunks,
    int32_t numChunks,
    PageRecord* records,
    WalkResult* results,
    cudaStream_t stream);

/// How the check reads the values of a page.
enum class ValueCheck : uint8_t {
  /// The values are not checked: dictionary indices, RLE booleans, BYTE_STREAM
  /// SPLIT, or a page whose values are not read.
  kNone = 0,
  /// PLAIN values of PageCheck::plainBitWidth bits, or BYTE_ARRAY values if
  /// it is 0.
  kPlain = 1,
  /// DELTA_BINARY_PACKED integers or the DELTA_BINARY_PACKED lengths of
  /// DELTA_LENGTH_BYTE_ARRAY.
  kDelta = 2,
};

/// Bits of PageCheck::flags.
struct PageCheckFlags {
  /// The levels of a data page v1: from 'levelsOffset', the repetition levels
  /// if kRepetition, then the definition levels, each after its u32 length.
  /// The values follow.
  static constexpr uint8_t kLengthPrefix = 1;
  static constexpr uint8_t kRepetition = 2;
  /// Count the definition levels of 'maxDefine'. Otherwise all entries have a
  /// value.
  static constexpr uint8_t kCountNonNulls = 4;
};

/// A page to check, in its decompressed form. Offsets are from 'base'.
struct PageCheck {
  /// The bytes of the stream of the page on the device.
  const uint8_t* base;
  /// The definition levels, or the body of a page v1 with kLengthPrefix.
  int64_t levelsOffset;
  int64_t levelsEnd;
  /// The values, the start of the body for a page v1 with kLengthPrefix.
  int64_t valuesOffset;
  int64_t pageEnd;
  /// Entries of a data page, values of a dictionary page.
  int32_t numEntries;
  int32_t maxDefine;
  uint8_t definitionBitWidth;
  /// Bits of a PLAIN value, 0 for BYTE_ARRAY.
  uint8_t plainBitWidth;
  /// ValueCheck.
  uint8_t valueCheck;
  /// PageCheckFlags bits.
  uint8_t flags;
};

/// What the check finds in a page. Offsets are from PageCheck::base.
struct PageCheckResult {
  /// The levels and the values. For a page without kLengthPrefix, the
  /// definition levels and the values as given and no repetition levels.
  int64_t repetitionBegin;
  int64_t repetitionEnd;
  int64_t definitionBegin;
  int64_t definitionEnd;
  int64_t valuesOffset;
  /// Entries with a value.
  int32_t numNonNulls;
  /// PageError.
  int32_t error;
};

/// Checks 'pages' and writes their results. Enqueued on 'stream'.
void launchCheck(
    const PageCheck* pages,
    int32_t numPages,
    PageCheckResult* results,
    cudaStream_t stream);

} // namespace facebook::velox::wave::parquet_pages
