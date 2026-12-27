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

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "velox/common/base/BitUtil.h"
#include "velox/common/compression/Compression.h"
#include "velox/common/memory/MemoryPool.h"
#include "velox/experimental/wave/dwio/EncodedStream.h"
#include "velox/experimental/wave/dwio/parquet/ParquetSchema.h"

namespace facebook::velox::wave {

/// The column chunk of a leaf laid out for decoding on the device, and the
/// encoding trees of its pages over these bytes. The host validates page
/// headers and PLAIN string bounds. The device decodes values from the pages
/// as written or, for compressed pages, from their decompressed bodies.
struct ParquetDeviceChunk {
  /// The column chunk as read, not owned. The bytes of the stream are
  /// 'source', then 'appended' at appendedOffset(). The offsets in the nodes
  /// of 'stream' are relative to the start of 'source'.
  std::string_view source;
  /// The decompressed bodies of compressed pages at 8 byte aligned offsets.
  std::string appended;

  int64_t appendedOffset() const {
    return static_cast<int64_t>(bits::roundUp(source.size(), 8));
  }

  /// Size of the bytes of the stream.
  int64_t size() const {
    return appended.empty()
        ? static_cast<int64_t>(source.size())
        : appendedOffset() + static_cast<int64_t>(appended.size());
  }

  /// Returns the bytes [begin, end) of the stream, which are all in 'source'
  /// or all in 'appended'.
  std::string_view bytesAt(int64_t begin, int64_t end) const;

  /// Copies the size() bytes of the stream to 'out'.
  void copyTo(char* out) const;

  /// One chunk per data page: Trivial for PLAIN values, Dictionary over the
  /// dictionary page with kRleBp indices, in a Nullable over the kRleBp def
  /// levels if the column is optional.
  std::shared_ptr<const EncodedStream> stream;

  /// Where the levels of a data page are in 'bytes'.
  struct PageLevels {
    /// Start and end of the repetition levels in 'bytes'. See 'lengthPrefix'.
    int64_t repetitionOffset;
    int64_t repetitionEnd;
    /// Start and end of the definition levels in 'bytes'. See 'lengthPrefix'.
    int64_t definitionOffset;
    int64_t definitionEnd;
    /// Number of levels of each kind in the page.
    int32_t numEntries;
    /// True for data pages v1: the offsets are the start and the ends the end
    /// of the page body, which has the repetition levels, then the definition
    /// levels, each after its u32 byte length.
    bool lengthPrefix;
  };

  /// The levels of each data page, empty if the leaf has no definition
  /// levels.
  std::vector<PageLevels> levels;

  /// True for the nulls of a struct or the lengths of an array or map. Their
  /// nodes address the levels in the bytes of the leaf chunk they come from,
  /// and the chunk has no bytes of its own.
  bool levelsOfLeaf{false};
};

/// Returns true if the values of leaf 'column' of 'schema' can be decoded on
/// the device from the page bytes: a column of a fixed-width or string type.
bool isDeviceLeaf(const ParquetSchema& schema, int32_t column);

/// Makes the ParquetDeviceChunk of 'data', the column chunk of leaf 'column'
/// with 'numEntries' values. Compressed pages are decompressed with codec
/// 'codec' and memory from 'pool'. If 'readValues' is false, only the levels
/// are laid out, for the structs, arrays and maps above, and the stream has
/// no chunks. Throws for page encodings without a device implementation.
ParquetDeviceChunk makeDeviceChunk(
    const ParquetColumn& column,
    std::string_view data,
    int64_t numEntries,
    common::CompressionKind codec,
    bool readValues,
    memory::MemoryPool& pool);

/// Makes the nulls of struct 'structColumn' from the definition levels of
/// 'leaf', a leaf below it, whose ParquetDeviceChunk is 'leafChunk'. The
/// nodes address the levels of each page of the leaf in the bytes of
/// 'leafChunk', with the repetition levels if the leaf is below an array or
/// map that the struct is not. The stream
/// has a row per row of the row group, of which there are 'numRows', or per
/// element of the array or map above, numbered as LevelRules says. See
/// EncodedStream::topRows. Returns no stream if the leaf has no levels.
ParquetDeviceChunk makeDeviceStructNulls(
    const ParquetColumn& structColumn,
    const ParquetColumn& leaf,
    const ParquetDeviceChunk& leafChunk,
    int32_t numRows);

/// Makes the lengths of array or map 'arrayColumn' from the levels of 'leaf',
/// a leaf below it, whose ParquetDeviceChunk is 'leafChunk'. 'numRows' is the
/// number of rows of the row group. The nodes address the levels of each page
/// of the leaf in the bytes of 'leafChunk'. The rows and elements are numbered
/// as LevelRules says. See EncodedStream::levelLengths.
ParquetDeviceChunk makeDeviceLengths(
    const ParquetColumn& arrayColumn,
    const ParquetColumn& leaf,
    const ParquetDeviceChunk& leafChunk,
    int32_t numRows);

} // namespace facebook::velox::wave
