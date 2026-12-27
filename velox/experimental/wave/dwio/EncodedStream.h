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

#include <folly/CppAttributes.h>
#include <functional>
#include <string>
#include <utility>
#include <vector>

#include "velox/common/base/BitUtil.h"
#include "velox/experimental/wave/dwio/decode/DecodeOp.h"
#include "velox/type/Type.h"

namespace facebook::velox::wave {

/// Host side description of the chunks and encoding trees of the stream of a
/// column in a stripe, e.g. of a Nimble stream or of the pages of a Parquet
/// column chunk. A format reader makes it from the encoding headers without
/// decoding values. The chunk and node arrays are copied to device as is.
struct EncodedStream {
  /// Offset of 'decompressed' from the start of the stream on device. Node
  /// offsets into decompressed payloads include this.
  int64_t decompressedOffset() const {
    return bits::roundUp(streamSize, sizeof(int64_t));
  }

  /// Returns the prepare function of node 'nodeIdx' and its template
  /// arguments after the block size, e.g. "prepareRunEnds, NFbw<uint32_t>".
  /// 'nodeIdx' may also be one of the GpuDecode::Encoded node constants. See
  /// DecodeSignature::call().
  std::string prepareFunction(int32_t nodeIdx) const;

  /// Returns the size of the aux data that the prepare op of 'node' makes.
  int32_t auxBytes(const EncodingNode& node) const;

  /// Size of the aux data of a Nullable or MainlyConstant node of 'numRows'
  /// rows. See RankBitmap.
  static int32_t rankBitmapSize(int32_t numRows);

  /// Returns the accessor types of the chunks as a comma separated list. The
  /// shape of a chunk is the position of its accessor in the list.
  std::string accessorList() const;

  /// Returns the data type of the values of allNull() for a column of 'kind'.
  static WaveDataType nullDataType(TypeKind kind);

  /// Returns a stream of 'numRows' rows that are all null. If 'isNulls' is
  /// true, the stream is the bool nulls of a struct. Otherwise it is a
  /// Nullable over no values of 'dataType'. The nodes read no stream bytes.
  static EncodedStream
  allNull(WaveDataType dataType, bool isNulls, int32_t numRows);

  std::vector<ChunkDesc> chunks;
  std::vector<EncodingNode> nodes;
  /// Distinct accessor types of the chunks' trees, e.g. "NFbw<uint64_t>".
  std::vector<std::string> accessors;
  /// The accessor type of each node, e.g. "NFbw<uint32_t>" or
  /// "NBoolRle<NFbw<uint32_t>>" for a bool node. Prepare ops read the
  /// children of a node with these.
  std::vector<std::string> nodeAccessors;
  /// Nodes that need a prepare op before values can be read: Nullable,
  /// MainlyConstant, RLE, Varint and Trivial strings. A node comes after the
  /// nodes below it.
  std::vector<int32_t> prepareNodes;
  /// Nodes whose prepare op runs in a TB of its own, as {node, stage}, e.g. the
  /// run tables of the hybrid streams of each Parquet page. A node's op runs
  /// in prepare stage 'stage' and may read the aux data of the nodes of
  /// earlier stages. The ops of 'prepareNodes' run in one TB in the stage
  /// after the last of these. See ReadStream::prepareStage().
  std::vector<std::pair<int32_t, int32_t>> pagePrepareNodes;
  /// Decompressed payloads of compressed leaves. Copied to device after the
  /// stream at decompressedOffset().
  std::string decompressed;
  int64_t streamSize{0};
  int32_t numRows{0};
  /// True if a chunk is Nullable.
  bool hasNulls{false};
  /// True for a synthetic values stream with no non-null rows.
  bool allNullValues{false};
  /// True if the stream has a row per row of the stripe even below nullable
  /// structs, and its nulls include the nulls of the enclosing structs, as
  /// the definition levels of a Parquet leaf give them. The rows of the
  /// column are then not mapped through the nulls of the structs.
  bool topRows{false};
  /// True for lengths whose chunks are nodes over the levels of a leaf, e.g.
  /// the ParquetEncoding::kLevelLengths nodes of a Parquet array or map. The
  /// elements of a row are the entries of the leaf, so the lengths have the
  /// ends of the rows like an array with offsets.
  bool levelLengths{false};
  /// The prepare function of the lengths of an array or map or of the nulls
  /// of a struct if the producer of the stream encodes them otherwise than
  /// the Wave encodings, e.g. as the levels of a Parquet leaf. Empty for the
  /// prepare function of the Wave encodings.
  std::string lengthsPrepareFunction;
  std::string structNullsPrepareFunction;
};

/// The host side of an encoding that a format adds to the WaveEncoding
/// codes, e.g. a Parquet encoding.
struct FormatEncoding {
  /// Returns the prepare function of a node of the encoding and its template
  /// arguments, as EncodedStream::prepareFunction(). nullptr if the encoding
  /// has no prepare op.
  std::function<std::string(const EncodedStream&, int32_t nodeIdx)>
      prepareFunction;
  /// Returns the size of the aux data that the prepare op of a node makes.
  std::function<int32_t(const EncodedStream&, const EncodingNode&)> auxBytes;
  /// True if the alphabet of a Dictionary may have the encoding and the
  /// alphabet filter of the Dictionary tests its values.
  bool isScalarAlphabet{false};
};

/// Registers 'encoding' for code 'code', which is at least
/// kFirstFormatEncoding. A code keeps its first registration, so a format
/// may register its encodings more than once.
void registerFormatEncoding(uint8_t code, FormatEncoding encoding);

/// Returns the FormatEncoding of 'code', nullptr if none is registered.
const FormatEncoding* FOLLY_NULLABLE formatEncoding(uint8_t code);

} // namespace facebook::velox::wave
