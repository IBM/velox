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

/// Device-visible description of GPU decode ops. Included by host code and by
/// run-time generated reader kernels, so no host-only includes here.

#include "velox/experimental/wave/common/CompilerDefines.h"
#include "velox/experimental/wave/vector/Operand.h"

namespace facebook::velox::wave {

#ifndef __CUDACC_RTC__
class ColumnReader;
class Stream;
#endif

enum class NullMode : uint8_t {
  kDenseNonNull,
  kSparseNonNull,
  kDenseNullable,
  kSparseNullable
};

/// Kind of a filter pushed down into a column decode. The data is in
/// WaveFilterBase. The null kinds and the ranges have the null result in
/// GpuDecode::nullsAllowed.
enum class WaveFilterKind : uint8_t {
  kAlwaysTrue,
  /// Passes non-null rows.
  kNotNull,
  /// Passes no non-null rows. The nulls pass by 'nullsAllowed'.
  kNull,
  /// 'int64Range' is the inclusive range of integers of any width.
  kBigintRange,
  /// 'doubleRange' with the flags. The values are the bits of doubles.
  kDoubleRange,
  /// 'floatRange' with the flags. The values are the bits of floats.
  kFloatRange,
  /// Passes integers outside of 'int64Range'.
  kNegatedBigintRange,
  /// 'bitmap' is the set of passing integers. See IntSet.h.
  kBigintBitmap,
  /// 'bitmap' is the set of failing integers.
  kNegatedBigintBitmap,
  /// 'hashSet' is the set of passing integers. See IntSet.h.
  kBigintHash,
  /// 'hashSet' is the set of failing integers.
  kNegatedBigintHash,
  /// 'strings' is an array of the lower and upper bound, with the flags. See
  /// StringFunctions.h.
  kBytesRange,
  /// Passes strings outside of the range of kBytesRange.
  kNegatedBytesRange,
  /// 'strings' is the set of passing strings. See StringFunctions.h.
  kBytesValues,
  /// 'strings' is the set of failing strings.
  kNegatedBytesValues,
  kDictFilter,
  /// 'wideRange' is the inclusive range of HUGEINT values.
  kHugeintRange,
  /// 'wideRange' is the inclusive range of TIMESTAMP values, the seconds in
  /// 'high' and the nanos in 'low'.
  kTimestampRange,
};

struct alignas(16) WaveFilterBase {
  union {
    int64_t int64Range[2];
    float floatRange[2];
    double doubleRange[2];
    // Bounds of 128 bits, compared by the signed 'high', then the unsigned
    // 'low'.
    struct {
      int64_t high;
      uint64_t low;
    } wideRange[2];
    // Bits of the values in [min, min + range] in device memory.
    struct {
      int64_t min;
      uint64_t range;
      const uint64_t* bits;
    } bitmap;
    // Hash table of 'size' elements in device memory.
    struct {
      int32_t size;
      const int64_t* table;
    } hashSet;
    // String set of 'size' StringViews or array of the bounds of a range in
    // device memory.
    struct {
      int32_t size;
      const void* table;
    } strings;
  } _;
  // Flags of a float or double range. NaN is greater than all other values.
  bool lowerUnbounded;
  bool upperUnbounded;
  bool lowerExclusive;
  bool upperExclusive;
};

/// Codes in EncodingNode::encoding of the encodings that the Wave decoders
/// share. The values are those of the Nimble encodings that they decode. A
/// format adds codes for its own encodings from kFirstFormatEncoding, e.g.
/// ParquetEncoding.
enum class WaveEncoding : uint8_t {
  kTrivial = 0,
  kRle = 1,
  kDictionary = 2,
  kFixedBitWidth = 3,
  kNullable = 5,
  kSparseBool = 6,
  kVarint = 7,
  kDelta = 8,
  kConstant = 9,
  kMainlyConstant = 10,
  kSimdForBitpack = 14,
  kBlockBitPacking = 15,
  kDeltaBlock = 21,
  kBlockBitPackingV2 = 28,
};

/// The first code of the encodings that a format adds to WaveEncoding.
constexpr uint8_t kFirstFormatEncoding = 100;

/// Codes in EncodingNode::dataType of the type of the values of a node. The
/// values are those of the Nimble data types.
enum class WaveDataType : uint8_t {
  kUndefined = 0,
  kInt8 = 1,
  kUint8 = 2,
  kInt16 = 3,
  kUint16 = 4,
  kInt32 = 5,
  kUint32 = 6,
  kInt64 = 7,
  kUint64 = 8,
  kFloat = 9,
  kDouble = 10,
  kBool = 11,
  kString = 12,
};

/// Node of an encoding tree in device memory, e.g. of a Nimble stream or a
/// Parquet page. Offsets are relative to the start of the column's data so
/// that the descriptors have no pointers.
struct EncodingNode {
  /// Baseline of FixedBitWidth, Varint and SimdForBitpack, value of Constant.
  /// Physical bits, zero extended. BlockBitPacking: rows per block in the low
  /// 32 bits and rows of the first block in the high 32 bits. DeltaBlock: rows
  /// per block.
  int64_t value;
  /// Offset of the payload from the start of the stream. DeltaBlock: offset
  /// of the varint rows per block after the encoding prefix. The prepare op
  /// reads the block header from there.
  int64_t dataOffset;
  int32_t numRows;
  /// Indices of child nodes in the node array of the stream, -1 if none.
  /// Dictionary: alphabet, indices. Nullable: values, nulls. MainlyConstant:
  /// isCommon, other values. RLE: run lengths, run values. SparseBool:
  /// positions. BlockBitPacking: baseline of each block, bit width of each
  /// block. Delta: deltas, restatements.
  int32_t children[2];
  /// Offset of data made by a prepare op in the aux area of the column, -1 if
  /// none. Nullable and MainlyConstant: non-null (other value) count before
  /// each 256 rows followed by a bitmap of non-null (other value) rows. RLE:
  /// inclusive end row of each run, with kRunFilter followed by a bitmap of
  /// the runs that pass. Dictionary with a filter: bitmap of alphabet entries
  /// that pass. Varint: byte offset of each value from 'dataOffset'. Delta
  /// and DeltaBlock: the value of each row as 64 bits, followed by scratch.
  int32_t aux;
  /// Varint: size of the payload in bytes. SimdForBitpack: rows of the first
  /// group of 32, less than 32 only for a sliced stream. BlockBitPacking:
  /// index of the node of the payload offset of each block. Delta: index of
  /// the node of the is-restatement flags. DeltaBlock: number of blocks.
  int32_t extra;
  /// Bit width of FixedBitWidth, Trivial and SimdForBitpack values.
  /// BlockBitPacking and DeltaBlock: bits of the physical type, the width of
  /// a raw block.
  uint8_t bitWidth;
  /// WaveEncoding, or an encoding that a format adds, e.g. ParquetEncoding.
  uint8_t encoding;
  /// WaveDataType.
  uint8_t dataType;
  /// Bits of EncodingNodeFlags.
  uint8_t flags;
};

/// Flags of a EncodingNode.
struct EncodingNodeFlags {
  /// The filter of the column was evaluated on the host for 'value' of a
  /// Constant or the common value of a MainlyConstant.
  static constexpr uint8_t kHasVerdict = 1;
  /// 'value' passes the filter. Valid with kHasVerdict.
  static constexpr uint8_t kPasses = 2;
  /// RLE: the prepare op tested the filter of the column on the value of
  /// each run. A bit per run that passes follows the run ends in the aux
  /// data.
  static constexpr uint8_t kRunFilter = 4;
  /// DeltaBlock: the bases of the blocks are of a signed type in the
  /// toOrdered() form, whose sign bit is flipped. The encoding's own type
  /// decides this, not 'dataType', which may be that of the column.
  static constexpr uint8_t kSignedBases = 8;
};

/// Codes of Parquet encodings in EncodingNode::encoding, from
/// kFirstFormatEncoding. Parquet pages also use the WaveEncoding codes for
/// what the formats share: PLAIN values are Trivial, dictionary pages are the
/// alphabet of a Dictionary, and def levels make a Nullable.
struct ParquetEncoding {
  /// The RLE / bit-packed hybrid encoding of levels and dictionary indices.
  /// 'dataOffset' is the start of the runs, 'extra' the end of the bytes
  /// that hold them, 'numRows' the number of values, 'bitWidth' the bit width
  /// and 'value' the definition level from which a level counts as non-null
  /// (NLevelBits). The prepare op writes the run table to 'aux'. See
  /// RleBpTable.
  static constexpr uint8_t kRleBp = 100;
  /// PLAIN BYTE_ARRAY: each value is a u32 length and its bytes. 'dataOffset'
  /// is the first length, 'extra' the end of the values and 'numRows' a bound
  /// on their number. The prepare op writes the offset of the bytes of each
  /// value from the start of the column data to 'aux', then the offset after
  /// the next length of the last value.
  static constexpr uint8_t kPlainByteArray = 101;
  /// The levels of a page of a leaf below an array or map, for the lengths or
  /// nulls of the array, map or struct above. 'children' are the kRleBp
  /// repetition and definition levels, 'numRows' the number of entries.
  /// 'value' is LevelRules::pack(). See prepareLevelLengths().
  static constexpr uint8_t kLevelLengths = 102;
  /// DELTA_BINARY_PACKED integers. 'dataOffset' is the header, 'extra' the
  /// end of the page, 'numRows' a bound on the number of values, 'bitWidth'
  /// 32 for INT32 and 64 for INT64. The prepare op writes each value as 64
  /// bits to 'aux', read with NDelta.
  static constexpr uint8_t kDeltaBinaryPacked = 103;
  /// DELTA_LENGTH_BYTE_ARRAY strings: DELTA_BINARY_PACKED lengths, then the
  /// bytes. Like kDeltaBinaryPacked, but the prepare op writes the offset of
  /// each string from the start of the column data to 'aux', then the end of
  /// the last.
  static constexpr uint8_t kDeltaLengthByteArray = 104;
  /// BYTE_STREAM_SPLIT values of 'bitWidth' / 8 bytes: byte k of each value,
  /// for k = 0, 1, ... 'dataOffset' is the first byte, 'extra' the end.
  static constexpr uint8_t kByteStreamSplit = 105;
  /// TIMESTAMP values stored as integers, in node 'children[0]', of 'value'
  /// units per second. Read with NTimestamp.
  static constexpr uint8_t kTimestamp = 106;
};

/// A TIMESTAMP result. The same layout as velox::Timestamp.
struct WaveTimestamp {
  int64_t seconds;
  uint64_t nanos;

  WaveTimestamp() = default;

  WAVE_DEVICE_HOST WaveTimestamp(int64_t seconds, uint64_t nanos)
      : seconds(seconds), nanos(nanos) {}

  /// From the integer of a Constant encoding, e.g. of a column that is not in
  /// the file, whose rows are all null.
  WAVE_DEVICE_HOST explicit WaveTimestamp(int64_t seconds)
      : seconds(seconds), nanos(0) {}
};

/// A HUGEINT result. The same layout as int128_t on little-endian machines.
struct WaveInt128 {
  uint64_t low;
  int64_t high;

  WaveInt128() = default;

  WAVE_DEVICE_HOST WaveInt128(uint64_t low, int64_t high)
      : low(low), high(high) {}

  /// From the integer of a Constant encoding, e.g. of a column that is not in
  /// the file, whose rows are all null.
  WAVE_DEVICE_HOST explicit WaveInt128(int64_t value)
      : low(static_cast<uint64_t>(value)), high(value < 0 ? -1 : 0) {}
};

/// Where the rows and elements of a struct, array or map start in the levels
/// of a leaf below it, as in ParquetColumn. The 'value' of a
/// ParquetEncoding::kLevelLengths node.
///
/// Each entry of repetition level at most 'rowRepeat' starts a row, and the
/// rows are numbered in the order of these entries. This includes the
/// entries of null or empty arrays and maps and null structs above, which
/// make rows that no array above refers to. So all leaves below an array or
/// map number its elements alike, and the rows of the innermost one are the
/// entries of the leaf. Below no array or map, the rows are the top rows.
struct LevelRules {
  int32_t rowRepeat;
  /// The row is not null if the definition level of its first entry is at
  /// least 'nonNullDefine'.
  int32_t nonNullDefine;
  /// Arrays and maps: the elements are numbered like the rows of the column
  /// below, by the entries of repetition level at most 'elementRepeat'. A row
  /// has elements if the definition level of its first entry is at least
  /// 'elementDefine'.
  int32_t elementRepeat;
  int32_t elementDefine;

  /// Bits 0-15 'nonNullDefine', 16-31 'elementDefine', 32-39 'rowRepeat',
  /// 40-47 'elementRepeat'.
  WAVE_DEVICE_HOST int64_t pack() const {
    return static_cast<int64_t>(
        static_cast<uint64_t>(nonNullDefine) |
        (static_cast<uint64_t>(elementDefine) << 16) |
        (static_cast<uint64_t>(rowRepeat) << 32) |
        (static_cast<uint64_t>(elementRepeat) << 40));
  }

  WAVE_DEVICE_HOST static LevelRules unpack(int64_t value) {
    const auto bits = static_cast<uint64_t>(value);
    LevelRules rules{};
    rules.nonNullDefine = static_cast<int32_t>(bits & 0xffff);
    rules.elementDefine = static_cast<int32_t>((bits >> 16) & 0xffff);
    rules.rowRepeat = static_cast<int32_t>((bits >> 32) & 0xff);
    rules.elementRepeat = static_cast<int32_t>((bits >> 40) & 0xff);
    return rules;
  }
};

/// Flags of a ParquetEncoding::kRleBp node. Disjoint from EncodingNodeFlags.
struct RleBpFlags {
  /// The runs follow a u32 byte length at 'dataOffset', as the levels of a
  /// data page v1. The prepare op sets the 'dataOffset' of node
  /// 'children[0]', unless -1, to the end of the runs, which is where the
  /// next part of the page starts.
  static constexpr uint8_t kLengthPrefix = 8;
  /// The runs follow a byte with the bit width, as dictionary indices.
  static constexpr uint8_t kBitWidthByte = 16;
  /// With kLengthPrefix: only sets the 'dataOffset' of 'children[0]', e.g.
  /// to skip the repetition levels of a data page v1. Makes no run table.
  static constexpr uint8_t kSkipOnly = 32;
};

/// Returns the size of the run table of a ParquetEncoding::kRleBp node with
/// at most 'maxRuns' runs: two int32 header fields, then a {start, info} pair
/// per run and one after the last run. See RleBpTable.
WAVE_DEVICE_HOST inline int32_t rleBpTableBytes(int32_t maxRuns) {
  return static_cast<int32_t>((2 + (maxRuns + 1) * 2) * sizeof(int32_t));
}

/// Maximum number of nullable structs enclosing a column.
constexpr int32_t kMaxLevels = 3;

/// A separately encoded range of rows of a column in device memory, e.g. a
/// chunk of a Nimble stream or a Parquet page.
struct ChunkDesc {
  /// First row of the chunk in the column.
  int32_t firstRow;
  /// Index of the root node of the chunk's encoding tree in the node array of
  /// the column.
  int32_t root;
  /// Position of the accessor of the chunk's tree in the accessor list of the
  /// op.
  int32_t shape;
  int32_t padding;
};

/// The part of a decode op of a column that does not depend on the file
/// format: where the encoded rows are, how top level rows map to rows of the
/// column, and the results of arrays, maps and structs below the top level.
/// It is the first member of the op data of each format, see
/// GpuDecode::column().
struct ColumnAccess {
  /// Start of the encoded data in device memory.
  const char* base;
  /// The chunks that overlap the rows of the TB, in row order.
  const ChunkDesc* chunks;
  /// Data made by prepare ops.
  char* aux;
  /// Aux data of the nulls of each enclosing nullable struct, outermost
  /// first. A row of a struct maps to the row of its child by rank in the
  /// bitmap. See RankBitmap.
  const char* levelAux[kMaxLevels];
  /// Column rows of the rows of an op below an array or map. Row i of the op
  /// reads column row elementRows[i]. nullptr for top level rows.
  const int32_t* elementRows;
  /// kNested of an array or map: the start of the elements of each row in the
  /// element column, the number of elements of each row and the total number
  /// of elements of the TB at 'totals[nthBlock]'.
  int32_t* offsets;
  int32_t* sizes;
  int32_t* totals;
  int32_t numChunks;
  /// Host side id of the accessor list of the op. See accessorList().
  int32_t accessorsId;
  /// Number of enclosing nullable structs of the column.
  int32_t numLevels;
  /// Number of rows of each enclosing struct.
  int32_t levelRows[kMaxLevels];
  /// Rows of the lengths or struct nulls column.
  int32_t streamRows;
  /// kNested: Number of rows of the result vectors after the first row of the
  /// op.
  int32_t numResults;
  /// kNested: true for the nulls of a struct, false for the lengths of an
  /// array or map.
  bool isStruct;
  /// kNested of an array with offsets: the aux data has the end of the
  /// elements of each row at lengthsEndsOffset(), because rows may share
  /// elements.
  bool hasEnds;
};

/// Byte offset of the element ends of the rows of an array with offsets in
/// the aux data of its kNested op. The ends follow the element starts of
/// 'streamRows' + 1 rows and the null flags of 'streamRows' rows.
WAVE_DEVICE_HOST inline int32_t lengthsEndsOffset(int32_t streamRows) {
  const int32_t bytes = (streamRows + 1) * 4 + streamRows;
  return (bytes + 7) & ~7;
}

/// Instructions for GPU decode.  This can be decoding,
/// or pre/post processing other than decoding.
enum class DecodeStep {
  kSelective32,
  kCompact64,
  kSelective64,
  kSelective32Chunked,
  kSelective64Chunked,
  kConstant32,
  kConstant64,
  kConstantChar,
  kConstantBool,
  kConstantBytes,
  kTrivial,
  kTrivialNoOp,
  kMainlyConstant,
  kBitpack32,
  kBitpack64,
  kRleTotalLength,
  kRleBool,
  kRle,
  kDictionary,
  kDictionaryOnBitpack,
  kVarint,
  kNullable,
  kSentinel,
  kSparseBool,
  kMakeScatterIndices,
  kScatter32,
  kScatter64,
  kLengthToOffset,
  kMissing,
  kStruct,
  kArray,
  kMap,
  kFlatMap,
  kFlatMapNode,
  kRowCountNoFilter,
  kCountBits,
  /// Encoding of a selective op over encoding trees (Nimble streams, Parquet
  /// pages). See GpuDecode::Encoded.
  kEncoded,
  /// Makes the aux data of one node of a column of encoding trees. See
  /// EncodingNode::aux.
  kEncodedPrepare,
  /// Reads the element range and null flag of arrays and maps or the null
  /// flag of structs at the rows of the op from the aux data made by the
  /// prepare ops. Format independent. See ColumnAccess.
  kNested,
  /// Turns the element starts and sizes of arrays into offsets in the element
  /// vector and writes the element row of each element. See
  /// GpuDecode::ExpandLengths.
  kExpandLengths,
  /// Tests IS NULL or IS NOT NULL of a struct on the nulls of the struct and
  /// of the structs that enclose it, which are the levels of the column.
  /// Writes the passing rows and no values. Format independent.
  kStructNullFilter,
  /// Writes the null flags of a whole struct column at the rows of the op:
  /// a row is null if the struct or a struct that encloses it is null. The
  /// nulls are the levels of the column, as for kStructNullFilter. Format
  /// independent.
  kStructNulls,
  kUnsupported,
};

enum class DictMode {
  // Decoded values are returned as is
  kNone,
  // Decoded values are indices into a dictionary.
  kDict,
  // Decoded values are indices into a dictionary and into a bitmap where 1
  // means filter passed.
  kDictFilter,
  // Decoded values are raw values and the filter result is to be stored into a
  // filter pass bitmap.
  kRecordFilter
};

/// Describes a decoding loop's input and result disposition.
struct alignas(16) GpuDecode {
  /// Constant in 'numRows' to signify the number comes from 'blockstatus'.
  static constexpr int32_t kFilterHits = -1;

  // The operation to perform. Decides which branch of the union to use.
  DecodeStep step{};
  DecodeStep encoding{};

  WaveTypeKind dataType{};

  /// If false, implies a not null filter. If there is a filter, specifies
  /// whether nulls pass.
  bool nullsAllowed{true};

  WaveFilterKind filterKind{WaveFilterKind::kAlwaysTrue};

  NullMode nullMode{};

  /// Specifies use of dictionary.
  DictMode dictMode{DictMode::kNone};

  /// Number of chunks (e.g. Parquet pages). If > 1, different rows row ranges
  /// have different encodings. The first chunk's encoding is in 'data'. The
  /// next chunk's encoding is in the next GpuDecode's 'data'. Each chunk has
  /// its own 'nulls'. The input row numbers and output data/row numbers are
  /// given by the first GpuDecode.
  uint8_t numChunks{1};

  /// Index of this op's instantiation in the compiled reader kernel. Set at
  /// launch time from the normalized set of signatures of the launch.
  uint8_t opcode{0};

  // Ordinal number of TB in TBs working on the same column. Each TB does a
  // multiple of TB width rows. The TBs for different ranges of rows are
  // launched in the same grid but are independent. The ordinal for non-first
  // TBs gets the base index for values.
  uint16_t nthBlock{0};
  /// Number of rows to process per thread of this block. This is equal across
  /// the grid, except for last block.
  uint16_t numRowsPerThread{1};

  /// Number of rows per thread in the grid, same for all blocks including the
  /// last one.
  uint16_t gridNumRowsPerThread{1};

  /// Number of rows to decode. if kFilterHits, the previous GpuDecode gives
  /// this number in BlockStatus. If 'rows' is set, this is the number of valid
  /// elements in 'rows'. If 'rows' is not set, the start is ''baseRow'
  int32_t maxRow{0};

  // If rows are densely decoded, this is the first row in terms of nullable
  // rows to decode in this TB.
  int32_t baseRow{0};

  /// Row count from filter. If a filter precedes this, the row count
  /// is read from this and 'rows' is set to the result row
  /// numbers. If this is a filter, the row count is written to
  /// 'blockStatus' and the row numbers are written to
  /// 'resultRows'. There is one BlockStatus for each kBlockSize rows
  /// in the grid. One TB covers 'numRowsPerThread' consecutive
  /// BlockStatuses. Because the previous filter for the range of rows
  /// is in the same TB read and write of row count is ordered by
  /// syncthreads at the end of each filter. The subscript is
  /// 'nthBlock * numRowsPerThread + <nth loop>'.
  BlockStatus* blockStatus{nullptr};

  /// Extra copy of result row count for each of kBlockSize rows if
  /// this is a filter. This is needed for non-last filters that
  /// extract values. The values have to be aligned after the final
  /// filtering result is known. This is no longer available in
  /// blockStatus.
  int32_t* filterRowCount{nullptr};

  // If multiple TBs on the same column and there are nulls, this is the start
  // offset of the TB's range of rows in non-null values. nullptr if no nulls.
  int32_t* nonNullBases{nullptr};

  /// If there are multiple chunks, this is an array of starts of non-first
  /// chunks.
  int32_t* chunkBounds{nullptr};

  /// If results will be scattered because of nulls, this is the bitmap with a 0
  /// for null. Subscripted with row number in encoding unit.
  char* nulls{nullptr};

  // If rows are sparsely decoded, this is the array of row numbers to extract.
  // The numbers are in terms of nullable rows.
  int32_t* rows{nullptr};

  // Data for pushed down filter. Interpretation depends on 'filterKind'.
  WaveFilterBase filter{};

  // Temp storage. Requires 2 + (kBlockSize / kWarpThreads) ints for each TB.
  int32_t* temp{nullptr};

  /// Row numbers that pass 'filter'. nullptr if no filter.
  int32_t* resultRows{nullptr};

  /// Result nulls.
  uint8_t* resultNulls{nullptr};

  /// Result array. nullptr if filter only.
  void* result{nullptr};

  // Bitmap of filter pass flags indexed by dictionary index. Filled in if
  // 'dictMode' is kDictFilter or kRecordFilter.
  uint32_t* filterBitmap{nullptr};

  struct Trivial {
    // Type of the input and result data.
    WaveTypeKind dataType;
    // Input data.
    const void* input;
    // Begin position for input, scatter and result.
    int begin;
    // End position (exclusive) for input, scatter and result.
    int end;
    // If not null, contains the output position relative to result pointer.
    const int32_t* scatter;
    // Starting address of the result.
    void* result;
  };

  struct MainlyConstant {
    // Type of the values and result.
    WaveTypeKind dataType;
    // Number of total values that should be written to result.
    int count;
    // Common value that is repeated.
    const void* commonValue;
    // Sparse values that will be picked up when isCommon is false.
    const void* otherValues;
    // Bitmask indicating whether a values is common or not.
    const uint8_t* isCommon;
    // Temporary storage to keep non-common value indices.  Should be
    // preallocated to at least count large.
    int32_t* otherIndices;
    // Starting address of the result.
    void* result;
    // If non-null, the count of non-common elements will be written to this
    // address.
    int32_t* otherCount;
  };

  struct DictionaryOnBitpack {
    // Type of the alphabet and result.
    WaveTypeKind dataType;
    // Dictionary alphabet.
    const void* alphabet;
    // Indices into the alphabet.
    const uint64_t* indices;
    // Begin position for indices, scatter and result.
    int begin;
    // End position (exclusive) for indices, scatter and result.
    int end;
    // Bit width of each index.
    int bitWidth;
    // If not null, contains the output position relative to result pointer.
    const int32_t* scatter;
    // All indices should be offseted by this baseline.
    int64_t baseline;
    // Starting address of the result.
    void* result;
  };

  struct SelectiveChunked {
    int32_t chunkStart;
    const void* input;
  };

  struct Varint {
    // Address of the input data.
    const char* input;
    // Byte size of the input data.
    int size;
    // Temporary storage to keep whether each byte is a terminal for a number.
    // Should be allocated at least "size" large.
    bool* ends;
    // Temporary storage to keep the location of end position of each number.
    // Should be allocated at least "size" large.
    int32_t* endPos;
    // Type of the result number.
    WaveTypeKind resultType;
    // Starting address of the result.
    void* result;
    // Count of the numbers in the result.
    int resultSize;
  };

  struct SparseBool {
    // Number of bits in the result.
    int totalCount;
    // Sparse value; common value is the opposite of this.
    bool sparseValue;
    // Bit indices where sparse value should be stored.
    const int32_t* sparseIndices;
    // Number of sparse values.
    int sparseCount;
    // Temporary storage to keep bool representation of bits.  Should be at
    // least totalCount large.
    bool* bools;
    // Address of the result bits.  We do not support unaligned result because
    // different blocks could access the same byte and cause racing condition.
    uint8_t* result;
  };

  struct RleTotalLength {
    // Input data to be summed.
    const int32_t* input;
    // Number of input data.
    int count;
    // The sum of input data.
    int64_t* result;
  };

  struct Rle {
    // Type of values and result.
    WaveTypeKind valueType;
    // Values that will be repeated.
    const void* values;
    // Length of each value.
    const int32_t* lengths;
    // Number of values and lengths.
    int count;
    // Starting address of the result.
    const void* result;
  };

  struct MakeScatterIndices {
    // Input bits.
    const uint8_t* bits;
    // Whether set or unset bits should be found in the input.
    bool findSetBits;
    // Begin bit position of the input.
    int begin;
    // End bit position (exclusive) of the input.
    int end;
    // Address of the result indices.
    int32_t* indices;
    // If non-null, store the number of indices being written.
    int32_t* indicesCount;
  };

  struct RowCountNoFilter {
    int32_t numRows;
    BlockStatus* status;
    int32_t gridStatusSize;
    bool gridOnly;
  };

  struct CountBits {
    const uint8_t* bits;
    // Number of bits. A count is produced for each run of 'resultStride' bits
    // fully included in 'numBits'. If numBits is 600 and resultStride is 256
    // then result[0] is the count of ones in the first 256, then result[1] is
    // the count of ones in the first 512 and result[2] is unset.
    int32_t numBits;
    // 256/512/1024/2048.
    int32_t resultStride;
    // One int per warp (blockDim.x/32).
  };

  struct CompactValues {
    // Selected row numbers from the source filtered column.
    int32_t* sourceRows;
    // Row count for each kBlockSize rows of the source.
    int32_t* sourceNumRows;
    /// The rows selected by the last filter. blockStatus has the count.
    int32_t* finalRows;
    /// The results produced by the first filtered column.
    void* source;
    /// Null flags. nullptr if not nullable.
    uint8_t* sourceNull;
  };

  /// Selective decode of a column of encoding trees, e.g. a Nimble stream or
  /// the pages of a Parquet column chunk. Each row is read from the chunk
  /// that contains it, with the accessor of the chunk's encoding tree.
  struct Encoded {
    ColumnAccess column;
    /// All nodes of the stream.
    const EncodingNode* nodes;
    /// kArrayOffsets: the element starts of the distinct arrays and the end
    /// of the last. See prepareLengths().
    const int32_t* arrayStarts;
    /// kArrayOffsets: the number of distinct arrays.
    int32_t numArrays;
    /// The node to prepare in a kEncodedPrepare op. kStructNulls for the nulls
    /// stream of a struct, kLengths for the lengths stream of an array or
    /// map and kArrayOffsets for the offsets stream of an array with offsets,
    /// whose chunks are in 'column.chunks'.
    int32_t node;

    static constexpr int32_t kStructNulls = -1;
    static constexpr int32_t kLengths = -2;
    static constexpr int32_t kArrayOffsets = -3;
  };

  /// Sizes of arrays to offsets in the element vector and element rows. The
  /// TB covers the rows of one kNested TB.
  struct ExpandLengths {
    /// Element starts in the element stream on input, offsets in the element
    /// vector on output.
    int32_t* offsets;
    const int32_t* sizes;
    /// Element stream row of each element.
    int32_t* rows;
    /// Offset of the first element of the TB in the element vector.
    int32_t base;
    int32_t numRows;
  };

  union {
    Encoded encoded;
    ExpandLengths expandLengths;
    Trivial trivial;
    MainlyConstant mainlyConstant;
    DictionaryOnBitpack dictionaryOnBitpack;
    Varint varint;
    SparseBool sparseBool;
    RleTotalLength rleTotalLength;
    Rle rle;
    MakeScatterIndices makeScatterIndices;
    RowCountNoFilter rowCountNoFilter;
    CountBits countBits;
    CompactValues compact;
    SelectiveChunked selectiveChunked;
  } data{};

  /// The format independent part of the data of a column op. It is the first
  /// member of the op data of each file format.
  WAVE_DEVICE_HOST ColumnAccess& column() {
    return data.encoded.column;
  }
  WAVE_DEVICE_HOST const ColumnAccess& column() const {
    return data.encoded.column;
  }

  /// True if 'nulls' is a bitmap of nulls. False if 'nulls' an array of uint8_t
  bool isNullsBitmap{true};

#ifndef __CUDACC_RTC__
  /// Returns the amount of int aligned global memory per TB needed in 'temp'
  /// for standard size TB.
  int32_t tempSize() const;

  /// Returns the amount of shared memory for standard size thread block for
  /// 'step'.
  int32_t sharedMemorySize() const;

  /// Sets the pushed down filter from ScanSpec of 'reader'. Uses 'stream' to
  /// setup device-side data like hash tables.
  void setFilter(ColumnReader* reader, Stream* stream);
#endif
};

/// Describes multiple sequences of decode ops. Each TB executes a sequence of
/// decode steps. The data area starts with a range of instruction numbers for
/// each thread block. The first TB runs from 0 to ends[0]. The nth runs from
/// ends[nth-1] to ends[nth]. After gridDim.x ends, we round to a 4 int aligned
/// offset and have an array of GpuDecodes.
struct alignas(16) GpuDecodeParams {
  // If need to represent more than this many ops, use a dynamically allocated
  // external array in 'external'.
  static constexpr int32_t kMaxInlineOps = 15;

  // Pointer to standalone description of work. If nullptr, the description of
  // work fits inline in 'this'.
  GpuDecodeParams* external{nullptr};
  void* padding{nullptr};
  // The end of each decode program. The first starts at 0. The end is
  // ends[blockIdx.x].
  int32_t ends
      [kMaxInlineOps * (sizeof(GpuDecode) + sizeof(int32_t)) /
       sizeof(int32_t)] = {};
};

} // namespace facebook::velox::wave
