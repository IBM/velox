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

#include "velox/experimental/wave/dwio/parquet/ParquetPageStream.h"

#include <fmt/format.h>
#include <folly/Varint.h>
#include <folly/lang/Bits.h>
#include <algorithm>
#include <bit>
#include <limits>

#include "velox/common/base/BitUtil.h"
#include "velox/dwio/parquet/common/RleEncodingInternal.h"
#include "velox/dwio/parquet/reader/PageReader.h"
#include "velox/dwio/parquet/thrift/ParquetThrift.h"

namespace facebook::velox::wave {

namespace thrift = parquet::thrift;

namespace {

// Bytes of a PLAIN value of a fixed-width type, 0 if the type has no device
// decoding.
int32_t fixedWidth(const parquet::ParquetTypeWithId& type) {
  if (!type.parquetType_.has_value()) {
    return 0;
  }
  const auto physical = *type.parquetType_;
  if (type.type()->isDecimal()) {
    // Decimals stored as integers or as FIXED_LEN_BYTE_ARRAY. The values are
    // sign extended to the 64 or 128 bits of the result.
    const int32_t resultWidth =
        type.type()->kind() == TypeKind::BIGINT ? 8 : 16;
    if (physical == thrift::Type::FIXED_LEN_BYTE_ARRAY) {
      return type.typeLength_ > 0 && type.typeLength_ <= resultWidth
          ? type.typeLength_
          : 0;
    }
    if (resultWidth != 8) {
      return 0;
    }
    return physical == thrift::Type::INT32 ? 4
        : physical == thrift::Type::INT64  ? 8
                                           : 0;
  }
  switch (type.type()->kind()) { // NOLINT(clang-diagnostic-switch-enum)
    case TypeKind::BOOLEAN:
      // A bit per value. The result has a byte per row.
      return physical == thrift::Type::BOOLEAN ? 1 : 0;
    case TypeKind::TINYINT:
    case TypeKind::SMALLINT:
    case TypeKind::INTEGER:
      return physical == thrift::Type::INT32 ? 4 : 0;
    case TypeKind::BIGINT:
      return physical == thrift::Type::INT64 ? 8 : 0;
    case TypeKind::REAL:
      return physical == thrift::Type::FLOAT ? 4 : 0;
    case TypeKind::DOUBLE:
      return physical == thrift::Type::DOUBLE ? 8 : 0;
    case TypeKind::TIMESTAMP:
      return physical == thrift::Type::INT64 ? 8
          : physical == thrift::Type::INT96  ? 12
                                             : 0;
    default:
      return 0;
  }
}

// Returns the units per second of the INT64 values of TIMESTAMP 'type', 0 if
// it is not an INT64 TIMESTAMP.
int64_t timestampUnitsPerSecond(const parquet::ParquetTypeWithId& type) {
  if (type.type()->kind() != TypeKind::TIMESTAMP ||
      *type.parquetType_ != thrift::Type::INT64) {
    return 0;
  }
  if (type.logicalType_.has_value() &&
      type.logicalType_->TIMESTAMP_ref().has_value()) {
    const auto& unit = *type.logicalType_->TIMESTAMP_ref()->unit();
    if (unit.MILLIS_ref().has_value()) {
      return 1'000;
    }
    if (unit.NANOS_ref().has_value()) {
      return 1'000'000'000;
    }
    return 1'000'000;
  }
  if (type.convertedType_ == thrift::ConvertedType::TIMESTAMP_MILLIS) {
    return 1'000;
  }
  return 1'000'000;
}

// The data type of the values of 'type', which fixedWidth() accepts.
WaveDataType valueDataType(const parquet::ParquetTypeWithId& type) {
  switch (type.type()->kind()) { // NOLINT(clang-diagnostic-switch-enum)
    case TypeKind::BOOLEAN:
      return WaveDataType::kBool;
    case TypeKind::REAL:
      return WaveDataType::kFloat;
    case TypeKind::DOUBLE:
      return WaveDataType::kDouble;
    case TypeKind::BIGINT:
      // A short decimal may be INT32.
      return *type.parquetType_ == thrift::Type::INT32 ? WaveDataType::kInt32
                                                       : WaveDataType::kInt64;
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY:
      return WaveDataType::kString;
    case TypeKind::TIMESTAMP:
    case TypeKind::HUGEINT:
      return WaveDataType::kInt64;
    default:
      return WaveDataType::kInt32;
  }
}

// Returns true if the values of 'type' are BYTE_ARRAY strings that are read
// as StringViews.
bool isString(const parquet::ParquetTypeWithId& type) {
  return type.parquetType_.has_value() &&
      *type.parquetType_ == thrift::Type::BYTE_ARRAY &&
      (type.type()->kind() == TypeKind::VARCHAR ||
       type.type()->kind() == TypeKind::VARBINARY);
}

bool isDictionaryEncoding(thrift::Encoding encoding) {
  return encoding == thrift::Encoding::RLE_DICTIONARY ||
      encoding == thrift::Encoding::PLAIN_DICTIONARY;
}

// Returns the bit width of levels up to 'maxLevel'.
uint8_t levelBitWidth(int32_t maxLevel) {
  return static_cast<uint8_t>(std::bit_width(static_cast<uint32_t>(maxLevel)));
}

bool isFixedLenByteArray(const parquet::ParquetTypeWithId& type) {
  return *type.parquetType_ == thrift::Type::FIXED_LEN_BYTE_ARRAY;
}

// Returns the accessor of PLAIN values of 'dataType' of 'width' bytes.
std::string valueAccessor(
    const parquet::ParquetTypeWithId& type,
    WaveDataType dataType,
    int32_t width) {
  if (dataType == WaveDataType::kBool) {
    return "NBoolTrivial";
  }
  if (isFixedLenByteArray(type)) {
    return "NFlba";
  }
  if (type.type()->kind() == TypeKind::BIGINT && width == 4) {
    // Sign extends the INT32 values of a short decimal.
    return "NFbw<int32_t>";
  }
  if (width == 12) {
    return "NInt96";
  }
  if (dataType == WaveDataType::kString) {
    return "NPlainByteArray";
  }
  return width == 8 ? "NFbw<uint64_t>" : "NFbw<uint32_t>";
}

// Lays out the pages of a column chunk and makes their encoding trees.
class DeviceChunkBuilder {
 public:
  DeviceChunkBuilder(
      const ParquetColumn& column,
      std::string_view data,
      int64_t numEntries,
      common::CompressionKind codec,
      bool readValues,
      memory::MemoryPool& pool)
      : column_(column),
        data_(data),
        numEntries_(numEntries),
        codec_(codec),
        readValues_(readValues),
        pool_(pool),
        maxDefine_(static_cast<int32_t>(column.type->maxDefine_)),
        maxRepeat_(static_cast<int32_t>(column.type->maxRepeat_)),
        width_(fixedWidth(*column.type)),
        dataType_(valueDataType(*column.type)),
        valueAccessor_(valueAccessor(*column.type, dataType_, width_)),
        timestampUnitsPerSecond_(timestampUnitsPerSecond(*column.type)) {
    VELOX_CHECK(
        !readValues_ || width_ > 0 || dataType_ == WaveDataType::kString);
    stream_.topRows = true;
    result_.source = data;
  }

  ParquetDeviceChunk build() {
    int64_t offset = 0;
    while (offset < data_.size() && numPageEntries_ < numEntries_) {
      thrift::PageHeader header;
      offset += static_cast<int64_t>(
          thrift::deserialize(&header, data_.substr(offset)));
      const auto compressedSize = *header.compressed_page_size();
      VELOX_USER_CHECK_GE(compressedSize, 0, "Invalid Parquet page size");
      VELOX_USER_CHECK_LE(
          offset + compressedSize, data_.size(), "Truncated Parquet page");
      switch (*header.type()) {
        case thrift::PageType::DICTIONARY_PAGE:
          addDictionaryPage(header, offset);
          break;
        case thrift::PageType::DATA_PAGE:
        case thrift::PageType::DATA_PAGE_V2:
          addDataPage(header, offset);
          break;
        case thrift::PageType::INDEX_PAGE:
          // Index pages carry no data.
          break;
      }
      offset += compressedSize;
    }
    VELOX_CHECK_EQ(
        numPageEntries_,
        numEntries_,
        "Parquet column chunk has fewer entries than its metadata: {}",
        column_.type->name_);
    stream_.streamSize = static_cast<int64_t>(data_.size());
    if (!result_.appended.empty()) {
      // Bit unpacking may read a few bytes past the end.
      result_.appended.resize(result_.appended.size() + 8, 0);
    }
    // The decoders address the stream with 32-bit offsets.
    if (data_.size() + result_.appended.size() >
        std::numeric_limits<int32_t>::max()) {
      VELOX_NYI(
          "Parquet column chunks of 2GB or more are not supported in the Wave reader: {}",
          column_.type->name_);
    }
    result_.stream = std::make_shared<EncodedStream>(std::move(stream_));
    return std::move(result_);
  }

 private:
  // Returns the offset in the result bytes of the 'uncompressedSize' bytes of
  // the page body at 'bodyOffset' with 'compressedSize' bytes: the body
  // itself if 'compressed' is false, else its decompressed copy.
  int64_t bodyBytes(
      int64_t bodyOffset,
      int32_t compressedSize,
      int32_t uncompressedSize,
      bool compressed) {
    if (!compressed || codec_ == common::CompressionKind_NONE) {
      return bodyOffset;
    }
    VELOX_CHECK_GE(uncompressedSize, 0);
    auto& appended = result_.appended;
    const auto start = static_cast<int64_t>(bits::roundUp(appended.size(), 8));
    // Bit unpacking may read a few bytes past the end.
    appended.resize(start + uncompressedSize + 8, 0);
    parquet::decompressPage(
        codec_,
        data_.data() + bodyOffset,
        static_cast<uint32_t>(compressedSize),
        appended.data() + start,
        static_cast<uint32_t>(uncompressedSize),
        pool_,
        [&]() {
          return fmt::format("Wave Parquet column {}", column_.type->name_);
        });
    return result_.appendedOffset() + start;
  }

  int32_t addNode(const EncodingNode& node, std::string accessor) {
    stream_.nodes.push_back(node);
    stream_.nodeAccessors.push_back(std::move(accessor));
    return static_cast<int32_t>(stream_.nodes.size() - 1);
  }

  static EncodingNode makeNode(
      uint8_t encoding,
      WaveDataType dataType,
      int64_t dataOffset,
      int32_t numRows) {
    EncodingNode node{};
    node.encoding = encoding;
    node.dataType = static_cast<uint8_t>(dataType);
    node.dataOffset = dataOffset;
    node.numRows = numRows;
    node.children[0] = -1;
    node.children[1] = -1;
    node.aux = -1;
    return node;
  }

  void checkValueEncoding(thrift::Encoding encoding) const {
    if (encoding != thrift::Encoding::PLAIN &&
        !isDictionaryEncoding(encoding) && !isRleBooleans(encoding) &&
        !isDeltaInts(encoding) && !isDeltaStrings(encoding) &&
        !isByteStreamSplit(encoding)) {
      VELOX_NYI(
          "Parquet encoding not supported in the Wave Parquet reader: {} {}",
          column_.type->name_,
          static_cast<int32_t>(encoding));
    }
  }

  // True for RLE / bit-packed hybrid BOOLEAN values, which the writer may use
  // for data pages v2.
  bool isRleBooleans(thrift::Encoding encoding) const {
    return encoding == thrift::Encoding::RLE &&
        dataType_ == WaveDataType::kBool;
  }

  // True for DELTA_BINARY_PACKED integers.
  bool isDeltaInts(thrift::Encoding encoding) const {
    return encoding == thrift::Encoding::DELTA_BINARY_PACKED &&
        (dataType_ == WaveDataType::kInt32 ||
         dataType_ == WaveDataType::kInt64) &&
        !isFixedLenByteArray(*column_.type);
  }

  // True for DELTA_LENGTH_BYTE_ARRAY strings.
  bool isDeltaStrings(thrift::Encoding encoding) const {
    return encoding == thrift::Encoding::DELTA_LENGTH_BYTE_ARRAY &&
        dataType_ == WaveDataType::kString;
  }

  // True for BYTE_STREAM_SPLIT values of 4 or 8 bytes.
  bool isByteStreamSplit(thrift::Encoding encoding) const {
    return encoding == thrift::Encoding::BYTE_STREAM_SPLIT &&
        !isFixedLenByteArray(*column_.type) &&
        (width_ == 8 ||
         (width_ == 4 && column_.type->type()->kind() != TypeKind::BIGINT));
  }

  // Returns the bit width of PLAIN values.
  int32_t plainBitWidth() const {
    return dataType_ == WaveDataType::kBool ? 1 : width_ * 8;
  }

  // Adds the node of PLAIN values at ['offset', 'end') with at most
  // 'numValues' values. Strings get a prepare op in 'stage' that finds where
  // each value starts.
  int32_t addPlainValues(
      int64_t offset,
      int64_t end,
      int32_t numValues,
      int32_t stage) {
    if (dataType_ == WaveDataType::kString) {
      auto node = makeNode(
          ParquetEncoding::kPlainByteArray, dataType_, offset, numValues);
      node.extra = static_cast<int32_t>(end);
      const auto nodeIdx = addNode(node, valueAccessor_);
      stream_.pagePrepareNodes.emplace_back(nodeIdx, stage);
      return nodeIdx;
    }
    auto node = makeNode(
        static_cast<uint8_t>(WaveEncoding::kTrivial),
        dataType_,
        offset,
        numValues);
    node.bitWidth = static_cast<uint8_t>(plainBitWidth());
    return addNode(node, valueAccessor_);
  }

  // Returns the checked page bytes, whether in the source or decompressed.
  folly::StringPiece
  pageBytes(int64_t offset, int64_t end, int64_t sourcePageEnd) const {
    std::string_view bytes = data_;
    if (offset >= result_.appendedOffset()) {
      bytes = result_.appended;
      offset -= result_.appendedOffset();
      end -= result_.appendedOffset();
    } else {
      VELOX_USER_CHECK_LE(end, sourcePageEnd, "Truncated Parquet page");
    }
    VELOX_USER_CHECK_GE(offset, 0, "Invalid Parquet page offset");
    VELOX_USER_CHECK_GE(end, offset, "Invalid Parquet page size");
    VELOX_USER_CHECK_LE(
        end, static_cast<int64_t>(bytes.size()), "Truncated Parquet page");
    return {bytes.data() + offset, static_cast<size_t>(end - offset)};
  }

  static folly::StringPiece takeLevelRun(folly::StringPiece& page) {
    constexpr auto kLengthSize = sizeof(uint32_t);
    VELOX_USER_CHECK_GE(page.size(), kLengthSize, "Truncated Parquet levels");
    const auto length =
        folly::Endian::little(folly::loadUnaligned<uint32_t>(page.data()));
    page.advance(kLengthSize);
    VELOX_USER_CHECK_LE(length, page.size(), "Truncated Parquet levels");
    const auto levels = page.subpiece(0, length);
    page.advance(length);
    return levels;
  }

  // Returns the definition levels of the body of a page v1 and advances
  // 'page' past them and the repetition levels before them.
  folly::StringPiece takeLevels(folly::StringPiece& page) const {
    if (maxRepeat_ > 0) {
      takeLevelRun(page);
    }
    return takeLevelRun(page);
  }

  int32_t countNonNulls(folly::StringPiece levels, int32_t numRows) const {
    VELOX_USER_CHECK_LE(
        levels.size(),
        std::numeric_limits<int32_t>::max(),
        "Parquet definition levels exceed the decoder limit");
    parquet::RleDecoder decoder(
        reinterpret_cast<const uint8_t*>(levels.data()),
        static_cast<int32_t>(levels.size()),
        levelBitWidth(maxDefine_));
    constexpr int32_t kBatchSize = 256;
    uint32_t decoded[kBatchSize];
    const auto threshold = static_cast<uint32_t>(maxDefine_);
    int32_t numNonNulls = 0;
    while (numRows > 0) {
      const auto batchSize = std::min(numRows, kBatchSize);
      VELOX_USER_CHECK_EQ(
          decoder.GetBatch(decoded, batchSize),
          batchSize,
          "Truncated or invalid Parquet definition levels");
      for (auto i = 0; i < batchSize; ++i) {
        numNonNulls += decoded[i] >= threshold;
      }
      numRows -= batchSize;
    }
    return numNonNulls;
  }

  static void validatePlainStrings(
      folly::StringPiece values,
      int32_t numValues,
      int64_t pageEnd) {
    constexpr int32_t kLengthSize = sizeof(uint32_t);
    // The GPU stores a sentinel offset one length field past the last value.
    VELOX_USER_CHECK_LE(
        pageEnd,
        std::numeric_limits<int32_t>::max() - kLengthSize,
        "Parquet PLAIN BYTE_ARRAY offsets exceed the GPU decoder limit");
    for (auto i = 0; i < numValues; ++i) {
      VELOX_USER_CHECK_GE(
          values.size(),
          kLengthSize,
          "Truncated Parquet PLAIN BYTE_ARRAY length");
      const auto length =
          folly::Endian::little(folly::loadUnaligned<uint32_t>(values.data()));
      values.advance(kLengthSize);
      VELOX_USER_CHECK_LE(
          length, values.size(), "Truncated Parquet PLAIN BYTE_ARRAY value");
      values.advance(length);
    }
    VELOX_USER_CHECK(
        values.empty(),
        "Unexpected trailing bytes in Parquet PLAIN BYTE_ARRAY page");
  }

  // Validates the extent of PLAIN values before they are read on the device.
  void validatePlainValues(
      folly::StringPiece values,
      int32_t numValues,
      int64_t pageEnd) const {
    if (dataType_ == WaveDataType::kString) {
      validatePlainStrings(values, numValues, pageEnd);
      return;
    }
    const auto numBits = static_cast<uint64_t>(numValues) * plainBitWidth();
    VELOX_USER_CHECK_LE(
        (numBits + 7) / 8, values.size(), "Truncated Parquet PLAIN values");
  }

  void addDictionaryPage(const thrift::PageHeader& header, int64_t bodyOffset) {
    if (!readValues_) {
      return;
    }
    VELOX_CHECK(
        header.dictionary_page_header().has_value(),
        "Missing Parquet dictionary page header");
    const auto& dictionaryHeader = *header.dictionary_page_header();
    checkValueEncoding(*dictionaryHeader.encoding());
    const auto offset = bodyBytes(
        bodyOffset,
        *header.compressed_page_size(),
        *header.uncompressed_page_size(),
        true);
    const auto numValues = *dictionaryHeader.num_values();
    const auto pageEnd = offset + *header.uncompressed_page_size();
    VELOX_USER_CHECK_GE(numValues, 0, "Invalid Parquet dictionary size");
    validatePlainValues(
        pageBytes(offset, pageEnd, bodyOffset + *header.compressed_page_size()),
        numValues,
        pageEnd);
    alphabet_ = addPlainValues(offset, pageEnd, numValues, 0);
  }

  void validateDeltaPage(
      folly::StringPiece header,
      bool afterLevels,
      int32_t numRows) const {
    if (afterLevels) {
      takeLevels(header);
    }

    const auto blockSize = folly::tryDecodeVarint(header);
    const auto numMiniblocks = folly::tryDecodeVarint(header);
    VELOX_USER_CHECK(
        blockSize.hasValue(), "Invalid Parquet delta block size encoding");
    VELOX_USER_CHECK(
        numMiniblocks.hasValue(),
        "Invalid Parquet delta block miniblock count encoding");
    VELOX_USER_CHECK_GT(*blockSize, 0, "Invalid Parquet delta block size");
    VELOX_USER_CHECK_LE(
        *blockSize,
        std::numeric_limits<int32_t>::max(),
        "Parquet delta block size exceeds the GPU decoder limit");
    VELOX_USER_CHECK_GT(
        *numMiniblocks, 0, "Invalid Parquet delta miniblock count");
    // The GPU decoder stores at most 64 miniblock widths and offsets per block.
    constexpr uint64_t kMaxMiniblocks = 64;
    VELOX_USER_CHECK_LE(
        *numMiniblocks,
        kMaxMiniblocks,
        "Parquet delta miniblock count exceeds the GPU decoder limit");
    VELOX_USER_CHECK_EQ(
        *blockSize % *numMiniblocks,
        0,
        "Parquet delta block size must be divisible by its miniblock count");
    const auto numValues = folly::tryDecodeVarint(header);
    VELOX_USER_CHECK(numValues.hasValue(), "Missing Parquet delta value count");
    VELOX_USER_CHECK_LE(
        *numValues,
        static_cast<uint64_t>(numRows),
        "Parquet delta value count exceeds the page row count");
    VELOX_USER_CHECK(
        folly::tryDecodeVarint(header).hasValue(),
        "Missing Parquet delta first value");

    const auto valuesPerMiniblock = *blockSize / *numMiniblocks;
    VELOX_USER_CHECK_EQ(
        valuesPerMiniblock % 8,
        0,
        "Parquet delta miniblocks must be byte-aligned");
    auto remainingDeltas = *numValues > 0 ? *numValues - 1 : 0;
    while (remainingDeltas > 0) {
      VELOX_USER_CHECK(
          folly::tryDecodeVarint(header).hasValue(),
          "Truncated Parquet delta block minimum");
      VELOX_USER_CHECK_GE(
          header.size(), *numMiniblocks, "Truncated Parquet delta widths");
      const auto widths = header.subpiece(0, *numMiniblocks);
      header.advance(*numMiniblocks);
      const auto deltasInBlock = std::min(*blockSize, remainingDeltas);
      const auto usedMiniblocks = 1 + (deltasInBlock - 1) / valuesPerMiniblock;
      for (uint64_t i = 0; i < usedMiniblocks; ++i) {
        const auto width = static_cast<uint8_t>(widths[i]);
        VELOX_USER_CHECK_LE(width, 64, "Invalid Parquet delta bit width");
        const auto miniblockBits = valuesPerMiniblock * width;
        VELOX_USER_CHECK_LE(
            miniblockBits,
            std::numeric_limits<int32_t>::max(),
            "Parquet delta miniblock exceeds the GPU decoder limit");
        const auto miniblockBytes = miniblockBits / 8;
        VELOX_USER_CHECK_GE(
            header.size(), miniblockBytes, "Truncated Parquet delta miniblock");
        header.advance(miniblockBytes);
      }
      remainingDeltas -= deltasInBlock;
    }
  }

  void addDataPage(const thrift::PageHeader& header, int64_t bodyOffset) {
    const bool isV1 = *header.type() == thrift::PageType::DATA_PAGE;
    int32_t numEntries;
    thrift::Encoding encoding;
    // Where the def levels start and end, and where the values start. For a
    // v1 page with levels, the device finds where the values start.
    const auto sourcePageEnd = bodyOffset + *header.compressed_page_size();
    int64_t levelsOffset = 0;
    int64_t levelsEnd = 0;
    int64_t repetitionOffset = 0;
    int64_t repetitionEnd = 0;
    int64_t valuesOffset;
    int64_t pageEnd;
    bool hasNulls = maxDefine_ > 0;
    if (isV1) {
      VELOX_CHECK(
          header.data_page_header().has_value(),
          "Missing Parquet data page header");
      const auto& dataHeader = *header.data_page_header();
      numEntries = *dataHeader.num_values();
      encoding = *dataHeader.encoding();
      if ((maxDefine_ > 0 &&
           *dataHeader.definition_level_encoding() != thrift::Encoding::RLE) ||
          (maxRepeat_ > 0 &&
           *dataHeader.repetition_level_encoding() != thrift::Encoding::RLE)) {
        VELOX_NYI(
            "Parquet level encoding not supported in the Wave Parquet reader: {} {}",
            static_cast<int32_t>(*dataHeader.definition_level_encoding()),
            static_cast<int32_t>(*dataHeader.repetition_level_encoding()));
      }
      const auto body = bodyBytes(
          bodyOffset,
          *header.compressed_page_size(),
          *header.uncompressed_page_size(),
          true);
      pageEnd = body + *header.uncompressed_page_size();
      levelsOffset = body;
      levelsEnd = pageEnd;
      repetitionOffset = body;
      repetitionEnd = pageEnd;
      valuesOffset = body;
    } else {
      VELOX_CHECK(
          header.data_page_header_v2().has_value(),
          "Missing Parquet V2 data page header");
      const auto& dataHeader = *header.data_page_header_v2();
      numEntries = *dataHeader.num_values();
      encoding = *dataHeader.encoding();
      const auto repetitionSize = *dataHeader.repetition_levels_byte_length();
      const auto definitionSize = *dataHeader.definition_levels_byte_length();
      VELOX_CHECK_LE(
          repetitionSize + definitionSize,
          *header.compressed_page_size(),
          "Truncated Parquet levels");
      repetitionOffset = bodyOffset;
      repetitionEnd = bodyOffset + repetitionSize;
      levelsOffset = bodyOffset + repetitionSize;
      levelsEnd = levelsOffset + definitionSize;
      const auto valuesSize =
          *header.uncompressed_page_size() - repetitionSize - definitionSize;
      valuesOffset = readValues_
          ? bodyBytes(
                levelsEnd,
                *header.compressed_page_size() - repetitionSize -
                    definitionSize,
                valuesSize,
                dataHeader.is_compressed().value_or(true))
          : 0;
      pageEnd = valuesOffset + valuesSize;
      // The writer counts only the nulls of the leaf, not the entries below
      // a null struct or a null or empty array, so a count of 0 rules out
      // nulls only in a top level leaf.
      hasNulls = maxDefine_ > 0 &&
          (*dataHeader.num_nulls() > 0 || column_.parent != 0 ||
           maxDefine_ > 1 || maxRepeat_ > 0);
    }
    VELOX_USER_CHECK_GE(numEntries, 0, "Invalid Parquet page row count");
    numPageEntries_ += numEntries;
    if (!readValues_) {
      if (maxDefine_ > 0) {
        addPageLevels(
            repetitionOffset,
            repetitionEnd,
            levelsOffset,
            levelsEnd,
            numEntries,
            isV1);
      }
      return;
    }
    checkValueEncoding(encoding);

    // In a page v1, the repetition levels come first, then the definition
    // levels, then the values. The prepare op of each finds where the next
    // starts, so they run in consecutive stages.
    const int32_t levelStage = isV1 && maxRepeat_ > 0 ? 1 : 0;
    const bool afterLevels = isV1 && maxDefine_ > 0;
    const int32_t valuesStage = afterLevels ? levelStage + 1 : 0;

    // The node that holds the first value of the page: the values of a PLAIN
    // page, the indices of a dictionary page.
    int32_t valuesNode;
    int32_t root;
    std::string accessor;
    if (isDictionaryEncoding(encoding)) {
      VELOX_CHECK_GE(
          alphabet_, 0, "Parquet dictionary page missing before data page");
      auto indices = makeNode(
          ParquetEncoding::kRleBp,
          WaveDataType::kUint32,
          valuesOffset,
          numEntries);
      indices.flags = RleBpFlags::kBitWidthByte;
      indices.extra = static_cast<int32_t>(pageEnd);
      valuesNode = addNode(indices, "NRleBp<uint32_t>");
      auto dictionary = makeNode(
          static_cast<uint8_t>(WaveEncoding::kDictionary),
          dataType_,
          0,
          numEntries);
      dictionary.children[0] = alphabet_;
      dictionary.children[1] = valuesNode;
      accessor = fmt::format("NDict<NRleBp<uint32_t>, {}>", valueAccessor_);
      root = addNode(dictionary, accessor);
    } else if (isDeltaInts(encoding) || isDeltaStrings(encoding)) {
      validateDeltaPage(
          pageBytes(valuesOffset, pageEnd, sourcePageEnd),
          afterLevels,
          numEntries);
      const bool strings = isDeltaStrings(encoding);
      auto values = makeNode(
          strings ? ParquetEncoding::kDeltaLengthByteArray
                  : ParquetEncoding::kDeltaBinaryPacked,
          dataType_,
          valuesOffset,
          numEntries);
      values.extra = static_cast<int32_t>(pageEnd);
      values.bitWidth = static_cast<uint8_t>(width_ * 8);
      accessor = strings ? "NOffsetStrings" : "NDelta";
      valuesNode = addNode(values, accessor);
      stream_.pagePrepareNodes.emplace_back(valuesNode, valuesStage);
      root = valuesNode;
    } else if (isByteStreamSplit(encoding)) {
      auto values = makeNode(
          ParquetEncoding::kByteStreamSplit,
          dataType_,
          valuesOffset,
          numEntries);
      values.bitWidth = static_cast<uint8_t>(width_ * 8);
      values.extra = static_cast<int32_t>(pageEnd);
      accessor = "NByteStreamSplit";
      valuesNode = addNode(values, accessor);
      root = valuesNode;
    } else if (isRleBooleans(encoding)) {
      // The runs are preceded by their length in bytes.
      auto values = makeNode(
          ParquetEncoding::kRleBp,
          WaveDataType::kBool,
          valuesOffset,
          numEntries);
      values.bitWidth = 1;
      values.flags = RleBpFlags::kLengthPrefix;
      values.extra = static_cast<int32_t>(pageEnd);
      accessor = "NRleBp<uint32_t>";
      valuesNode = addNode(values, accessor);
      root = valuesNode;
    } else {
      auto values = pageBytes(valuesOffset, pageEnd, sourcePageEnd);
      auto numValues = numEntries;
      if (afterLevels) {
        numValues = countNonNulls(takeLevels(values), numEntries);
      } else if (hasNulls) {
        numValues = countNonNulls(
            pageBytes(levelsOffset, levelsEnd, sourcePageEnd), numEntries);
      }
      validatePlainValues(values, numValues, pageEnd);
      accessor = valueAccessor_;
      valuesNode =
          addPlainValues(valuesOffset, pageEnd, numEntries, valuesStage);
      root = valuesNode;
    }
    if (timestampUnitsPerSecond_ > 0) {
      auto timestamps =
          makeNode(ParquetEncoding::kTimestamp, dataType_, 0, numEntries);
      timestamps.children[0] = root;
      timestamps.value = timestampUnitsPerSecond_;
      accessor = fmt::format("NTimestamp<{}>", accessor);
      root = addNode(timestamps, accessor);
    }
    if (maxDefine_ > 0) {
      addPageLevels(
          repetitionOffset,
          repetitionEnd,
          levelsOffset,
          levelsEnd,
          numEntries,
          isV1);
    }
    if (hasNulls || afterLevels) {
      auto levels = makeNode(
          ParquetEncoding::kRleBp,
          WaveDataType::kUint8,
          levelsOffset,
          numEntries);
      levels.bitWidth = levelBitWidth(maxDefine_);
      levels.value = maxDefine_;
      levels.extra = static_cast<int32_t>(levelsEnd);
      if (isV1) {
        levels.flags = RleBpFlags::kLengthPrefix;
        levels.children[0] = valuesNode;
      }
      const auto levelsNode = addNode(levels, "NLevelBits");
      stream_.pagePrepareNodes.emplace_back(levelsNode, levelStage);
      if (levelStage > 0) {
        // Finds where the definition levels start.
        auto repetition = makeNode(
            ParquetEncoding::kRleBp, WaveDataType::kUint8, levelsOffset, 0);
        repetition.flags = RleBpFlags::kLengthPrefix | RleBpFlags::kSkipOnly;
        repetition.extra = static_cast<int32_t>(levelsEnd);
        repetition.children[0] = levelsNode;
        stream_.pagePrepareNodes.emplace_back(
            addNode(repetition, "NLevelBits"), 0);
      }
      auto nullable = makeNode(
          static_cast<uint8_t>(WaveEncoding::kNullable),
          dataType_,
          0,
          numEntries);
      nullable.children[0] = root;
      nullable.children[1] = levelsNode;
      accessor = fmt::format("NNullable<{}>", accessor);
      root = addNode(nullable, accessor);
      stream_.pagePrepareNodes.emplace_back(root, levelStage + 1);
      stream_.hasNulls = true;
    }
    if (isDictionaryEncoding(encoding) || isRleBooleans(encoding)) {
      stream_.pagePrepareNodes.emplace_back(valuesNode, valuesStage);
    }
    ChunkDesc chunk{};
    chunk.firstRow = stream_.numRows;
    chunk.root = root;
    chunk.shape = shapeOf(accessor);
    stream_.chunks.push_back(chunk);
    stream_.numRows += numEntries;
  }

  void addPageLevels(
      int64_t repetitionOffset,
      int64_t repetitionEnd,
      int64_t definitionOffset,
      int64_t definitionEnd,
      int32_t numEntries,
      bool lengthPrefix) {
    result_.levels.push_back(
        ParquetDeviceChunk::PageLevels{
            .repetitionOffset = repetitionOffset,
            .repetitionEnd = repetitionEnd,
            .definitionOffset = definitionOffset,
            .definitionEnd = definitionEnd,
            .numEntries = numEntries,
            .lengthPrefix = lengthPrefix});
  }

  // Returns the position of 'accessor' in the distinct accessors of the
  // chunks, adding it if new.
  int32_t shapeOf(const std::string& accessor) {
    auto& accessors = stream_.accessors;
    for (auto i = 0; i < accessors.size(); ++i) {
      if (accessors[i] == accessor) {
        return i;
      }
    }
    accessors.push_back(accessor);
    return static_cast<int32_t>(accessors.size() - 1);
  }

  const ParquetColumn& column_;
  const std::string_view data_;
  const int64_t numEntries_;
  const common::CompressionKind codec_;
  const bool readValues_;
  memory::MemoryPool& pool_;
  const int32_t maxDefine_;
  const int32_t maxRepeat_;
  const int32_t width_;
  const WaveDataType dataType_;
  const std::string valueAccessor_;
  // Units per second of INT64 TIMESTAMP values, 0 for other columns.
  const int64_t timestampUnitsPerSecond_;
  // Node of the dictionary page, -1 if none so far.
  int32_t alphabet_{-1};
  // Entries of the data pages so far.
  int64_t numPageEntries_{0};
  EncodedStream stream_;
  ParquetDeviceChunk result_;
};

} // namespace

bool isDeviceLeaf(const ParquetSchema& schema, int32_t column) {
  const auto& parquetColumn = schema.columns()[column];
  if (!parquetColumn.isLeaf()) {
    return false;
  }
  const auto& type = *parquetColumn.type;
  return fixedWidth(type) > 0 || isString(type);
}

namespace {

uint32_t readU32(const uint8_t* bytes) {
  return bytes[0] | (bytes[1] << 8) | (bytes[2] << 16) |
      (static_cast<uint32_t>(bytes[3]) << 24);
}

// The byte ranges of the repetition and definition levels of a page.
struct LevelRanges {
  int64_t repetitionBegin{0};
  int64_t repetitionEnd{0};
  int64_t definitionBegin{0};
  int64_t definitionEnd{0};
};

// Returns where the levels of 'page' are in 'bytes'. For a data page v1,
// reads their lengths.
LevelRanges levelRanges(
    const ParquetDeviceChunk& chunk,
    const ParquetDeviceChunk::PageLevels& page,
    const parquet::ParquetTypeWithId& leaf) {
  if (!page.lengthPrefix) {
    return {
        page.repetitionOffset,
        page.repetitionEnd,
        page.definitionOffset,
        page.definitionEnd};
  }
  const auto levels = chunk.bytesAt(page.definitionOffset, page.definitionEnd);
  const auto* data =
      reinterpret_cast<const uint8_t*>(levels.data()) - page.definitionOffset;
  LevelRanges ranges;
  int64_t position = page.definitionOffset;
  auto next = [&](int64_t& begin, int64_t& end) {
    VELOX_USER_CHECK_LE(
        position + 4, page.definitionEnd, "Truncated Parquet levels");
    const auto length = readU32(data + position);
    begin = position + 4;
    end = begin + length;
    VELOX_USER_CHECK_LE(end, page.definitionEnd, "Truncated Parquet levels");
    position = end;
  };
  if (leaf.maxRepeat_ > 0) {
    next(ranges.repetitionBegin, ranges.repetitionEnd);
  }
  next(ranges.definitionBegin, ranges.definitionEnd);
  return ranges;
}

// Adds a kRleBp node over bytes [begin, end) of the leaf chunk with
// 'numEntries' levels of 'bitWidth' and 'value' to 'stream'. Returns the node.
int32_t addLevels(
    int64_t begin,
    int64_t end,
    int32_t numEntries,
    uint8_t bitWidth,
    int64_t value,
    EncodedStream& stream) {
  EncodingNode node{};
  node.encoding = ParquetEncoding::kRleBp;
  node.dataType = static_cast<uint8_t>(WaveDataType::kUint8);
  node.dataOffset = begin;
  node.numRows = numEntries;
  node.bitWidth = bitWidth;
  node.value = value;
  node.children[0] = -1;
  node.children[1] = -1;
  node.aux = -1;
  node.extra = static_cast<int32_t>(end);
  stream.nodes.push_back(node);
  stream.nodeAccessors.emplace_back("NLevelBits");
  const auto nodeIdx = static_cast<int32_t>(stream.nodes.size() - 1);
  stream.pagePrepareNodes.emplace_back(nodeIdx, 0);
  return nodeIdx;
}

// Adds a chunk of 'numEntries' rows with root 'root' to 'stream'.
void addChunk(EncodedStream& stream, int32_t root, int32_t numEntries) {
  ChunkDesc chunk{};
  chunk.firstRow = stream.numRows;
  chunk.root = root;
  stream.chunks.push_back(chunk);
  stream.numRows += numEntries;
}

// Adds a kLevelLengths chunk with 'rules' per page of 'leafChunk' to
// 'stream'. Returns the number of entries.
int32_t addLevelLengthsPages(
    const ParquetColumn& leaf,
    const ParquetDeviceChunk& leafChunk,
    const LevelRules& rules,
    EncodedStream& stream) {
  const auto repetitionWidth =
      levelBitWidth(static_cast<int32_t>(leaf.type->maxRepeat_));
  const auto definitionWidth =
      levelBitWidth(static_cast<int32_t>(leaf.type->maxDefine_));
  int32_t numEntries = 0;
  for (const auto& page : leafChunk.levels) {
    const auto ranges = levelRanges(leafChunk, page, *leaf.type);
    EncodingNode node{};
    node.encoding = ParquetEncoding::kLevelLengths;
    node.numRows = page.numEntries;
    node.children[0] = addLevels(
        ranges.repetitionBegin,
        ranges.repetitionEnd,
        page.numEntries,
        repetitionWidth,
        0,
        stream);
    node.children[1] = addLevels(
        ranges.definitionBegin,
        ranges.definitionEnd,
        page.numEntries,
        definitionWidth,
        0,
        stream);
    node.value = rules.pack();
    node.aux = -1;
    stream.nodes.push_back(node);
    stream.nodeAccessors.emplace_back("NLevelLengths");
    ChunkDesc chunk{};
    chunk.firstRow = numEntries;
    chunk.root = static_cast<int32_t>(stream.nodes.size() - 1);
    stream.chunks.push_back(chunk);
    numEntries += page.numEntries;
  }
  return numEntries;
}

// Returns the level rules of the rows of 'column'.
LevelRules rowRules(const ParquetColumn& column) {
  VELOX_CHECK_LE(column.elementDefine, 0xffff);
  VELOX_CHECK_LE(column.elementRepeat, 0xff);
  return LevelRules{
      .rowRepeat = column.rowRepeat,
      .nonNullDefine = column.nonNullDefine,
      .elementRepeat = column.elementRepeat,
      .elementDefine = column.elementDefine};
}

// Sets the stream of 'result', which addresses the bytes of 'leafChunk'.
void finish(
    const ParquetDeviceChunk& leafChunk,
    ParquetDeviceChunk& result,
    EncodedStream stream) {
  stream.streamSize = leafChunk.stream->streamSize;
  result.levelsOfLeaf = true;
  result.stream = std::make_shared<EncodedStream>(std::move(stream));
}

} // namespace

std::string_view ParquetDeviceChunk::bytesAt(int64_t begin, int64_t end) const {
  VELOX_CHECK_LE(begin, end);
  if (end <= static_cast<int64_t>(source.size())) {
    return source.substr(begin, end - begin);
  }
  const auto offset = appendedOffset();
  VELOX_CHECK_GE(begin, offset);
  VELOX_CHECK_LE(end - offset, static_cast<int64_t>(appended.size()));
  return std::string_view(appended).substr(begin - offset, end - begin);
}

void ParquetDeviceChunk::copyTo(char* out) const {
  memcpy(out, source.data(), source.size());
  if (!appended.empty()) {
    const auto offset = appendedOffset();
    memset(out + source.size(), 0, offset - source.size());
    memcpy(out + offset, appended.data(), appended.size());
  }
}

ParquetDeviceChunk makeDeviceStructNulls(
    const ParquetColumn& structColumn,
    const ParquetColumn& leaf,
    const ParquetDeviceChunk& leafChunk,
    int32_t numRows) {
  ParquetDeviceChunk result;
  if (leafChunk.levels.empty()) {
    return result;
  }
  EncodedStream stream;
  stream.topRows = true;
  stream.hasNulls = true;
  stream.structNullsPrepareFunction = "prepareLevelStructNulls";
  const auto bitWidth =
      levelBitWidth(static_cast<int32_t>(leaf.type->maxDefine_));
  if (leaf.type->maxRepeat_ > structColumn.type->maxRepeat_) {
    // The leaf is below an array or map that the struct is not. The rows are
    // numbered by the entries where they start.
    const auto numEntries =
        addLevelLengthsPages(leaf, leafChunk, rowRules(structColumn), stream);
    // The rows below an array or map are its elements, at most the entries.
    stream.numRows = structColumn.rowRepeat == 0 ? numRows : numEntries;
    finish(leafChunk, result, std::move(stream));
    return result;
  }
  for (const auto& page : leafChunk.levels) {
    const auto ranges = levelRanges(leafChunk, page, *leaf.type);
    const auto node = addLevels(
        ranges.definitionBegin,
        ranges.definitionEnd,
        page.numEntries,
        bitWidth,
        structColumn.nonNullDefine,
        stream);
    addChunk(stream, node, page.numEntries);
  }
  finish(leafChunk, result, std::move(stream));
  return result;
}

ParquetDeviceChunk makeDeviceLengths(
    const ParquetColumn& arrayColumn,
    const ParquetColumn& leaf,
    const ParquetDeviceChunk& leafChunk,
    int32_t numRows) {
  VELOX_CHECK_GE(leaf.type->maxRepeat_, arrayColumn.elementRepeat);
  VELOX_CHECK(!leafChunk.levels.empty());
  ParquetDeviceChunk result;
  EncodedStream stream;
  stream.topRows = true;
  stream.levelLengths = true;
  stream.lengthsPrepareFunction = "prepareLevelLengths";
  stream.hasNulls = true;
  const auto numEntries =
      addLevelLengthsPages(leaf, leafChunk, rowRules(arrayColumn), stream);
  // The rows are the rows of the row group, or the elements of an array or
  // map above, at most the entries. The chunks are pages of entries.
  stream.numRows = arrayColumn.rowRepeat == 0 ? numRows : numEntries;
  finish(leafChunk, result, std::move(stream));
  return result;
}

namespace {

// Registers the prepare ops and aux data of the Parquet encodings that have a
// prepare op.
void registerParquetEncodings() {
  registerFormatEncoding(
      ParquetEncoding::kRleBp,
      {.prepareFunction = [](const EncodedStream& /*stream*/,
                             int32_t /*nodeIdx*/) -> std::string {
         return "prepareRleBpRuns";
       },
       .auxBytes =
           [](const EncodedStream& /*stream*/, const EncodingNode& node) {
             // A run has at least one value and one byte of header.
             const auto maxRuns = static_cast<int32_t>(std::min<int64_t>(
                 node.numRows,
                 std::max<int64_t>(0, node.extra - node.dataOffset)));
             return rleBpTableBytes(maxRuns);
           }});
  registerFormatEncoding(
      ParquetEncoding::kPlainByteArray,
      {.prepareFunction = [](const EncodedStream& /*stream*/,
                             int32_t /*nodeIdx*/) -> std::string {
         return "preparePlainByteArray";
       },
       .auxBytes =
           [](const EncodedStream& /*stream*/, const EncodingNode& node) {
             // An offset per value and one after the last.
             return static_cast<int32_t>((node.numRows + 1) * sizeof(int32_t));
           },
       .isScalarAlphabet = true});
  registerFormatEncoding(
      ParquetEncoding::kDeltaBinaryPacked,
      {.prepareFunction = [](const EncodedStream& /*stream*/,
                             int32_t /*nodeIdx*/) -> std::string {
         return "prepareDeltaBinaryPacked";
       },
       .auxBytes =
           [](const EncodedStream& /*stream*/, const EncodingNode& node) {
             return static_cast<int32_t>(node.numRows * sizeof(int64_t));
           }});
  registerFormatEncoding(
      ParquetEncoding::kDeltaLengthByteArray,
      {.prepareFunction = [](const EncodedStream& /*stream*/,
                             int32_t /*nodeIdx*/) -> std::string {
         return "prepareDeltaLengthByteArray";
       },
       .auxBytes =
           [](const EncodedStream& /*stream*/, const EncodingNode& node) {
             // The offsets as for kPlainByteArray, then the lengths as 64 bits.
             return static_cast<int32_t>(
                 bits::roundUp((node.numRows + 1) * sizeof(int32_t), 8) +
                 node.numRows * sizeof(int64_t));
           }});
}

} // namespace

ParquetDeviceChunk makeDeviceChunk(
    const ParquetColumn& column,
    std::string_view data,
    int64_t numEntries,
    common::CompressionKind codec,
    bool readValues,
    memory::MemoryPool& pool) {
  // The readers of the chunk look up the prepare ops of its nodes.
  static const bool registered = (registerParquetEncodings(), true);
  (void)registered;
  return DeviceChunkBuilder(column, data, numEntries, codec, readValues, pool)
      .build();
}

} // namespace facebook::velox::wave
