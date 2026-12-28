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

#include <cuda_runtime.h> // @manual
#include <folly/Varint.h>
#include <folly/io/IOBufQueue.h>
#include <gtest/gtest.h>
#include <cstring>
#include <limits>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/memory/Memory.h"
#include "velox/dwio/common/ScanSpec.h"
#include "velox/dwio/parquet/thrift/ParquetThrift.h"
#include "velox/experimental/wave/dwio/DeviceDecompression.h"
#include "velox/experimental/wave/dwio/HostStripe.h"
#include "velox/experimental/wave/dwio/parquet/ParquetDeviceRowGroup.h"
#include "velox/experimental/wave/dwio/parquet/ParquetFormatReader.h"
#include "velox/experimental/wave/dwio/parquet/ParquetPageStream.h"
#include "velox/type/Filter.h"

namespace facebook::velox::wave {
namespace {
namespace thrift = parquet::thrift;

constexpr bool kReadValues = true;

std::string serializePage(
    const thrift::PageHeader& header,
    const std::string& body) {
  folly::IOBufQueue serialized;
  thrift::serialize(header, &serialized);
  std::string page;
  serialized.appendToString(page);
  page += body;
  return page;
}

std::string makeDataPage(
    thrift::Encoding encoding,
    int32_t numValues,
    const std::string& body) {
  thrift::PageHeader header;
  header.type() = thrift::PageType::DATA_PAGE;
  header.compressed_page_size() = body.size();
  header.uncompressed_page_size() = body.size();
  auto& dataHeader = header.data_page_header().emplace();
  dataHeader.num_values() = numValues;
  dataHeader.encoding() = encoding;
  dataHeader.definition_level_encoding() = thrift::Encoding::RLE;
  dataHeader.repetition_level_encoding() = thrift::Encoding::RLE;
  return serializePage(header, body);
}

std::string makeDeltaValues(uint64_t blockSize, uint64_t numEncodedValues) {
  constexpr uint64_t kNumMiniblocks = 4;
  constexpr uint64_t kFirstValue = 0;
  std::string body;
  for (const auto value :
       {blockSize, kNumMiniblocks, numEncodedValues, kFirstValue}) {
    uint8_t encoded[folly::kMaxVarintLength64];
    const auto size = folly::encodeVarint(value, encoded);
    body.append(reinterpret_cast<const char*>(encoded), size);
  }
  // Each block has a minimum delta of zero and zero-width miniblocks.
  for (uint64_t first = 1; first < numEncodedValues; first += blockSize) {
    body.append(1 + kNumMiniblocks, '\0');
  }
  return body;
}

std::string makeDeltaPage(
    uint64_t blockSize,
    uint64_t numEncodedValues,
    int32_t numPageRows) {
  return makeDataPage(
      thrift::Encoding::DELTA_BINARY_PACKED,
      numPageRows,
      makeDeltaValues(blockSize, numEncodedValues));
}

parquet::ParquetTypeWithId
makeLeafType(TypePtr type, thrift::Type physical, bool nullable = false) {
  return parquet::ParquetTypeWithId(
      std::move(type),
      {},
      0,
      0,
      0,
      "a",
      physical,
      std::nullopt,
      std::nullopt,
      0,
      nullable ? 1 : 0,
      nullable,
      false);
}

TEST(ParquetPageStreamTest, unsupportedSchemaProjection) {
  using Children = std::vector<std::unique_ptr<dwio::common::TypeWithId>>;
  using ParquetType = parquet::ParquetTypeWithId;
  const auto makeType = [](TypePtr type,
                           Children children,
                           uint32_t id,
                           uint32_t column,
                           std::string name,
                           std::optional<thrift::Type> physical,
                           uint32_t maxRepeat,
                           uint32_t maxDefine) {
    return std::make_unique<ParquetType>(
        std::move(type),
        std::move(children),
        id,
        3,
        column,
        std::move(name),
        physical,
        std::nullopt,
        std::nullopt,
        maxRepeat,
        maxDefine,
        false,
        maxRepeat != 0);
  };
  // Give the unselected array's required element an extra definition level.
  Children elements;
  elements.push_back(
      makeType(INTEGER(), {}, 3, 1, "element", thrift::Type::INT32, 1, 2));
  Children columns;
  columns.push_back(
      makeType(INTEGER(), {}, 1, 0, "flat", thrift::Type::INT32, 0, 0));
  columns.push_back(makeType(
      ARRAY(INTEGER()),
      std::move(elements),
      2,
      ParquetType::kNonLeaf,
      "unsupported",
      std::nullopt,
      1,
      1));
  const std::shared_ptr<const dwio::common::TypeWithId> fileType = makeType(
      ROW({{"flat", INTEGER()}, {"unsupported", ARRAY(INTEGER())}}),
      std::move(columns),
      0,
      ParquetType::kNonLeaf,
      "schema",
      std::nullopt,
      0,
      0);
  const ParquetSchema schema(fileType);
  {
    std::vector<uint32_t> streams;
    schema.addStreamIds(schema.child(0, "flat"), nullptr, streams);
    const auto plan = schema.plan(streams);
    ASSERT_EQ(plan.leaves.size(), 1);
    EXPECT_EQ(schema.columns()[plan.leaves.front().column].type->name_, "flat");
    EXPECT_TRUE(plan.leaves.front().values);
  }
  {
    std::vector<uint32_t> streams;
    schema.addStreamIds(schema.child(0, "unsupported"), nullptr, streams);
    VELOX_ASSERT_THROW(
        schema.plan(streams),
        "Parquet schema not supported in the Wave Parquet reader: element");
  }
}

TEST(ParquetPageStreamTest, deltaBlockSizeMustDivideIntoMiniblocks) {
  const auto type = makeLeafType(INTEGER(), thrift::Type::INT32);
  ParquetColumn column;
  column.type = &type;
  memory::MemoryManager manager;
  const auto pool = manager.addLeafPool();
  const auto valid = makeDeltaPage(128, 1, 1);
  EXPECT_NO_THROW(makeDeviceChunk(
      column, valid, 1, common::CompressionKind_NONE, kReadValues, *pool));
  const auto uneven = makeDeltaPage(129, 1, 1);
  VELOX_ASSERT_THROW(
      makeDeviceChunk(
          column, uneven, 1, common::CompressionKind_NONE, kReadValues, *pool),
      "Parquet delta block size must be divisible by its miniblock count");
}

TEST(ParquetPageStreamTest, deltaMultipleBlocks) {
  const auto type = makeLeafType(INTEGER(), thrift::Type::INT32);
  ParquetColumn column;
  column.type = &type;
  memory::MemoryManager manager;
  const auto pool = manager.addLeafPool();
  constexpr int32_t kNumValues = 130;
  const auto page = makeDeltaPage(128, kNumValues, kNumValues);
  EXPECT_NO_THROW(makeDeviceChunk(
      column,
      page,
      kNumValues,
      common::CompressionKind_NONE,
      kReadValues,
      *pool));
}

TEST(ParquetPageStreamTest, deltaValueCount) {
  const auto type = makeLeafType(INTEGER(), thrift::Type::INT32);
  ParquetColumn column;
  column.type = &type;
  memory::MemoryManager manager;
  const auto pool = manager.addLeafPool();
  const auto page = makeDeltaPage(128, 2, 1);
  VELOX_ASSERT_THROW(
      makeDeviceChunk(
          column, page, 1, common::CompressionKind_NONE, kReadValues, *pool),
      "Parquet delta value count exceeds the page row count");
}

TEST(ParquetPageStreamTest, plainStringPageBounds) {
  const auto type = makeLeafType(VARCHAR(), thrift::Type::BYTE_ARRAY);
  ParquetColumn column;
  column.type = &type;
  memory::MemoryManager manager;
  const auto pool = manager.addLeafPool();
  const std::string body{"\x01\0\0\0a", 5};
  const auto valid = makeDataPage(thrift::Encoding::PLAIN, 1, body);
  EXPECT_NO_THROW(makeDeviceChunk(
      column, valid, 1, common::CompressionKind_NONE, kReadValues, *pool));
  const auto trailing = makeDataPage(thrift::Encoding::PLAIN, 1, body + 'b');
  VELOX_ASSERT_THROW(
      makeDeviceChunk(
          column,
          trailing,
          1,
          common::CompressionKind_NONE,
          kReadValues,
          *pool),
      "Unexpected trailing bytes in Parquet PLAIN BYTE_ARRAY page");
}

TEST(ParquetPageStreamTest, nullablePlainFixedWidth) {
  const auto type = makeLeafType(INTEGER(), thrift::Type::INT32, true);
  ParquetColumn column;
  column.type = &type;
  memory::MemoryManager manager;
  const auto pool = manager.addLeafPool();
  const std::string levelSize{"\x02\0\0\0", 4};
  // The first row is defined and the second is null.
  const std::string levels{"\x03\x01", 2};
  const std::string values{"\x01\0\0\0", 4};
  const auto page =
      makeDataPage(thrift::Encoding::PLAIN, 2, levelSize + levels + values);
  EXPECT_NO_THROW(makeDeviceChunk(
      column, page, 2, common::CompressionKind_NONE, kReadValues, *pool));
}

TEST(ParquetPageStreamTest, nullablePlainStrings) {
  const auto type = makeLeafType(VARCHAR(), thrift::Type::BYTE_ARRAY, true);
  ParquetColumn column;
  column.type = &type;
  memory::MemoryManager manager;
  const auto pool = manager.addLeafPool();
  // One bit-packed group: first row defined, second row null, then padding.
  const std::string levels{"\x03\x01", 2};
  const std::string values{"\x01\0\0\0a", 5};
  {
    const std::string levelSize{"\x02\0\0\0", 4};
    const auto page =
        makeDataPage(thrift::Encoding::PLAIN, 2, levelSize + levels + values);
    EXPECT_NO_THROW(makeDeviceChunk(
        column, page, 2, common::CompressionKind_NONE, kReadValues, *pool));
  }
  {
    const auto body = levels + values;
    thrift::PageHeader header;
    header.type() = thrift::PageType::DATA_PAGE_V2;
    header.compressed_page_size() = body.size();
    header.uncompressed_page_size() = body.size();
    auto& dataHeader = header.data_page_header_v2().emplace();
    dataHeader.num_values() = 2;
    dataHeader.num_rows() = 2;
    dataHeader.num_nulls() = 1;
    dataHeader.encoding() = thrift::Encoding::PLAIN;
    dataHeader.definition_levels_byte_length() = levels.size();
    dataHeader.repetition_levels_byte_length() = 0;
    dataHeader.is_compressed() = false;
    const auto page = serializePage(header, body);
    EXPECT_NO_THROW(makeDeviceChunk(
        column, page, 2, common::CompressionKind_NONE, kReadValues, *pool));
  }
}

// The elements of an array: one array of two elements.
parquet::ParquetTypeWithId makeElementType(
    TypePtr type,
    thrift::Type physical) {
  return parquet::ParquetTypeWithId(
      std::move(type),
      {},
      0,
      0,
      0,
      "element",
      physical,
      std::nullopt,
      std::nullopt,
      1,
      1,
      false,
      false);
}

// A page v1 has the repetition levels, then the definition levels, then the
// values. Each level run is one bit-packed group.
std::string makeArrayPage(
    thrift::Encoding encoding,
    const std::string& values) {
  const std::string levelSize{"\x02\0\0\0", 4};
  const std::string repetitionLevels{"\x03\x02", 2};
  const std::string definitionLevels{"\x03\x03", 2};
  return makeDataPage(
      encoding,
      2,
      levelSize + repetitionLevels + levelSize + definitionLevels + values);
}

TEST(ParquetPageStreamTest, repeatedPlainStrings) {
  const auto type = makeElementType(VARCHAR(), thrift::Type::BYTE_ARRAY);
  ParquetColumn column;
  column.type = &type;
  memory::MemoryManager manager;
  const auto pool = manager.addLeafPool();
  const auto page = makeArrayPage(
      thrift::Encoding::PLAIN, std::string{"\x01\0\0\0a\x01\0\0\0b", 10});
  EXPECT_NO_THROW(makeDeviceChunk(
      column, page, 2, common::CompressionKind_NONE, kReadValues, *pool));
}

TEST(ParquetPageStreamTest, repeatedDeltaPage) {
  const auto type = makeElementType(INTEGER(), thrift::Type::INT32);
  ParquetColumn column;
  column.type = &type;
  memory::MemoryManager manager;
  const auto pool = manager.addLeafPool();
  const auto page = makeArrayPage(
      thrift::Encoding::DELTA_BINARY_PACKED, makeDeltaValues(128, 2));
  EXPECT_NO_THROW(makeDeviceChunk(
      column, page, 2, common::CompressionKind_NONE, kReadValues, *pool));
}

TEST(ParquetPageStreamTest, missingRepeatedLengths) {
  memory::MemoryManager manager;
  const auto pool = manager.addLeafPool();
  dwio::common::ColumnRuntimeStats stats(TypeKind::ROW);
  HostStripe stripe;
  stripe.numRows = 10;
  ParquetFormatParams params(*pool, stats, stripe);

  ParquetSlot missingLengths;
  missingLengths.role = ColumnRole::kLengths;
  missingLengths.missing = ParquetSlot::Missing::kNullValues;
  std::unique_ptr<FormatData> lengths;
  params.bindSlot(missingLengths, {}, nullptr, lengths);

  auto nestedLengths = missingLengths;
  nestedLengths.isNested = true;
  std::unique_ptr<FormatData> child;
  params.bindSlot(nestedLengths, {}, lengths.get(), child);
  EXPECT_TRUE(child->hasNulls());
  // The stream keeps one placeholder row when the parent has no elements.
  EXPECT_EQ(child->numEncodedRows(), 1);
}

// Below an array or map, only IS NOT NULL on map keys is accepted. The keys
// of a valid map are not null, so the filter is dropped. The scan specs of
// Hive scans give no other filters there, so the slots are made directly.
TEST(ParquetPageStreamTest, nestedFilters) {
  memory::MemoryManager manager;
  const auto pool = manager.addLeafPool();
  dwio::common::ColumnRuntimeStats stats(TypeKind::ROW);
  HostStripe stripe;
  ParquetFormatParams params(*pool, stats, stripe);
  const std::shared_ptr<const dwio::common::TypeWithId> type =
      dwio::common::TypeWithId::create(
          ROW({{"arr", ARRAY(INTEGER())}, {"m", MAP(INTEGER(), BIGINT())}}));
  const auto& elements = type->childAt(0)->childAt(0);
  const auto& keys = type->childAt(1)->childAt(0);
  const auto& values = type->childAt(1)->childAt(1);
  common::ScanSpec isNotNull("x");
  isNotNull.setFilter(std::make_shared<common::IsNotNull>());
  common::ScanSpec range("x");
  range.setFilter(std::make_shared<common::BigintRange>(1, 10, false));
  params.pushNested(0);

  params.addSlot(keys, isNotNull, kNoOperand);
  const auto slots = params.releaseSlots();
  ASSERT_EQ(slots.size(), 1);
  EXPECT_EQ(static_cast<const ParquetSlot&>(*slots[0]).filter, nullptr);

  constexpr std::string_view kMessage{
      "Filters below arrays and maps are not supported in the Wave reader"};
  VELOX_ASSERT_THROW(params.addSlot(keys, range, kNoOperand), kMessage);
  VELOX_ASSERT_THROW(params.addSlot(elements, isNotNull, kNoOperand), kMessage);
  VELOX_ASSERT_THROW(params.addSlot(values, isNotNull, kNoOperand), kMessage);
}

TEST(ParquetPageStreamTest, truncatedLevels) {
  const auto type = makeElementType(INTEGER(), thrift::Type::INT32);
  ParquetColumn leaf;
  leaf.type = &type;
  ParquetColumn array;
  array.elementDefine = 1;
  array.elementRepeat = 1;
  memory::MemoryManager manager;
  const auto pool = manager.addLeafPool();
  // The definition levels claim 3 bytes and the page has 2.
  const std::string levelSize{"\x02\0\0\0", 4};
  const std::string longLevelSize{"\x03\0\0\0", 4};
  const auto page = makeDataPage(
      thrift::Encoding::PLAIN,
      2,
      levelSize + "\x03\x02" + longLevelSize + "\x03\x03");
  const auto chunk = makeDeviceChunk(
      leaf, page, 2, common::CompressionKind_NONE, !kReadValues, *pool);
  VELOX_ASSERT_USER_THROW(
      makeDeviceLengths(array, leaf, chunk, 1), "Truncated Parquet levels");
}

// The sizes of the levels in the header of a V2 page do not fit the page.
TEST(ParquetPageStreamTest, invalidLevelSizes) {
  const auto type = makeElementType(INTEGER(), thrift::Type::INT32);
  ParquetColumn leaf;
  leaf.type = &type;
  memory::MemoryManager manager;
  const auto pool = manager.addLeafPool();
  // The levels of two elements of one array and their values.
  const auto body = std::string{"\x03\x02"} + "\x03\x03" +
      std::string(2 * sizeof(int32_t), 0);
  const auto bodySize = static_cast<int32_t>(body.size());
  constexpr auto kMax = std::numeric_limits<int32_t>::max();
  const auto makeChunk = [&](int32_t repetitionBytes,
                             int32_t definitionBytes,
                             int32_t uncompressedSize) {
    thrift::PageHeader header;
    header.type() = thrift::PageType::DATA_PAGE_V2;
    header.compressed_page_size() = bodySize;
    header.uncompressed_page_size() = uncompressedSize;
    auto& dataHeader = header.data_page_header_v2().emplace();
    dataHeader.num_values() = 2;
    dataHeader.num_nulls() = 0;
    dataHeader.num_rows() = 1;
    dataHeader.encoding() = thrift::Encoding::PLAIN;
    dataHeader.repetition_levels_byte_length() = repetitionBytes;
    dataHeader.definition_levels_byte_length() = definitionBytes;
    dataHeader.is_compressed() = false;
    const auto page = serializePage(header, body);
    makeDeviceChunk(
        leaf, page, 2, common::CompressionKind_NONE, kReadValues, *pool);
  };
  EXPECT_NO_THROW(makeChunk(2, 2, bodySize));
  VELOX_ASSERT_USER_THROW(
      makeChunk(-1, 4, bodySize), "Invalid Parquet repetition levels");
  VELOX_ASSERT_USER_THROW(
      makeChunk(4, -1, bodySize), "Invalid Parquet definition levels");
  VELOX_ASSERT_USER_THROW(
      makeChunk(8, 9, bodySize), "Truncated Parquet levels");
  VELOX_ASSERT_USER_THROW(
      makeChunk(kMax, kMax, bodySize), "Truncated Parquet levels");
  VELOX_ASSERT_USER_THROW(makeChunk(2, 2, 3), "Truncated Parquet levels");
  VELOX_ASSERT_USER_THROW(makeChunk(2, 2, 100), "Truncated Parquet page");
}

bool hasCuda() {
  int device;
  return cudaGetDevice(&device) == cudaSuccess;
}

// Prepares 'chunk', the column chunk of 'column' with 'numEntries' entries
// compressed with 'codec', as a row group on the device.
ParquetDeviceRowGroup prepareChunkOnDevice(
    const ParquetColumn& column,
    const std::string& chunk,
    int64_t numEntries,
    bool readValues,
    common::CompressionKind codec = common::CompressionKind_NONE) {
  const auto size =
      static_cast<int64_t>(chunk.size() + HostStripe::kStreamPadding);
  auto pinned = getTransferArena().allocate<char>(size);
  std::memset(pinned->as<char>(), 0, size);
  std::memcpy(pinned->as<char>(), chunk.data(), chunk.size());
  return prepareRowGroupOnDevice(
      std::move(pinned),
      size,
      {{&column,
        0,
        static_cast<int64_t>(chunk.size()),
        numEntries,
        codec,
        readValues}});
}

// The device finds the levels of a page v1 after their lengths and counts the
// values. The lengths of the array above are made from the levels without
// reading them on the host.
TEST(ParquetPageStreamTest, deviceFindsLevelsOfPageV1) {
  if (!hasCuda()) {
    GTEST_SKIP() << "No CUDA detected";
  }
  const auto type = makeElementType(VARCHAR(), thrift::Type::BYTE_ARRAY);
  ParquetColumn leaf;
  leaf.type = &type;
  const std::string values{"\x01\0\0\0a\x01\0\0\0b", 10};
  const auto page = makeArrayPage(thrift::Encoding::PLAIN, values);
  // The body has the u32 length and 2 bytes of each level run, then the
  // values.
  const int64_t body = static_cast<int64_t>(page.size()) - 12 - 10;
  const auto device = prepareChunkOnDevice(leaf, page, 2, kReadValues);
  ASSERT_EQ(device.policy, DeviceStripePolicy::kUncompressed);
  ASSERT_EQ(device.chunks.size(), 1);
  const auto& pages = device.chunks[0].pages;
  ASSERT_EQ(pages.size(), 1);
  EXPECT_FALSE(pages[0].levelsInBody);
  EXPECT_EQ(pages[0].header.bodyOffset, body);
  EXPECT_EQ(pages[0].repetitionBegin, body + 4);
  EXPECT_EQ(pages[0].repetitionEnd, body + 6);
  EXPECT_EQ(pages[0].definitionBegin, body + 10);
  EXPECT_EQ(pages[0].definitionEnd, body + 12);
  EXPECT_EQ(pages[0].valuesOffset, body + 12);
  EXPECT_EQ(pages[0].pageEnd, static_cast<int64_t>(page.size()));
  EXPECT_EQ(pages[0].numNonNulls, 2);

  const auto chunk = makeCheckedDeviceChunk(
      leaf, pages, device.chunks[0].size, 2, kReadValues);
  EXPECT_TRUE(chunk.source.empty());
  ASSERT_EQ(chunk.levels.size(), 1);
  EXPECT_FALSE(chunk.levels[0].lengthPrefix);
  ParquetColumn array;
  array.elementDefine = 1;
  array.elementRepeat = 1;
  const auto lengths = makeDeviceLengths(array, leaf, chunk, 1);
  EXPECT_TRUE(lengths.levelsOfLeaf);
  EXPECT_TRUE(lengths.appended.empty());
}

TEST(ParquetPageStreamTest, deviceCountsNonNulls) {
  if (!hasCuda()) {
    GTEST_SKIP() << "No CUDA detected";
  }
  const auto type = makeLeafType(VARCHAR(), thrift::Type::BYTE_ARRAY, true);
  ParquetColumn column;
  column.type = &type;
  // The first row is defined and the second is null.
  const std::string levels{"\x03\x01", 2};
  const std::string values{"\x01\0\0\0a", 5};
  const std::string levelSize{"\x02\0\0\0", 4};
  const auto page =
      makeDataPage(thrift::Encoding::PLAIN, 2, levelSize + levels + values);
  const auto device = prepareChunkOnDevice(column, page, 2, kReadValues);
  EXPECT_EQ(device.chunks[0].pages[0].numNonNulls, 1);
  EXPECT_NO_THROW(makeCheckedDeviceChunk(
      column, device.chunks[0].pages, device.chunks[0].size, 2, kReadValues));
}

// Invalid pages and codecs that the device does not decompress reject the
// row group. The host has no copy of it to read instead.
TEST(ParquetPageStreamTest, deviceInvalidPages) {
  if (!hasCuda()) {
    GTEST_SKIP() << "No CUDA detected";
  }
  {
    const auto type = makeLeafType(VARCHAR(), thrift::Type::BYTE_ARRAY);
    ParquetColumn column;
    column.type = &type;
    const std::string body{"\x01\0\0\0ab", 6};
    const auto page = makeDataPage(thrift::Encoding::PLAIN, 1, body);
    VELOX_ASSERT_USER_THROW(
        prepareChunkOnDevice(column, page, 1, kReadValues),
        "Truncated or invalid Parquet values in column");
    VELOX_ASSERT_THROW(
        prepareChunkOnDevice(
            column, page, 1, kReadValues, common::CompressionKind_SNAPPY),
        "Parquet compression not decompressible on GPU: snappy");
  }
  {
    const auto type = makeLeafType(INTEGER(), thrift::Type::INT32);
    ParquetColumn column;
    column.type = &type;
    VELOX_ASSERT_USER_THROW(
        prepareChunkOnDevice(column, makeDeltaPage(128, 2, 1), 1, kReadValues),
        "Truncated or invalid Parquet values in column");
    VELOX_ASSERT_USER_THROW(
        prepareChunkOnDevice(column, std::string(32, '\xff'), 1, kReadValues),
        "Invalid Parquet page header in column");
  }
  {
    const auto type = makeElementType(INTEGER(), thrift::Type::INT32);
    ParquetColumn leaf;
    leaf.type = &type;
    // The definition levels claim 3 bytes and the page has 2.
    const std::string levelSize{"\x02\0\0\0", 4};
    const std::string longLevelSize{"\x03\0\0\0", 4};
    const auto page = makeDataPage(
        thrift::Encoding::PLAIN,
        2,
        levelSize + "\x03\x02" + longLevelSize + "\x03\x03");
    VELOX_ASSERT_USER_THROW(
        prepareChunkOnDevice(leaf, page, 2, !kReadValues),
        "Truncated or invalid Parquet levels in column");
  }
}

// A buffer whose allocation failed can be used again.
TEST(ParquetPageStreamTest, mappedBufferAfterFailedAllocation) {
  if (!hasCuda()) {
    GTEST_SKIP() << "No CUDA detected";
  }
  setDevice(getDevice());
  MappedBuffer buffer;
  buffer.ensure(100);
  EXPECT_ANY_THROW(buffer.ensure(1UL << 60));
  buffer.ensure(100);
  ASSERT_NE(buffer.host(0), nullptr);
  std::memset(buffer.host(0), 1, 100);
}

TEST(DecompressionScratchTest, reusesFreedBlocks) {
  if (!hasCuda()) {
    GTEST_SKIP() << "No CUDA detected";
  }
  setDevice(getDevice());
  constexpr size_t kMb = 1 << 20;
  DecompressionScratch scratch(20 * kMb);
  auto* const large = scratch.allocate(15 * kMb, nullptr);
  const auto largeBytes = scratch.usedBytes();
  EXPECT_GE(largeBytes, 15 * kMb);
  EXPECT_LE(largeBytes, 15 * kMb * 5 / 4);
  scratch.free(large, 15 * kMb, nullptr);
  EXPECT_EQ(scratch.usedBytes(), 0);
  EXPECT_EQ(scratch.cachedBytes(), largeBytes);

  // A small buffer does not take the large block. One of about the same size
  // does.
  auto* const small = scratch.allocate(1'000, nullptr);
  EXPECT_NE(small, large);
  EXPECT_EQ(scratch.cachedBytes(), largeBytes);
  auto* const similar = scratch.allocate(14 * kMb, nullptr);
  EXPECT_EQ(similar, large);
  EXPECT_EQ(scratch.cachedBytes(), 0);

  // Over the limit, the block that was freed first is given up.
  auto* const other = scratch.allocate(10 * kMb, nullptr);
  scratch.free(similar, 14 * kMb, nullptr);
  scratch.free(other, 10 * kMb, nullptr);
  EXPECT_GE(scratch.cachedBytes(), 10 * kMb);
  EXPECT_LT(scratch.cachedBytes(), largeBytes);
  EXPECT_EQ(scratch.allocate(10 * kMb, nullptr), other);

  // A block over the limit is not kept and does not push out the others.
  scratch.free(other, 10 * kMb, nullptr);
  const auto cachedBytes = scratch.cachedBytes();
  scratch.free(scratch.allocate(50 * kMb, nullptr), 50 * kMb, nullptr);
  EXPECT_EQ(scratch.cachedBytes(), cachedBytes);

  int32_t notABlock;
  VELOX_ASSERT_THROW(
      scratch.free(&notABlock, sizeof(notABlock), nullptr),
      "Not a block of the decompression scratch");
  EXPECT_ANY_THROW(scratch.allocate(1UL << 50, nullptr));
  // The failure is not left for the check after the next kernel launch.
  EXPECT_EQ(cudaGetLastError(), cudaSuccess);
  scratch.free(small, 1'000, nullptr);
  EXPECT_EQ(scratch.usedBytes(), 0);
}

// A chunk with more pages than the walk has room for is walked again.
TEST(ParquetPageStreamTest, deviceWalkRetries) {
  if (!hasCuda()) {
    GTEST_SKIP() << "No CUDA detected";
  }
  const auto type = makeLeafType(INTEGER(), thrift::Type::INT32);
  ParquetColumn column;
  column.type = &type;
  constexpr int32_t kNumPages = 100;
  std::string chunk;
  for (auto i = 0; i < kNumPages; ++i) {
    chunk += makeDeltaPage(128, 1, 1);
  }
  auto& stats = parquetDeviceStats();
  const int64_t retries = stats.numRetries;
  const auto device =
      prepareChunkOnDevice(column, chunk, kNumPages, kReadValues);
  EXPECT_EQ(device.chunks[0].pages.size(), kNumPages);
  EXPECT_EQ(stats.numRetries - retries, 1);
  const auto deviceChunk = makeCheckedDeviceChunk(
      column,
      device.chunks[0].pages,
      device.chunks[0].size,
      kNumPages,
      kReadValues);
  EXPECT_EQ(deviceChunk.stream->chunks.size(), kNumPages);
}
} // namespace
} // namespace facebook::velox::wave
