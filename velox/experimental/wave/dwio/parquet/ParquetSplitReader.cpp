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

#include "velox/experimental/wave/dwio/parquet/ParquetSplitReader.h"

#include <atomic>

#include <gflags/gflags.h>

#include "velox/common/Casts.h"
#include "velox/connectors/common/BufferedInputBuilder.h"
#include "velox/connectors/common/FileSplitReader.h"
#include "velox/connectors/hive/HiveConnectorSplit.h"
#include "velox/dwio/common/ScanSpec.h"
#include "velox/dwio/parquet/thrift/ParquetThrift.h"
#include "velox/experimental/wave/dwio/StructColumnReader.h"
#include "velox/experimental/wave/dwio/parquet/ParquetDeviceRowGroup.h"
#include "velox/experimental/wave/dwio/parquet/ParquetFormatReader.h"
#include "velox/experimental/wave/dwio/parquet/ParquetPageStream.h"

DEFINE_bool(
    wave_parquet_device_pages,
    false,
    "Copy Parquet row groups to the device when prefetched and find, "
    "decompress and check their pages there instead of on the host. A row "
    "group with a codec other than zstd or with an invalid page is rejected");

namespace facebook::velox::wave {

using common::Subfield;
namespace thrift = parquet::thrift;

namespace {

std::atomic<int64_t> numDeviceChunksRead{0};
std::atomic<int64_t> numRowGroupsPruned{0};

std::atomic<int64_t> numRowsSkipped{0};

std::atomic<int64_t> numRowGroupsReadDirect{0};

// A leaf with a filter, not below an array or map.
struct LeafFilter {
  const common::Filter* filter;
  const parquet::ParquetTypeWithId* type;
};

// True if 'filter' on a column of 'type' passes NaN. Parquet statistics leave
// out NaN, so they cannot show that no row passes such a filter.
// common::testFilter() does not know this.
bool passesUncountedNan(const common::Filter& filter, const Type& type) {
  if (type.isDouble()) {
    return filter.testDouble(std::numeric_limits<double>::quiet_NaN());
  }
  if (type.isReal()) {
    return filter.testFloat(std::numeric_limits<float>::quiet_NaN());
  }
  return false;
}

// Adds the leaves of struct 'type' with filters of 'spec' to 'filters'.
void addLeafFilters(
    const common::ScanSpec& spec,
    const parquet::ParquetTypeWithId& type,
    std::vector<LeafFilter>& filters) {
  const auto& rowType = type.type()->asRow();
  for (const auto& child : spec.children()) {
    if (child->isConstant()) {
      continue;
    }
    const auto index = rowType.getChildIdxIfExists(child->fieldName());
    if (!index.has_value()) {
      continue;
    }
    const auto& childType =
        static_cast<const parquet::ParquetTypeWithId&>(*type.childAt(*index));
    if (childType.maxRepeat_ > 0) {
      continue;
    }
    if (childType.type()->isRow()) {
      addLeafFilters(*child, childType, filters);
    } else if (
        child->filter() != nullptr && childType.size() == 0 &&
        !passesUncountedNan(*child->filter(), *childType.type())) {
      filters.push_back({child->filter(), &childType});
    }
  }
}

// Returns false if 'stats' of 'numRows' rows of the leaf of 'leafFilter'
// show that no row passes its filter.
bool mayPass(
    const LeafFilter& leafFilter,
    const thrift::Statistics& stats,
    int64_t numRows) {
  const auto& type = *leafFilter.type;
  const auto columnStats = parquet::buildColumnStatisticsFromThrift(
      stats,
      *type.type(),
      numRows,
      *type.parquetType_,
      type.convertedType_,
      type.logicalType_);
  return common::testFilter(
      leafFilter.filter, columnStats.get(), numRows, type.type());
}

// Returns false if the statistics of 'rowGroup' show that no row passes
// 'filters'.
bool rowGroupMatches(
    const std::vector<LeafFilter>& filters,
    const parquet::RowGroupMetaDataPtr& rowGroup) {
  for (const auto& leafFilter : filters) {
    auto chunk =
        rowGroup.columnChunk(static_cast<int32_t>(leafFilter.type->column()));
    if (!chunk.hasStatistics()) {
      continue;
    }
    const auto stats = chunk.getColumnStatistics(
        leafFilter.type->type(),
        rowGroup.numRows(),
        leafFilter.type->convertedType_,
        leafFilter.type->logicalType_);
    if (!common::testFilter(
            leafFilter.filter,
            stats.get(),
            rowGroup.numRows(),
            leafFilter.type->type())) {
      return false;
    }
  }
  return true;
}

// Reads the thrift struct of 'range' of 'file' into 'result'.
template <typename T>
void readIndex(
    ReadFile& file,
    const std::pair<int64_t, int32_t>& range,
    T& result) {
  const auto [offset, length] = range;
  const auto fileSize = file.size();
  VELOX_USER_CHECK_GE(offset, 0, "Invalid Parquet page index offset");
  VELOX_USER_CHECK_GT(length, 0, "Invalid Parquet page index length");
  const auto fileOffset = static_cast<uint64_t>(offset);
  VELOX_USER_CHECK_LE(
      fileOffset, fileSize, "Invalid Parquet page index offset");
  VELOX_USER_CHECK_LE(
      static_cast<uint64_t>(length),
      fileSize - fileOffset,
      "Truncated Parquet page index");
  std::string bytes(length, '\0');
  file.pread(fileOffset, length, bytes.data());
  thrift::deserialize(&result, bytes);
}

using RowRanges = std::vector<std::pair<int32_t, int32_t>>;

// Returns the rows that are in both 'left' and 'right'.
RowRanges intersect(const RowRanges& left, const RowRanges& right) {
  RowRanges result;
  size_t i = 0;
  size_t j = 0;
  while (i < left.size() && j < right.size()) {
    const auto begin = std::max(left[i].first, right[j].first);
    const auto end = std::min(left[i].second, right[j].second);
    if (begin < end) {
      result.emplace_back(begin, end);
    }
    if (left[i].second < right[j].second) {
      ++i;
    } else {
      ++j;
    }
  }
  return result;
}

// Returns the rows of 'rowGroup' in the pages of which the column index shows
// that rows may pass 'filters'. All rows if no filter has a page index.
RowRanges selectRows(
    const std::vector<LeafFilter>& filters,
    const parquet::RowGroupMetaDataPtr& rowGroup,
    ReadFile& file) {
  const auto numRows = static_cast<int32_t>(rowGroup.numRows());
  RowRanges selected = {{0, numRows}};
  for (const auto& leafFilter : filters) {
    const auto chunk =
        rowGroup.columnChunk(static_cast<int32_t>(leafFilter.type->column()));
    const auto columnIndexRange = chunk.columnIndexRange();
    const auto offsetIndexRange = chunk.offsetIndexRange();
    if (!columnIndexRange.has_value() || !offsetIndexRange.has_value()) {
      continue;
    }
    thrift::ColumnIndex columnIndex;
    thrift::OffsetIndex offsetIndex;
    readIndex(file, *columnIndexRange, columnIndex);
    readIndex(file, *offsetIndexRange, offsetIndex);
    const auto& pages = *offsetIndex.page_locations();
    const auto& nullPages = *columnIndex.null_pages();
    VELOX_USER_CHECK_EQ(
        nullPages.size(),
        pages.size(),
        "Bad Parquet page index: the column index must have a null flag per page");
    VELOX_USER_CHECK_EQ(
        columnIndex.min_values()->size(),
        pages.size(),
        "Bad Parquet page index: the column index must have a min value per page");
    VELOX_USER_CHECK_EQ(
        columnIndex.max_values()->size(),
        pages.size(),
        "Bad Parquet page index: the column index must have a max value per page");
    if (columnIndex.null_counts().has_value()) {
      VELOX_USER_CHECK_EQ(
          columnIndex.null_counts()->size(),
          pages.size(),
          "Bad Parquet page index: the column index must have a null count per page");
    }
    RowRanges passing;
    for (auto i = 0; i < pages.size(); ++i) {
      const auto begin = static_cast<int32_t>(*pages[i].first_row_index());
      const auto end = i + 1 < pages.size()
          ? static_cast<int32_t>(*pages[i + 1].first_row_index())
          : numRows;
      VELOX_USER_CHECK_GE(
          begin, 0, "Bad Parquet page index: negative first row of a page");
      VELOX_USER_CHECK_LE(
          begin,
          end,
          "Bad Parquet page index: the first rows of pages must not decrease");
      VELOX_USER_CHECK_LE(
          end,
          numRows,
          "Bad Parquet page index: a page starts after the row group");
      bool pass;
      if (nullPages[i]) {
        pass = leafFilter.filter->testNull();
      } else {
        thrift::Statistics stats;
        stats.min_value() = (*columnIndex.min_values())[i];
        stats.max_value() = (*columnIndex.max_values())[i];
        if (columnIndex.null_counts().has_value()) {
          stats.null_count() = (*columnIndex.null_counts())[i];
        }
        pass = mayPass(leafFilter, stats, end - begin);
      }
      if (!pass) {
        continue;
      }
      if (!passing.empty() && passing.back().second == begin) {
        passing.back().second = end;
      } else {
        passing.emplace_back(begin, end);
      }
    }
    selected = intersect(selected, passing);
  }
  return selected;
}

// Offset of the first page of 'chunk' in the file.
int64_t chunkStart(const parquet::ColumnChunkMetaDataPtr& chunk) {
  if (chunk.hasDictionaryPageOffset() && chunk.dictionaryPageOffset() > 0) {
    return std::min(chunk.dictionaryPageOffset(), chunk.dataPageOffset());
  }
  return chunk.dataPageOffset();
}

} // namespace

ParquetSplitReader::ParquetSplitReader(
    const std::shared_ptr<connector::ConnectorSplit>& split,
    const SplitReaderParams& params,
    const DefinesMap* defines)
    : StagedStripeSplitReader(params, defines) {
  auto hiveSplit =
      std::dynamic_pointer_cast<connector::hive::HiveConnectorSplit>(split);
  VELOX_CHECK_NOT_NULL(hiveSplit);
  const auto* queryCtx = params_.connectorQueryCtx;
  fileHandle_ = params_.fileHandleFactory->generate(
      FileHandleKey{
          .filename = hiveSplit->readPath(),
          .tokenProvider = queryCtx->fsTokenProvider()},
      hiveSplit->properties.has_value() ? &*hiveSplit->properties : nullptr,
      params_.ioStats.get());
  // The same options and BufferedInput as a CPU reader of the split, e.g. a
  // CachedBufferedInput if there is a cache.
  dwio::common::ReaderOptions readerOptions(
      queryCtx->memoryPool(), params_.scanSpec);
  connector::FileSplitReader::configureReaderOptions(
      params_.hiveConfig,
      queryCtx,
      hiveSplit,
      params_.hiveTableHandle->dataColumns(),
      params_.hiveTableHandle->tableParameters(),
      hiveSplit->serdeParameters,
      readerOptions);
  readerOptions.setFileFormat(dwio::common::FileFormat::PARQUET);
  readerOptions.setDataIoStats(params_.ioStatistics);
  if (auto* cache = queryCtx->cache()) {
    readerOptions.setFileHandle(fileHandle_.get());
    readerOptions.setCache(cache);
  }
  auto input = connector::BufferedInputBuilder::getInstance()->create(
      *fileHandle_,
      readerOptions,
      queryCtx,
      params_.ioStatistics,
      params_.ioStats,
      params_.executor);
  input_ = input->clone();
  reader_ =
      std::make_unique<parquet::ParquetReader>(std::move(input), readerOptions);
  schema_ = std::make_unique<ParquetSchema>(reader_->typeWithId());
  std::vector<LeafFilter> filters;
  addLeafFilters(
      *params_.scanSpec,
      *static_cast<const parquet::ParquetTypeWithId*>(
          reader_->typeWithId().get()),
      filters);
  const auto metadata = reader_->fileMetaData();
  const uint64_t splitEnd = hiveSplit->start + hiveSplit->length;
  for (auto i = 0; i < metadata.numRowGroups(); ++i) {
    const auto rowGroup = metadata.rowGroup(i);
    if (rowGroup.numRows() == 0 || rowGroup.numColumns() == 0) {
      continue;
    }
    const uint64_t offset = chunkStart(rowGroup.columnChunk(0));
    if (offset < hiveSplit->start || offset >= splitEnd) {
      continue;
    }
    if (!rowGroupMatches(filters, rowGroup)) {
      ++numRowGroupsPruned;
      continue;
    }
    auto rows = selectRows(filters, rowGroup, *fileHandle_->file);
    if (rows.empty()) {
      ++numRowGroupsPruned;
      continue;
    }
    int32_t numSelected = 0;
    for (const auto& [begin, end] : rows) {
      numSelected += end - begin;
    }
    numRowsSkipped += rowGroup.numRows() - numSelected;
    rowGroups_.push_back(i);
    rowRanges_.push_back(std::move(rows));
  }
  fileInfo_.file = fileHandle_->file.get();
  fileInfo_.fileId = &fileHandle_->uuid;
  fileInfo_.cache = queryCtx->cache();
  setReadParams(fileHandle_->file, readerOptions);
}

ParquetSplitReader::~ParquetSplitReader() {
  // The read uses the schema, input and read parameters of 'this'.
  waitForPrefetch();
}

const std::vector<uint32_t>& ParquetSplitReader::streamIds() {
  if (streamIdsInitialized_) {
    return streamIds_;
  }
  const auto children = params_.scanSpec->stableChildren();
  for (const auto& childSpec : *children) {
    const auto column = schema_->child(0, childSpec->fieldName());
    if (column < 0 || childSpec->isConstant()) {
      // The column is not in the file.
      continue;
    }
    schema_->addStreamIds(column, childSpec.get(), streamIds_);
  }
  streamIdsInitialized_ = true;
  return streamIds_;
}

const ParquetStreamPlan& ParquetSplitReader::plan() {
  if (!plan_.has_value()) {
    plan_ = schema_->plan(streamIds());
    for (const auto& leaf : plan_->leaves) {
      const auto& type = *schema_->columns()[leaf.column].type;
      if (leaf.values && !isDeviceLeaf(*schema_, leaf.column)) {
        VELOX_NYI(
            "Parquet column not supported in the Wave Parquet reader: {} {}",
            type.name_,
            type.type()->toString());
      }
    }
  }
  return *plan_;
}

namespace {

// A column chunk of a row group to read.
struct ChunkRead {
  ParquetStreamPlan::Leaf leaf;
  // The chunk in the BufferedInput, nullptr for a read from the file.
  std::unique_ptr<dwio::common::SeekableInputStream> input;
  uint64_t fileOffset;
  int64_t size;
  int64_t numEntries;
  common::CompressionKind codec;
};

// Reads all of 'input' into the 'size' bytes at 'out'.
void readAll(
    dwio::common::SeekableInputStream& input,
    int64_t size,
    char* out) {
  int64_t copied = 0;
  const void* data;
  int32_t numBytes;
  while (copied < size && input.Next(&data, &numBytes)) {
    const auto toCopy = std::min<int64_t>(numBytes, size - copied);
    memcpy(out + copied, data, toCopy);
    copied += toCopy;
  }
  VELOX_CHECK_EQ(copied, size, "Short read of Parquet column chunk");
}

// Bytes of a stream of 'size' bytes in the pinned buffer: the stream, then
// padding to a multiple of 8 bytes.
int64_t slotSize(int64_t size) {
  return static_cast<int64_t>(
      bits::roundUp(size + HostStripe::kStreamPadding, sizeof(int64_t)));
}

// The column chunks of a row group in one pinned buffer.
struct LoadedChunks {
  WaveBufferPtr pinned;
  // Bytes of 'pinned' with chunks.
  int64_t size{0};
  // Offset of each chunk, by the index of its ChunkRead.
  std::vector<int64_t> offsets;
  // Bytes from the start of 'pinned' with the chunks that are not compressed,
  // which come first.
  int64_t uncompressedSize{0};
};

// Allocates one pinned buffer for the chunks of 'reads' and sets their offsets
// in it. The chunks that are not compressed come first. Each chunk has its
// slotSize() bytes.
LoadedChunks layoutChunks(const std::vector<ChunkRead>& reads) {
  LoadedChunks loaded;
  loaded.offsets.resize(reads.size());
  for (const bool compressed : {false, true}) {
    for (auto i = 0; i < reads.size(); ++i) {
      if ((reads[i].codec != common::CompressionKind_NONE) != compressed) {
        continue;
      }
      loaded.offsets[i] = loaded.size;
      loaded.size += slotSize(reads[i].size);
    }
    if (!compressed) {
      loaded.uncompressedSize = loaded.size;
    }
  }
  if (loaded.size > 0) {
    loaded.pinned = getTransferArena().allocate<char>(loaded.size);
  }
  return loaded;
}

// Zeros the bytes after each chunk of 'reads' up to its slotSize().
void zeroPadding(
    const std::vector<ChunkRead>& reads,
    const LoadedChunks& loaded) {
  for (auto i = 0; i < reads.size(); ++i) {
    memset(
        loaded.pinned->as<char>() + loaded.offsets.at(i) + reads[i].size,
        0,
        slotSize(reads[i].size) - reads[i].size);
  }
}

// Where the bytes of a stream are for the device.
struct StreamPlace {
  std::shared_ptr<StagedBuffers> buffers;
  int64_t offset{0};
  // The bytes in host memory, empty if they are only on the device.
  std::string_view data;
};

// Makes the streams of the struct nulls and the array and map lengths of
// 'plan' from the levels of the chunks of their leaves in 'deviceChunks'.
void addLevelStreams(
    const ParquetSchema& schema,
    const ParquetStreamPlan& plan,
    int32_t numRows,
    folly::F14FastMap<int32_t, ParquetDeviceChunk>& deviceChunks) {
  for (const auto& [id, source] : plan.levelSources) {
    const auto& column = schema.columns()[id];
    const auto kind = column.type->type()->kind();
    deviceChunks[static_cast<int32_t>(id)] =
        kind == TypeKind::ARRAY || kind == TypeKind::MAP
        ? makeDeviceLengths(
              column,
              schema.columns()[source],
              deviceChunks.at(source),
              numRows)
        : makeDeviceStructNulls(
              column,
              schema.columns()[source],
              deviceChunks.at(source),
              numRows);
  }
}

// Adds the streams of 'plan' to 'stripe'. A leaf stream is at the place of
// its chunk in 'places'. A stream made from levels is at the place of the
// chunk of its leaf.
void addStreams(
    const ParquetStreamPlan& plan,
    const folly::F14FastMap<int32_t, StreamPlace>& places,
    folly::F14FastMap<int32_t, ParquetDeviceChunk>& deviceChunks,
    HostStripe& stripe) {
  for (const auto id : plan.streamIds) {
    auto& chunk = deviceChunks.at(static_cast<int32_t>(id));
    if (chunk.stream == nullptr) {
      continue;
    }
    const auto it = plan.levelSources.find(id);
    const auto& place = places.at(
        it != plan.levelSources.end() ? it->second : static_cast<int32_t>(id));
    stripe.streams[id] = StreamBytes{
        .data = place.data,
        .pinned = !place.data.empty(),
        .stripeBuffers = place.buffers,
        .stripeOffset = place.offset,
        .encoded = std::move(chunk.stream)};
  }
}

// Returns a StagedBuffers with the 'size' bytes of pinned memory at 'data'.
std::shared_ptr<StagedBuffers> stagePinned(char* data, int64_t size) {
  Staging staging(data, static_cast<int32_t>(size), common::Region{});
  staging.pinned = true;
  auto buffers = std::make_shared<StagedBuffers>();
  buffers->add(staging);
  return buffers;
}

// Lays out 'reads', which are in 'loaded', as the streams of 'plan' with the
// pages checked and compressed pages decompressed on the host. The chunks
// that are not compressed go to the device from 'loaded'. The others, with
// their decompressed pages, are copied to another pinned buffer. The streams
// made from levels are over the bytes of the chunks of their leaves.
std::unique_ptr<HostStripe> makeHostRowGroupStripe(
    const ParquetSchema& schema,
    const ParquetStreamPlan& plan,
    const std::vector<ChunkRead>& reads,
    int32_t numRows,
    LoadedChunks loaded,
    memory::MemoryPool& pool) {
  auto stripe = std::make_unique<HostStripe>();
  stripe->numRows = numRows;
  if (loaded.size == 0) {
    return stripe;
  }
  char* data = loaded.pinned->as<char>();
  folly::F14FastMap<int32_t, ParquetDeviceChunk> deviceChunks;
  int64_t appendedSize = 0;
  for (auto i = 0; i < reads.size(); ++i) {
    const auto& read = reads[i];
    auto& chunk = deviceChunks[read.leaf.column];
    chunk = makeDeviceChunk(
        schema.columns()[read.leaf.column],
        std::string_view(data + loaded.offsets[i], read.size),
        read.numEntries,
        read.codec,
        read.leaf.values,
        pool);
    if (read.leaf.values) {
      ++numDeviceChunksRead;
    }
    if (read.codec != common::CompressionKind_NONE) {
      appendedSize += slotSize(chunk.size());
    }
  }
  addLevelStreams(schema, plan, numRows, deviceChunks);
  folly::F14FastMap<int32_t, StreamPlace> places;
  if (loaded.uncompressedSize > 0) {
    auto buffers = stagePinned(data, loaded.uncompressedSize);
    for (auto i = 0; i < reads.size(); ++i) {
      if (reads[i].codec == common::CompressionKind_NONE) {
        places[reads[i].leaf.column] = {
            buffers,
            loaded.offsets[i],
            std::string_view(
                data + loaded.offsets[i], static_cast<size_t>(reads[i].size))};
      }
    }
  }
  if (appendedSize > 0) {
    // The compressed chunks, each followed by its pages decompressed on the
    // host.
    auto appended = getTransferArena().allocate<char>(appendedSize);
    char* target = appended->as<char>();
    auto buffers = stagePinned(target, appendedSize);
    int64_t offset = 0;
    for (const auto& read : reads) {
      if (read.codec == common::CompressionKind_NONE) {
        continue;
      }
      const auto& chunk = deviceChunks.at(read.leaf.column);
      const auto size = chunk.size();
      chunk.copyTo(target + offset);
      memset(target + offset + size, 0, slotSize(size) - size);
      places[read.leaf.column] = {
          buffers,
          offset,
          std::string_view(target + offset, static_cast<size_t>(size))};
      offset += slotSize(size);
    }
    stripe->extraPinned.push_back(std::move(appended));
  }
  addStreams(plan, places, deviceChunks, *stripe);
  stripe->pinned = std::move(loaded.pinned);
  return stripe;
}

// Lays out 'reads', which are in 'loaded', as the streams of 'plan' on the
// device: the device walks the page headers, decompresses the zstd pages and
// checks the pages. The pinned memory of 'loaded' is freed after the walk.
// The host makes the encoding trees from the page records without reading
// page bytes. Throws if the device cannot read the row group.
std::unique_ptr<HostStripe> makeDeviceRowGroupStripe(
    const ParquetSchema& schema,
    const ParquetStreamPlan& plan,
    const std::vector<ChunkRead>& reads,
    int32_t numRows,
    LoadedChunks loaded) {
  std::vector<DeviceChunkInput> inputs;
  inputs.reserve(reads.size());
  for (auto i = 0; i < reads.size(); ++i) {
    inputs.push_back(
        {&schema.columns()[reads[i].leaf.column],
         loaded.offsets.at(i),
         reads[i].size,
         reads[i].numEntries,
         reads[i].codec,
         reads[i].leaf.values});
  }
  auto device =
      prepareRowGroupOnDevice(std::move(loaded.pinned), loaded.size, inputs);
  auto stripe = std::make_unique<HostStripe>();
  stripe->numRows = numRows;
  std::shared_ptr<StagedBuffers> copyBuffers;
  if (device.copy != nullptr) {
    copyBuffers = std::make_shared<StagedBuffers>();
    copyBuffers->addResident(device.copy->as<char>(), device.copy);
  }
  std::shared_ptr<StagedBuffers> decompressedBuffers;
  if (device.decompressed != nullptr) {
    decompressedBuffers = std::make_shared<StagedBuffers>();
    decompressedBuffers->addResident(
        device.decompressed->as<char>(), device.decompressed);
  }
  folly::F14FastMap<int32_t, ParquetDeviceChunk> deviceChunks;
  folly::F14FastMap<int32_t, StreamPlace> places;
  for (auto i = 0; i < reads.size(); ++i) {
    const auto& read = reads[i];
    const auto& chunk = device.chunks[i];
    deviceChunks[read.leaf.column] = makeCheckedDeviceChunk(
        schema.columns()[read.leaf.column],
        chunk.pages,
        chunk.size,
        read.numEntries,
        read.leaf.values);
    if (read.leaf.values) {
      ++numDeviceChunksRead;
    }
    places[read.leaf.column] = {
        chunk.inDecompressed ? decompressedBuffers : copyBuffers,
        chunk.offset,
        {}};
  }
  addLevelStreams(schema, plan, numRows, deviceChunks);
  addStreams(plan, places, deviceChunks, *stripe);
  return stripe;
}

// Makes the HostStripe of 'reads', the column chunks of a row group, which are
// in 'loaded', laid out as the streams of 'plan'. The pages are prepared on the
// device or the host according to --wave_parquet_device_pages.
std::unique_ptr<HostStripe> makeRowGroupStripe(
    const ParquetSchema& schema,
    const ParquetStreamPlan& plan,
    const std::vector<ChunkRead>& reads,
    int32_t numRows,
    LoadedChunks loaded,
    memory::MemoryPool& pool) {
  zeroPadding(reads, loaded);
  if (FLAGS_wave_parquet_device_pages && loaded.size > 0) {
    return makeDeviceRowGroupStripe(
        schema, plan, reads, numRows, std::move(loaded));
  }
  return makeHostRowGroupStripe(
      schema, plan, reads, numRows, std::move(loaded), pool);
}

} // namespace

folly::Future<std::unique_ptr<HostStripe>> ParquetSplitReader::readStripe(
    int32_t index) {
  const auto& plan = this->plan();
  const auto rowGroup = reader_->fileMetaData().rowGroup(rowGroups_[index]);
  // Without a cache, the column chunks are read from the file directly to
  // pinned memory with several reads in parallel. Otherwise they are read
  // through a BufferedInput of the row group.
  const bool direct = fileInfo_.cache == nullptr && fileInfo_.file != nullptr;
  std::shared_ptr<dwio::common::BufferedInput> input;
  if (!direct) {
    input = input_->clone();
    VELOX_CHECK_NOT_NULL(input);
  }
  std::vector<ChunkRead> reads;
  for (const auto& leaf : plan.leaves) {
    const auto& column = schema_->columns()[leaf.column];
    const auto chunk =
        rowGroup.columnChunk(static_cast<int32_t>(column.type->column()));
    const auto offset = static_cast<uint64_t>(chunkStart(chunk));
    const auto size = static_cast<uint64_t>(chunk.totalCompressedSize());
    std::unique_ptr<dwio::common::SeekableInputStream> stream;
    if (!direct) {
      dwio::common::StreamIdentifier streamId(leaf.column);
      stream = input->enqueue({offset, size}, &streamId);
    }
    reads.push_back(
        {leaf,
         std::move(stream),
         offset,
         static_cast<int64_t>(size),
         chunk.numValues(),
         chunk.compression()});
  }
  const auto numRows = static_cast<int32_t>(rowGroup.numRows());
  auto load =
      [this,
       input = std::move(input),
       reads = std::move(reads),
       &plan,
       numRows =
           numRows]() mutable -> folly::Future<std::unique_ptr<HostStripe>> {
    auto loaded = layoutChunks(reads);
    if (input != nullptr) {
      input->load(dwio::common::LogType::STREAM);
      for (auto i = 0; i < reads.size(); ++i) {
        readAll(
            *reads[i].input,
            reads[i].size,
            loaded.pinned->as<char>() + loaded.offsets[i]);
      }
      return makeRowGroupStripe(
          *schema_, plan, reads, numRows, std::move(loaded), *pool_);
    }
    std::vector<StreamRead> streams;
    streams.reserve(reads.size());
    for (auto i = 0; i < reads.size(); ++i) {
      streams.push_back(
          {reads[i].fileOffset,
           reads[i].size,
           loaded.pinned->as<char>() + loaded.offsets[i]});
    }
    return readStreams(std::move(streams))
        .thenValue([this,
                    reads = std::move(reads),
                    loaded = std::move(loaded),
                    &plan,
                    numRows = numRows](folly::Unit) mutable {
          ++numRowGroupsReadDirect;
          return makeRowGroupStripe(
              *schema_, plan, reads, numRows, std::move(loaded), *pool_);
        });
  };
  return startLoad(std::move(load));
}

std::string ParquetSplitReader::treeKey() {
  // The tree depends on the streams the scan reads and on the file schema.
  const auto& ids = streamIds();
  std::string key(
      reinterpret_cast<const char*>(ids.data()), ids.size() * sizeof(uint32_t));
  const size_t typeHash = reader_->typeWithId()->type()->hash();
  key.append(reinterpret_cast<const char*>(&typeHash), sizeof(typeHash));
  return key;
}

std::shared_ptr<const ReaderTree> ParquetSplitReader::makeTree() {
  // Throws for columns that the reader does not decode before the readers
  // are made.
  plan();
  ParquetFormatParams formatParams(*pool_, readerStats_);
  std::vector<std::unique_ptr<Subfield::PathElement>> path;
  auto root = ParquetFormatReader::build(
      params_.readerOutputType,
      reader_->typeWithId(),
      0,
      *schema_,
      formatParams,
      *params_.scanSpec,
      path,
      *defines_,
      true);
  return std::make_shared<const ReaderTree>(
      checkedPointerCast<StructColumnReader>(std::move(root)),
      formatParams.releaseSlots(),
      params_.scanSpec);
}

std::unique_ptr<FormatParams> ParquetSplitReader::makeStripeParams(
    HostStripe& stripe) {
  return std::make_unique<ParquetFormatParams>(*pool_, readerStats_, stripe);
}

namespace {

class ParquetSplitReaderFactory : public WaveSplitReaderFactory {
 public:
  std::shared_ptr<WaveSplitReader> create(
      const std::shared_ptr<connector::ConnectorSplit>& split,
      const SplitReaderParams& params,
      const DefinesMap* defines) override {
    auto* hiveSplit =
        dynamic_cast<connector::hive::HiveConnectorSplit*>(split.get());
    if (!hiveSplit ||
        hiveSplit->fileFormat != dwio::common::FileFormat::PARQUET) {
      return nullptr;
    }
    return std::make_shared<ParquetSplitReader>(split, params, defines);
  }
};

} // namespace

// static
int64_t ParquetSplitReader::numDeviceChunks() {
  return numDeviceChunksRead;
}

int64_t ParquetSplitReader::numPrunedRowGroups() {
  return numRowGroupsPruned;
}

int64_t ParquetSplitReader::numSkippedRows() {
  return numRowsSkipped;
}

int64_t ParquetSplitReader::numDirectRowGroups() {
  return numRowGroupsReadDirect;
}

std::pair<int32_t, int32_t> ParquetSplitReader::rowRange(
    int32_t index,
    int32_t row,
    int32_t numRows) const {
  for (const auto& [begin, end] : rowRanges_[index]) {
    if (row < end) {
      return {std::max(row, begin), end};
    }
  }
  return {numRows, numRows};
}

// static
void ParquetSplitReader::registerFactory() {
  static bool registered = false;
  if (registered) {
    return;
  }
  registered = true;
  WaveSplitReader::registerFactory(
      std::make_unique<ParquetSplitReaderFactory>());
}

} // namespace facebook::velox::wave
