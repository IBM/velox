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

#include "velox/dwio/nimble/selective/ReaderBase.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <limits>
#include <optional>
#include <set>
#include <vector>

#include "folly/CancellationToken.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/caching/FileIds.h"
#include "velox/common/caching/ScanTracker.h"
#include "velox/common/file/File.h"
#include "velox/common/file/tests/TestUtils.h"
#include "velox/common/memory/Memory.h"
#include "velox/dwio/common/BufferedInput.h"
#include "velox/dwio/common/DirectBufferedInput.h"
#include "velox/dwio/nimble/common/tests/GTestUtils.h"
#include "velox/dwio/nimble/encodings/selection/EncodingSelectionPolicy.h"
#include "velox/dwio/nimble/tablet/FileLayout.h"
#include "velox/dwio/nimble/tablet/TabletReaderCache.h"
#include "velox/dwio/nimble/tests/HybridFlatMapGroup.h"
#include "velox/dwio/nimble/writer/BufferPolicy.h"
#include "velox/dwio/nimble/writer/FlushPolicy.h"
#include "velox/dwio/nimble/writer/Writer.h"
#include "velox/vector/tests/utils/VectorMaker.h"

#include <fmt/core.h>
#include <fmt/ranges.h> // IWYU pragma: keep
#include <algorithm>

using namespace facebook::nimble;
using namespace facebook;

namespace {

enum class CreationMode { kDirect, kCached };

int32_t sharedDictionaryValue(velox::vector_size_t row) {
  return row % 2 == 0 ? 0 : std::numeric_limits<int32_t>::max();
}

// Reads all bytes of 'stream'.
std::string readAll(velox::dwio::common::SeekableInputStream& stream) {
  std::string bytes;
  const void* data{nullptr};
  int32_t size{0};
  while (stream.Next(&data, &size)) {
    bytes.append(static_cast<const char*>(data), size);
  }
  return bytes;
}

// Keeps the cancellation token of the last read, so a test can check which
// query a read belongs to.
class TokenRecordingReadFile : public velox::InMemoryReadFile {
 public:
  using velox::InMemoryReadFile::InMemoryReadFile;

  std::string_view pread(
      uint64_t offset,
      uint64_t length,
      void* buf,
      const velox::FileIoContext& context = {}) const override {
    ++numReads_;
    lastReadToken_ = context.cancellationToken;
    return InMemoryReadFile::pread(offset, length, buf, context);
  }

  uint64_t numReads() const {
    return numReads_;
  }

  const folly::CancellationToken& lastReadToken() const {
    return lastReadToken_;
  }

 private:
  mutable uint64_t numReads_{0};
  mutable folly::CancellationToken lastReadToken_;
};

} // namespace

class ReaderBaseTest : public ::testing::TestWithParam<CreationMode> {
 protected:
  static inline const velox::RowTypePtr kSchema =
      velox::ROW({"a", "b"}, {velox::BIGINT(), velox::VARCHAR()});

  static void SetUpTestSuite() {
    velox::memory::MemoryManager::testingSetInstance({});
  }

  void SetUp() override {
    pool_ = velox::memory::memoryManager()->addLeafPool("test");
    executor_ = std::make_shared<folly::CPUThreadPoolExecutor>(4);
    fileData_ = writeTestFile();
  }

  void TearDown() override {
    TabletReaderCache::testingReset();
  }

  std::string writeTestFile() {
    std::string file;
    velox::test::VectorMaker vectorMaker(pool_.get());
    auto vector = vectorMaker.rowVector(
        {"a", "b"},
        {vectorMaker.flatVector<int64_t>(200, [](auto i) { return i; }),
         vectorMaker.flatVector<velox::StringView>(200, [](auto i) {
           return velox::StringView::makeInline("val" + std::to_string(i));
         })});

    WriterOptions writerOptions;
    auto writer = std::make_unique<Writer>(
        kSchema,
        std::make_unique<velox::InMemoryWriteFile>(&file),
        *pool_,
        std::move(writerOptions));
    writer->write(vector);
    writer->close();
    return file;
  }

  // Writes a file with each statistics kind, nulls and nested types. With
  // 'hybridFlatMap', the 'maps' column is written as a Hybrid FlatMap.
  std::string writeStatsTestFile(
      bool enableVectorizedStats,
      bool hybridFlatMap) {
    std::string file;
    velox::test::VectorMaker vectorMaker(pool_.get());
    constexpr velox::vector_size_t kSize{100};
    auto vector = vectorMaker.rowVector(
        {"ints", "doubles", "strings", "bools", "arrays", "maps"},
        {vectorMaker.flatVector<int64_t>(
             kSize,
             [](auto row) { return row * 3 - 50; },
             [](auto row) { return row % 7 == 0; }),
         vectorMaker.flatVector<double>(
             kSize, [](auto row) { return row * 1.5; }),
         vectorMaker.flatVector<velox::StringView>(
             kSize,
             [](auto row) {
               return velox::StringView::makeInline(
                   "val" + std::to_string(row));
             },
             [](auto row) { return row % 5 == 0; }),
         vectorMaker.flatVector<bool>(
             kSize, [](auto row) { return row % 2 == 0; }),
         vectorMaker.arrayVector<int32_t>(
             kSize,
             [](auto row) { return row % 4; },
             [](auto index) { return index; }),
         vectorMaker.mapVector<int64_t, double>(
             kSize,
             [](auto row) { return row % 3; },
             [](auto index) { return index; },
             [](auto index) { return index * 0.5; })});

    WriterOptions writerOptions;
    writerOptions.enableVectorizedStats = enableVectorizedStats;
    if (hybridFlatMap) {
      writerOptions.hybridFlatMapColumns.emplace(
          "maps",
          nimble::test::makeHybridFlatMap(
              ScalarKind::Int64,
              /*explicitGroups=*/{{"0", "1"}},
              HybridFlatMap::KeyPresenceMode::kBitmap));
      writerOptions.bufferPolicyFactory = [] {
        return std::make_unique<StripeRawSizeBufferPolicy>(1 << 20);
      };
    }
    auto writer = std::make_unique<Writer>(
        vector->type(),
        std::make_unique<velox::InMemoryWriteFile>(&file),
        *pool_,
        std::move(writerOptions));
    writer->write(vector);
    writer->close();
    return file;
  }

  // Writes 'numColumns' columns that alternate BIGINT and VARCHAR.
  std::string writeWideTestFile(int numColumns) {
    velox::test::VectorMaker vectorMaker(pool_.get());
    std::vector<std::string> names;
    std::vector<velox::VectorPtr> columns;
    for (int column = 0; column < numColumns; ++column) {
      names.push_back(fmt::format("c{}", column));
      if (column % 2 == 0) {
        columns.push_back(vectorMaker.flatVector<int64_t>(
            100, [column](auto row) { return row + column; }));
      } else {
        columns.push_back(
            vectorMaker.flatVector<velox::StringView>(100, [](auto row) {
              return velox::StringView::makeInline("val" + std::to_string(row));
            }));
      }
    }
    auto vector = vectorMaker.rowVector(names, columns);

    std::string file;
    auto writer = std::make_unique<Writer>(
        vector->type(),
        std::make_unique<velox::InMemoryWriteFile>(&file),
        *pool_,
        WriterOptions{});
    writer->write(vector);
    writer->close();
    return file;
  }

  // Expects the lazy file stats of 'fileData' to match its eager ones on
  // every node of the file schema.
  void verifyLazyFileStatsMatchEager(const std::string& fileData) {
    auto eagerOpts = makeReaderOptions();
    eagerOpts.setNimbleLazyFileStats(false);
    const auto eager = createReaderBase(fileData, eagerOpts);
    auto lazyOpts = makeReaderOptions();
    lazyOpts.setNimbleLazyFileStats(true);
    const auto lazy = createReaderBase(fileData, lazyOpts);

    EXPECT_TRUE(eager->hasFileColumnStatistics());
    EXPECT_TRUE(lazy->hasFileColumnStatistics());
    const uint32_t numNodes = eager->fileSchemaWithId()->maxId() + 1;
    for (uint32_t nodeId = 0; nodeId < numNodes; ++nodeId) {
      SCOPED_TRACE(fmt::format("nodeId {}", nodeId));
      const auto* expected = eager->fileColumnStatistics(nodeId);
      const auto* actual = lazy->fileColumnStatistics(nodeId);
      ASSERT_NE(expected, nullptr);
      ASSERT_NE(actual, nullptr);
      EXPECT_EQ(actual->getType(), expected->getType());
      EXPECT_EQ(actual->getValueCount(), expected->getValueCount());
      EXPECT_EQ(actual->getNullCount(), expected->getNullCount());
      EXPECT_EQ(actual->getLogicalSize(), expected->getLogicalSize());
      EXPECT_EQ(actual->getPhysicalSize(), expected->getPhysicalSize());
      EXPECT_EQ(
          actual->toCommonStatistics()->toString(),
          expected->toCommonStatistics()->toString());
      EXPECT_EQ(
          lazy->fileColumnLogicalSize(nodeId),
          eager->fileColumnLogicalSize(nodeId));
    }
    EXPECT_EQ(eager->fileColumnStatistics(numNodes), nullptr);
    EXPECT_EQ(lazy->fileColumnStatistics(numNodes), nullptr);
    EXPECT_EQ(eager->fileColumnLogicalSize(numNodes), std::nullopt);
    EXPECT_EQ(lazy->fileColumnLogicalSize(numNodes), std::nullopt);
  }

  velox::dwio::common::ReaderOptions makeReaderOptions() {
    velox::dwio::common::ReaderOptions opts(pool_.get(), nullptr);
    opts.setDataIoStats(std::make_shared<velox::io::IoStatistics>());
    opts.setMetadataIoStats(std::make_shared<velox::io::IoStatistics>());
    opts.setIndexIoStats(std::make_shared<velox::io::IoStatistics>());
    return opts;
  }

  std::shared_ptr<ReaderBase> createReaderBase() {
    return createReaderBase(fileData_);
  }

  std::shared_ptr<ReaderBase> createReaderBase(const std::string& fileData) {
    return createReaderBase(fileData, makeReaderOptions());
  }

  std::shared_ptr<ReaderBase> createReaderBase(
      const std::string& fileData,
      const velox::dwio::common::ReaderOptions& readerOpts) {
    auto readFile = std::make_shared<velox::InMemoryReadFile>(fileData);

    switch (GetParam()) {
      case CreationMode::kDirect: {
        auto input = std::make_unique<velox::dwio::common::BufferedInput>(
            readFile, velox::FileIoContext{.pool = pool_.get()});
        return ReaderBase::create(std::move(input), readerOpts);
      }
      case CreationMode::kCached: {
        ensureCache();
        auto tabletOpts = TabletReader::configureOptions(readerOpts);
        auto cached = cache_->get(readFile, tabletOpts);

        auto input = std::make_unique<velox::dwio::common::BufferedInput>(
            readFile, velox::FileIoContext{.pool = pool_.get()});
        return ReaderBase::create(std::move(input), cached, readerOpts);
      }
    }
    VELOX_UNREACHABLE();
  }

  std::string writeSharedDictionaryFile(SharedDictionaryScope scope) {
    std::string file;
    velox::test::VectorMaker vectorMaker(pool_.get());
    auto vector = vectorMaker.rowVector(
        {"shared", "plain"},
        {vectorMaker.mapVector<int64_t, int32_t>(
             2'000,
             [](auto /*row*/) { return 1; },
             [](auto /*idx*/) { return 10; },
             sharedDictionaryValue),
         vectorMaker.flatVector<int32_t>(
             2'000, [](auto row) { return row + 10'000; })});

    WriterOptions writerOptions;
    writerOptions.maxStreamChunkRawSize = 512;
    writerOptions.minStreamChunkRawSize = 1;
    writerOptions.encodingSelectionPolicyCreator = [](DataType dataType) {
      std::vector<std::pair<EncodingType, float>> readFactors;
      if (dataType == DataType::Uint32) {
        readFactors = {{EncodingType::FixedBitWidth, 1.0}};
      } else if (dataType == DataType::Int32) {
        readFactors = {
            {EncodingType::Trivial, 1.0}, {EncodingType::Dictionary, 1.0}};
      } else {
        readFactors = {{EncodingType::Trivial, 1.0}};
      }
      return ManualEncodingSelectionPolicyFactory{
          std::move(readFactors), /*compressionOptions=*/std::nullopt}
          .createPolicy(dataType);
    };
    writerOptions.flatMapColumns.emplace("shared", std::set<std::string>{});
    writerOptions.experimentalSharedDictionaryEncoding =
        SharedDictionaryEncodingConfig::builder()
            .addFlatmapValueDictionary(
                "shared",
                /*key=*/10,
                SharedDictionaryConfig{.scope = scope})
            .build();

    auto writer = std::make_unique<Writer>(
        vector->type(),
        std::make_unique<velox::InMemoryWriteFile>(&file),
        *pool_,
        std::move(writerOptions));
    writer->write(vector);
    writer->close();
    return file;
  }

  uint32_t sharedDictionaryStreamId(const ReaderBase& reader) const {
    const auto& flatMap =
        reader.nimbleSchema()->asRow().childAt(0)->asFlatMap();
    auto child = flatMap.findChild("10");
    NIMBLE_CHECK(child.has_value());
    return flatMap.childAt(child.value())
        ->asScalar()
        .scalarDescriptor()
        .offset();
  }

  void ensureCache() {
    if (cache_ == nullptr) {
      TabletReaderCache::Options cacheOpts;
      cacheOpts.numShards = 2;
      cacheOpts.maxEntries = 10;
      cacheOpts.executor = executor_;
      cache_ = std::make_unique<TabletReaderCache>(cacheOpts);
    }
  }

  std::shared_ptr<velox::memory::MemoryPool> pool_;
  std::shared_ptr<folly::CPUThreadPoolExecutor> executor_;
  std::string fileData_;
  std::unique_ptr<TabletReaderCache> cache_;
};

// A ReaderBase built through the cache has to keep the cache ENTRY alive, not
// just the tablet. The entry owns the IoStatistics the tablet writes its
// metadata and index reads into, and retiring it hands those totals off and
// stops watching them -- so an entry retiring under a live reader would leave
// the rest of its IO reported by nobody. Holding only tablet() would not keep
// the entry alive, because the tablet has its own reference to the statistics.
class ReaderBaseCacheLifetimeTest : public ReaderBaseTest {
 protected:
  // InMemoryReadFile reports the same name for every instance, and the cache
  // keys on the name, so distinct entries need distinct names.
  class NamedReadFile : public velox::InMemoryReadFile {
   public:
    NamedReadFile(std::string name, std::string_view data)
        : velox::InMemoryReadFile(data), name_{std::move(name)} {}

    std::string getName() const override {
      return name_;
    }

   private:
    const std::string name_;
  };
};

TEST_F(ReaderBaseCacheLifetimeTest, evictionDoesNotRetireEntryUnderLiveReader) {
  bool released = false;
  TabletReaderCache::Options cacheOpts;
  cacheOpts.numShards = 1;
  // One slot, so opening a second file evicts the first.
  cacheOpts.maxEntries = 1;
  cacheOpts.executor = executor_;
  cacheOpts.onCreate = [](const CachedTabletReader&) {};
  cacheOpts.onRelease = [&](const CachedTabletReader&) { released = true; };
  // Outlives every entry: a TabletReader frees its metadata buffers back to a
  // pool the cache owns, so an entry must never outlive the cache.
  TabletReaderCache cache(cacheOpts);

  auto readerOpts = makeReaderOptions();
  auto readFile = std::make_shared<NamedReadFile>("file0", fileData_);
  std::shared_ptr<ReaderBase> reader;
  {
    auto cached =
        cache.get(readFile, TabletReader::configureOptions(readerOpts));
    auto input = std::make_unique<velox::dwio::common::BufferedInput>(
        readFile, velox::FileIoContext{.pool = pool_.get()});
    reader = ReaderBase::create(std::move(input), cached, readerOpts);
  }
  EXPECT_FALSE(released);

  // Evicts file0. The cache's reference was the only other one, so unless the
  // reader owns the entry this retires it while the reader is still usable.
  auto other = std::make_shared<NamedReadFile>("file1", fileData_);
  auto evicting = cache.get(other, TabletReader::configureOptions(readerOpts));
  EXPECT_FALSE(released)
      << "the reader must own the entry, not just the tablet";
  // Still usable, which is the point: more stripe reads can happen through it.
  EXPECT_GT(reader->tablet().stripeCount(), 0);

  reader.reset();
  EXPECT_TRUE(released);
}

// Readers built from one cached tablet share its preloaded metadata, so only
// building the tablet reads metadata from the file.
class ReaderBaseSharedTabletTest : public ReaderBaseTest {};

TEST_F(ReaderBaseSharedTabletTest, laterReadersReadNoMetadata) {
  const auto fileData = writeStatsTestFile(
      /*enableVectorizedStats=*/true, /*hybridFlatMap=*/false);
  auto readFile = std::make_shared<velox::InMemoryReadFile>(fileData);
  ensureCache();
  for (const bool lazyFileStats : {false, true}) {
    SCOPED_TRACE(fmt::format("lazyFileStats {}", lazyFileStats));
    auto readerOpts = makeReaderOptions();
    readerOpts.setNimbleLazyFileStats(lazyFileStats);
    const auto cached =
        cache_->get(readFile, TabletReader::configureOptions(readerOpts));
    const auto createReader = [&]() {
      return ReaderBase::create(
          std::make_unique<velox::dwio::common::BufferedInput>(
              readFile, velox::FileIoContext{.pool = pool_.get()}),
          cached,
          readerOpts);
    };

    const auto first = createReader();
    const auto metadataBytes = cached->metadataIoStats().rawBytesRead();
    const auto second = createReader();
    EXPECT_EQ(cached->metadataIoStats().rawBytesRead(), metadataBytes);
    ASSERT_TRUE(second->hasFileColumnStatistics());
    const uint32_t numNodes = first->fileSchemaWithId()->maxId() + 1;
    for (uint32_t nodeId = 0; nodeId < numNodes; ++nodeId) {
      SCOPED_TRACE(fmt::format("nodeId {}", nodeId));
      EXPECT_EQ(
          second->fileColumnLogicalSize(nodeId),
          first->fileColumnLogicalSize(nodeId));
    }
  }
}

TEST_P(ReaderBaseTest, basic) {
  auto reader = createReaderBase();

  EXPECT_TRUE(reader->fileSchema()->equivalent(*kSchema));
  EXPECT_EQ(reader->fileSchema()->size(), 2);
  EXPECT_EQ(reader->fileSchema()->nameOf(0), "a");
  EXPECT_EQ(reader->fileSchema()->nameOf(1), "b");

  ASSERT_NE(reader->nimbleSchema(), nullptr);
  EXPECT_TRUE(reader->nimbleSchema()->isRow());
  EXPECT_EQ(reader->nimbleSchema()->asRow().childrenCount(), 2);

  EXPECT_EQ(reader->tablet().stripeCount(), 1);
  EXPECT_EQ(reader->tablet().tabletRowCount(), 200);
  EXPECT_EQ(reader->pool(), pool_.get());

  const auto& schemaWithId = reader->fileSchemaWithId();
  ASSERT_NE(schemaWithId, nullptr);
  EXPECT_EQ(schemaWithId->size(), 2);
  EXPECT_EQ(reader->fileSchemaWithId().get(), schemaWithId.get());
}

TEST_P(ReaderBaseTest, equivalentAcrossModes) {
  auto readFile = std::make_shared<velox::InMemoryReadFile>(fileData_);
  auto readerOpts = makeReaderOptions();

  auto inputDirect = std::make_unique<velox::dwio::common::BufferedInput>(
      readFile, velox::FileIoContext{.pool = pool_.get()});
  auto direct = ReaderBase::create(std::move(inputDirect), readerOpts);

  ensureCache();
  auto tabletOpts = TabletReader::configureOptions(readerOpts);
  auto cached = cache_->get(readFile, tabletOpts);

  auto inputCached = std::make_unique<velox::dwio::common::BufferedInput>(
      readFile, velox::FileIoContext{.pool = pool_.get()});
  auto fromCache =
      ReaderBase::create(std::move(inputCached), cached, readerOpts);

  EXPECT_TRUE(direct->fileSchema()->equivalent(*fromCache->fileSchema()));
  EXPECT_EQ(
      direct->nimbleSchema()->asRow().childrenCount(),
      fromCache->nimbleSchema()->asRow().childrenCount());
  EXPECT_EQ(direct->tablet().stripeCount(), fromCache->tablet().stripeCount());
  EXPECT_EQ(
      direct->tablet().tabletRowCount(), fromCache->tablet().tabletRowCount());
}

// With fileColumnNamesReadAsLowerCase, the file fields read under lowercase
// names at every nesting level, as in the DWRF reader. Map keys are data and
// keep their case.
TEST_P(ReaderBaseTest, fileColumnNamesReadAsLowerCase) {
  const auto mapValue = velox::ROW("MapValue", velox::BIGINT());
  const auto fileType = velox::ROW({
      {"Id", velox::BIGINT()},
      {"Nested", velox::ROW({"InnerA", "innerB"}, velox::BIGINT())},
      {"Items", velox::ARRAY(velox::ROW("ElementField", velox::BIGINT()))},
      {"Props", velox::MAP(velox::VARCHAR(), mapValue)},
  });
  velox::test::VectorMaker vectorMaker(pool_.get());
  const auto bigints = [&]() {
    return vectorMaker.flatVector<int64_t>({0, 1});
  };
  const auto data = vectorMaker.rowVector(
      fileType->names(),
      {bigints(),
       vectorMaker.rowVector({"InnerA", "innerB"}, {bigints(), bigints()}),
       vectorMaker.arrayVector(
           {0, 1}, vectorMaker.rowVector({"ElementField"}, {bigints()})),
       vectorMaker.mapVector(
           {0, 1},
           vectorMaker.flatVector<velox::StringView>({"KeyA", "KeyB"}),
           vectorMaker.rowVector({"MapValue"}, {bigints()}))});
  std::string file;
  auto writer = std::make_unique<Writer>(
      fileType,
      std::make_unique<velox::InMemoryWriteFile>(&file),
      *pool_,
      WriterOptions{});
  writer->write(data);
  writer->close();

  auto readerOpts = makeReaderOptions();
  readerOpts.setFileColumnNamesReadAsLowerCase(true);
  const auto expectedType = velox::ROW({
      {"id", velox::BIGINT()},
      {"nested", velox::ROW({"innera", "innerb"}, velox::BIGINT())},
      {"items", velox::ARRAY(velox::ROW("elementfield", velox::BIGINT()))},
      {"props",
       velox::MAP(velox::VARCHAR(), velox::ROW("mapvalue", velox::BIGINT()))},
  });
  EXPECT_EQ(
      createReaderBase(file, readerOpts)->fileSchema()->toString(),
      expectedType->toString());

  // Without the option the names stay as written, also when a lowercase read
  // used the cached tablet first.
  EXPECT_EQ(
      createReaderBase(file, makeReaderOptions())->fileSchema()->toString(),
      fileType->toString());
}

// In field-ID mode, the file fields take the names of the table fields with
// their field IDs, below every kind of Nimble node. A file field that no table
// field has takes a name that no table field has. A file without field IDs
// under the key is renamed by position, as in position mode.
TEST_P(ReaderBaseTest, fieldIdColumnNames) {
  constexpr velox::vector_size_t kSize{2};
  const auto value = velox::ROW("q", velox::BIGINT());
  const auto fileType = velox::ROW({
      {"a", velox::BIGINT()},
      {"s", velox::ROW({"x", "y"}, velox::BIGINT())},
      {"l", velox::ARRAY(velox::ROW("p", velox::BIGINT()))},
      // Dictionary and sliding window arrays only take scalar elements.
      {"dl", velox::ARRAY(velox::BIGINT())},
      {"sl", velox::ARRAY(velox::BIGINT())},
      {"m", velox::MAP(velox::BIGINT(), value)},
      {"fm", velox::MAP(velox::BIGINT(), value)},
      {"dm", velox::MAP(velox::BIGINT(), value)},
  });
  velox::test::VectorMaker vectorMaker(pool_.get());
  const auto bigints = [&]() {
    return vectorMaker.flatVector<int64_t>(kSize, [](auto row) { return row; });
  };
  const auto map = [&]() {
    return vectorMaker.mapVector(
        {0, 1}, bigints(), vectorMaker.rowVector({"q"}, {bigints()}));
  };
  const auto data = vectorMaker.rowVector(
      fileType->names(),
      {bigints(),
       vectorMaker.rowVector({"x", "y"}, {bigints(), bigints()}),
       vectorMaker.arrayVector(
           {0, 1}, vectorMaker.rowVector({"p"}, {bigints()})),
       vectorMaker.arrayVector<int64_t>({{0}, {1}}),
       vectorMaker.arrayVector<int64_t>({{0}, {1}}),
       map(),
       map(),
       map()});

  WriterOptions writerOptions;
  writerOptions.dictionaryArrayColumns = {"dl"};
  writerOptions.slidingWindowArrayColumns = {"sl"};
  writerOptions.flatMapColumns = {{"fm", {}}};
  writerOptions.deduplicatedMapColumns = {"dm"};
  // Stamps field ID 100 + node ID on every node but the root.
  const auto maxNodeId =
      velox::dwio::common::TypeWithId::create(fileType)->maxId();
  for (uint32_t nodeId = 1; nodeId <= maxNodeId; ++nodeId) {
    writerOptions.schemaAttributes[nodeId] = {
        {"paimon.id", std::to_string(100 + nodeId)}};
  }
  std::string file;
  auto writer = std::make_unique<Writer>(
      fileType,
      std::make_unique<velox::InMemoryWriteFile>(&file),
      *pool_,
      std::move(writerOptions));
  writer->write(data);
  writer->close();

  // Renames every field, reorders and adds a field in the middle of s, and
  // drops a.
  const auto tableElement = velox::ROW("p2", velox::BIGINT());
  const auto tableValue = velox::ROW("q2", velox::BIGINT());
  const auto tableType = velox::ROW({
      {"s2", velox::ROW({"y2", "w", "x2"}, velox::BIGINT())},
      {"l2", velox::ARRAY(tableElement)},
      {"dl2", velox::ARRAY(velox::BIGINT())},
      {"sl2", velox::ARRAY(velox::BIGINT())},
      {"m2", velox::MAP(velox::BIGINT(), tableValue)},
      {"fm2", velox::MAP(velox::BIGINT(), tableValue)},
      {"dm2", velox::MAP(velox::BIGINT(), tableValue)},
  });
  const std::vector<velox::dwio::common::FieldId> fieldIds{
      {102, {{104, {}}, {200, {}}, {103, {}}}},
      {105, {{106, {{107, {}}}}}},
      {108, {{109, {}}}},
      {110, {{111, {}}}},
      {112, {{113, {}}, {114, {{115, {}}}}}},
      {116, {{117, {}}, {118, {{119, {}}}}}},
      {120, {{121, {}}, {122, {{123, {}}}}}},
  };
  const auto expectedType = velox::ROW({
      {"$unmatched_1", velox::BIGINT()},
      {"s2", velox::ROW({"x2", "y2"}, velox::BIGINT())},
      {"l2", velox::ARRAY(tableElement)},
      {"dl2", velox::ARRAY(velox::BIGINT())},
      {"sl2", velox::ARRAY(velox::BIGINT())},
      {"m2", velox::MAP(velox::BIGINT(), tableValue)},
      {"fm2", velox::MAP(velox::BIGINT(), tableValue)},
      {"dm2", velox::MAP(velox::BIGINT(), tableValue)},
  });

  auto readerOpts = makeReaderOptions();
  readerOpts.setColumnMappingMode(
      velox::dwio::common::ColumnMappingMode::kFieldId);
  readerOpts.setFileSchema(tableType);
  readerOpts.setFieldIds(fieldIds);
  readerOpts.setFieldIdAttributeKey("paimon.id");
  const auto reader = createReaderBase(file, readerOpts);
  const auto& nimbleColumns = reader->nimbleSchema()->asRow();
  EXPECT_EQ(nimbleColumns.childAt(3)->kind(), Kind::ArrayWithOffsets);
  EXPECT_EQ(nimbleColumns.childAt(4)->kind(), Kind::SlidingWindowArray);
  EXPECT_EQ(nimbleColumns.childAt(6)->kind(), Kind::FlatMap);
  EXPECT_EQ(nimbleColumns.childAt(7)->kind(), Kind::MapWithOffsets);
  EXPECT_EQ(reader->fileSchema()->toString(), expectedType->toString());

  // The file has no field IDs under iceberg.id.
  readerOpts.setFieldIdAttributeKey("iceberg.id");
  auto positionOpts = makeReaderOptions();
  positionOpts.setColumnMappingMode(
      velox::dwio::common::ColumnMappingMode::kPosition);
  positionOpts.setFileSchema(tableType);
  EXPECT_EQ(
      createReaderBase(file, readerOpts)->fileSchema()->toString(),
      createReaderBase(file, positionOpts)->fileSchema()->toString());
}

// With required field IDs, every field of a ROW that the reader matches by
// field ID must have one, and each table ROW must have a field ID per field.
// Array elements and map keys and values need none, and neither do the fields
// of a column that no table column matches.
TEST_P(ReaderBaseTest, requireFieldIds) {
  constexpr velox::vector_size_t kSize{2};
  const auto fileType = velox::ROW({
      {"a", velox::BIGINT()},
      {"s", velox::ROW({"x", "y"}, velox::BIGINT())},
      {"l", velox::ARRAY(velox::ROW("p", velox::BIGINT()))},
      {"m", velox::MAP(velox::BIGINT(), velox::BIGINT())},
  });
  velox::test::VectorMaker vectorMaker(pool_.get());
  const auto bigints = [&]() {
    return vectorMaker.flatVector<int64_t>(kSize, [](auto row) { return row; });
  };
  const auto data = vectorMaker.rowVector(
      fileType->names(),
      {bigints(),
       vectorMaker.rowVector({"x", "y"}, {bigints(), bigints()}),
       vectorMaker.arrayVector(
           {0, 1}, vectorMaker.rowVector({"p"}, {bigints()})),
       vectorMaker.mapVector({0, 1}, bigints(), bigints())});
  WriterOptions writerOptions;
  // Stamps field ID 100 + node ID on every node but s.y (node 4), the elements
  // of l (node 6), and the keys and values of m (nodes 9 and 10).
  for (const uint32_t nodeId : {1, 2, 3, 5, 7, 8}) {
    writerOptions.schemaAttributes[nodeId] = {
        {"paimon.id", std::to_string(100 + nodeId)}};
  }
  std::string file;
  auto writer = std::make_unique<Writer>(
      fileType,
      std::make_unique<velox::InMemoryWriteFile>(&file),
      *pool_,
      std::move(writerOptions));
  writer->write(data);
  writer->close();

  const auto tableType = velox::ROW({
      {"a2", velox::BIGINT()},
      {"s2", velox::ROW({"x2", "y2"}, velox::BIGINT())},
      {"l2", velox::ARRAY(velox::ROW("p2", velox::BIGINT()))},
      {"m2", velox::MAP(velox::BIGINT(), velox::BIGINT())},
  });
  const std::vector<velox::dwio::common::FieldId> fieldIds{
      {101, {}},
      {102, {{103, {}}, {104, {}}}},
      {105, {{106, {{107, {}}}}}},
      {108, {{109, {}}, {110, {}}}},
  };
  auto readerOpts = makeReaderOptions();
  readerOpts.setColumnMappingMode(
      velox::dwio::common::ColumnMappingMode::kFieldId);
  readerOpts.setFileSchema(tableType);
  readerOpts.setFieldIds(fieldIds);
  readerOpts.setFieldIdAttributeKey("paimon.id");
  readerOpts.setRequireFieldIds(true);
  VELOX_ASSERT_USER_THROW(
      createReaderBase(file, readerOpts),
      "File column must have a field ID in field-ID column mapping mode: "
      "y in <InMemoryReadFile>");

  {
    // The table drops s.
    auto options = readerOpts;
    options.setFileSchema(
        velox::ROW({
            {"a2", velox::BIGINT()},
            {"l2", velox::ARRAY(velox::ROW("p2", velox::BIGINT()))},
            {"m2", velox::MAP(velox::BIGINT(), velox::BIGINT())},
        }));
    options.setFieldIds({fieldIds[0], fieldIds[2], fieldIds[3]});
    EXPECT_EQ(
        createReaderBase(file, options)->fileSchema()->toString(),
        velox::ROW(
            {
                {"a2", velox::BIGINT()},
                {"$unmatched_2", velox::ROW({"x", "y"}, velox::BIGINT())},
                {"l2", velox::ARRAY(velox::ROW("p2", velox::BIGINT()))},
                {"m2", velox::MAP(velox::BIGINT(), velox::BIGINT())},
            })
            ->toString());
  }
  {
    // The file has no field IDs under the default key, iceberg.id, so by
    // default the reader renames its columns by position.
    auto options = readerOpts;
    options.setFieldIdAttributeKey("");
    VELOX_ASSERT_USER_THROW(
        createReaderBase(file, options),
        "File column must have a field ID in field-ID column mapping mode: "
        "a in <InMemoryReadFile>");
    options.setRequireFieldIds(false);
    EXPECT_EQ(
        createReaderBase(file, options)->fileSchema()->toString(),
        tableType->toString());
  }
  {
    // s2 has no field ID for y2.
    auto missingFieldIds = fieldIds;
    missingFieldIds[1].children.pop_back();
    auto options = readerOpts;
    options.setFieldIds(missingFieldIds);
    VELOX_ASSERT_USER_THROW(
        createReaderBase(file, options),
        "Field-ID column mapping must have a field ID per field of each table "
        "ROW: <InMemoryReadFile>");
  }
}

TEST_P(ReaderBaseTest, fileColumnStatistics) {
  const auto reader = createReaderBase(writeStatsTestFile(
      /*enableVectorizedStats=*/true, /*hybridFlatMap=*/false));
  EXPECT_TRUE(reader->hasFileColumnStatistics());

  // Node IDs index the file schema: 'ints' has a null every 7 rows and
  // 'strings' one every 5 rows.
  const auto& schemaWithId = *reader->fileSchemaWithId();
  const auto* ints =
      reader->fileColumnStatistics(schemaWithId.childAt(0)->id());
  ASSERT_NE(ints, nullptr);
  EXPECT_EQ(ints->getNullCount(), 15);
  const auto* strings =
      reader->fileColumnStatistics(schemaWithId.childAt(2)->id());
  ASSERT_NE(strings, nullptr);
  EXPECT_EQ(strings->getNullCount(), 20);

  const uint32_t numNodes = schemaWithId.maxId() + 1;
  for (uint32_t nodeId = 0; nodeId < numNodes; ++nodeId) {
    SCOPED_TRACE(fmt::format("nodeId {}", nodeId));
    const auto* stats = reader->fileColumnStatistics(nodeId);
    ASSERT_NE(stats, nullptr);
    EXPECT_EQ(reader->fileColumnLogicalSize(nodeId), stats->getLogicalSize());
  }
  EXPECT_EQ(reader->fileColumnStatistics(numNodes), nullptr);
  EXPECT_EQ(reader->fileColumnLogicalSize(numNodes), std::nullopt);
}

TEST_P(ReaderBaseTest, lazyFileStatsMatchEager) {
  verifyLazyFileStatsMatchEager(writeStatsTestFile(
      /*enableVectorizedStats=*/true, /*hybridFlatMap=*/false));
}

// A Hybrid FlatMap column's nimble type differs from its Velox MAP type, and
// eager stats are built when the file is opened.
TEST_P(ReaderBaseTest, hybridFlatMapFileStats) {
  const auto fileData = writeStatsTestFile(
      /*enableVectorizedStats=*/true, /*hybridFlatMap=*/true);
  const auto reader = createReaderBase(fileData);
  ASSERT_TRUE(reader->nimbleSchema()
                  ->asRow()
                  .childAt(reader->fileSchema()->getChildIdx("maps"))
                  ->isHybridFlatMap());

  verifyLazyFileStatsMatchEager(fileData);
}

TEST_P(ReaderBaseTest, lazyFileStatsAllocateLess) {
  const auto fileData = writeWideTestFile(/*numColumns=*/100);
  struct Allocations {
    uint64_t open;
    uint64_t lookups;
  };
  const auto countAllocations = [&](bool lazyFileStats) {
    auto readerOpts = makeReaderOptions();
    readerOpts.setNimbleLazyFileStats(lazyFileStats);
    const auto start = pool_->stats().numAllocs;
    const auto reader = createReaderBase(fileData, readerOpts);
    const auto opened = pool_->stats().numAllocs;
    // A split prunes on one column and estimates the row size from four.
    EXPECT_NE(reader->fileColumnStatistics(1), nullptr);
    for (uint32_t nodeId = 1; nodeId <= 4; ++nodeId) {
      EXPECT_TRUE(reader->fileColumnLogicalSize(nodeId).has_value());
    }
    return Allocations{opened - start, pool_->stats().numAllocs - opened};
  };
  const auto eager = countAllocations(/*lazyFileStats=*/false);
  const auto lazy = countAllocations(/*lazyFileStats=*/true);
  EXPECT_EQ(eager.lookups, 0);
  EXPECT_LT(lazy.open, eager.open);
  EXPECT_LT((lazy.open + lazy.lookups) * 2, eager.open);
}

TEST_P(ReaderBaseTest, fileStatsAbsent) {
  const auto fileData = writeStatsTestFile(
      /*enableVectorizedStats=*/false, /*hybridFlatMap=*/false);
  for (const bool lazyFileStats : {false, true}) {
    SCOPED_TRACE(fmt::format("lazyFileStats {}", lazyFileStats));
    auto readerOpts = makeReaderOptions();
    readerOpts.setNimbleLazyFileStats(lazyFileStats);
    const auto reader = createReaderBase(fileData, readerOpts);
    EXPECT_FALSE(reader->hasFileColumnStatistics());
    EXPECT_EQ(reader->fileColumnStatistics(1), nullptr);
    EXPECT_EQ(reader->fileColumnLogicalSize(1), std::nullopt);
  }
}

TEST_P(ReaderBaseTest, locateStreams) {
  auto reader = createReaderBase();
  FileStripeStreams streams(reader);
  streams.setStripe(0);

  const auto numStreams = reader->nimbleSchema()->asRow().childrenCount() + 1;

  struct TestCase {
    std::vector<uint32_t> streamIds;
    std::string debugString() const {
      return fmt::format("streamIds=[{}]", fmt::join(streamIds, ","));
    }
  };

  std::vector<uint32_t> allStreamIds;
  allStreamIds.reserve(numStreams);
  for (uint32_t i = 0; i < numStreams; ++i) {
    allStreamIds.push_back(i);
  }

  std::vector<TestCase> testCases = {
      {allStreamIds},
      {{9999}},
      {{}},
  };

  const auto& tablet = reader->tablet();
  const auto stripe = tablet.stripeIdentifier(0);
  for (const auto& testCase : testCases) {
    SCOPED_TRACE(testCase.debugString());
    auto locations = streams.locateStreams(testCase.streamIds);
    ASSERT_EQ(locations.size(), testCase.streamIds.size());

    for (size_t i = 0; i < locations.size(); ++i) {
      const auto streamId = testCase.streamIds[i];
      SCOPED_TRACE(fmt::format("streamId={}", streamId));
      if (streamId >= tablet.streamCount(stripe) ||
          tablet.streamSize(stripe, streamId) == 0) {
        EXPECT_FALSE(locations[i].has_value());
        EXPECT_FALSE(streams.hasStream(streamId));
        continue;
      }
      ASSERT_TRUE(locations[i].has_value());
      EXPECT_EQ(locations[i]->streamId, streamId);
      EXPECT_EQ(
          locations[i]->region.offset,
          tablet.stripeOffset(0) + tablet.streamOffset(stripe, streamId));
      EXPECT_EQ(
          locations[i]->region.length, tablet.streamSize(stripe, streamId));
      EXPECT_TRUE(streams.hasStream(streamId));
    }
  }
}

TEST_P(ReaderBaseTest, fileDictionaryAlphabetLoader) {
  const auto fileData = writeSharedDictionaryFile(SharedDictionaryScope::File);
  auto reader = createReaderBase(fileData);
  FileStripeStreams streams(reader);
  streams.setStripe(0);

  const auto& row = reader->nimbleSchema()->asRow();
  const auto sharedStreamId = sharedDictionaryStreamId(*reader);
  const auto plainStreamId =
      row.childAt(1)->asScalar().scalarDescriptor().offset();

  EXPECT_TRUE(reader->tablet().hasFileOrExternalDictionaries());
  EXPECT_FALSE(
      reader->tablet().stripeDictionaryStreamId(sharedStreamId).has_value());
  const auto expectedAlphabet =
      reader->tablet().resolveDictionaryAlphabet(sharedStreamId);
  ASSERT_NE(expectedAlphabet, nullptr);
  ASSERT_EQ(
      reader->tablet().resolveDictionaryAlphabet(sharedStreamId).get(),
      expectedAlphabet.get());

  auto loader = streams.dictionaryAlphabetLoader(sharedStreamId);
  ASSERT_TRUE(loader);
  EXPECT_EQ(loader(), expectedAlphabet);
  EXPECT_EQ(loader(), expectedAlphabet);

  EXPECT_EQ(reader->tablet().resolveDictionaryAlphabet(plainStreamId), nullptr);
  auto plainLoader = streams.dictionaryAlphabetLoader(plainStreamId);
  EXPECT_FALSE(plainLoader);
}

TEST_P(ReaderBaseTest, stripeDictionaryAlphabetLoader) {
  const auto fileData =
      writeSharedDictionaryFile(SharedDictionaryScope::Stripe);
  auto reader = createReaderBase(fileData);
  FileStripeStreams streams(reader);
  streams.setStripe(0);

  const auto& row = reader->nimbleSchema()->asRow();
  const auto sharedStreamId = sharedDictionaryStreamId(*reader);
  const auto plainStreamId =
      row.childAt(1)->asScalar().scalarDescriptor().offset();

  EXPECT_TRUE(reader->tablet().hasStripeDictionaries());
  const auto stripeDictionaryStreamId =
      reader->tablet().stripeDictionaryStreamId(sharedStreamId);
  ASSERT_TRUE(stripeDictionaryStreamId.has_value());
  ASSERT_TRUE(streams.hasStream(stripeDictionaryStreamId.value()));

  auto valueInput = streams.enqueue(sharedStreamId, /*lazyColumnIo=*/false);
  ASSERT_NE(valueInput, nullptr);
  streams.load();

  auto loader = streams.dictionaryAlphabetLoader(sharedStreamId);
  ASSERT_TRUE(loader);
  const auto alphabet = loader();
  ASSERT_NE(alphabet, nullptr);
  EXPECT_EQ(alphabet->entryCount(), 2);
  EXPECT_EQ(alphabet->physicalValueAt<int32_t>(0), 0);
  EXPECT_EQ(
      alphabet->physicalValueAt<int32_t>(1),
      std::numeric_limits<int32_t>::max());
  EXPECT_FALSE(streams.dictionaryAlphabetLoader(sharedStreamId));

  auto plainLoader = streams.dictionaryAlphabetLoader(plainStreamId);
  EXPECT_FALSE(plainLoader);
}

TEST_P(ReaderBaseTest, prefetchedStripeDictionaryAlphabetLoader) {
  const auto fileData =
      writeSharedDictionaryFile(SharedDictionaryScope::Stripe);
  // Keep the file out of memory so the check below sees any fallback read.
  auto readerOpts = makeReaderOptions();
  readerOpts.setFilePreloadThreshold(0);
  auto reader = createReaderBase(fileData, readerOpts);
  const auto sharedStreamId = sharedDictionaryStreamId(*reader);
  ASSERT_TRUE(
      reader->tablet().stripeDictionaryStreamId(sharedStreamId).has_value());

  const std::vector<uint32_t> streamIds{sharedStreamId};
  std::weak_ptr<PrefetchedStripe> weakPrefetchedStripe;
  DictionaryAlphabetLoader loader;
  {
    auto prefetchedStripe = PrefetchedStripe::load(
        reader, reader->tablet().stripeIdentifier(0), streamIds);
    weakPrefetchedStripe = prefetchedStripe;
    FileStripeStreams streams(reader);
    streams.setStripe(0);
    streams.setPrefetchedStripe(std::move(prefetchedStripe));
    auto valueInput = streams.enqueue(sharedStreamId, /*lazyColumnIo=*/false);
    ASSERT_NE(valueInput, nullptr);
    // The value and dictionary streams came from the prefetched stripe.
    EXPECT_EQ(reader->input().nextFetchSize(), 0);
    streams.load();
    loader = streams.dictionaryAlphabetLoader(sharedStreamId);
    ASSERT_TRUE(loader);
  }
  // The dictionary bytes were copied, so the pending alphabet loader does not
  // keep the prefetched stripe alive.
  EXPECT_TRUE(weakPrefetchedStripe.expired());
  const auto alphabet = loader();
  ASSERT_NE(alphabet, nullptr);
  EXPECT_EQ(alphabet->entryCount(), 2);
  EXPECT_EQ(alphabet->physicalValueAt<int32_t>(0), 0);
  EXPECT_EQ(
      alphabet->physicalValueAt<int32_t>(1),
      std::numeric_limits<int32_t>::max());
}

INSTANTIATE_TEST_CASE_P(
    AllCreationModes,
    ReaderBaseTest,
    ::testing::Values(CreationMode::kDirect, CreationMode::kCached),
    [](const ::testing::TestParamInfo<CreationMode>& info) {
      return info.param == CreationMode::kDirect ? "direct" : "cached";
    });

// A StripeGroup metadata format: a layout, and for kStreamMajor whether it uses
// the sparse layout.
struct StripeGroupFormat {
  StripeGroup::EncodingLayout layout;
  bool sparseLayout{false};

  std::string debugString() const {
    if (layout == StripeGroup::EncodingLayout::kRaw) {
      return "raw";
    }
    return sparseLayout ? "streamMajorSparse" : "streamMajor";
  }
};

class StripeStreamsMultiStripeTest
    : public ::testing::TestWithParam<StripeGroupFormat> {
 protected:
  static void SetUpTestSuite() {
    velox::memory::MemoryManager::testingSetInstance({});
  }

  void SetUp() override {
    pool_ = velox::memory::memoryManager()->addLeafPool("test");
    fileData_ = writeMultiStripeFile();
  }

  // Writes 3 stripes of 'rowsPerStripe' rows. With 'scrambleValues', column
  // 'a' holds hashed values that do not encode compactly, for long streams.
  std::string writeMultiStripeFile(
      velox::vector_size_t rowsPerStripe = 100,
      bool scrambleValues = false) {
    std::string file;
    velox::test::VectorMaker vectorMaker(pool_.get());

    WriterOptions writerOptions;
    writerOptions.experimentalStripeGroupEncodingLayout = GetParam().layout;
    writerOptions.experimentalStripeGroupSparseLayout = GetParam().sparseLayout;
    writerOptions.flushPolicyFactory = []() {
      return std::make_unique<LambdaFlushPolicy>(
          [](const StripeProgress&) { return true; });
    };

    auto writer = std::make_unique<Writer>(
        kSchema,
        std::make_unique<velox::InMemoryWriteFile>(&file),
        *pool_,
        std::move(writerOptions));

    for (int stripe = 0; stripe < 3; ++stripe) {
      const int64_t offset = stripe * rowsPerStripe;
      auto vector = vectorMaker.rowVector(
          {"a", "b"},
          {vectorMaker.flatVector<int64_t>(
               rowsPerStripe,
               [offset, scrambleValues](auto i) -> int64_t {
                 return scrambleValues ? static_cast<int64_t>(
                                             static_cast<uint64_t>(offset + i) *
                                             0x9E3779B97F4A7C15ULL)
                                       : offset + i;
               }),
           vectorMaker.flatVector<velox::StringView>(
               rowsPerStripe, [offset](auto i) {
                 return velox::StringView::makeInline(
                     "v" + std::to_string(offset + i));
               })});
      writer->write(vector);
    }
    writer->close();
    return file;
  }

  static inline const velox::RowTypePtr kSchema =
      velox::ROW({"a", "b"}, {velox::BIGINT(), velox::VARCHAR()});

  velox::dwio::common::ReaderOptions makeReaderOptions() {
    velox::dwio::common::ReaderOptions opts(pool_.get(), nullptr);
    opts.setDataIoStats(dataIoStats_);
    opts.setMetadataIoStats(metadataIoStats_);
    opts.setIndexIoStats(indexIoStats_);
    return opts;
  }

  // Reader options that keep the file out of memory, as production readers of
  // large files do. A preloaded file is served from memory, which would hide
  // whether a stream came from a PrefetchedStripe.
  velox::dwio::common::ReaderOptions makeReaderOptionsNoPreload() {
    auto opts = makeReaderOptions();
    opts.setFilePreloadThreshold(0);
    return opts;
  }

  // Returns a BufferedInput over 'file', or a DirectBufferedInput with
  // 'loadQuantum', which reads a stream's bytes on its first Next().
  std::unique_ptr<velox::dwio::common::BufferedInput> makeInput(
      std::shared_ptr<velox::ReadFile> file,
      bool directInput,
      int32_t loadQuantum = velox::io::ReaderOptions::kDefaultLoadQuantum) {
    if (!directInput) {
      return std::make_unique<velox::dwio::common::BufferedInput>(
          std::move(file), velox::FileIoContext{.pool = pool_.get()});
    }
    auto& ids = velox::fileIds();
    velox::io::ReaderOptions ioOptions(pool_.get());
    ioOptions.setDataIoStats(dataIoStats_);
    ioOptions.setMetadataIoStats(metadataIoStats_);
    ioOptions.setLoadQuantum(loadQuantum);
    return std::make_unique<velox::dwio::common::DirectBufferedInput>(
        std::move(file),
        velox::dwio::common::MetricsLog::voidLog(),
        velox::StringIdLease(ids, "prefetchTestFile"),
        std::make_shared<velox::cache::ScanTracker>(
            "prefetchTestTracker", nullptr, 256 << 10),
        velox::StringIdLease(ids, "prefetchTestGroup"),
        dataIoStats_,
        nullptr,
        /*executor=*/nullptr,
        ioOptions,
        velox::FileIoContext{.pool = pool_.get()});
  }

  // Reads 'streamIds' of 'stripe' the usual way, through a reader of its own.
  std::vector<std::string> readStreamsOnDemand(
      uint32_t stripe,
      const std::vector<uint32_t>& streamIds) {
    auto reader = ReaderBase::create(
        makeInput(
            std::make_shared<velox::InMemoryReadFile>(fileData_),
            /*directInput=*/false),
        makeReaderOptionsNoPreload());
    FileStripeStreams streams(reader);
    streams.setStripe(stripe);
    std::vector<std::unique_ptr<velox::dwio::common::SeekableInputStream>>
        inputs;
    for (const auto streamId : streamIds) {
      inputs.push_back(streams.enqueue(streamId, /*lazyColumnIo=*/false));
    }
    streams.load();
    std::vector<std::string> bytes;
    for (auto& streamInput : inputs) {
      bytes.push_back(readAll(*streamInput));
    }
    return bytes;
  }

  std::shared_ptr<velox::memory::MemoryPool> pool_;
  std::string fileData_;
  const std::shared_ptr<velox::io::IoStatistics> dataIoStats_{
      std::make_shared<velox::io::IoStatistics>()};
  const std::shared_ptr<velox::io::IoStatistics> metadataIoStats_{
      std::make_shared<velox::io::IoStatistics>()};
  const std::shared_ptr<velox::io::IoStatistics> indexIoStats_{
      std::make_shared<velox::io::IoStatistics>()};
};

TEST_P(StripeStreamsMultiStripeTest, locateStreams) {
  auto readFile = std::make_shared<velox::InMemoryReadFile>(fileData_);
  auto opts = makeReaderOptions();

  auto input = std::make_unique<velox::dwio::common::BufferedInput>(
      readFile, velox::FileIoContext{.pool = pool_.get()});
  auto reader = ReaderBase::create(std::move(input), opts);
  const auto& tablet = reader->tablet();
  ASSERT_EQ(tablet.stripeCount(), 3);

  const auto layout = FileLayout::create(readFile, pool_.get());
  ASSERT_EQ(layout.stripesInfo.size(), 3);

  FileStripeStreams streams(reader);
  std::vector<uint32_t> streamIds = {1, 2};

  for (uint32_t stripe = 0; stripe < 3; ++stripe) {
    SCOPED_TRACE(fmt::format("stripe={}", stripe));
    streams.setStripe(stripe);
    auto locations = streams.locateStreams(streamIds);
    ASSERT_EQ(locations.size(), streamIds.size());

    const auto stripeId = tablet.stripeIdentifier(stripe);
    const auto stripeOffset = tablet.stripeOffset(stripe);
    const auto& stripeInfo = layout.stripesInfo[stripe];

    for (size_t i = 0; i < locations.size(); ++i) {
      SCOPED_TRACE(fmt::format("streamId={}", streamIds[i]));
      ASSERT_TRUE(locations[i].has_value());
      EXPECT_EQ(locations[i]->streamId, streamIds[i]);
      EXPECT_EQ(
          locations[i]->region.offset,
          stripeOffset + tablet.streamOffset(stripeId, streamIds[i]));
      EXPECT_EQ(
          locations[i]->region.length,
          tablet.streamSize(stripeId, streamIds[i]));
      EXPECT_GE(locations[i]->region.offset, stripeInfo.offset);
      EXPECT_LE(
          locations[i]->region.offset + locations[i]->region.length,
          stripeInfo.offset + stripeInfo.size);
    }
  }
}

TEST_P(StripeStreamsMultiStripeTest, preloadCollapsesStripeReads) {
  class StatsRecordingReadFile : public velox::tests::utils::CountingReadFile {
   public:
    using CountingReadFile::CountingReadFile;

    std::string_view pread(
        uint64_t offset,
        uint64_t length,
        void* buffer,
        const velox::FileIoContext& context) const override {
      if (context.ioStats != nullptr) {
        ++trackedReads;
      }
      return CountingReadFile::pread(offset, length, buffer, context);
    }

    mutable std::atomic_uint64_t trackedReads{0};
  };
  constexpr uint32_t kStripeCount = 3;

  auto preadsReadingAllStripes = [&](uint64_t preloadThreshold) {
    auto countingFile = std::make_shared<StatsRecordingReadFile>(fileData_);
    velox::IoStats fileIoStats;
    auto opts = makeReaderOptions();
    opts.setFilePreloadThreshold(preloadThreshold);
    auto input = std::make_unique<velox::dwio::common::BufferedInput>(
        countingFile,
        velox::FileIoContext{.ioStats = &fileIoStats, .pool = pool_.get()});
    auto reader = ReaderBase::create(std::move(input), opts);
    EXPECT_EQ(reader->tablet().stripeCount(), kStripeCount);
    if (preloadThreshold > 0) {
      EXPECT_EQ(
          reader->input().getInputStream()->fileIoContext().ioStats, nullptr);
    }

    FileStripeStreams streams(reader);
    const auto numStreams = reader->nimbleSchema()->asRow().childrenCount() + 1;
    for (uint32_t stripe = 0; stripe < kStripeCount; ++stripe) {
      streams.setStripe(stripe);
      std::vector<std::unique_ptr<velox::dwio::common::SeekableInputStream>>
          enqueued;
      for (uint32_t streamId = 0; streamId < numStreams; ++streamId) {
        if (streams.hasStream(streamId)) {
          enqueued.push_back(streams.enqueue(streamId, /*lazyColumnIo=*/false));
        }
      }
      streams.load();
    }
    EXPECT_EQ(countingFile->trackedReads.load(), countingFile->numReads());
    return countingFile->numReads();
  };

  EXPECT_EQ(preadsReadingAllStripes(fileData_.size() + 1), 1);
  EXPECT_GE(preadsReadingAllStripes(0), kStripeCount);
}

TEST_P(StripeStreamsMultiStripeTest, enqueuedStreamIdsSkipLazyStreams) {
  auto input = std::make_unique<velox::dwio::common::BufferedInput>(
      std::make_shared<velox::InMemoryReadFile>(fileData_),
      velox::FileIoContext{.pool = pool_.get()});
  auto reader =
      ReaderBase::create(std::move(input), makeReaderOptionsNoPreload());
  FileStripeStreams streams(reader);

  streams.setStripe(0);
  streams.createLazyInput();
  auto eagerInput = streams.enqueue(1, /*lazyColumnIo=*/false);
  auto lazyInput = streams.enqueue(2, /*lazyColumnIo=*/true);
  EXPECT_THAT(streams.enqueuedStreamIds(), testing::ElementsAre(1));

  streams.setStripe(1);
  EXPECT_THAT(streams.enqueuedStreamIds(), testing::IsEmpty());
}

TEST_P(
    StripeStreamsMultiStripeTest,
    prefetchedStripeServesStreamsWithoutReads) {
  constexpr uint32_t kStripe{1};
  const std::vector<uint32_t> streamIds{1, 2};
  // Read the expected bytes through a separate reader, so the reader under
  // test has nothing buffered that a fallback enqueue could reuse.
  const auto expected = readStreamsOnDemand(kStripe, streamIds);

  for (const bool directInput : {false, true}) {
    SCOPED_TRACE(fmt::format("directInput={}", directInput));
    auto countingFile =
        std::make_shared<velox::tests::utils::CountingReadFile>(fileData_);
    auto reader = ReaderBase::create(
        makeInput(countingFile, directInput), makeReaderOptionsNoPreload());

    auto prefetchedStripe = PrefetchedStripe::load(
        reader, reader->tablet().stripeIdentifier(kStripe), streamIds);
    const std::weak_ptr<PrefetchedStripe> weakPrefetchedStripe =
        prefetchedStripe;
    const auto numReadsAfterPrefetch = countingFile->numReads();
    FileStripeStreams streams(reader);
    streams.setStripe(kStripe);
    streams.setPrefetchedStripe(std::move(prefetchedStripe));
    std::vector<std::unique_ptr<velox::dwio::common::SeekableInputStream>>
        inputs;
    for (const auto streamId : streamIds) {
      inputs.push_back(streams.enqueue(streamId, /*lazyColumnIo=*/false));
    }
    // Nothing fell back to the reader's input.
    EXPECT_EQ(reader->input().nextFetchSize(), 0);
    streams.load();

    // The streams keep the prefetched stripe alive after StripeStreams drops
    // it.
    streams.setStripe(kStripe + 1);
    EXPECT_FALSE(weakPrefetchedStripe.expired());
    std::vector<std::string> actual;
    for (auto& streamInput : inputs) {
      actual.push_back(readAll(*streamInput));
    }
    EXPECT_EQ(actual, expected);
    EXPECT_EQ(countingFile->numReads(), numReadsAfterPrefetch);
    inputs.clear();
    EXPECT_TRUE(weakPrefetchedStripe.expired());
  }
}

TEST_P(StripeStreamsMultiStripeTest, prefetchedStripeLongStreamsSmallQuantum) {
  constexpr uint32_t kStripe{1};
  // DirectBufferedInput reads ahead only the first load quantum of a stream
  // it loads alone or last in a coalesced read; the rest is read on demand.
  // Streams and the quantum are above DirectBufferedInput::kTinySize, which
  // takes a different buffer path.
  constexpr int32_t kLoadQuantum{4 << 10};
  fileData_ =
      writeMultiStripeFile(/*rowsPerStripe=*/2'000, /*scrambleValues=*/true);
  const std::vector<uint32_t> streamIds{1, 2};
  const auto expected = readStreamsOnDemand(kStripe, streamIds);
  ASSERT_TRUE(
      std::any_of(
          expected.begin(), expected.end(), [](const std::string& bytes) {
            return bytes.size() > kLoadQuantum;
          }));

  auto reader = ReaderBase::create(
      makeInput(
          std::make_shared<velox::InMemoryReadFile>(fileData_),
          /*directInput=*/true,
          kLoadQuantum),
      makeReaderOptionsNoPreload());
  FileStripeStreams streams(reader);
  streams.setStripe(kStripe);
  streams.setPrefetchedStripe(
      PrefetchedStripe::load(
          reader, reader->tablet().stripeIdentifier(kStripe), streamIds));
  std::vector<std::unique_ptr<velox::dwio::common::SeekableInputStream>> inputs;
  for (const auto streamId : streamIds) {
    inputs.push_back(streams.enqueue(streamId, /*lazyColumnIo=*/false));
  }
  EXPECT_EQ(reader->input().nextFetchSize(), 0);
  streams.load();

  std::vector<std::string> actual;
  for (auto& streamInput : inputs) {
    actual.push_back(readAll(*streamInput));
  }
  EXPECT_EQ(actual, expected);
}

TEST_P(StripeStreamsMultiStripeTest, prefetchedStripeMissingStreamFallsBack) {
  constexpr uint32_t kStripe{1};
  const auto expected = readStreamsOnDemand(kStripe, {1, 2});
  auto reader = ReaderBase::create(
      makeInput(
          std::make_shared<velox::InMemoryReadFile>(fileData_),
          /*directInput=*/false),
      makeReaderOptionsNoPreload());

  FileStripeStreams streams(reader);
  streams.setStripe(kStripe);
  streams.setPrefetchedStripe(
      PrefetchedStripe::load(
          reader,
          reader->tablet().stripeIdentifier(kStripe),
          std::vector<uint32_t>{1}));
  auto prefetchedInput = streams.enqueue(1, /*lazyColumnIo=*/false);
  EXPECT_EQ(reader->input().nextFetchSize(), 0);
  auto fallbackInput = streams.enqueue(2, /*lazyColumnIo=*/false);
  EXPECT_GT(reader->input().nextFetchSize(), 0);
  streams.load();

  EXPECT_EQ(readAll(*prefetchedInput), expected[0]);
  EXPECT_EQ(readAll(*fallbackInput), expected[1]);
}

TEST_P(StripeStreamsMultiStripeTest, setPrefetchedStripeChecks) {
  auto reader = ReaderBase::create(
      makeInput(
          std::make_shared<velox::InMemoryReadFile>(fileData_),
          /*directInput=*/false),
      makeReaderOptionsNoPreload());
  const std::vector<uint32_t> streamIds{1};
  FileStripeStreams streams(reader);
  {
    streams.setStripe(0);
    NIMBLE_ASSERT_THROW(
        streams.setPrefetchedStripe(
            PrefetchedStripe::load(
                reader, reader->tablet().stripeIdentifier(1), streamIds)),
        "Prefetched stripe must be the current stripe");
  }
  {
    streams.setStripe(0);
    auto input = streams.enqueue(1, /*lazyColumnIo=*/false);
    NIMBLE_ASSERT_THROW(
        streams.setPrefetchedStripe(
            PrefetchedStripe::load(
                reader, reader->tablet().stripeIdentifier(0), streamIds)),
        "Prefetched stripe must be set before enqueueing streams");
  }
}

TEST_P(StripeStreamsMultiStripeTest, prefetchedStripeIoSize) {
  auto input = std::make_unique<velox::dwio::common::BufferedInput>(
      std::make_shared<velox::InMemoryReadFile>(fileData_),
      velox::FileIoContext{.pool = pool_.get()});
  auto reader = ReaderBase::create(std::move(input), makeReaderOptions());
  const auto& tablet = reader->tablet();
  constexpr uint32_t kStripe{2};
  const std::vector<uint32_t> streamIds{1, 2};

  const auto stripeIdentifier = tablet.stripeIdentifier(kStripe);
  uint64_t expectedSize{0};
  for (const auto streamId : streamIds) {
    ASSERT_FALSE(tablet.stripeDictionaryStreamId(streamId).has_value());
    expectedSize += tablet.streamSize(stripeIdentifier, streamId);
  }
  EXPECT_EQ(
      PrefetchedStripe::ioSize(*reader, stripeIdentifier, streamIds),
      expectedSize);
}

TEST_P(StripeStreamsMultiStripeTest, preloadKeepsQueryCancellation) {
  auto readFile = std::make_shared<TokenRecordingReadFile>(fileData_);
  auto opts = makeReaderOptions();
  opts.setFilePreloadThreshold(fileData_.size() + 1);
  folly::CancellationSource cancellation;
  auto input = std::make_unique<velox::dwio::common::BufferedInput>(
      readFile,
      velox::FileIoContext{
          .pool = pool_.get(),
          .cancellationToken = cancellation.getToken(),
      });

  ReaderBase::create(std::move(input), opts);
  ASSERT_EQ(readFile->numReads(), 1);

  cancellation.requestCancellation();
  EXPECT_TRUE(readFile->lastReadToken().isCancellationRequested());
}

INSTANTIATE_TEST_CASE_P(
    MetadataFormats,
    StripeStreamsMultiStripeTest,
    ::testing::Values(
        StripeGroupFormat{StripeGroup::EncodingLayout::kRaw},
        StripeGroupFormat{StripeGroup::EncodingLayout::kStreamMajor},
        StripeGroupFormat{
            StripeGroup::EncodingLayout::kStreamMajor,
            /*sparseLayout=*/true}),
    [](const ::testing::TestParamInfo<StripeGroupFormat>& info) {
      return info.param.debugString();
    });
