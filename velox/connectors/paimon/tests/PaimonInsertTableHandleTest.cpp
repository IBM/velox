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
#include "velox/connectors/paimon/PaimonInsertTableHandle.h"

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <limits>

#include "velox/common/base/Exceptions.h"
#include "velox/common/base/tests/GTestUtils.h"

namespace facebook::velox::connector::paimon {
namespace {

// Tells writes that every bucket has files written with 'totalBuckets'
// buckets, up to sequence number 'maxSequenceNumber'.
class TestWriteRestore : public PaimonWriteRestore {
 public:
  TestWriteRestore(int32_t totalBuckets, int64_t maxSequenceNumber)
      : totalBuckets_(totalBuckets), maxSequenceNumber_(maxSequenceNumber) {}

  Bucket restore(std::string_view /*partition*/, int32_t /*bucket*/)
      const override {
    return {totalBuckets_, maxSequenceNumber_};
  }

  std::string toString() const override {
    return fmt::format(
        "TestWriteRestore[{}, {}]", totalBuckets_, maxSequenceNumber_);
  }

  folly::dynamic serialize() const override {
    return folly::dynamic::object("name", "TestWriteRestore")(
        "totalBuckets", totalBuckets_)("maxSequenceNumber", maxSequenceNumber_);
  }

  static std::shared_ptr<const TestWriteRestore> create(
      const folly::dynamic& obj,
      void* /*context*/) {
    return std::make_shared<TestWriteRestore>(
        obj.at("totalBuckets").asInt(), obj.at("maxSequenceNumber").asInt());
  }

  static void registerSerDe() {
    DeserializationWithContextRegistryForSharedPtr().Register(
        "TestWriteRestore", create);
  }

 private:
  const int32_t totalBuckets_;
  const int64_t maxSequenceNumber_;
};

// Arguments of a PaimonInsertTableHandle of a table partitioned by 'dt'.
struct HandleArgs {
  std::string tablePath{"file:/warehouse/db.db/t"};
  int64_t schemaId{3};
  RowTypePtr rowType{ROW({
      {"id", BIGINT()},
      {"dt", VARCHAR()},
      {"ts", TIMESTAMP()},
      {"tags", ARRAY(VARCHAR())},
  })};
  std::vector<PaimonFieldId> fieldIds{{0, {}}, {1, {}}, {2, {}}, {3, {{}}}};
  std::unordered_map<std::string, int32_t> timestampPrecisions{{"ts", 6}};
  std::unordered_map<std::string, int32_t> charLengths{};
  std::vector<std::string> partitionKeys{"dt"};
  std::vector<std::string> primaryKeys{};
  std::unordered_map<std::string, std::string> options{};
  bool overwrite{false};
  std::shared_ptr<const PaimonWriteRestore> restore{
      std::make_shared<TestWriteRestore>(4, 9)};
  std::unordered_map<int64_t, PaimonTableHandle::Schema> schemas{};
};

std::shared_ptr<const PaimonInsertTableHandle> makeHandle(HandleArgs args) {
  return std::make_shared<PaimonInsertTableHandle>(
      std::move(args.tablePath),
      args.schemaId,
      std::move(args.rowType),
      std::move(args.fieldIds),
      std::move(args.timestampPrecisions),
      std::move(args.charLengths),
      std::move(args.partitionKeys),
      std::move(args.primaryKeys),
      std::move(args.options),
      args.overwrite,
      std::move(args.restore),
      std::move(args.schemas));
}

class PaimonInsertTableHandleTest : public testing::Test {
 protected:
  static void SetUpTestCase() {
    Type::registerSerDe();
    PaimonInsertTableHandle::registerSerDe();
    TestWriteRestore::registerSerDe();
  }
};

TEST_F(PaimonInsertTableHandleTest, defaults) {
  const HandleArgs args;
  const auto handle = makeHandle(args);
  EXPECT_EQ(handle->tablePath(), "file:/warehouse/db.db/t");
  EXPECT_EQ(handle->schemaId(), 3);
  EXPECT_EQ(*handle->rowType(), *args.rowType);
  EXPECT_EQ(handle->fieldIds(), args.fieldIds);
  EXPECT_EQ(handle->timestampPrecision("ts"), 6);
  EXPECT_EQ(handle->charLength("dt"), 0);
  EXPECT_THAT(handle->partitionKeys(), testing::ElementsAre("dt"));
  EXPECT_THAT(handle->primaryKeys(), testing::IsEmpty());
  EXPECT_THAT(handle->options(), testing::IsEmpty());
  EXPECT_FALSE(handle->overwrite());
  EXPECT_EQ(handle->restore(), args.restore);
  EXPECT_TRUE(handle->supportsMultiThreading());

  const auto& options = handle->writeOptions();
  EXPECT_EQ(options.numBuckets, -1);
  EXPECT_THAT(options.bucketKeys, testing::IsEmpty());
  EXPECT_EQ(options.bucketFunctionType, PaimonBucketFunctionType::kDefault);
  EXPECT_EQ(options.fileFormat, dwio::common::FileFormat::PARQUET);
  EXPECT_EQ(options.compressionKind, common::CompressionKind_ZSTD);
  EXPECT_EQ(options.dataFilePrefix, "data-");
  EXPECT_EQ(options.dataFileExtension, ".parquet");
  EXPECT_EQ(options.dataFilePathDirectory, std::nullopt);
  EXPECT_EQ(options.targetFileSize, 256 << 20);
  EXPECT_EQ(options.partitionDefaultName, "__DEFAULT_PARTITION__");
  EXPECT_TRUE(options.partitionLegacyName);
  EXPECT_TRUE(options.statsDenseStore);
  EXPECT_EQ(
      options.statsModes,
      std::vector<PaimonInsertTableHandle::WriteOptions::ColumnStatsMode>(4));
  EXPECT_FALSE(options.dataEvolution);
  EXPECT_FALSE(options.restoreBuckets);
  EXPECT_THAT(options.fileIndexes, testing::IsEmpty());
  EXPECT_EQ(options.fileIndexInManifestThreshold, 500);

  // Writes to unaware buckets need no PaimonWriteRestore.
  EXPECT_EQ(makeHandle({.restore = nullptr})->restore(), nullptr);
}

TEST_F(PaimonInsertTableHandleTest, options) {
  const auto handle = makeHandle({
      .options =
          {
              {"file.format", "Nimble"},
              {"data-file.prefix", "part-"},
              {"data-file.path-directory", "data"},
              {"target-file-size", "64 mb"},
              {"partition.default-name", "null"},
              {"partition.legacy-name", "false"},
              {"metadata.stats-dense-store", "FALSE"},
              {"data-evolution.enabled", "true"},
              // Paimon Java uses external paths only with a strategy.
              {"data-file.external-paths", "s3://bucket/path"},
              {"data-file.external-paths.strategy", "None"},
          },
  });
  const auto& options = handle->writeOptions();
  EXPECT_EQ(options.fileFormat, dwio::common::FileFormat::NIMBLE);
  EXPECT_EQ(options.dataFilePrefix, "part-");
  EXPECT_EQ(options.dataFileExtension, ".nimble");
  EXPECT_EQ(options.dataFilePathDirectory, "data");
  EXPECT_EQ(options.targetFileSize, 64 << 20);
  EXPECT_EQ(options.partitionDefaultName, "null");
  EXPECT_FALSE(options.partitionLegacyName);
  EXPECT_FALSE(options.statsDenseStore);
  EXPECT_TRUE(options.dataEvolution);
}

TEST_F(PaimonInsertTableHandleTest, statsModes) {
  using ColumnStatsMode =
      PaimonInsertTableHandle::WriteOptions::ColumnStatsMode;
  using Kind = ColumnStatsMode::Kind;
  struct TestParam {
    std::unordered_map<std::string, std::string> options;
    std::vector<ColumnStatsMode> statsModes;

    std::string debugString() const {
      return fmt::format("options {}", fmt::join(options, ", "));
    }
  };
  const ColumnStatsMode none{.kind = Kind::kNone};
  const ColumnStatsMode counts{.kind = Kind::kCounts};
  const ColumnStatsMode truncate{.kind = Kind::kTruncate, .truncateLength = 16};
  const ColumnStatsMode full{.kind = Kind::kFull};
  const std::vector<TestParam> testSettings = {
      {{}, {truncate, truncate, truncate, truncate}},
      {{{"metadata.stats-mode", "FULL"}}, {full, full, full, full}},
      {{{"metadata.stats-mode", "Truncate(0032)"}},
       std::vector<ColumnStatsMode>(
           4, {.kind = Kind::kTruncate, .truncateLength = 32})},
      // The option of a column comes first.
      {{{"metadata.stats-mode", "none"},
        {"fields.dt.stats-mode", "Counts"},
        {"fields.tags.stats-mode", "truncate(4)"}},
       {none, counts, none, {.kind = Kind::kTruncate, .truncateLength = 4}}},
      // The columns after the first 2 take 'none' unless they have an option,
      // and a column with an option is one of the first 2.
      {{{"metadata.stats-keep-first-n-columns", "2"},
        {"fields.id.stats-mode", "full"},
        {"fields.tags.stats-mode", "counts"}},
       {full, truncate, none, counts}},
      {{{"metadata.stats-keep-first-n-columns", "0"}},
       {none, none, none, none}},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    EXPECT_EQ(
        makeHandle({.options = testData.options})->writeOptions().statsModes,
        testData.statsModes);
  }
}

// Returns the arguments of a handle of a table with columns of the types that
// file indexes take and do not take, and table options 'options'.
HandleArgs indexedTableArgs(
    std::unordered_map<std::string, std::string> options) {
  return {
      .rowType = ROW({
          {"id", BIGINT()},
          {"dt", VARCHAR()},
          {"ts", TIMESTAMP()},
          {"tags", ARRAY(VARCHAR())},
          {"attrs", MAP(VARCHAR(), INTEGER())},
          {"flag", BOOLEAN()},
          {"bin", VARBINARY()},
          {"price", DECIMAL(10, 2)},
          {"counts", MAP(INTEGER(), INTEGER())},
          {"times", MAP(VARCHAR(), TIMESTAMP())},
          {"amount", DECIMAL(20, 2)},
      }),
      .fieldIds =
          {{0, {}},
           {1, {}},
           {2, {}},
           {3, {{-1, {}}}},
           {4, {{-1, {}}, {-1, {}}}},
           {5, {}},
           {6, {}},
           {7, {}},
           {8, {{-1, {}}, {-1, {}}}},
           {9, {{-1, {}}, {-1, {}}}},
           {10, {}}},
      .timestampPrecisions = {{"ts", 6}},
      .options = std::move(options),
  };
}

TEST_F(PaimonInsertTableHandleTest, fileIndexes) {
  using FileIndex = PaimonInsertTableHandle::WriteOptions::FileIndex;
  using Kind = FileIndex::Kind;
  struct TestParam {
    std::unordered_map<std::string, std::string> options;
    std::vector<FileIndex> fileIndexes;
    int64_t fileIndexInManifestThreshold;

    std::string debugString() const {
      return fmt::format("options {}", fmt::join(options, ", "));
    }
  };
  const std::vector<TestParam> testSettings = {
      {{{"file-index.bloom-filter.columns", "id"}},
       {{.kind = Kind::kBloomFilter, .column = "id", .mapKey = std::nullopt}},
       500},
      // Paimon Java trims the columns and drops empty ones at the end. The
      // indexes sort by column.
      {{{"file-index.bloom-filter.columns", " id , dt,"},
        {"file-index.bloom-filter.id.items", "100"},
        {"file-index.bloom-filter.dt.fpp", "0.01"}},
       {{.kind = Kind::kBloomFilter,
         .column = "dt",
         .mapKey = std::nullopt,
         .bloomFilterFpp = 0.01},
        {.kind = Kind::kBloomFilter,
         .column = "id",
         .mapKey = std::nullopt,
         .bloomFilterItems = 100}},
       500},
      // A column listed twice has one index of the type.
      {{{"file-index.bloom-filter.columns", "id, id"}},
       {{.kind = Kind::kBloomFilter, .column = "id", .mapKey = std::nullopt}},
       500},
      // Both kinds of a column, the bloom filter first.
      {{{"file-index.bitmap.columns", "id"},
        {"file-index.bloom-filter.columns", "id"},
        {"file-index.bitmap.id.version", "1"},
        {"file-index.bitmap.id.index-block-size", "1 kb"}},
       {{.kind = Kind::kBloomFilter, .column = "id", .mapKey = std::nullopt},
        {.kind = Kind::kBitmap,
         .column = "id",
         .mapKey = std::nullopt,
         .bitmapVersion = 1,
         .bitmapIndexBlockSize = 1 << 10}},
       500},
      // The options of a map column apply to its keys, after their own.
      {{{"file-index.bloom-filter.columns", "attrs[b],attrs[a]"},
        {"file-index.bloom-filter.attrs.items", "10"},
        {"file-index.bloom-filter.attrs.fpp", "0.5"},
        {"file-index.bloom-filter.attrs[b].items", "20"}},
       {{.kind = Kind::kBloomFilter,
         .column = "attrs",
         .mapKey = "a",
         .bloomFilterItems = 10,
         .bloomFilterFpp = 0.5},
        {.kind = Kind::kBloomFilter,
         .column = "attrs",
         .mapKey = "b",
         .bloomFilterItems = 20,
         .bloomFilterFpp = 0.5}},
       500},
      {{{"file-index.bitmap.columns", "flag"},
        {"file-index.bloom-filter.columns", "bin,ts"},
        // Paimon Java ignores the options that do not name an index type, a
        // column and an option.
        {"file-index.bloom-filter.ts.items.max", "x"},
        {"file-index.read.enabled", "true"},
        {"file-index.in-manifest-threshold", "1 kb"}},
       {{.kind = Kind::kBloomFilter, .column = "bin", .mapKey = std::nullopt},
        {.kind = Kind::kBitmap, .column = "flag", .mapKey = std::nullopt},
        {.kind = Kind::kBloomFilter, .column = "ts", .mapKey = std::nullopt}},
       1 << 10},
      // A bsi index takes decimals of any precision. A range-bitmap index has
      // chunks of 0 bytes for BOOLEAN, TINYINT and SMALLINT values by default,
      // and of 16 KB for others, and Paimon Java casts the option to an int.
      {{{"file-index.bsi.columns", "id,amount,ts,attrs[a]"},
        {"file-index.range-bitmap.columns", "id,flag,dt,price,ts"},
        {"file-index.range-bitmap.dt.chunk-size", "1 kb"},
        {"file-index.range-bitmap.price.chunk-size", "4 gb"},
        {"file-index.range-bitmap.flag.chunk-size", "4294967304"}},
       {{.kind = Kind::kBsi, .column = "amount", .mapKey = std::nullopt},
        {.kind = Kind::kBsi, .column = "attrs", .mapKey = "a"},
        {.kind = Kind::kRangeBitmap,
         .column = "dt",
         .mapKey = std::nullopt,
         .rangeBitmapChunkSize = 1 << 10},
        {.kind = Kind::kRangeBitmap,
         .column = "flag",
         .mapKey = std::nullopt,
         .rangeBitmapChunkSize = 8},
        {.kind = Kind::kBsi, .column = "id", .mapKey = std::nullopt},
        {.kind = Kind::kRangeBitmap, .column = "id", .mapKey = std::nullopt},
        {.kind = Kind::kRangeBitmap,
         .column = "price",
         .mapKey = std::nullopt,
         .rangeBitmapChunkSize = 0},
        {.kind = Kind::kBsi, .column = "ts", .mapKey = std::nullopt},
        {.kind = Kind::kRangeBitmap, .column = "ts", .mapKey = std::nullopt}},
       500},
      {{{"file-index.range-bitmap.columns", "flag"}},
       {{.kind = Kind::kRangeBitmap,
         .column = "flag",
         .mapKey = std::nullopt,
         .rangeBitmapChunkSize = 0}},
       500},
      // A list of only commas names no columns.
      {{{"file-index.bloom-filter.columns", ",,"}}, {}, 500},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    const auto handle = makeHandle(indexedTableArgs(testData.options));
    const auto& options = handle->writeOptions();
    EXPECT_EQ(options.fileIndexes, testData.fileIndexes);
    EXPECT_EQ(
        options.fileIndexInManifestThreshold,
        testData.fileIndexInManifestThreshold);
  }
}

TEST_F(PaimonInsertTableHandleTest, bloomFilterSize) {
  using FileIndex = PaimonInsertTableHandle::WriteOptions::FileIndex;
  struct TestParam {
    int32_t items;
    double fpp;
    int32_t bits;
    int32_t hashFunctions;

    std::string debugString() const {
      return fmt::format("items {}, fpp {}", items, fpp);
    }
  };
  // Paimon Java's BloomFilter64 rounds the bits up to the next multiple of 8,
  // even from one.
  const std::vector<TestParam> testSettings = {
      {1'000'000, 0.1, 4'792'536, 3},
      {5, 0.1, 24, 3},
      {100, 0.01, 960, 7},
      {1, 0.5, 8, 6},
      {10, 1.0, 8, 1},
      // Java's int cast of infinity is Integer.MAX_VALUE and its round of
      // infinity is Long.MAX_VALUE, which an int cast makes -1.
      {0, 0.1, 8, 1},
      {400'000'000, 0.1, 1'917'011'680, 3},
      // Java's int addition wraps.
      {2'000'000'000, 0.1, std::numeric_limits<int32_t>::min(), 1},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    const FileIndex index{
        .kind = FileIndex::Kind::kBloomFilter,
        .column = "id",
        .mapKey = std::nullopt,
        .bloomFilterItems = testData.items,
        .bloomFilterFpp = testData.fpp,
    };
    EXPECT_EQ(index.bloomFilterBits(), testData.bits);
    EXPECT_EQ(index.bloomFilterHashFunctions(), testData.hashFunctions);
  }
}

TEST_F(PaimonInsertTableHandleTest, invalidFileIndexes) {
  struct TestParam {
    std::unordered_map<std::string, std::string> options;
    std::string error;

    std::string debugString() const {
      return fmt::format("options {}", fmt::join(options, ", "));
    }
  };
  const std::vector<TestParam> testSettings = {
      {{{"file-index.columns", "id"}},
       "Paimon table option must name a file index type: file-index.columns"},
      {{{"file-index.bloom.columns", "id"}},
       "Paimon file index type must be bloom-filter, bitmap, bsi or "
       "range-bitmap: bloom"},
      {{{"file-index.bloom-filter.columns", "id,,dt"}},
       "Paimon table option must not name an empty column: "
       "file-index.bloom-filter.columns"},
      {{{"file-index.bloom-filter.columns", "id, "}},
       "Paimon table option must not name an empty column: "
       "file-index.bloom-filter.columns"},
      {{{"file-index.bloom-filter.columns", ""}},
       "Paimon table option must not name an empty column: "
       "file-index.bloom-filter.columns"},
      {{{"file-index.bloom-filter.columns", "x"}},
       "Paimon file index must be of a column of the table: x"},
      // A name with '[' but no ']' at the end is a column.
      {{{"file-index.bitmap.columns", "attrs[a"}},
       "Paimon file index must be of a column of the table: attrs[a"},
      {{{"file-index.bloom-filter.columns", "id"},
        {"file-index.bloom-filter.dt.items", "5"}},
       "Paimon table option must be for a column that a file index is of: "
       "file-index.bloom-filter.dt.items"},
      {{{"file-index.bitmap.columns", "id"},
        {"file-index.bloom-filter.id.items", "5"}},
       "Paimon table option must be for a column that a file index is of: "
       "file-index.bloom-filter.id.items"},
      {{{"file-index.bloom-filter.columns", "id[a]"}},
       "(BIGINT vs. MAP) Paimon file index of a map key must be of a map "
       "column: id[a]"},
      {{{"file-index.bloom-filter.columns", "counts[1]"}},
       "(INTEGER vs. VARCHAR) Paimon file index of a map key must be of a map "
       "with VARCHAR keys: counts[1]"},
      {{{"file-index.bloom-filter.columns", "times[a]"}},
       "Paimon writes do not support file indexes of TIMESTAMP map values "
       "yet: times[a]"},
      {{{"file-index.bloom-filter.columns", "tags"}},
       "Paimon file index does not support the column type: bloom-filter "
       "index of tags ARRAY<VARCHAR>"},
      {{{"file-index.bloom-filter.columns", "flag"}},
       "Paimon file index does not support the column type: bloom-filter "
       "index of flag BOOLEAN"},
      {{{"file-index.bitmap.columns", "bin"}},
       "Paimon file index does not support the column type: bitmap index of "
       "bin VARBINARY"},
      {{{"file-index.bitmap.columns", "price"}},
       "Paimon file index does not support the column type: bitmap index of "
       "price DECIMAL(10, 2)"},
      {{{"file-index.bsi.columns", "dt"}},
       "Paimon file index does not support the column type: bsi index of dt "
       "VARCHAR"},
      {{{"file-index.bsi.columns", "flag"}},
       "Paimon file index does not support the column type: bsi index of flag "
       "BOOLEAN"},
      {{{"file-index.range-bitmap.columns", "bin"}},
       "Paimon file index does not support the column type: range-bitmap "
       "index of bin VARBINARY"},
      {{{"file-index.range-bitmap.columns", "amount"}},
       "(20 vs. 18) Paimon range-bitmap index of DECIMAL values must have a "
       "precision of at most 18: amount"},
      {{{"file-index.range-bitmap.columns", "times[a]"}},
       "Paimon writes do not support file indexes of TIMESTAMP map values "
       "yet: times[a]"},
      // Paimon Java fails to allocate a chunk of a negative size.
      {{{"file-index.range-bitmap.columns", "id"},
        {"file-index.range-bitmap.id.chunk-size", "2 gb"}},
       "(-2147483648 vs. 0) Paimon range-bitmap index chunk size must not be "
       "negative as a Java int: id"},
      {{{"file-index.range-bitmap.columns", "id"},
        {"file-index.range-bitmap.id.chunk-size", "-1"}},
       "Paimon table option must be a memory size: "
       "file-index.range-bitmap.id.chunk-size"},
      {{{"file-index.bloom-filter.columns", "attrs[a]"},
        {"file-index.bloom-filter.attrs.items", "ten"}},
       "Paimon table option must be an integer: "
       "file-index.bloom-filter.attrs.items"},
      {{{"file-index.bloom-filter.columns", "id"},
        {"file-index.bloom-filter.id.fpp", "0x1p-3"}},
       "Paimon table option must be a number: file-index.bloom-filter.id.fpp"},
      // Paimon Java fails to allocate a negative number of bits.
      {{{"file-index.bloom-filter.columns", "id"},
        {"file-index.bloom-filter.id.fpp", "2"}},
       "(-1442680 vs. 0) Paimon bloom filter index must have options that "
       "give it bits: id"},
      {{{"file-index.bloom-filter.columns", "id"},
        {"file-index.bloom-filter.id.items", "-5"}},
       "(-8 vs. 0) Paimon bloom filter index must have options that give it "
       "bits: id"},
      {{{"file-index.bitmap.columns", "id"},
        {"file-index.bitmap.id.version", "3"}},
       "Paimon bitmap index version must be 1 or 2: id"},
      {{{"file-index.bitmap.columns", "id"},
        {"file-index.bitmap.id.index-block-size", "big"}},
       "Paimon table option must be a memory size: "
       "file-index.bitmap.id.index-block-size"},
      {{{"file-index.in-manifest-threshold", "1.5 kb"}},
       "Paimon table option must be a memory size: "
       "file-index.in-manifest-threshold"},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    VELOX_ASSERT_THROW(
        makeHandle(indexedTableArgs(testData.options)), testData.error);
  }

  // A range-bitmap index keeps the microseconds of timestamps.
  auto args = indexedTableArgs({{"file-index.range-bitmap.columns", "ts"}});
  args.timestampPrecisions = {{"ts", 7}};
  VELOX_ASSERT_THROW(
      makeHandle(std::move(args)),
      "(7 vs. 6) Paimon range-bitmap index of TIMESTAMP values must have a "
      "precision of at most 6: ts");
}

TEST_F(PaimonInsertTableHandleTest, compression) {
  struct TestParam {
    std::unordered_map<std::string, std::string> options;
    common::CompressionKind compressionKind;
    std::string dataFileExtension;

    std::string debugString() const {
      return fmt::format(
          "options {}, compressionKind {}, dataFileExtension {}",
          fmt::join(options, ", "),
          common::compressionKindToString(compressionKind),
          dataFileExtension);
    }
  };
  const std::vector<TestParam> testSettings = {
      {{}, common::CompressionKind_ZSTD, ".parquet"},
      {{{"file.suffix.include.compression", "true"}},
       common::CompressionKind_ZSTD,
       ".zst.parquet"},
      {{{"file.compression", "GZIP"},
        {"file.suffix.include.compression", "true"}},
       common::CompressionKind_GZIP,
       ".gz.parquet"},
      {{{"file.compression", "snappy"}},
       common::CompressionKind_SNAPPY,
       ".parquet"},
      // Hadoop does not know 'uncompressed' and 'lz4_raw', so names hold them
      // as they are.
      {{{"file.compression", "uncompressed"},
        {"file.suffix.include.compression", "true"}},
       common::CompressionKind_NONE,
       ".uncompressed.parquet"},
      {{{"file.compression", "LZ4_RAW"},
        {"file.suffix.include.compression", "true"}},
       common::CompressionKind_LZ4,
       ".LZ4_RAW.parquet"},
      {{{"file.compression", "LZ4"},
        {"file.suffix.include.compression", "true"}},
       common::CompressionKind_LZ4_HADOOP,
       ".lz4.parquet"},
      // 'parquet.compression' compresses Parquet files, but does not name
      // them.
      {{{"parquet.compression", "snappy"},
        {"file.suffix.include.compression", "true"}},
       common::CompressionKind_SNAPPY,
       ".zst.parquet"},
      // Nimble files pick their own compression, and names leave out none.
      {{{"file.format", "nimble"},
        {"file.compression", "none"},
        {"file.suffix.include.compression", "true"}},
       common::CompressionKind_ZSTD,
       ".nimble"},
      {{{"file.format", "nimble"},
        {"file.compression", "BZIP2"},
        {"file.suffix.include.compression", "true"}},
       common::CompressionKind_ZSTD,
       ".bz2.nimble"},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    const auto handle = makeHandle({.options = testData.options});
    EXPECT_EQ(handle->writeOptions().compressionKind, testData.compressionKind);
    EXPECT_EQ(
        handle->writeOptions().dataFileExtension, testData.dataFileExtension);
  }
}

TEST_F(PaimonInsertTableHandleTest, fixedBuckets) {
  {
    const auto handle = makeHandle({
        .options =
            {
                {"bucket", "4"},
                {"bucket-key", "id"},
                {"bucket-function.type", "MOD"},
            },
    });
    const auto& options = handle->writeOptions();
    EXPECT_EQ(options.numBuckets, 4);
    EXPECT_THAT(options.bucketKeys, testing::ElementsAre("id"));
    EXPECT_EQ(options.bucketFunctionType, PaimonBucketFunctionType::kMod);
    EXPECT_TRUE(options.restoreBuckets);
  }

  struct TestParam {
    std::unordered_map<std::string, std::string> options;
    bool overwrite;
    bool restoreBuckets;

    std::string debugString() const {
      return fmt::format(
          "options {}, overwrite {}, restoreBuckets {}",
          fmt::join(options, ", "),
          overwrite,
          restoreBuckets);
    }
  };
  // Writes of ordered buckets restore them unless they overwrite. Writes of
  // unordered buckets restore them unless the table is write-only.
  const std::vector<TestParam> testSettings = {
      {{}, false, true},
      {{}, true, false},
      {{{"write-only", "true"}}, false, true},
      {{{"bucket-append-ordered", "false"}}, true, true},
      {{{"bucket-append-ordered", "false"}, {"write-only", "true"}},
       false,
       false},
      {{{"bucket-append-ordered", "false"}, {"write.compaction-skip", "true"}},
       false,
       false},
      {{{"bucket-append-ordered", "false"},
        {"write-only", "false"},
        {"write.compaction-skip", "true"}},
       false,
       true},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    auto options = testData.options;
    options.emplace("bucket", "4");
    options.emplace("bucket-key", "id");
    EXPECT_EQ(
        makeHandle({.options = options, .overwrite = testData.overwrite})
            ->writeOptions()
            .restoreBuckets,
        testData.restoreBuckets);
    if (testData.restoreBuckets) {
      VELOX_ASSERT_THROW(
          makeHandle(
              {.options = options,
               .overwrite = testData.overwrite,
               .restore = nullptr}),
          "Paimon write to fixed buckets must have a PaimonWriteRestore");
    }
  }
}

// Returns the arguments of a handle of a table partitioned by 'dt' with the
// primary key (dt, name, id), and table options 'options' with 2 fixed buckets
// unless they set 'bucket'.
HandleArgs primaryKeyTableArgs(
    std::unordered_map<std::string, std::string> options) {
  options.emplace("bucket", "2");
  return {
      .rowType = ROW({
          {"id", BIGINT()},
          {"dt", VARCHAR()},
          {"name", VARCHAR()},
          {"kind", VARCHAR()},
          {"price", DOUBLE()},
      }),
      .fieldIds = {{0, {}}, {1, {}}, {2, {}}, {3, {}}, {4, {}}},
      .timestampPrecisions = {},
      .primaryKeys = {"dt", "name", "id"},
      .options = std::move(options),
  };
}

TEST_F(PaimonInsertTableHandleTest, primaryKey) {
  {
    const auto handle = makeHandle(primaryKeyTableArgs({}));
    const auto& options = handle->writeOptions();
    ASSERT_TRUE(options.primaryKeyOptions.has_value());
    const auto& primaryKeyOptions = options.primaryKeyOptions.value();
    // The data files leave the partition columns out of the keys.
    EXPECT_THAT(primaryKeyOptions.keys, testing::ElementsAre("name", "id"));
    EXPECT_EQ(
        primaryKeyOptions.mergeOptions.mergeEngine,
        PaimonMergeEngine::kDeduplicate);
    EXPECT_EQ(primaryKeyOptions.rowKindField, std::nullopt);
    EXPECT_FALSE(primaryKeyOptions.ignoreUpdateBefore);
    EXPECT_FALSE(primaryKeyOptions.thinMode);
    EXPECT_EQ(primaryKeyOptions.writeBufferSize, 256 << 20);
    EXPECT_THAT(options.bucketKeys, testing::ElementsAre("name", "id"));
    EXPECT_EQ(options.targetFileSize, 128 << 20);
    EXPECT_TRUE(options.restoreBuckets);
  }
  {
    // Writes to primary-key tables restore buckets unless they overwrite,
    // whatever 'write-only' says.
    const auto handle = makeHandle(primaryKeyTableArgs({
        {"merge-engine", "First-Row"},
        {"rowkind.field", "kind"},
        {"ignore-update-before", "true"},
        {"data-file.thin-mode", "true"},
        {"write-buffer-size", "64 mb"},
        {"target-file-size", "1 mb"},
        {"write-only", "true"},
    }));
    const auto& options = handle->writeOptions();
    const auto& primaryKeyOptions = options.primaryKeyOptions.value();
    EXPECT_EQ(
        primaryKeyOptions.mergeOptions.mergeEngine,
        PaimonMergeEngine::kFirstRow);
    EXPECT_EQ(primaryKeyOptions.rowKindField, "kind");
    EXPECT_TRUE(primaryKeyOptions.ignoreUpdateBefore);
    EXPECT_TRUE(primaryKeyOptions.thinMode);
    EXPECT_EQ(primaryKeyOptions.writeBufferSize, 64 << 20);
    EXPECT_EQ(options.targetFileSize, 1 << 20);
    EXPECT_TRUE(options.restoreBuckets);

    auto args = primaryKeyTableArgs({{"write-only", "true"}});
    args.overwrite = true;
    args.restore = nullptr;
    EXPECT_FALSE(makeHandle(args)->writeOptions().restoreBuckets);
  }
}

// Writes do not compact, so they leave the compaction of primary-key tables
// that need it to a dedicated job, which 'write-only' asks for.
TEST_F(PaimonInsertTableHandleTest, primaryKeyNeedsCompaction) {
  struct TestParam {
    std::unordered_map<std::string, std::string> options;
    // Option that the error names.
    std::string option;

    std::string debugString() const {
      return option;
    }
  };
  const std::vector<TestParam> testSettings = {
      {{{"deletion-vectors.enabled", "true"}},
       "'deletion-vectors.enabled' = true"},
      {{{"merge-engine", "First-Row"}}, "'merge-engine' = first-row"},
      {{{"changelog-producer", "Lookup"}}, "'changelog-producer' = lookup"},
      {{{"changelog-producer", "full-compaction"}},
       "'changelog-producer' = full-compaction"},
      {{{"force-lookup", "true"}}, "'force-lookup' = true"},
  };
  // Writes to fixed buckets restore them.
  const auto restoresBuckets = [&](const auto& options) {
    return makeHandle(primaryKeyTableArgs(options))
        ->writeOptions()
        .restoreBuckets;
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    const auto error = fmt::format(
        "Paimon writes do not compact, so table option 'write-only' must be "
        "true for a primary-key table with: {}",
        testData.option);
    auto options = testData.options;
    VELOX_ASSERT_THROW(makeHandle(primaryKeyTableArgs(options)), error);
    // 'write-only' overrides its fallback name 'write.compaction-skip'.
    options["write-only"] = "false";
    options["write.compaction-skip"] = "true";
    VELOX_ASSERT_THROW(makeHandle(primaryKeyTableArgs(options)), error);
    options.erase("write-only");
    EXPECT_TRUE(restoresBuckets(options));
    options.erase("write.compaction-skip");
    options["write-only"] = "true";
    EXPECT_TRUE(restoresBuckets(options));
  }
}

TEST_F(PaimonInsertTableHandleTest, primaryKeyCompaction) {
  using Compaction =
      PaimonInsertTableHandle::WriteOptions::PrimaryKeyOptions::Compaction;
  const auto compaction =
      [&](std::unordered_map<std::string, std::string> options) {
        return makeHandle(primaryKeyTableArgs(std::move(options)))
            ->writeOptions()
            .primaryKeyOptions->compaction;
      };
  EXPECT_EQ(compaction({}), Compaction{});
  // The number of levels is one more than the trigger unless set.
  EXPECT_EQ(
      compaction({{"num-sorted-run.compaction-trigger", "3"}}),
      (Compaction{.numSortedRunCompactionTrigger = 3, .numLevels = 4}));
  EXPECT_EQ(
      compaction({{"num-sorted-run.compaction-trigger", "2147483647"}})
          .numLevels,
      std::numeric_limits<int32_t>::max());
  EXPECT_EQ(
      compaction({
          {"num-sorted-run.compaction-trigger", "3"},
          {"num-levels", "10"},
          {"compaction.max-size-amplification-percent", "300"},
          {"compaction.size-ratio", "5"},
          {"compaction.force-up-level-0", "true"},
          {"compaction.offpeak.start.hour", "22"},
          {"compaction.offpeak.end.hour", "6"},
          {"compaction.offpeak-ratio", "20"},
          {"compaction.optimization-interval", "30 min"},
          {"compaction.total-size-threshold", "1 gb"},
          {"compaction.incremental-size-threshold", "64 mb"},
          {"compaction.force-rewrite-all-files", "true"},
      }),
      (Compaction{
          .numSortedRunCompactionTrigger = 3,
          .numLevels = 10,
          .maxSizeAmplificationPercent = 300,
          .sizeRatio = 5,
          .forceUpLevel0 = true,
          .offPeakStartHour = 22,
          .offPeakEndHour = 6,
          .offPeakRatio = 20,
          .optimizationIntervalMs = 1'800'000,
          .totalSizeThreshold = int64_t{1} << 30,
          .incrementalSizeThreshold = 64 << 20,
          .forceRewriteAllFiles = true,
      }));
  VELOX_ASSERT_THROW(
      compaction({{"num-levels", "two"}}),
      "Paimon table option must be an integer: num-levels");
  VELOX_ASSERT_THROW(
      compaction({{"compaction.optimization-interval", "1 week"}}),
      "Paimon table option must be a duration: "
      "compaction.optimization-interval");
  VELOX_ASSERT_THROW(
      compaction({{"compaction.total-size-threshold", "1 pb"}}),
      "Paimon table option must be a memory size: "
      "compaction.total-size-threshold");
}

TEST_F(PaimonInsertTableHandleTest, primaryKeyStatsModes) {
  using ColumnStatsMode =
      PaimonInsertTableHandle::WriteOptions::ColumnStatsMode;
  using Kind = ColumnStatsMode::Kind;
  struct TestParam {
    std::unordered_map<std::string, std::string> options;
    std::vector<ColumnStatsMode> keyStatsModes;
    std::vector<ColumnStatsMode> statsModes;

    std::string debugString() const {
      return fmt::format("options {}", fmt::join(options, ", "));
    }
  };
  const ColumnStatsMode none{.kind = Kind::kNone};
  const ColumnStatsMode counts{.kind = Kind::kCounts};
  const ColumnStatsMode truncate{.kind = Kind::kTruncate, .truncateLength = 16};
  const ColumnStatsMode truncate128{
      .kind = Kind::kTruncate, .truncateLength = 128};
  const ColumnStatsMode full{.kind = Kind::kFull};
  // The data files have the columns _KEY_name, _KEY_id unless thin mode,
  // _SEQUENCE_NUMBER, _VALUE_KIND, id, dt, name, kind and price.
  const std::vector<TestParam> testSettings = {
      // The _KEY_, _SEQUENCE_NUMBER and _VALUE_KIND columns take
      // 'truncate(128)', and with thin mode so do the key columns of the
      // table, without counting them towards
      // 'metadata.stats-keep-first-n-columns'.
      {{},
       {truncate128, truncate128},
       std::vector<ColumnStatsMode>(5, truncate)},
      {{{"data-file.thin-mode", "true"}},
       {truncate128, truncate128},
       {truncate128, truncate, truncate128, truncate, truncate}},
      {{{"metadata.stats-mode", "full"},
        {"metadata.stats-keep-first-n-columns", "2"}},
       {truncate128, truncate128},
       {full, full, none, none, none}},
      {{{"fields._KEY_id.stats-mode", "counts"},
        {"metadata.stats-keep-first-n-columns", "2"}},
       {truncate128, counts},
       {truncate, none, none, none, none}},
      {{{"data-file.thin-mode", "true"}, {"fields.id.stats-mode", "full"}},
       {truncate128, full},
       {full, truncate, truncate128, truncate, truncate}},
      // Nimble files take the same modes.
      {{{"file.format", "nimble"},
        {"metadata.stats-mode", "full"},
        {"metadata.stats-keep-first-n-columns", "2"}},
       {truncate128, truncate128},
       {full, full, none, none, none}},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    const auto handle = makeHandle(primaryKeyTableArgs(testData.options));
    const auto& options = handle->writeOptions();
    EXPECT_EQ(options.primaryKeyOptions->keyStatsModes, testData.keyStatsModes);
    EXPECT_EQ(options.statsModes, testData.statsModes);
  }
}

TEST_F(PaimonInsertTableHandleTest, invalidPrimaryKeys) {
  struct TestParam {
    HandleArgs args;
    std::string error;

    std::string debugString() const {
      return error;
    }
  };
  // Returns the arguments of primaryKeyTableArgs() with the primary key
  // 'primaryKeys'.
  const auto withPrimaryKeys = [](std::vector<std::string> primaryKeys) {
    auto args = primaryKeyTableArgs({});
    args.primaryKeys = std::move(primaryKeys);
    return args;
  };
  // Returns the arguments of primaryKeyTableArgs() with a column 'name'.
  const auto withColumn = [](const std::string& name) {
    auto args = primaryKeyTableArgs({});
    args.rowType = ROW(
        {{"id", BIGINT()},
         {"dt", VARCHAR()},
         {"name", VARCHAR()},
         {"kind", VARCHAR()},
         {name, DOUBLE()}});
    return args;
  };
  const std::vector<TestParam> testSettings = {
      {withPrimaryKeys({"x"}), "Unknown Paimon primary key: x"},
      {withPrimaryKeys({"id", "id"}), "Duplicate Paimon primary key: id"},
      {{.primaryKeys = {"tags"}, .options = {{"bucket", "2"}}},
       "Paimon primary key must not be an ARRAY, MAP or ROW column: tags"},
      {withPrimaryKeys({"dt"}),
       "Paimon primary keys must not all be partition columns: [dt]"},
      {withColumn("_KEY_price"),
       "Paimon column name must not start with _KEY_: _KEY_price"},
      {withColumn("_SEQUENCE_NUMBER"),
       "Paimon column name must not be a system column name: "
       "_SEQUENCE_NUMBER"},
      {withColumn("rowkind"),
       "Paimon column name must not be a system column name: rowkind"},
      {primaryKeyTableArgs({{"bucket", "-1"}}),
       "Paimon writes to primary-key tables with dynamic buckets are not "
       "supported yet"},
      {primaryKeyTableArgs({{"bucket", "-2"}}),
       "Paimon writes to primary-key tables with postpone buckets are not "
       "supported yet"},
      {primaryKeyTableArgs({{"bucket-key", "kind"}}),
       "Paimon bucket key of a primary-key table must be a primary key: kind"},
      {primaryKeyTableArgs({{"changelog-producer", "Input"}}),
       "Paimon writes do not support the 'changelog-producer' table option "
       "'input' yet"},
      {primaryKeyTableArgs({{"rowkind.field", "x"}}),
       "Paimon table option 'rowkind.field' must name a column: x"},
      {primaryKeyTableArgs({{"rowkind.field", "price"}}),
       "Paimon table option 'rowkind.field' must name a VARCHAR column: price"},
      {primaryKeyTableArgs({{"data-evolution.enabled", "true"}}),
       "Paimon table option 'data-evolution.enabled' must not be true for a "
       "primary-key table"},
      {primaryKeyTableArgs({{"write-buffer-size", "big"}}),
       "Paimon table option must be a memory size: write-buffer-size"},
      {primaryKeyTableArgs({{"ignore-update-before", "1"}}),
       "Paimon table option must be true or false: ignore-update-before"},
      {primaryKeyTableArgs({{"data-file.thin-mode", "yes"}}),
       "Paimon table option must be true or false: data-file.thin-mode"},
      {primaryKeyTableArgs({{"write-only", "yes"}}),
       "Paimon table option must be true or false: write-only"},
      {primaryKeyTableArgs(
           {{"merge-engine", "first-row"}, {"sequence.field", "price"}}),
       "Paimon first-row merge engine does not support sequence.field"},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    VELOX_ASSERT_THROW(makeHandle(testData.args), testData.error);
  }
}

TEST_F(PaimonInsertTableHandleTest, invalidOptions) {
  struct TestParam {
    std::unordered_map<std::string, std::string> options;
    std::string error;

    std::string debugString() const {
      return fmt::format("options {}", fmt::join(options, ", "));
    }
  };
  const std::vector<TestParam> testSettings = {
      {{{"bucket", "0"}},
       "(0 vs. 0) Paimon table option 'bucket' must be -1 or greater than 0"},
      {{{"bucket", "-2"}},
       "(-2 vs. 0) Paimon table option 'bucket' must be -1 or greater than 0"},
      {{{"bucket", "two"}}, "Paimon table option must be an integer: bucket"},
      {{{"bucket-key", "id"}},
       "Paimon table option 'bucket-key' must not be set with 'bucket' = -1"},
      {{{"bucket", "2"}},
       "Paimon append-only table with a fixed number of buckets must set the "
       "'bucket-key' option"},
      {{{"bucket", "2"}, {"bucket-key", "id"}, {"bucket-function.type", "x"}},
       "Unknown Paimon bucket function type: x"},
      {{{"bucket", "2"},
        {"bucket-key", "id"},
        {"bucket-append-ordered", "false"},
        {"write.compaction-skip", "1"}},
       "Paimon table option must be true or false: write.compaction-skip"},
      {{{"file.format", "orc"}},
       "Paimon writes support only Parquet and Nimble files: orc"},
      {{{"file.compression", "none"}},
       "Paimon table option must be a Parquet compression codec: "
       "file.compression"},
      {{{"parquet.compression", "brotli"}},
       "Paimon table option must be a Parquet compression codec: "
       "parquet.compression"},
      {{{"rowkind.field", "kind"}},
       "Paimon writes to append-only tables do not support the "
       "'rowkind.field' table option yet"},
      {{{"data-file.external-paths", "s3://bucket/path"},
        {"data-file.external-paths.strategy", "Round-Robin"}},
       "Paimon writes do not support external data file paths yet"},
      {{{"data-file.path-directory", ""}},
       "Paimon table option 'data-file.path-directory' must not be empty"},
      {{{"target-file-size", "1.5 gb"}},
       "Paimon table option must be a memory size: target-file-size"},
      {{{"partition.legacy-name", "yes"}},
       "Paimon table option must be true or false: partition.legacy-name"},
      {{{"metadata.stats-mode", "min-max"}},
       "Paimon table option must be none, counts, full or truncate(<length>): "
       "metadata.stats-mode"},
      {{{"fields.dt.stats-mode", "truncate(-1)"}},
       "Paimon table option must be none, counts, full or truncate(<length>): "
       "fields.dt.stats-mode"},
      {{{"metadata.stats-mode", "truncate(0)"}},
       "(0 vs. 0) Paimon table option must have a truncate length greater "
       "than 0: metadata.stats-mode"},
      {{{"metadata.stats-mode", "truncate(2147483648)"}},
       "Paimon table option must be an integer: metadata.stats-mode"},
      {{{"metadata.stats-keep-first-n-columns", "two"}},
       "Paimon table option must be an integer: "
       "metadata.stats-keep-first-n-columns"},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    VELOX_ASSERT_THROW(
        makeHandle({.options = testData.options}), testData.error);
  }
}

TEST_F(PaimonInsertTableHandleTest, invalidSchema) {
  VELOX_ASSERT_THROW(
      makeHandle({.tablePath = ""}), "Paimon write must have a table path");
  VELOX_ASSERT_THROW(
      makeHandle({.schemaId = -1}),
      "(-1 vs. 0) Paimon schema ID must not be negative");
  VELOX_ASSERT_THROW(
      makeHandle({.rowType = nullptr}), "Paimon write must have a row type");
  VELOX_ASSERT_THROW(
      makeHandle({.fieldIds = {{0, {}}, {1, {}}, {2, {}}}}),
      "(3 vs. 4) Paimon field IDs must have one tree per field of a row");
  VELOX_ASSERT_THROW(
      makeHandle({.fieldIds = {{0, {}}, {1, {}}, {2, {}}, {0, {{}}}}}),
      "Duplicate Paimon field ID: 0");
  VELOX_ASSERT_THROW(
      makeHandle({.timestampPrecisions = {}}),
      "Paimon TIMESTAMP column must have a precision: ts");
  VELOX_ASSERT_THROW(
      makeHandle({.timestampPrecisions = {{"ts", 10}}}),
      "(10 vs. 9) Precision of a Paimon TIMESTAMP column must be from 0 to 9: "
      "ts");
  VELOX_ASSERT_THROW(
      makeHandle({.timestampPrecisions = {{"ts", -1}}}),
      "(-1 vs. 0) Precision of a Paimon TIMESTAMP column must be from 0 to 9: "
      "ts");
  VELOX_ASSERT_THROW(
      makeHandle({.timestampPrecisions = {{"ts", 3}, {"id", 3}}}),
      "(2 vs. 1) Paimon timestamp precisions must be of TIMESTAMP columns");
  VELOX_ASSERT_THROW(
      makeHandle({.charLengths = {{"x", 4}}}),
      "Paimon CHAR column must be a column: x");
  VELOX_ASSERT_THROW(
      makeHandle({.charLengths = {{"id", 4}}}),
      "Paimon CHAR column must be a VARCHAR column: id");
  VELOX_ASSERT_THROW(
      makeHandle({.charLengths = {{"dt", 0}}}),
      "(0 vs. 0) Length of a Paimon CHAR column must be positive: dt");
  VELOX_ASSERT_THROW(
      makeHandle({.partitionKeys = {"x"}}),
      "Unknown Paimon partition column: x");
  VELOX_ASSERT_THROW(
      makeHandle({.partitionKeys = {"dt", "dt"}}),
      "Duplicate Paimon partition column: dt");
}

// A write takes the schemas of the existing files that its compactions read,
// as table handles take them: none when every file has the current schema, or
// else the current schema and every other schema of a file.
TEST_F(PaimonInsertTableHandleTest, schemas) {
  const HandleArgs args;
  const PaimonTableHandle::Schema current{
      .rowType = args.rowType, .fieldIds = args.fieldIds};
  const PaimonTableHandle::Schema old{
      .rowType = ROW({{"id", INTEGER()}, {"dt", VARCHAR()}}),
      .fieldIds = {{0, {}}, {1, {}}}};
  const auto handle = makeHandle({.schemas = {{1, old}, {3, current}}});
  EXPECT_EQ(handle->schemas().size(), 2);
  EXPECT_EQ(*handle->schemas().at(1).rowType, *old.rowType);
  const auto copy =
      ISerializable::deserialize<PaimonInsertTableHandle>(handle->serialize());
  EXPECT_EQ(copy->serialize(), handle->serialize());
  EXPECT_EQ(copy->schemas().at(1).fieldIds, old.fieldIds);

  EXPECT_THAT(makeHandle({})->schemas(), testing::IsEmpty());
  EXPECT_FALSE(makeHandle({})->serialize().count("schemas"));
  VELOX_ASSERT_THROW(
      makeHandle({.schemas = {{1, old}}}),
      "Paimon table schemas must include the current schema: 3");
}

TEST_F(PaimonInsertTableHandleTest, serde) {
  {
    const auto handle = makeHandle({
        .charLengths = {{"dt", 10}},
        .options = {{"bucket", "4"}, {"bucket-key", "id"}},
    });
    EXPECT_EQ(
        handle->toString(),
        "PaimonInsertTableHandle[tablePath file:/warehouse/db.db/t, schemaId "
        "3, rowType ROW<id:BIGINT,dt:VARCHAR,ts:TIMESTAMP,tags:ARRAY<VARCHAR>>, "
        "partitionKeys [dt], fileFormat parquet, numBuckets 4, overwrite "
        "false, restore TestWriteRestore[4, 9]]");
    const auto copy = ISerializable::deserialize<PaimonInsertTableHandle>(
        handle->serialize());
    EXPECT_EQ(copy->serialize(), handle->serialize());
    EXPECT_EQ(copy->toString(), handle->toString());
    EXPECT_EQ(copy->fieldIds(), handle->fieldIds());
    EXPECT_EQ(copy->timestampPrecision("ts"), 6);
    EXPECT_EQ(copy->charLength("dt"), 10);
    EXPECT_EQ(copy->options(), handle->options());
    EXPECT_EQ(copy->restore()->toString(), "TestWriteRestore[4, 9]");
  }
  {
    const auto handle = makeHandle({
        .options = {{"file.format", "nimble"}},
        .overwrite = true,
        .restore = nullptr,
    });
    const auto copy = ISerializable::deserialize<PaimonInsertTableHandle>(
        handle->serialize());
    EXPECT_EQ(copy->serialize(), handle->serialize());
    EXPECT_TRUE(copy->overwrite());
    EXPECT_EQ(copy->restore(), nullptr);
    EXPECT_EQ(
        copy->writeOptions().fileFormat, dwio::common::FileFormat::NIMBLE);
  }
}

} // namespace
} // namespace facebook::velox::connector::paimon
