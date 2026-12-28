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
#include <fmt/format.h>
#include <gflags/gflags.h>
#include <filesystem>
#include <fstream>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/file/File.h"
#include "velox/common/testutil/TempFilePath.h"
#include "velox/connectors/hive/HiveConnectorSplit.h"
#include "velox/dwio/common/BufferedInput.h"
#include "velox/dwio/common/FileSink.h"
#include "velox/dwio/parquet/reader/ParquetReader.h"
#include "velox/dwio/parquet/thrift/ParquetThrift.h"
#include "velox/dwio/parquet/writer/Writer.h"
#include "velox/exec/PlanNodeStats.h"
#include "velox/exec/tests/utils/AssertQueryBuilder.h"
#include "velox/exec/tests/utils/HiveConnectorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/experimental/wave/dwio/parquet/ParquetDeviceRowGroup.h"
#include "velox/experimental/wave/dwio/parquet/ParquetSplitReader.h"
#include "velox/experimental/wave/exec/ToWave.h"
#include "velox/experimental/wave/exec/WaveHiveDataSource.h"
#include "velox/experimental/wave/exec/tests/utils/FileFormat.h"
#include "velox/experimental/wave/exec/tests/utils/ReadRecorder.h"

DECLARE_bool(wave_parquet_device_pages);
DECLARE_double(wave_parquet_compact_fraction);
DECLARE_int32(wave_max_reader_batch_rows);
DECLARE_int32(wave_reader_rows_per_tb);

using namespace facebook::velox;
using namespace facebook::velox::exec::test;

namespace {

// Options of the Parquet writer that change the pages of a file.
struct WriteConfig {
  bool dictionary{true};
  int64_t pageSize{1 << 20};
  common::CompressionKind compression{common::CompressionKind_NONE};
  bool dataPageV2{false};
  // A small limit makes the writer fall back from dictionary to PLAIN pages
  // within a column chunk.
  std::optional<int64_t> dictionaryPageSizeLimit;
  // The encoding of values that are not dictionary encoded. The writer
  // supports RLE only for BOOLEAN values.
  parquet::arrow::Encoding::type encoding{parquet::arrow::Encoding::kPlain};
  // Encodings of columns instead of 'encoding'.
  std::unordered_map<std::string, parquet::arrow::Encoding::type>
      columnEncodings;
  std::optional<TimestampPrecision> timestampUnit;
  bool int96Timestamps{false};
  // Writes all decimals as FIXED_LEN_BYTE_ARRAY instead of short decimals as
  // INT32 or INT64.
  bool decimalsAsFixedLenByteArray{false};

  std::string toString() const {
    return fmt::format(
        "dictionary {} page size {} compression {} v2 {} dictionary limit {} "
        "encoding {} timestamp unit {} int96 {} decimals as FLBA {}",
        dictionary,
        pageSize,
        common::compressionKindToString(compression),
        dataPageV2,
        dictionaryPageSizeLimit.value_or(0),
        static_cast<int32_t>(encoding),
        timestampUnit.has_value() ? static_cast<int32_t>(*timestampUnit) : -1,
        int96Timestamps,
        decimalsAsFixedLenByteArray);
  }
};

class ParquetScanTest : public HiveConnectorTestBase {
 protected:
  void SetUp() override {
    HiveConnectorTestBase::SetUp();
    if (int device; cudaGetDevice(&device) != cudaSuccess) {
      GTEST_SKIP() << "No CUDA detected, skipping all tests";
    }
    dwio::common::LocalFileSink::registerFactory();
    wave::registerWave();
    wave::WaveHiveDataSource::registerConnector();
    wave::ParquetSplitReader::registerFactory();
    FLAGS_wave_max_reader_batch_rows = 5'000;
    FLAGS_wave_reader_rows_per_tb = 1'024;
  }

  void TearDown() override {
    vectors_.clear();
    HiveConnectorTestBase::TearDown();
  }

  // Writes 'vectors' to a Parquet file with 'config'. A row group has
  // 'vectorsPerRowGroup' vectors.
  std::shared_ptr<connector::ConnectorSplit> writeFile(
      const std::vector<RowVectorPtr>& vectors,
      const WriteConfig& config,
      int32_t vectorsPerRowGroup) {
    auto file = common::testutil::TempFilePath::create();
    dwio::common::WriterOptions options;
    options.memoryPool = rootPool_.get();
    options.compressionKind = config.compression;
    // The device path rejects codecs that the device does not decompress.
    // When the tests run with --wave_parquet_device_pages, the files of these
    // codecs are written with zstd, so that the tests cover the device path.
    if (remapHostCodecs_ && FLAGS_wave_parquet_device_pages &&
        config.compression != common::CompressionKind_NONE &&
        config.compression != common::CompressionKind_ZSTD) {
      options.compressionKind = common::CompressionKind_ZSTD;
    }
    options.flushPolicyFactory = []() {
      return std::make_unique<parquet::LambdaFlushPolicy>(
          parquet::DefaultFlushPolicy::kDefaultRowsInGroup,
          parquet::DefaultFlushPolicy::kDefaultBytesInRowGroup,
          []() { return false; });
    };
    auto parquetOptions = std::make_shared<parquet::ParquetWriterOptions>();
    parquetOptions->enableDictionary = config.dictionary;
    parquetOptions->dataPageSize = config.pageSize;
    parquetOptions->useParquetDataPageV2 = config.dataPageV2;
    parquetOptions->dictionaryPageSizeLimit = config.dictionaryPageSizeLimit;
    parquetOptions->encoding = config.encoding;
    parquetOptions->columnEncodingsMap = config.columnEncodings;
    parquetOptions->parquetWriteTimestampUnit = config.timestampUnit;
    parquetOptions->enableStoreDecimalAsInteger =
        !config.decimalsAsFixedLenByteArray;
    parquetOptions->writeInt96AsTimestamp = config.int96Timestamps;
    options.formatSpecificOptions = parquetOptions;
    // The sink creates the file.
    std::filesystem::remove(file->getPath());
    auto sink = dwio::common::FileSink::create(
        fmt::format("file:{}", file->getPath()), {.pool = rootPool_.get()});
    parquet::Writer writer(
        std::move(sink), options, asRowType(vectors[0]->type()));
    for (auto i = 0; i < vectors.size(); ++i) {
      writer.write(vectors[i]);
      if ((i + 1) % vectorsPerRowGroup == 0) {
        writer.flush();
      }
    }
    writer.close();
    files_.push_back(file);
    return connector::hive::HiveConnectorSplitBuilder(file->getPath())
        .connectorId(kHiveConnectorId)
        .fileFormat(dwio::common::FileFormat::PARQUET)
        .build();
  }

  // Makes 'numVectors' vectors of 'vectorSize' rows with a column of each
  // supported scalar type. All but 'rn' have nulls. 'str' and 'b' have few
  // distinct values, so the writer makes dictionaries. 'flag' has runs, so
  // RLE BOOLEAN values have both RLE and bit-packed runs.
  std::vector<RowVectorPtr> makeScalarVectors(
      int32_t numVectors,
      int32_t vectorSize) {
    std::vector<RowVectorPtr> vectors;
    int64_t row = 0;
    for (auto i = 0; i < numVectors; ++i) {
      const int64_t first = row;
      auto nullEvery = [first](int32_t n) {
        return [first, n](auto j) { return (first + j) % n == 0; };
      };
      vectors.push_back(makeRowVector(
          {"t", "s", "i", "b", "r", "d", "str", "dt", "flag", "rn"},
          {
              makeFlatVector<int8_t>(
                  vectorSize,
                  [&](auto j) { return (first + j) % 200 - 100; },
                  nullEvery(11)),
              makeFlatVector<int16_t>(
                  vectorSize,
                  [&](auto j) { return (first + j) * 3 % 30'000 - 15'000; },
                  nullEvery(13)),
              makeFlatVector<int32_t>(
                  vectorSize,
                  [&](auto j) { return (first + j) * 31 - 1'000'000; },
                  nullEvery(7)),
              makeFlatVector<int64_t>(
                  vectorSize,
                  [&](auto j) { return ((first + j) % 97) * 1'000'000'007LL; },
                  nullEvery(5)),
              makeFlatVector<float>(
                  vectorSize,
                  [&](auto j) { return (first + j) * 0.25f; },
                  nullEvery(17)),
              makeFlatVector<double>(
                  vectorSize,
                  [&](auto j) { return (first + j) * 1.5; },
                  nullEvery(19)),
              makeFlatVector<std::string>(
                  vectorSize,
                  [&](auto j) {
                    const auto key = (first + j) % 300;
                    return fmt::format(
                        "s{}{}", key, std::string(key % 40, 'x'));
                  },
                  nullEvery(9)),
              makeFlatVector<int32_t>(
                  vectorSize,
                  [&](auto j) { return 18'000 + (first + j) % 1'000; },
                  nullEvery(23),
                  DATE()),
              makeFlatVector<bool>(
                  vectorSize,
                  [&](auto j) {
                    const auto n = first + j;
                    return n % 1'000 < 300 ? n % 3 == 0 : (n / 50) % 2 == 0;
                  },
                  nullEvery(29)),
              makeFlatVector<int64_t>(
                  vectorSize, [&](auto j) { return first + j; }),
          }));
      row += vectorSize;
    }
    return vectors;
  }

  // Runs 'plan' on 'split' and compares the result with 'sql'. Returns the
  // number of column chunks whose values were decoded.
  int64_t assertQuery(
      const core::PlanNodePtr& plan,
      const std::shared_ptr<connector::ConnectorSplit>& split,
      const std::string& sql) {
    const auto before = wave::ParquetSplitReader::numDeviceChunks();
    AssertQueryBuilder(plan, duckDbQueryRunner_)
        .split(wave::test::copySplit(split))
        .assertResults(sql);
    return wave::ParquetSplitReader::numDeviceChunks() - before;
  }

  // Makes 3 vectors of 2'000 rows of a struct with a nullable BIGINT and a
  // VARCHAR, a nullable array of DOUBLE, an array of arrays and a row number.
  std::vector<RowVectorPtr> makeStructAndArrayVectors() {
    std::vector<RowVectorPtr> vectors;
    constexpr int32_t kVectorSize = 2'000;
    for (auto i = 0; i < 3; ++i) {
      const int64_t first = i * kVectorSize;
      auto innerArrays = makeArrayVector<int32_t>(
          kVectorSize * 2,
          [&](auto k) { return (first + k) % 3; },
          [&](auto e) { return static_cast<int32_t>(e); },
          [&](auto k) { return k % 5 == 0; });
      vectors.push_back(makeRowVector(
          {"st", "arr", "aarr", "rn"},
          {makeRowVector(
               {"a", "b"},
               {makeFlatVector<int64_t>(
                    kVectorSize,
                    [&](auto j) { return first + j; },
                    [&](auto j) { return (first + j) % 3 == 0; }),
                makeFlatVector<std::string>(
                    kVectorSize,
                    [&](auto j) {
                      return fmt::format("b{}", (first + j) % 7);
                    })},
               [&](auto j) { return (first + j) % 5 == 0; }),
           makeArrayVector<double>(
               kVectorSize,
               [&](auto j) { return (first + j) % 4; },
               [&](auto e) { return e * 0.5; },
               [&](auto j) { return (first + j) % 6 == 0; }),
           makeArrayVector(
               [&]() {
                 std::vector<vector_size_t> offsets(kVectorSize);
                 for (auto j = 0; j < kVectorSize; ++j) {
                   offsets[j] = 2 * j;
                 }
                 return offsets;
               }(),
               innerArrays,
               {3, 17}),
           makeFlatVector<int64_t>(
               kVectorSize, [&](auto j) { return first + j; })}));
    }
    return vectors;
  }
  // Makes 3 vectors of 40 BIGINT columns.
  std::vector<RowVectorPtr> makeWideVectors() {
    constexpr int32_t kVectorSize = 2'500;
    std::vector<RowVectorPtr> vectors;
    for (auto i = 0; i < 3; ++i) {
      std::vector<std::string> names;
      std::vector<VectorPtr> columns;
      for (auto column = 0; column < 40; ++column) {
        names.push_back(fmt::format("c{}", column));
        columns.push_back(makeFlatVector<int64_t>(kVectorSize, [&](auto j) {
          return static_cast<int64_t>(
              folly::hasher<int64_t>()((i * kVectorSize + j) * 40 + column));
        }));
      }
      vectors.push_back(makeRowVector(names, columns));
    }
    return vectors;
  }

  // Scans some columns of 'split', a file of makeWideVectors() with 3 stripes,
  // without a cache and checks the results and the reads of the file: columns
  // that are next to each other share a read and the columns between those that
  // are far apart are not read.
  void expectCoalescedReads(
      const std::shared_ptr<connector::ConnectorSplit>& split) {
    constexpr int32_t kMaxGap = 4'096;
    const auto type = ROW({"c0", "c1", "c10", "c20", "c39"}, BIGINT());
    wave::test::ReadRecorder recorder;
    core::PlanNodeId scanId;
    auto plan = PlanBuilder(pool_.get())
                    .tableScan(type)
                    .capturePlanNodeId(scanId)
                    .planNode();
    auto task =
        AssertQueryBuilder(plan, duckDbQueryRunner_)
            .queryCtx(
                core::QueryCtx::create(
                    executor_.get(), core::QueryConfig({}), {}, nullptr))
            .connectorSessionProperty(
                kHiveConnectorId,
                connector::hive::HiveConfig::kMaxCoalescedDistanceSession,
                fmt::format("{}B", kMaxGap))
            .split(split)
            .assertResults("SELECT c0, c1, c10, c20, c39 FROM tmp");
    auto reads = recorder.reads();
    // The read to the end of the file is for the footer.
    std::erase_if(reads, [&](const auto& read) {
      return read.end() == files_.back()->fileSize();
    });
    ASSERT_EQ(reads.size(), 3 * 4);
    int64_t streamBytes = 0;
    int64_t gapBytes = 0;
    for (const auto& read : reads) {
      streamBytes += read.streamBytes;
      gapBytes += read.gapBytes;
      EXPECT_LT(read.maxGap, kMaxGap);
    }
    const auto span =
        static_cast<int64_t>(reads.back().end() - reads.front().offset);
    EXPECT_LT(streamBytes + gapBytes, span / 4);
    const auto planStats = exec::toPlanStats(task->taskStats());
    const auto rawInputBytes = planStats.at(scanId).rawInputBytes;
    EXPECT_GE(rawInputBytes, streamBytes);
    LOG(INFO) << "raw input " << rawInputBytes << " streams " << streamBytes
              << " gaps " << gapBytes << " span " << span;
  }

  std::vector<RowVectorPtr> vectors_;
  std::vector<std::shared_ptr<common::testutil::TempFilePath>> files_;
  // See writeFile().
  bool remapHostCodecs_{true};
};

// Reads all scalar types over the writer options that change the pages:
// PLAIN and dictionary pages, many small pages, dictionary pages followed by
// PLAIN pages in one column chunk, compression and v2 pages.
TEST_F(ParquetScanTest, scalars) {
  vectors_ = makeScalarVectors(8, 2'500);
  createDuckDbTable(vectors_);
  const auto type = asRowType(vectors_[0]->type());
  const std::vector<WriteConfig> configs = {
      {},
      {.dictionary = false, .pageSize = 4'096},
      {.pageSize = 4'096, .dictionaryPageSizeLimit = 2'048},
      {.compression = common::CompressionKind_SNAPPY},
      {.dictionary = false,
       .pageSize = 8'192,
       .compression = common::CompressionKind_ZSTD,
       .dataPageV2 = true},
      {.pageSize = 4'096,
       .compression = common::CompressionKind_GZIP,
       .dataPageV2 = true,
       .dictionaryPageSizeLimit = 2'048},
  };
  for (const auto& config : configs) {
    SCOPED_TRACE(config.toString());
    auto split = writeFile(vectors_, config, 3);
    // All 10 columns of 3 row groups are decoded on the device.
    EXPECT_EQ(
        assertQuery(
            PlanBuilder(pool_.get()).tableScan(type).planNode(),
            split,
            "SELECT * FROM tmp"),
        10 * 3);
  }
}

// Reads BOOLEAN values in the RLE / bit-packed hybrid encoding. Runs of
// equal values become RLE runs, alternating values bit-packed runs.
TEST_F(ParquetScanTest, rleBooleans) {
  constexpr int32_t kVectorSize = 3'000;
  for (auto i = 0; i < 4; ++i) {
    const int64_t first = i * kVectorSize;
    auto flags = [&](int32_t runLength, int32_t nullEvery) {
      return makeFlatVector<bool>(
          kVectorSize,
          [&, runLength](auto j) {
            const auto n = first + j;
            return n % 1'000 < 400 ? n % 3 == 0 : (n / runLength) % 2 == 0;
          },
          [&, nullEvery](auto j) {
            return nullEvery > 0 && (first + j) % nullEvery == 0;
          });
    };
    vectors_.push_back(makeRowVector(
        {"a", "b", "c"}, {flags(50, 0), flags(70, 13), flags(9, 0)}));
  }
  createDuckDbTable(vectors_);
  const auto type = asRowType(vectors_[0]->type());
  for (const auto& config :
       {WriteConfig{
            .dictionary = false,
            .pageSize = 1'024,
            .encoding = parquet::arrow::Encoding::kRle},
        WriteConfig{
            .dictionary = false,
            .compression = common::CompressionKind_SNAPPY,
            .dataPageV2 = true,
            .encoding = parquet::arrow::Encoding::kRle}}) {
    SCOPED_TRACE(config.toString());
    auto split = writeFile(vectors_, config, 2);
    EXPECT_EQ(
        assertQuery(
            PlanBuilder(pool_.get()).tableScan(type).planNode(),
            split,
            "SELECT * FROM tmp"),
        3 * 2);
    assertQuery(
        PlanBuilder(pool_.get()).tableScan(type, {"b = true"}).planNode(),
        split,
        "SELECT * FROM tmp WHERE b = true");
  }
}

// Reads DELTA_BINARY_PACKED integers, DELTA_LENGTH_BYTE_ARRAY strings and
// BYTE_STREAM_SPLIT floating point values.
TEST_F(ParquetScanTest, deltaAndByteStreamSplit) {
  vectors_ = makeScalarVectors(6, 2'500);
  createDuckDbTable(vectors_);
  const auto type = asRowType(vectors_[0]->type());
  const std::unordered_map<std::string, parquet::arrow::Encoding::type>
      encodings = {
          {"t", parquet::arrow::Encoding::kDeltaBinaryPacked},
          {"s", parquet::arrow::Encoding::kDeltaBinaryPacked},
          {"i", parquet::arrow::Encoding::kDeltaBinaryPacked},
          {"b", parquet::arrow::Encoding::kDeltaBinaryPacked},
          {"dt", parquet::arrow::Encoding::kDeltaBinaryPacked},
          {"rn", parquet::arrow::Encoding::kDeltaBinaryPacked},
          {"str", parquet::arrow::Encoding::kDeltaLengthByteArray},
          {"r", parquet::arrow::Encoding::kByteStreamSplit},
          {"d", parquet::arrow::Encoding::kByteStreamSplit},
      };
  for (const auto& config :
       {WriteConfig{
            .dictionary = false,
            .pageSize = 4'096,
            .columnEncodings = encodings},
        WriteConfig{
            .dictionary = false,
            .compression = common::CompressionKind_ZSTD,
            .dataPageV2 = true,
            .columnEncodings = encodings}}) {
    SCOPED_TRACE(config.toString());
    auto split = writeFile(vectors_, config, 3);
    // All 10 columns of 2 row groups are decoded on the device.
    EXPECT_EQ(
        assertQuery(
            PlanBuilder(pool_.get()).tableScan(type).planNode(),
            split,
            "SELECT * FROM tmp"),
        10 * 2);
    assertQuery(
        PlanBuilder(pool_.get())
            .tableScan(
                type, {"i > 100", "d < 20000.0", "str >= 's2'", "t < 50"})
            .planNode(),
        split,
        "SELECT * FROM tmp WHERE i > 100 AND d < 20000.0 AND str >= 's2' "
        "AND t < 50");
  }
}

// Reads short decimals, which the writer stores as INT32 or INT64.
TEST_F(ParquetScanTest, shortDecimals) {
  constexpr int32_t kVectorSize = 3'000;
  for (auto i = 0; i < 3; ++i) {
    const int64_t first = i * kVectorSize;
    vectors_.push_back(makeRowVector(
        {"d32", "d64", "rn"},
        {makeFlatVector<int64_t>(
             kVectorSize,
             [&](auto j) { return ((first + j) % 1'000 - 500) * 37; },
             [&](auto j) { return (first + j) % 11 == 0; },
             DECIMAL(9, 2)),
         makeFlatVector<int64_t>(
             kVectorSize,
             [&](auto j) { return (first + j - 4'000) * 1'000'000'007LL; },
             [&](auto j) { return (first + j) % 13 == 0; },
             DECIMAL(18, 4)),
         makeFlatVector<int64_t>(
             kVectorSize, [&](auto j) { return first + j; })}));
  }
  createDuckDbTable(vectors_);
  const auto type = asRowType(vectors_[0]->type());
  for (const auto& config :
       {WriteConfig{},
        WriteConfig{.dictionary = false, .pageSize = 4'096},
        WriteConfig{
            .dictionary = false,
            .dataPageV2 = true,
            .columnEncodings = {
                {"d32", parquet::arrow::Encoding::kDeltaBinaryPacked},
                {"d64", parquet::arrow::Encoding::kDeltaBinaryPacked}}}}) {
    SCOPED_TRACE(config.toString());
    auto split = writeFile(vectors_, config, 3);
    EXPECT_EQ(
        assertQuery(
            PlanBuilder(pool_.get()).tableScan(type).planNode(),
            split,
            "SELECT * FROM tmp"),
        3);
    // Filters on short decimals test their unscaled values.
    PushdownConfig pushdown;
    pushdown.subfieldFiltersMap[common::Subfield("d32")] =
        std::make_shared<common::BigintRange>(
            std::numeric_limits<int64_t>::min(), -5'001, false);
    pushdown.subfieldFiltersMap[common::Subfield("d64")] =
        std::make_shared<common::BigintRange>(
            0, std::numeric_limits<int64_t>::max(), false);
    assertQuery(
        PlanBuilder(pool_.get())
            .tableScanWithPushDown(type, pushdown)
            .planNode(),
        split,
        "SELECT * FROM tmp WHERE d32 < -50.00 AND d64 >= 0");
  }
}

// Reads decimals stored as FIXED_LEN_BYTE_ARRAY: long decimals and, if the
// writer does not store them as integers, short decimals. They are read only
// with decoding on the device.
TEST_F(ParquetScanTest, fixedLenByteArrayDecimals) {
  constexpr int32_t kVectorSize = 3'000;
  for (auto i = 0; i < 3; ++i) {
    const int64_t first = i * kVectorSize;
    vectors_.push_back(makeRowVector(
        {"d64", "d128", "d38", "rn"},
        {makeFlatVector<int64_t>(
             kVectorSize,
             [&](auto j) { return (first + j - 4'000) * 1'000'000'007LL; },
             [&](auto j) { return (first + j) % 13 == 0; },
             DECIMAL(18, 4)),
         makeFlatVector<int128_t>(
             kVectorSize,
             [&](auto j) {
               return static_cast<int128_t>(first + j - 4'000) *
                   1'000'000'000'000'000'007LL * 1'000;
             },
             [&](auto j) { return (first + j) % 7 == 0; },
             DECIMAL(30, 2)),
         makeFlatVector<int128_t>(
             kVectorSize,
             [&](auto j) {
               return (static_cast<int128_t>((first + j) % 100 - 50) << 100) +
                   j;
             },
             nullptr,
             DECIMAL(38, 0)),
         makeFlatVector<int64_t>(
             kVectorSize, [&](auto j) { return first + j; })}));
  }
  createDuckDbTable(vectors_);
  const auto type = asRowType(vectors_[0]->type());
  for (const auto& config :
       {WriteConfig{},
        WriteConfig{.dictionary = false, .pageSize = 4'096},
        WriteConfig{.decimalsAsFixedLenByteArray = true}}) {
    SCOPED_TRACE(config.toString());
    auto split = writeFile(vectors_, config, 3);
    const auto before = wave::ParquetSplitReader::numDeviceChunks();
    AssertQueryBuilder(
        PlanBuilder(pool_.get()).tableScan(type).planNode(), duckDbQueryRunner_)
        .split(wave::test::copySplit(split))
        .assertResults("SELECT * FROM tmp");
    EXPECT_EQ(wave::ParquetSplitReader::numDeviceChunks() - before, 4);
    // Filters on long decimals test their unscaled values.
    PushdownConfig pushdown;
    pushdown.subfieldFiltersMap[common::Subfield("d128")] =
        std::make_shared<common::HugeintRange>(
            0, std::numeric_limits<int128_t>::max(), false);
    pushdown.subfieldFiltersMap[common::Subfield("d38")] =
        std::make_shared<common::HugeintRange>(
            -(static_cast<int128_t>(20) << 100),
            static_cast<int128_t>(10) << 100,
            false);
    AssertQueryBuilder(
        PlanBuilder(pool_.get())
            .tableScanWithPushDown(type, pushdown)
            .planNode(),
        duckDbQueryRunner_)
        .split(wave::test::copySplit(split))
        .assertResults(
            "SELECT * FROM tmp WHERE d128 >= 0 AND d38 BETWEEN "
            "-25353012004564588029934064107520 AND "
            "12676506002282294014967032053760");
  }
}

TEST_F(ParquetScanTest, filtersAndProjections) {
  vectors_ = makeScalarVectors(8, 2'500);
  createDuckDbTable(vectors_);
  const auto type = asRowType(vectors_[0]->type());
  for (const auto& config :
       {WriteConfig{},
        WriteConfig{
            .dictionary = false,
            .pageSize = 4'096,
            .compression = common::CompressionKind_ZSTD},
        WriteConfig{
            .compression = common::CompressionKind_SNAPPY, .dataPageV2 = true},
        WriteConfig{.pageSize = 4'096, .dictionaryPageSizeLimit = 2'048}}) {
    SCOPED_TRACE(config.toString());
    auto split = writeFile(vectors_, config, 2);
    assertQuery(
        PlanBuilder(pool_.get())
            .tableScan(type, {"i > 100", "d < 20000.0"})
            .planNode(),
        split,
        "SELECT * FROM tmp WHERE i > 100 AND d < 20000.0");
    assertQuery(
        PlanBuilder(pool_.get())
            .tableScan(type, {"str = 's7xxxxxxx'", "b is not null"})
            .planNode(),
        split,
        "SELECT * FROM tmp WHERE str = 's7xxxxxxx' AND b IS NOT NULL");
    assertQuery(
        PlanBuilder(pool_.get())
            .tableScan(type, {"flag = false", "t < 0"})
            .planNode(),
        split,
        "SELECT * FROM tmp WHERE flag = false AND t < 0");
    assertQuery(
        PlanBuilder(pool_.get())
            .tableScan(
                ROW({{"rn", BIGINT()}, {"str", VARCHAR()}}),
                {"b between 10000000000 and 50000000000"},
                "",
                type)
            .planNode(),
        split,
        "SELECT rn, str FROM tmp WHERE b BETWEEN 10000000000 AND 50000000000");
  }
}

// Structs with nulls at two levels, arrays with null and empty arrays and
// null elements, arrays of arrays, arrays of structs and maps.
TEST_F(ParquetScanTest, nested) {
  constexpr int32_t kVectorSize = 2'000;
  int64_t row = 0;
  for (auto i = 0; i < 6; ++i) {
    const int64_t first = row;
    auto bigints = [this, first](int64_t scale, int32_t nullEvery) {
      return [this, first, scale, nullEvery](vector_size_t n) {
        return makeFlatVector<int64_t>(
            n,
            [&](auto k) { return (first + k) * scale; },
            [&](auto k) { return (first + k) % nullEvery == 0; });
      };
    };
    auto inner = makeRowVector(
        {"x", "y"},
        {bigints(3, 7)(kVectorSize),
         makeFlatVector<std::string>(
             kVectorSize,
             [&](auto j) { return fmt::format("y{}", (first + j) % 50); },
             [&](auto j) { return (first + j) % 6 == 0; })},
        [&](auto j) { return (first + j) % 10 == 0; });
    auto isOuterNull = [&](auto j) { return (first + j) % 8 == 0; };
    auto outer = makeRowVector(
        {"a", "sub"}, {bigints(5, 11)(kVectorSize), inner}, isOuterNull);
    auto rowNumbers =
        makeFlatVector<int64_t>(kVectorSize, [&](auto j) { return first + j; });
    auto arrays = makeArrayVector<int64_t>(
        kVectorSize,
        [&](auto j) { return (first + j) % 5; },
        [&](auto k) { return first * 10 + k; },
        [&](auto j) { return (first + j) % 9 == 0; },
        [&](auto k) { return k % 4 == 0; });
    auto stringArrays = makeArrayVector<std::string>(
        kVectorSize,
        [&](auto j) { return (first + j) % 4; },
        [&](auto j, auto k) { return fmt::format("e{}", (j + k) % 30); },
        [&](auto j) { return (first + j) % 7 == 0; });
    auto innerArrays = makeArrayVector<int32_t>(
        kVectorSize * 2,
        [&](auto j) { return j % 3; },
        [&](auto j, auto k) { return static_cast<int32_t>(j * 3 + k); },
        [&](auto j) { return j % 5 == 0; });
    auto arrayOfArrays = makeArrayVector(
        [&]() {
          std::vector<vector_size_t> offsets(kVectorSize);
          for (auto j = 0; j < kVectorSize; ++j) {
            offsets[j] = 2 * j;
          }
          return offsets;
        }(),
        innerArrays,
        {3, 17});
    auto structElements = makeRowVector(
        {"p", "q"},
        {bigints(2, 5)(kVectorSize * 3),
         makeFlatVector<std::string>(
             kVectorSize * 3,
             [&](auto k) { return fmt::format("q{}", k % 9); })},
        [&](auto k) { return k % 11 == 0; });
    auto arrayOfStructs = makeArrayVector(
        [&]() {
          std::vector<vector_size_t> offsets(kVectorSize);
          for (auto j = 0; j < kVectorSize; ++j) {
            offsets[j] = 3 * j;
          }
          return offsets;
        }(),
        structElements,
        {4, 21});
    auto maps = makeMapVector<int32_t, int64_t>(
        kVectorSize,
        [&](auto j) { return (first + j) % 4; },
        [&](auto k) { return static_cast<int32_t>(k % 1'000); },
        [&](auto k) { return k * 7; },
        [&](auto j) { return (first + j) % 6 == 0; },
        [&](auto k) { return k % 5 == 0; });
    // Arrays of structs of arrays: a struct between two arrays.
    auto structArrays = makeArrayVector<int64_t>(
        kVectorSize * 2,
        [&](auto k) { return (first + k) % 4; },
        [&](auto e) { return first * 100 + e; },
        [&](auto k) { return k % 7 == 3; },
        [&](auto e) { return e % 6 == 0; });
    auto structsOfArrays = makeRowVector(
        {"f", "g"},
        {structArrays, bigints(3, 4)(kVectorSize * 2)},
        [&](auto k) { return k % 9 == 4; });
    auto arrayOfStructsOfArrays = makeArrayVector(
        [&]() {
          std::vector<vector_size_t> offsets(kVectorSize);
          for (auto j = 0; j < kVectorSize; ++j) {
            offsets[j] = 2 * j;
          }
          return offsets;
        }(),
        structsOfArrays,
        {5, 6, 40});
    vectors_.push_back(makeRowVector(
        {"st", "arr", "sarr", "aarr", "astr", "m", "asa", "rn"},
        {outer,
         arrays,
         stringArrays,
         arrayOfArrays,
         arrayOfStructs,
         maps,
         arrayOfStructsOfArrays,
         rowNumbers}));
    row += kVectorSize;
  }
  createDuckDbTable(vectors_);
  const auto type = asRowType(vectors_[0]->type());
  for (const auto& config :
       {WriteConfig{},
        WriteConfig{
            .dictionary = false,
            .pageSize = 4'096,
            .compression = common::CompressionKind_SNAPPY,
            .dataPageV2 = true}}) {
    SCOPED_TRACE(config.toString());
    auto split = writeFile(vectors_, config, 2);
    // The leaves of 3 row groups are decoded on the device: 3 of 'st', the
    // elements of 'arr', 'sarr' and 'aarr', 2 of 'astr', the keys and values
    // of 'm', 2 of 'asa' and 'rn'.
    const auto numDeviceChunks = assertQuery(
        PlanBuilder(pool_.get())
            .tableScan(type)
            .project(
                {"st.a",
                 "(st.sub).x",
                 "(st.sub).y",
                 "arr",
                 "sarr",
                 "aarr",
                 "astr",
                 "m",
                 "asa",
                 "rn"})
            .planNode(),
        split,
        "SELECT st.a, st.sub.x, st.sub.y, arr, sarr, aarr, astr, m, asa, rn "
        "FROM tmp");
    EXPECT_EQ(numDeviceChunks, 13 * 3);
    // Only the inner arrays of 'asa' are read, so the nulls of its structs
    // and outer arrays come from the levels of the inner elements.
    assertQuery(
        PlanBuilder(pool_.get())
            .tableScan(
                ROW(
                    {{"asa", ARRAY(ROW({{"f", ARRAY(BIGINT())}}))},
                     {"rn", BIGINT()}}),
                {},
                "",
                type)
            .planNode(),
        split,
        "SELECT list_transform(asa, x -> CASE WHEN x IS NULL THEN NULL ELSE "
        "struct_pack(f := x.f) END), rn FROM tmp");
    // Only 'st.sub.y' is read, so the nulls of 'st' and 'st.sub' come from
    // its levels.
    for (const auto& [name, where] :
         std::vector<std::pair<std::string, std::string>>{
             {"st", "st IS NULL"}, {"st.sub", "st.sub IS NOT NULL"}}) {
      SCOPED_TRACE(where);
      PushdownConfig pushdown;
      pushdown.subfieldFiltersMap[common::Subfield(name)] = name == "st"
          ? common::FilterPtr(std::make_shared<common::IsNull>())
          : common::FilterPtr(std::make_shared<common::IsNotNull>());
      assertQuery(
          PlanBuilder(pool_.get())
              .tableScanWithPushDown(type, pushdown)
              .project({"(st.sub).y", "rn"})
              .planNode(),
          split,
          fmt::format("SELECT st.sub.y, rn FROM tmp WHERE {}", where));
    }
  }
}

// Reads a whole struct column into a struct result: a struct of a struct of a
// struct, with nulls at each level and in the leaves, alone and after a filter
// that wraps it.
TEST_F(ParquetScanTest, wholeStructs) {
  constexpr int32_t kVectorSize = 3'000;
  for (int64_t first = 0; first < 3 * kVectorSize; first += kVectorSize) {
    auto isNull = [first](int32_t every) {
      return [first, every](auto j) { return (first + j) % every == 0; };
    };
    auto bigints = [&](int64_t scale, int32_t nullEvery) {
      return makeFlatVector<int64_t>(
          kVectorSize,
          [first, scale](auto j) { return (first + j) * scale; },
          isNull(nullEvery));
    };
    auto deepest = makeRowVector({"w"}, {bigints(7, 5)}, isNull(13));
    auto inner = makeRowVector(
        {"x", "y", "z"},
        {bigints(3, 7),
         makeFlatVector<std::string>(
             kVectorSize,
             [first](auto j) { return fmt::format("y{}", (first + j) % 50); },
             isNull(6)),
         deepest},
        isNull(10));
    auto outer =
        makeRowVector({"a", "sub"}, {bigints(5, 11), inner}, isNull(8));
    vectors_.push_back(makeRowVector(
        {"st", "rn"},
        {outer, makeFlatVector<int64_t>(kVectorSize, [first](auto j) {
           return first + j;
         })}));
  }
  createDuckDbTable(vectors_);
  const auto type = asRowType(vectors_[0]->type());
  for (const auto& config :
       {WriteConfig{},
        WriteConfig{
            .dictionary = false,
            .pageSize = 4'096,
            .compression = common::CompressionKind_SNAPPY,
            .dataPageV2 = true}}) {
    SCOPED_TRACE(config.toString());
    auto split = writeFile(vectors_, config, 2);
    assertQuery(
        PlanBuilder(pool_.get()).tableScan(type).planNode(),
        split,
        "SELECT * FROM tmp");
    assertQuery(
        PlanBuilder(pool_.get())
            .tableScan(type)
            .filter("rn % 3 = 0")
            .planNode(),
        split,
        "SELECT * FROM tmp WHERE rn % 3 = 0");
  }
}

// Filters on arrays and maps fail instead of giving wrong results.
TEST_F(ParquetScanTest, arrayFilterNotSupported) {
  vectors_ = {makeRowVector(
      {"arr", "rn"},
      {makeArrayVector<int32_t>(
           1'000,
           [](auto j) { return j % 4; },
           [](auto e) { return static_cast<int32_t>(e); },
           [](auto j) { return j % 6 == 0; }),
       makeFlatVector<int64_t>(1'000, [](auto j) { return j; })})};
  const auto type = asRowType(vectors_[0]->type());
  auto split = writeFile(vectors_, {}, 1);
  for (const auto& projections :
       {std::vector<std::string>{"rn"},
        std::vector<std::string>{"arr", "rn"}}) {
    PushdownConfig pushdown;
    pushdown.subfieldFiltersMap[common::Subfield("arr")] =
        std::make_shared<common::IsNotNull>();
    VELOX_ASSERT_THROW(
        AssertQueryBuilder(PlanBuilder(pool_.get())
                               .tableScanWithPushDown(type, pushdown)
                               .project(projections)
                               .planNode())
            .split(wave::test::copySplit(split))
            .copyResults(pool_.get()),
        "Filters on arrays and maps are not supported in the Wave reader: arr");
  }
}

// Keeps the NaNs of a DOUBLE column that pass a filter in the row groups and
// pages that the statistics would prune. Parquet statistics leave out NaN,
// which is greater than all other values in filters.
TEST_F(ParquetScanTest, nanNotPruned) {
  constexpr int32_t kVectorSize = 2'000;
  // Row groups 0 and 1 have only negative values and NaNs. Row group 2 has
  // NaNs only in its first rows, which are negative.
  auto isNan = [](int64_t row) {
    return row < 4'000 ? row % 10 == 3 : row < 4'100 && row % 10 == 7;
  };
  for (auto i = 0; i < 3; ++i) {
    const int64_t first = i * kVectorSize;
    vectors_.push_back(makeRowVector(
        {"d", "rn"},
        {makeFlatVector<double>(
             kVectorSize,
             [&](auto j) {
               const int64_t row = first + j;
               return isNan(row) ? std::numeric_limits<double>::quiet_NaN()
                                 : (row - 5'000) * 0.5;
             }),
         makeFlatVector<int64_t>(
             kVectorSize, [&](auto j) { return first + j; })}));
  }
  const auto type = asRowType(vectors_[0]->type());
  std::vector<int64_t> expected;
  for (int64_t row = 0; row < 3 * kVectorSize; ++row) {
    if (isNan(row) || row > 5'000) {
      expected.push_back(row);
    }
  }
  auto split = writeFile(vectors_, WriteConfig{.pageSize = 1'024}, 1);
  PushdownConfig pushdown;
  pushdown.subfieldFiltersMap[common::Subfield("d")] =
      std::make_shared<common::DoubleRange>(
          0, false, true, 0, true, false, false);
  // Wave returns the row groups in the order in which they finish.
  AssertQueryBuilder(PlanBuilder(pool_.get())
                         .tableScanWithPushDown(type, pushdown)
                         .project({"rn"})
                         .planNode())
      .split(wave::test::copySplit(split))
      .assertResults(
          makeRowVector({"rn"}, {makeFlatVector<int64_t>(expected)}));
}

// Reads the column chunks from the file directly to pinned memory when the
// query has no cache, for all codecs.
TEST_F(ParquetScanTest, readWithoutCache) {
  vectors_ = makeStructAndArrayVectors();
  createDuckDbTable(vectors_);
  const auto type = asRowType(vectors_[0]->type());
  for (const auto& config :
       {WriteConfig{.pageSize = 4'096},
        WriteConfig{.compression = common::CompressionKind_SNAPPY}}) {
    SCOPED_TRACE(config.toString());
    auto split = writeFile(vectors_, config, 1);
    const auto before = wave::ParquetSplitReader::numDirectRowGroups();
    AssertQueryBuilder(
        PlanBuilder(pool_.get())
            .tableScan(type)
            .project({"(st).a", "(st).b", "arr", "aarr", "rn"})
            .planNode(),
        duckDbQueryRunner_)
        .queryCtx(
            core::QueryCtx::create(
                executor_.get(), core::QueryConfig({}), {}, nullptr))
        .split(wave::test::copySplit(split))
        .assertResults("SELECT st.a, st.b, arr, aarr, rn FROM tmp");
    EXPECT_EQ(wave::ParquetSplitReader::numDirectRowGroups() - before, 3);
  }
}

TEST_F(ParquetScanTest, coalescedReads) {
  gflags::FlagSaver saver;
  vectors_ = makeWideVectors();
  createDuckDbTable(vectors_);
  for (const auto compression :
       {common::CompressionKind_NONE, common::CompressionKind_ZSTD}) {
    writeFile(
        vectors_,
        {.dictionary = false, .pageSize = 4'096, .compression = compression},
        1);
    auto split = connector::hive::HiveConnectorSplitBuilder(
                     fmt::format("faulty:{}", files_.back()->getPath()))
                     .connectorId(kHiveConnectorId)
                     .fileFormat(dwio::common::FileFormat::PARQUET)
                     .build();
    for (const bool onDevice : {false, true}) {
      SCOPED_TRACE(
          fmt::format(
              "{} {}", common::compressionKindToString(compression), onDevice));
      FLAGS_wave_parquet_device_pages = onDevice;
      expectCoalescedReads(wave::test::copySplit(split));
    }
  }
}

// Finds, decompresses and checks the pages of each row group on the device.
// The struct has nulls, the strings are PLAIN, the arrays have repetition
// levels in pages v1, and 'rn' is DELTA_BINARY_PACKED. Compressed row groups
// keep or compact their copy on the device depending on the compact fraction.
// Snappy row groups are rejected, since the device does not decompress them
// and the host keeps no copy of the row group.
TEST_F(ParquetScanTest, devicePages) {
  gflags::FlagSaver saver;
  FLAGS_wave_parquet_device_pages = true;
  vectors_ = makeStructAndArrayVectors();
  createDuckDbTable(vectors_);
  const auto type = asRowType(vectors_[0]->type());
  const std::unordered_map<std::string, parquet::arrow::Encoding::type>
      encodings = {{"rn", parquet::arrow::Encoding::kDeltaBinaryPacked}};
  struct Case {
    WriteConfig config;
    double compactFraction;
    wave::DeviceStripePolicy policy;
  };
  const auto kUncompressed = wave::DeviceStripePolicy::kUncompressed;
  const auto kKeepCopy = wave::DeviceStripePolicy::kKeepCopy;
  const auto kCompact = wave::DeviceStripePolicy::kCompact;
  for (const auto& [config, compactFraction, policy] : std::vector<Case>{
           {{.dictionary = false,
             .pageSize = 4'096,
             .columnEncodings = encodings},
            0.5,
            kUncompressed},
           {{.compression = common::CompressionKind_ZSTD}, 0.5, kCompact},
           {{.dictionary = false,
             .pageSize = 4'096,
             .compression = common::CompressionKind_ZSTD,
             .columnEncodings = encodings},
            2.0,
            kKeepCopy},
           {{.dictionary = false,
             .compression = common::CompressionKind_ZSTD,
             .dataPageV2 = true},
            0.5,
            kCompact},
       }) {
    SCOPED_TRACE(fmt::format("{} {}", config.toString(), compactFraction));
    FLAGS_wave_parquet_compact_fraction = compactFraction;
    auto split = writeFile(vectors_, config, 1);
    auto& stats = wave::parquetDeviceStats();
    stats.clear();
    assertQuery(
        PlanBuilder(pool_.get())
            .tableScan(type)
            .project({"(st).a", "(st).b", "arr", "aarr", "rn"})
            .planNode(),
        split,
        "SELECT st.a, st.b, arr, aarr, rn FROM tmp");
    LOG(INFO) << stats.toString();
    EXPECT_EQ(stats.numRowGroups, 3);
    switch (policy) {
      case wave::DeviceStripePolicy::kUncompressed:
        EXPECT_EQ(stats.numUncompressed, 3);
        EXPECT_EQ(stats.numZstdPages, 0);
        break;
      case wave::DeviceStripePolicy::kKeepCopy:
        EXPECT_EQ(stats.numKeepCopy, 3);
        EXPECT_GT(stats.numZstdPages, 0);
        break;
      case wave::DeviceStripePolicy::kCompact:
        EXPECT_EQ(stats.numCompact, 3);
        EXPECT_GT(stats.numZstdPages, 0);
        break;
    }
  }

  remapHostCodecs_ = false;
  auto split = writeFile(
      vectors_, WriteConfig{.compression = common::CompressionKind_SNAPPY}, 1);
  VELOX_ASSERT_THROW(
      AssertQueryBuilder(
          PlanBuilder(pool_.get()).tableScan(type).project({"rn"}).planNode())
          .split(wave::test::copySplit(split))
          .copyResults(pool_.get()),
      "Parquet compression not decompressible on GPU: snappy");
}

// Reads maps of arrays and arrays of maps, which the DuckDB test runner does
// not compare, so the results are compared with the written vectors.
TEST_F(ParquetScanTest, mapsAndArraysNested) {
  constexpr int32_t kVectorSize = 1'500;
  for (auto i = 0; i < 3; ++i) {
    const int64_t first = i * kVectorSize;
    auto mapValues = makeArrayVector<int64_t>(
        kVectorSize * 2,
        [&](auto k) { return (first + k) % 4; },
        [&](auto e) { return first * 10 + e; },
        [&](auto k) { return k % 5 == 1; },
        [&](auto e) { return e % 7 == 0; });
    auto mapsOfArrays = makeMapVector(
        [&]() {
          std::vector<vector_size_t> offsets(kVectorSize);
          for (auto j = 0; j < kVectorSize; ++j) {
            offsets[j] = 2 * j;
          }
          return offsets;
        }(),
        makeFlatVector<int32_t>(kVectorSize * 2, [](auto k) { return k % 2; }),
        mapValues,
        {2, 30});
    auto innerMaps = makeMapVector<int32_t, double>(
        kVectorSize * 3,
        [&](auto k) { return (first + k) % 3; },
        [&](auto e) { return static_cast<int32_t>(e % 10); },
        [&](auto e) { return e * 0.5; },
        [&](auto k) { return k % 8 == 2; },
        [&](auto e) { return e % 9 == 0; });
    auto arraysOfMaps = makeArrayVector(
        [&]() {
          std::vector<vector_size_t> offsets(kVectorSize);
          for (auto j = 0; j < kVectorSize; ++j) {
            offsets[j] = 3 * j;
          }
          return offsets;
        }(),
        innerMaps,
        {7, 11});
    vectors_.push_back(makeRowVector(
        {"ma", "am", "rn"},
        {mapsOfArrays,
         arraysOfMaps,
         makeFlatVector<int64_t>(
             kVectorSize, [&](auto j) { return first + j; })}));
  }
  const auto type = asRowType(vectors_[0]->type());
  for (const auto& config :
       {WriteConfig{},
        WriteConfig{
            .dictionary = false, .pageSize = 4'096, .dataPageV2 = true}}) {
    SCOPED_TRACE(config.toString());
    auto split = writeFile(vectors_, config, 3);
    const auto before = wave::ParquetSplitReader::numDeviceChunks();
    AssertQueryBuilder(PlanBuilder(pool_.get()).tableScan(type).planNode())
        .split(wave::test::copySplit(split))
        .assertResults(vectors_);
    // The keys and values of 'ma' and 'am' and 'rn'.
    EXPECT_EQ(wave::ParquetSplitReader::numDeviceChunks() - before, 5);
  }
}

// Reads columns without non-null values. Their dictionaries are empty and
// their maps have only null lengths.
TEST_F(ParquetScanTest, allNull) {
  constexpr int32_t kVectorSize = 1'000;
  auto isNull = [](auto /*row*/) { return true; };
  for (auto i = 0; i < 2; ++i) {
    vectors_.push_back(makeRowVector(
        {"n", "st", "m", "rn"},
        {makeFlatVector<int64_t>(
             kVectorSize, [](auto j) { return j; }, isNull),
         makeRowVector(
             {"a", "b"},
             {makeFlatVector<int32_t>(
                  kVectorSize, [](auto j) { return j; }, isNull),
              makeFlatVector<int64_t>(
                  kVectorSize, [](auto j) { return j % 3; })}),
         makeMapVector<int32_t, int64_t>(
             kVectorSize,
             [](auto /*j*/) { return 1; },
             [](auto k) { return k; },
             [](auto k) { return k; },
             isNull),
         makeFlatVector<int64_t>(
             kVectorSize, [&](auto j) { return i * kVectorSize + j; })}));
  }
  createDuckDbTable(vectors_);
  auto split = writeFile(vectors_, {}, 1);
  assertQuery(
      PlanBuilder(pool_.get())
          .tableScan(asRowType(vectors_[0]->type()))
          .project({"n", "st.a", "st.b", "m", "rn"})
          .planNode(),
      split,
      "SELECT n, st.a, st.b, m, rn FROM tmp");
}

// Reads a struct whose field has a filter that no row passes.
TEST_F(ParquetScanTest, structFieldFilterWithoutHits) {
  constexpr int32_t kVectorSize = 2'000;
  for (auto i = 0; i < 3; ++i) {
    vectors_.push_back(makeRowVector(
        {"st"},
        {makeRowVector(
            {"s"}, {makeFlatVector<std::string>(kVectorSize, [&](auto j) {
              return fmt::format("s{}", (i * kVectorSize + j) % 40);
            })})}));
  }
  createDuckDbTable(vectors_);
  const auto type = asRowType(vectors_[0]->type());
  auto split = writeFile(vectors_, {}, 1);
  PushdownConfig pushdown;
  pushdown.subfieldFiltersMap[common::Subfield("st.s")] =
      std::make_shared<common::BytesValues>(
          std::vector<std::string>{"none"}, false);
  pushdown.subfieldFiltersMap[common::Subfield("st")] =
      std::make_shared<common::IsNotNull>();
  assertQuery(
      PlanBuilder(pool_.get())
          .tableScanWithPushDown(type, pushdown)
          .project({"(st).s"})
          .planNode(),
      split,
      "SELECT st.s FROM tmp WHERE st IS NOT NULL AND st.s = 'none'");
}

// Reads a struct of arrays. The nulls of the struct come from a leaf below an
// array, which has more entries than the struct has rows.
TEST_F(ParquetScanTest, structOfArrays) {
  constexpr int32_t kVectorSize = 1'500;
  for (auto i = 0; i < 2; ++i) {
    const int64_t first = i * kVectorSize;
    vectors_.push_back(makeRowVector(
        {"st", "rn"},
        {makeRowVector(
             {"a", "s"},
             {makeArrayVector<int64_t>(
                  kVectorSize,
                  [&](auto j) { return (first + j) % 4; },
                  [&](auto k) { return k * 3; },
                  [&](auto j) { return (first + j) % 9 == 0; }),
              makeArrayVector<std::string>(
                  kVectorSize,
                  [&](auto j) { return (first + j) % 3; },
                  [&](auto j, auto k) { return fmt::format("s{}", j + k); })},
             [&](auto j) { return (first + j) % 5 == 0; }),
         makeFlatVector<int64_t>(
             kVectorSize, [&](auto j) { return first + j; })}));
  }
  createDuckDbTable(vectors_);
  const auto type = asRowType(vectors_[0]->type());
  auto split = writeFile(vectors_, {}, 1);
  EXPECT_EQ(
      assertQuery(
          PlanBuilder(pool_.get())
              .tableScan(type)
              .project({"(st).a", "(st).s", "rn"})
              .planNode(),
          split,
          "SELECT st.a, st.s, rn FROM tmp"),
      3 * 2);
  PushdownConfig pushdown;
  pushdown.subfieldFiltersMap[common::Subfield("st")] =
      std::make_shared<common::IsNotNull>();
  assertQuery(
      PlanBuilder(pool_.get())
          .tableScanWithPushDown(type, pushdown)
          .project({"rn"})
          .planNode(),
      split,
      "SELECT rn FROM tmp WHERE st IS NOT NULL");
}

// Reads arrays of structs where most arrays are null, so most pages have
// only a few elements.
TEST_F(ParquetScanTest, sparseArraysOfStructs) {
  constexpr int32_t kVectorSize = 3'000;
  for (auto i = 0; i < 4; ++i) {
    const int64_t first = i * kVectorSize;
    auto elements = makeRowVector(
        {"f0", "f1"},
        {makeFlatVector<int8_t>(
             kVectorSize * 3, [&](auto k) { return (first + k) % 7 - 3; }),
         makeFlatVector<std::string>(
             kVectorSize * 3,
             [&](auto k) { return fmt::format("v{}", first + k); },
             [](auto k) { return k % 2 == 0; })});
    std::vector<vector_size_t> offsets(kVectorSize);
    for (auto j = 0; j < kVectorSize; ++j) {
      offsets[j] = 3 * j;
    }
    std::vector<vector_size_t> nulls;
    for (auto j = 0; j < kVectorSize; ++j) {
      if ((first + j) % 100 != 0) {
        nulls.push_back(j);
      }
    }
    vectors_.push_back(makeRowVector(
        {"a", "rn"},
        {makeArrayVector(offsets, elements, nulls),
         makeFlatVector<int64_t>(
             kVectorSize, [&](auto j) { return first + j; })}));
  }
  createDuckDbTable(vectors_);
  const auto type = asRowType(vectors_[0]->type());
  for (const auto& config :
       {WriteConfig{.pageSize = 4'096},
        WriteConfig{
            .pageSize = 4'096,
            .compression = common::CompressionKind_ZSTD,
            .dataPageV2 = true}}) {
    SCOPED_TRACE(config.toString());
    auto split = writeFile(vectors_, config, 2);
    assertQuery(
        PlanBuilder(pool_.get()).tableScan(type).planNode(),
        split,
        "SELECT * FROM tmp");
  }
}

// Reads struct fields that are not in the file as nulls.
TEST_F(ParquetScanTest, missingFields) {
  constexpr int32_t kVectorSize = 1'000;
  vectors_ = {makeRowVector(
      {"st", "rn"},
      {makeRowVector(
           {"a"},
           {makeFlatVector<int64_t>(
               kVectorSize,
               [](auto j) { return j * 3; },
               [](auto j) { return j % 7 == 0; })},
           [](auto j) { return j % 5 == 0; }),
       makeFlatVector<int64_t>(kVectorSize, [](auto j) { return j; })})};
  auto split = writeFile(vectors_, {}, 1);
  createDuckDbTable(vectors_);
  const auto readType = ROW(
      {{"st",
        ROW(
            {{"a", BIGINT()},
             {"b", DOUBLE()},
             {"d", DECIMAL(30, 2)},
             {"t", TIMESTAMP()}})},
       {"rn", BIGINT()}});
  assertQuery(
      PlanBuilder(pool_.get())
          .tableScan(readType, {}, "", readType)
          .project({"(st).a", "(st).b", "(st).d", "(st).t", "rn"})
          .planNode(),
      split,
      "SELECT st.a, CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(30, 2)), "
      "CAST(NULL AS TIMESTAMP), rn FROM tmp");
}

// Reads the scalar columns of a file that also has an array column.
TEST_F(ParquetScanTest, scalarsBesideArray) {
  constexpr int32_t kVectorSize = 100;
  vectors_ = {makeRowVector(
      {"arr", "rn"},
      {makeArrayVector<int64_t>(
           kVectorSize, [](auto j) { return j % 3; }, [](auto j) { return j; }),
       makeFlatVector<int64_t>(kVectorSize, [](auto j) { return j; })})};
  auto split = writeFile(vectors_, {}, 1);
  const auto result =
      AssertQueryBuilder(
          PlanBuilder(pool_.get()).tableScan(ROW("rn", BIGINT())).planNode())
          .split(wave::test::copySplit(split))
          .copyResults(pool());
  facebook::velox::test::assertEqualVectors(
      makeRowVector(
          {"rn"},
          {makeFlatVector<int64_t>(kVectorSize, [](auto j) { return j; })}),
      result);
}

// Skips the row groups whose statistics show that no row passes a filter.
TEST_F(ParquetScanTest, rowGroupPruning) {
  vectors_ = makeScalarVectors(6, 1'000);
  createDuckDbTable(vectors_);
  const auto type = asRowType(vectors_[0]->type());
  // 3 row groups of 2'000 rows. Only the last has rn >= 4'500.
  auto split = writeFile(vectors_, {}, 2);
  const auto before = wave::ParquetSplitReader::numPrunedRowGroups();
  assertQuery(
      PlanBuilder(pool_.get()).tableScan(type, {"rn >= 4500"}).planNode(),
      split,
      "SELECT * FROM tmp WHERE rn >= 4500");
  EXPECT_EQ(wave::ParquetSplitReader::numPrunedRowGroups() - before, 2);
  // A split of which all row groups are pruned.
  assertQuery(
      PlanBuilder(pool_.get()).tableScan(type, {"rn < 0"}).planNode(),
      split,
      "SELECT * FROM tmp WHERE rn < 0");
}

// Skips the rows of the pages whose page index shows that no row passes a
// filter.
TEST_F(ParquetScanTest, pagePruning) {
  vectors_ = makeScalarVectors(4, 5'000);
  createDuckDbTable(vectors_);
  const auto type = asRowType(vectors_[0]->type());
  // One row group of 20'000 rows in small pages.
  auto split = writeFile(vectors_, {.pageSize = 4'096}, 4);
  const auto before = wave::ParquetSplitReader::numSkippedRows();
  assertQuery(
      PlanBuilder(pool_.get())
          .tableScan(type, {"rn between 9000 and 9100"})
          .planNode(),
      split,
      "SELECT * FROM tmp WHERE rn BETWEEN 9000 AND 9100");
  // Most rows are skipped.
  EXPECT_GT(wave::ParquetSplitReader::numSkippedRows() - before, 10'000);
}

// Fails with a user error on a column index with fewer min values than pages.
TEST_F(ParquetScanTest, badPageIndex) {
  vectors_ = makeScalarVectors(4, 5'000);
  const auto type = asRowType(vectors_[0]->type());
  auto split = writeFile(vectors_, {.pageSize = 4'096}, 4);
  const auto path = files_.back()->getPath();
  std::pair<int64_t, int32_t> range;
  {
    dwio::common::ReaderOptions options(pool_.get(), nullptr);
    parquet::ParquetReader reader(
        std::make_unique<dwio::common::BufferedInput>(
            std::make_shared<LocalReadFile>(path),
            FileIoContext{.pool = pool_.get()}),
        options);
    range = *reader.fileMetaData()
                 .rowGroup(0)
                 .columnChunk(static_cast<int32_t>(type->getChildIdx("rn")))
                 .columnIndexRange();
  }
  std::fstream file(path, std::ios::in | std::ios::out | std::ios::binary);
  std::string bytes(range.second, '\0');
  file.seekg(range.first);
  file.read(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  parquet::thrift::ColumnIndex columnIndex;
  parquet::thrift::deserialize(&columnIndex, bytes);
  columnIndex.min_values()->pop_back();
  folly::IOBufQueue queue;
  parquet::thrift::serialize(columnIndex, &queue);
  auto shorter = queue.move()->to<std::string>();
  // The rest of the range is padding after the end of the struct.
  ASSERT_LE(shorter.size(), bytes.size());
  shorter.resize(bytes.size(), '\0');
  file.seekp(range.first);
  file.write(shorter.data(), static_cast<std::streamsize>(shorter.size()));
  file.close();

  VELOX_ASSERT_USER_THROW(
      AssertQueryBuilder(PlanBuilder(pool_.get())
                             .tableScan(type, {"rn between 9000 and 9100"})
                             .planNode())
          .split(wave::test::copySplit(split))
          .copyResults(pool_.get()),
      "Bad Parquet page index: the column index must have a min value per page");
}

// Reads TIMESTAMP columns of INT64 of each unit and of INT96.
TEST_F(ParquetScanTest, timestamps) {
  constexpr int32_t kVectorSize = 2'000;
  for (auto i = 0; i < 3; ++i) {
    const int64_t first = i * kVectorSize;
    vectors_.push_back(makeRowVector(
        {"ts", "few", "rn"},
        {makeFlatVector<Timestamp>(
             kVectorSize,
             [&](auto j) {
               const int64_t millis = (first + j - 3'000) * 86'400'123LL;
               return Timestamp::fromMillis(millis);
             },
             [&](auto j) { return (first + j) % 7 == 0; }),
         makeFlatVector<Timestamp>(
             kVectorSize,
             [&](auto j) {
               return Timestamp::fromMillis(((first + j) % 5) * 1'000'250LL);
             }),
         makeFlatVector<int64_t>(
             kVectorSize, [&](auto j) { return first + j; })}));
  }
  createDuckDbTable(vectors_);
  const auto type = asRowType(vectors_[0]->type());
  for (const auto& config :
       {WriteConfig{},
        WriteConfig{
            .dictionary = false,
            .pageSize = 4'096,
            .timestampUnit = TimestampPrecision::kMicroseconds},
        WriteConfig{.timestampUnit = TimestampPrecision::kMilliseconds},
        WriteConfig{.int96Timestamps = true}}) {
    SCOPED_TRACE(config.toString());
    auto split = writeFile(vectors_, config, 3);
    const auto before = wave::ParquetSplitReader::numDeviceChunks();
    AssertQueryBuilder(
        PlanBuilder(pool_.get()).tableScan(type).planNode(), duckDbQueryRunner_)
        .split(wave::test::copySplit(split))
        .assertResults("SELECT * FROM tmp");
    // The 3 columns of the row group are decoded on the device.
    EXPECT_EQ(wave::ParquetSplitReader::numDeviceChunks() - before, 3);
    PushdownConfig pushdown;
    pushdown.subfieldFiltersMap[common::Subfield("ts")] =
        std::make_shared<common::TimestampRange>(
            Timestamp::fromMillis(-200 * 86'400'123LL),
            Timestamp::fromMillis(1'000 * 86'400'123LL),
            false);
    pushdown.subfieldFiltersMap[common::Subfield("few")] =
        std::make_shared<common::TimestampRange>(
            Timestamp::fromMillis(1'000'250),
            Timestamp::fromMillis(3'000'750),
            false);
    AssertQueryBuilder(
        PlanBuilder(pool_.get())
            .tableScanWithPushDown(type, pushdown)
            .planNode(),
        duckDbQueryRunner_)
        .split(wave::test::copySplit(split))
        .assertResults(
            "SELECT * FROM tmp WHERE ts BETWEEN "
            "TIMESTAMP '1969-06-14 23:59:35.400' AND "
            "TIMESTAMP '1972-09-27 00:02:03.000' AND few BETWEEN "
            "TIMESTAMP '1970-01-01 00:16:40.250' AND "
            "TIMESTAMP '1970-01-01 00:50:00.750'");
  }
}

// Fails on a column read as a type other than its type in the file, e.g.
// INTEGER values as BIGINT, instead of returning wrong values.
TEST_F(ParquetScanTest, typeDiffersFromFile) {
  vectors_ = {makeRowVector(
      {"i", "rn"},
      {makeFlatVector<int32_t>(100, [](auto j) { return j; }),
       makeFlatVector<int64_t>(100, [](auto j) { return j; })})};
  auto split = writeFile(vectors_, {}, 1);
  VELOX_ASSERT_THROW(
      AssertQueryBuilder(PlanBuilder(pool_.get())
                             .tableScan(ROW({"i", "rn"}, BIGINT()))
                             .planNode())
          .split(wave::test::copySplit(split))
          .copyResults(pool_.get()),
      "Reading a column as a type other than its type in the file is not supported in the Wave reader: i BIGINT, file type INTEGER");
}

} // namespace
