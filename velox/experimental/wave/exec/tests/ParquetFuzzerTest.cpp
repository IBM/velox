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

// Writes Parquet files with random data, row groups, pages, dictionaries and
// compression, scans them on the GPU with random projections and filters and
// compares the results with DuckDB. Each iteration prints its seed. Rerun one
// iteration with --parquet_fuzzer_seed=<seed> --parquet_fuzzer_iterations=1.

#include "velox/common/compression/Compression.h"
#include "velox/dwio/common/FileSink.h"
#include "velox/dwio/parquet/writer/Writer.h"
#include "velox/experimental/wave/dwio/parquet/ParquetDeviceRowGroup.h"
#include "velox/experimental/wave/dwio/parquet/ParquetSplitReader.h"
#include "velox/experimental/wave/exec/tests/ScanFuzzer.h"

DECLARE_bool(wave_parquet_device_pages);

DEFINE_int64(
    parquet_fuzzer_seed,
    1,
    "Seed of the first iteration. Iteration i uses seed + i. 0 picks a "
    "random seed.");

DEFINE_int32(
    parquet_fuzzer_iterations,
    30,
    "Number of files to write and scan");

DEFINE_bool(
    parquet_fuzzer_strings,
    true,
    "Generate VARCHAR columns besides numeric ones");

DEFINE_bool(
    parquet_fuzzer_nested,
    true,
    "Generate struct, array and map columns besides scalar ones");

DEFINE_string(
    parquet_fuzzer_keep_dir,
    "",
    "If set, copies the file of each failing iteration to "
    "<dir>/parquet_fuzzer_<seed>.parquet");

DEFINE_bool(
    parquet_fuzzer_verbose,
    false,
    "Print the description of every iteration, not only of failures");

namespace facebook::velox::wave::test {
namespace {

// Options of the Parquet writer that change the row groups and pages.
struct ParquetOptions {
  int32_t chunksPerRowGroup{1};
  int64_t pageSize{1 << 20};
  bool dictionary{true};
  // A small limit makes the writer fall back from dictionary to PLAIN pages
  // within a column chunk.
  std::optional<int64_t> dictionaryPageSizeLimit;
  bool dataPageV2{false};
  common::CompressionKind compression{common::CompressionKind_NONE};
  // Encodings of top level columns, used when a column is not dictionary
  // encoded.
  std::map<std::string, parquet::arrow::Encoding::type> columnEncodings;
  TimestampPrecision timestampUnit{TimestampPrecision::kNanoseconds};
  bool int96Timestamps{false};
  // Writes short decimals as FIXED_LEN_BYTE_ARRAY instead of integers.
  bool decimalsAsFixedLenByteArray{false};
};

class ParquetFuzzerTest : public ScanFuzzer {
 protected:
  ParquetFuzzerTest()
      : ScanFuzzer(
            ScanFuzzerConfig{
                .seed = FLAGS_parquet_fuzzer_seed,
                .iterations = FLAGS_parquet_fuzzer_iterations,
                .strings = FLAGS_parquet_fuzzer_strings,
                .nested = FLAGS_parquet_fuzzer_nested,
                .keepDir = FLAGS_parquet_fuzzer_keep_dir,
                .verbose = FLAGS_parquet_fuzzer_verbose}) {}

  void SetUp() override {
    ScanFuzzer::SetUp();
    dwio::common::LocalFileSink::registerFactory();
    firstDeviceChunks_ = ParquetSplitReader::numDeviceChunks();
    firstPrunedRowGroups_ = ParquetSplitReader::numPrunedRowGroups();
    firstSkippedRows_ = ParquetSplitReader::numSkippedRows();
  }

  void registerFormat() override {
    ParquetSplitReader::registerFactory();
  }

  std::string formatName() const override {
    return "Parquet";
  }

  std::string fileExtension() const override {
    return "parquet";
  }

  // Decimals and timestamps are decoded only on the device.
  std::vector<TypePtr> extraScalarTypes(
      int32_t /*numRepeated*/) const override {
    return {
        DECIMAL(9, 2),
        DECIMAL(18, 4),
        DECIMAL(30, 2),
        DECIMAL(38, 6),
        TIMESTAMP(),
    };
  }

  void randomizeFormat(FileSpec& /*file*/) override {
    options_ = ParquetOptions{};
    options_.chunksPerRowGroup = static_cast<int32_t>(randomInt(1, 4));
    options_.pageSize = pick(std::vector<int64_t>{4'096, 65'536, 1 << 20});
    options_.dictionary = coin(0.8);
    if (options_.dictionary && coin(0.3)) {
      options_.dictionaryPageSizeLimit =
          pick(std::vector<int64_t>{1'024, 8'192, 65'536});
    }
    options_.dataPageV2 = coin(0.5);
    options_.timestampUnit = pick(
        std::vector<TimestampPrecision>{
            TimestampPrecision::kMilliseconds,
            TimestampPrecision::kMicroseconds,
            TimestampPrecision::kNanoseconds});
    options_.int96Timestamps = coin(0.2);
    options_.decimalsAsFixedLenByteArray = coin(0.2);
    // The device path rejects codecs that the device does not decompress.
    options_.compression = FLAGS_wave_parquet_device_pages
        ? pick(
              std::vector<common::CompressionKind>{
                  common::CompressionKind_NONE, common::CompressionKind_ZSTD})
        : pick(
              std::vector<common::CompressionKind>{
                  common::CompressionKind_NONE,
                  common::CompressionKind_SNAPPY,
                  common::CompressionKind_ZSTD,
                  common::CompressionKind_GZIP});
    ++compressionCounts_[common::compressionKindToString(options_.compression)];
    numDictionary_ += options_.dictionary;
    numDictionaryLimit_ += options_.dictionaryPageSizeLimit.has_value();
    numV2_ += options_.dataPageV2;
  }

  std::string describeFormat(const FileSpec& /*file*/) const override {
    std::string encodings;
    for (const auto& [name, encoding] : options_.columnEncodings) {
      encodings += fmt::format(" {}:{}", name, encodingName(encoding));
    }
    return fmt::format(
        "{} per row group, page size {}, dictionary {}{}, {}, compression {}, "
        "timestamps {}, decimals as {}{}{}",
        options_.chunksPerRowGroup,
        options_.pageSize,
        options_.dictionary,
        options_.dictionaryPageSizeLimit.has_value()
            ? fmt::format(" limit {}", *options_.dictionaryPageSizeLimit)
            : "",
        options_.dataPageV2 ? "v2" : "v1",
        common::compressionKindToString(options_.compression),
        options_.int96Timestamps
            ? std::string("INT96")
            : fmt::format(
                  "INT64 of unit {}",
                  static_cast<int32_t>(options_.timestampUnit)),
        options_.decimalsAsFixedLenByteArray ? "FLBA" : "integers",
        encodings.empty() ? "" : ", encodings",
        encodings);
  }

  static std::string encodingName(parquet::arrow::Encoding::type encoding) {
    switch (encoding) { // NOLINT(clang-diagnostic-switch-enum)
      case parquet::arrow::Encoding::kDeltaBinaryPacked:
        return "DELTA_BINARY_PACKED";
      case parquet::arrow::Encoding::kDeltaLengthByteArray:
        return "DELTA_LENGTH_BYTE_ARRAY";
      case parquet::arrow::Encoding::kByteStreamSplit:
        return "BYTE_STREAM_SPLIT";
      default:
        return fmt::format("{}", static_cast<int32_t>(encoding));
    }
  }

  // Chooses the encodings of some top level columns of 'file'.
  void randomizeColumnFormats(const FileSpec& file) override {
    options_.columnEncodings.clear();
    for (const auto& column : file.columns) {
      std::optional<parquet::arrow::Encoding::type> encoding;
      switch (column.type->kind()) { // NOLINT(clang-diagnostic-switch-enum)
        case TypeKind::TINYINT:
        case TypeKind::SMALLINT:
        case TypeKind::INTEGER:
          encoding = parquet::arrow::Encoding::kDeltaBinaryPacked;
          break;
        case TypeKind::BIGINT:
          if (!column.type->isDecimal() ||
              !options_.decimalsAsFixedLenByteArray) {
            encoding = parquet::arrow::Encoding::kDeltaBinaryPacked;
          }
          break;
        case TypeKind::TIMESTAMP:
          if (!options_.int96Timestamps) {
            encoding = parquet::arrow::Encoding::kDeltaBinaryPacked;
          }
          break;
        case TypeKind::VARCHAR:
          encoding = parquet::arrow::Encoding::kDeltaLengthByteArray;
          break;
        case TypeKind::REAL:
        case TypeKind::DOUBLE:
          encoding = parquet::arrow::Encoding::kByteStreamSplit;
          break;
        default:
          break;
      }
      if (encoding.has_value() && coin(0.3)) {
        options_.columnEncodings[column.name] = *encoding;
        ++encodingCounts_[encodingName(*encoding)];
      }
    }
  }

  std::shared_ptr<connector::ConnectorSplit> writeFile(
      const FileSpec& /*file*/,
      const std::vector<RowVectorPtr>& chunks) override {
    auto file = common::testutil::TempFilePath::create();
    files_.push_back(file);
    dwio::common::WriterOptions writerOptions;
    writerOptions.memoryPool = rootPool_.get();
    writerOptions.compressionKind = options_.compression;
    // The row groups end where the test flushes.
    writerOptions.flushPolicyFactory = []() {
      return std::make_unique<parquet::LambdaFlushPolicy>(
          parquet::DefaultFlushPolicy::kDefaultRowsInGroup,
          parquet::DefaultFlushPolicy::kDefaultBytesInRowGroup,
          []() { return false; });
    };
    auto parquetOptions = std::make_shared<parquet::ParquetWriterOptions>();
    parquetOptions->enableDictionary = options_.dictionary;
    parquetOptions->dataPageSize = options_.pageSize;
    parquetOptions->useParquetDataPageV2 = options_.dataPageV2;
    parquetOptions->dictionaryPageSizeLimit = options_.dictionaryPageSizeLimit;
    parquetOptions->columnEncodingsMap = {
        options_.columnEncodings.begin(), options_.columnEncodings.end()};
    parquetOptions->parquetWriteTimestampUnit = options_.timestampUnit;
    parquetOptions->writeInt96AsTimestamp = options_.int96Timestamps;
    parquetOptions->enableStoreDecimalAsInteger =
        !options_.decimalsAsFixedLenByteArray;
    writerOptions.formatSpecificOptions = parquetOptions;
    // The sink creates the file.
    std::filesystem::remove(file->getPath());
    auto sink = dwio::common::FileSink::create(
        fmt::format("file:{}", file->getPath()), {.pool = rootPool_.get()});
    parquet::Writer writer(
        std::move(sink), writerOptions, asRowType(chunks[0]->type()));
    for (auto i = 0; i < chunks.size(); ++i) {
      writer.write(chunks[i]);
      if ((i + 1) % options_.chunksPerRowGroup == 0) {
        writer.flush();
      }
    }
    writer.close();
    return connector::hive::HiveConnectorSplitBuilder(file->getPath())
        .connectorId(kHiveConnectorId)
        .fileFormat(dwio::common::FileFormat::PARQUET)
        .build();
  }

  void printFormatStats() const override {
    std::cout << fmt::format(
                     "Parquet fuzzer: {} column chunks decoded on the GPU from "
                     "the pages, {} files with dictionaries, {} with a small "
                     "dictionary limit, {} with data pages v2",
                     ParquetSplitReader::numDeviceChunks() - firstDeviceChunks_,
                     numDictionary_,
                     numDictionaryLimit_,
                     numV2_)
              << std::endl;
    std::cout << fmt::format(
                     "  pruned {} row groups by statistics, skipped {} rows "
                     "by the page index",
                     ParquetSplitReader::numPrunedRowGroups() -
                         firstPrunedRowGroups_,
                     ParquetSplitReader::numSkippedRows() - firstSkippedRows_)
              << std::endl;
    for (const auto& [compression, count] : compressionCounts_) {
      std::cout << "  compression " << compression << " x" << count
                << std::endl;
    }
    for (const auto& [encoding, count] : encodingCounts_) {
      std::cout << "  column encoding " << encoding << " x" << count
                << std::endl;
    }
    if (FLAGS_wave_parquet_device_pages) {
      std::cout << "  device pages: " << parquetDeviceStats().toString()
                << std::endl;
    }
  }

  ParquetOptions options_;
  int64_t firstDeviceChunks_{0};
  int64_t firstPrunedRowGroups_{0};
  int64_t firstSkippedRows_{0};
  int32_t numDictionary_{0};
  int32_t numDictionaryLimit_{0};
  int32_t numV2_{0};
  std::map<std::string, int32_t> compressionCounts_;
  std::map<std::string, int32_t> encodingCounts_;
};

TEST_F(ParquetFuzzerTest, fuzz) {
  runFuzz();
  EXPECT_GT(ParquetSplitReader::numDeviceChunks(), firstDeviceChunks_)
      << "No column chunk was decoded on the GPU from the pages";
}

} // namespace
} // namespace facebook::velox::wave::test
