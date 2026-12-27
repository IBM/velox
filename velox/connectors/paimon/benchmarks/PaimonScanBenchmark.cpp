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

// Benchmarks scans of a split of a Paimon primary-key table through
// PaimonDataSource, as a table scan runs them: raw reads, raw reads with
// deletion vectors, and merge-on-read of overlapping sorted runs with the
// deduplicate, first-row, aggregation and partial-update merge engines. The
// table is keyed by 'id'. Its first sorted run holds every key, and each later
// run updates a random fraction of the keys, as level-0 files do. Reports the
// time per file row, and per scan the rows it returns, a checksum of their
// values, which a change must keep, the peak memory of its memory pool, and
// the heap bytes it allocates per file row, read from jemalloc.

#include <fmt/format.h>
#include <folly/Benchmark.h>
#include <folly/init/Init.h>
#include <folly/lang/Bits.h>
#include <folly/memory/MallctlHelper.h>
#include <folly/memory/Malloc.h>
#include <gflags/gflags.h>
#include <fstream>
#include <functional>
#include <limits>
#include <optional>
#include <random>

#include "velox/common/base/BitUtil.h"
#include "velox/common/file/FileSystems.h"
#include "velox/common/memory/Memory.h"
#include "velox/common/testutil/TempDirectoryPath.h"
#include "velox/connectors/hive/iceberg/DeletionVectorWriter.h"
#include "velox/connectors/paimon/PaimonColumnHandle.h"
#include "velox/connectors/paimon/PaimonConnector.h"
#include "velox/connectors/paimon/PaimonConnectorSplit.h"
#include "velox/connectors/paimon/PaimonSpecialFields.h"
#include "velox/connectors/paimon/PaimonTableHandle.h"
#include "velox/core/QueryCtx.h"
#include "velox/dwio/common/FileSink.h"
#include "velox/dwio/dwrf/RegisterDwrfReader.h"
#include "velox/dwio/dwrf/writer/Writer.h"
#include "velox/expression/Expr.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/tests/utils/VectorMaker.h"

#ifdef VELOX_ENABLE_NIMBLE
#include "velox/common/file/LocalFile.h"
#include "velox/dwio/nimble/selective/SelectiveNimbleReader.h"
#include "velox/dwio/nimble/writer/Writer.h"
#endif

DEFINE_int32(paimon_scan_keys, 500'000, "Number of keys of the table");
DEFINE_int32(
    paimon_scan_batch_rows,
    1'024,
    "Number of rows each PaimonDataSource::next() asks for");
DEFINE_string(
    paimon_scan_format,
    "",
    "File format of the data files: nimble or dwrf. Defaults to nimble where "
    "Velox has it, and else to dwrf");

namespace facebook::velox::connector::paimon {
namespace {

constexpr const char* kConnectorId{"paimon-scan-benchmark"};

// Seed of the random data of each case. Each case draws from a generator of
// its own, so that its files and checksum do not depend on the cases that ran
// before it.
constexpr uint64_t kSeed{42};

// Heap bytes the calling thread has allocated, from jemalloc. 0 without
// jemalloc.
uint64_t threadAllocatedBytes() {
  if (!folly::usingJEMalloc()) {
    return 0;
  }
  uint64_t bytes{0};
  folly::mallctlRead("thread.allocated", &bytes);
  return bytes;
}

dwio::common::FileFormat fileFormat() {
#ifdef VELOX_ENABLE_NIMBLE
  if (FLAGS_paimon_scan_format.empty()) {
    return dwio::common::FileFormat::NIMBLE;
  }
#endif
  if (FLAGS_paimon_scan_format.empty() || FLAGS_paimon_scan_format == "dwrf") {
    return dwio::common::FileFormat::DWRF;
  }
#ifdef VELOX_ENABLE_NIMBLE
  if (FLAGS_paimon_scan_format == "nimble") {
    return dwio::common::FileFormat::NIMBLE;
  }
#endif
  VELOX_USER_FAIL("Unsupported file format: {}", FLAGS_paimon_scan_format);
}

const RowTypePtr& tableType() {
  static const auto kType = ROW({
      {"id", BIGINT()},
      {"a", BIGINT()},
      {"b", DOUBLE()},
      {"c", VARCHAR()},
      {"d", INTEGER()},
  });
  return kType;
}

std::vector<PaimonFieldId> tableFieldIds() {
  std::vector<PaimonFieldId> fieldIds;
  fieldIds.reserve(tableType()->size());
  for (column_index_t i = 0; i < tableType()->size(); ++i) {
    fieldIds.push_back({.id = static_cast<int32_t>(i), .children = {}});
  }
  return fieldIds;
}

// Stamps the Paimon metadata columns and the table columns with their field
// IDs.
template <typename Attributes>
void setFileFieldIdAttributes(const RowType& fileType, Attributes& attributes) {
  const auto fieldIds = tableFieldIds();
  std::vector<PaimonFieldId> fileFieldIds{
      {.id = PaimonSpecialFields::keyFieldId(
           fieldIds[tableType()->getChildIdx("id")].id),
       .children = {}},
      {.id = PaimonSpecialFields::kSequenceNumberFieldId, .children = {}},
      {.id = PaimonSpecialFields::kValueKindFieldId, .children = {}},
  };
  fileFieldIds.insert(fileFieldIds.end(), fieldIds.begin(), fieldIds.end());
  const auto ids =
      PaimonSpecialFields::preorderFieldIds(fileType, fileFieldIds);
  for (uint32_t node = 1; node < ids.size(); ++node) {
    attributes[node] = {
        {std::string(PaimonSpecialFields::kFieldIdAttribute),
         std::to_string(ids[node])},
    };
  }
}

struct ScanCase {
  std::string name;
  // Fraction of the keys that each sorted run after the first updates. Empty
  // for a table of one sorted run.
  std::vector<double> updateFractions{};
  // Number of files of the first sorted run, which split its keys in ranges.
  int32_t numBaseFiles{1};
  // Fraction of the rows of the files of the first sorted run that their
  // deletion vectors delete.
  double deletedFraction{0};
  // Whether the split is read raw, without merge.
  bool rawConvertible{false};
  // Whether the updates leave about half of their values null, as partial
  // updates do.
  bool partialUpdates{false};
  std::unordered_map<std::string, std::string> options{};
};

std::vector<ScanCase> scanCases() {
  const std::vector<double> fourRuns{0.1, 0.1, 0.1, 0.1};
  const std::unordered_map<std::string, std::string> aggregation{
      {"merge-engine", "aggregation"},
      {"fields.a.aggregate-function", "sum"},
      {"fields.b.aggregate-function", "max"},
      {"fields.c.aggregate-function", "last_non_null_value"},
      {"fields.d.aggregate-function", "sum"},
  };
  auto aggregationWithDeletionVectors = aggregation;
  aggregationWithDeletionVectors.emplace("deletion-vectors.enabled", "true");
  return {
      {.name = "raw", .rawConvertible = true},
      {.name = "raw_dv10", .deletedFraction = 0.1, .rawConvertible = true},
      {.name = "raw_dv50", .deletedFraction = 0.5, .rawConvertible = true},
      {.name = "raw_4files_dv10",
       .numBaseFiles = 4,
       .deletedFraction = 0.1,
       .rawConvertible = true},
      {.name = "deduplicate_2runs", .updateFractions = {0.2}},
      {.name = "deduplicate_5runs", .updateFractions = fourRuns},
      {.name = "deduplicate_5runs_dv10",
       .updateFractions = fourRuns,
       .deletedFraction = 0.1},
      {.name = "deduplicate_5runs_lookup_dv10",
       .updateFractions = fourRuns,
       .deletedFraction = 0.1,
       .options = {{"deletion-vectors.enabled", "true"}}},
      {.name = "first_row_5runs",
       .updateFractions = fourRuns,
       .options = {{"merge-engine", "first-row"}}},
      {.name = "aggregation_5runs",
       .updateFractions = fourRuns,
       .options = aggregation},
      {.name = "aggregation_5runs_dv10",
       .updateFractions = fourRuns,
       .deletedFraction = 0.1,
       .options = aggregation},
      {.name = "aggregation_5runs_lookup_dv10",
       .updateFractions = fourRuns,
       .deletedFraction = 0.1,
       .options = aggregationWithDeletionVectors},
      {.name = "partial_update_5runs",
       .updateFractions = fourRuns,
       .partialUpdates = true,
       .options = {{"merge-engine", "partial-update"}}},
  };
}

// Returns 1'000 random strings of 8 to 40 characters, the values of column
// 'c'.
std::vector<std::string> makeStrings() {
  std::mt19937_64 rng{kSeed};
  std::vector<std::string> strings;
  strings.reserve(1'000);
  for (int32_t i = 0; i < 1'000; ++i) {
    std::string text(8 + rng() % 33, ' ');
    for (auto& c : text) {
      c = static_cast<char>('a' + rng() % 26);
    }
    strings.emplace_back(std::move(text));
  }
  return strings;
}

// Writes the data files and deletion vectors of the splits of the cases.
class TableWriter {
 public:
  TableWriter(
      memory::MemoryPool* rootPool,
      memory::MemoryPool* pool,
      std::string directory)
      : rootPool_(rootPool),
        pool_(pool),
        directory_(std::move(directory)),
        fileFormat_(fileFormat()),
        strings_(makeStrings()),
        maker_(pool) {}

  // Writes the files of 'scanCase' and returns its split.
  std::shared_ptr<PaimonConnectorSplit> write(const ScanCase& scanCase) {
    const auto numKeys = static_cast<int64_t>(FLAGS_paimon_scan_keys);
    const auto numUpdateRuns =
        static_cast<int32_t>(scanCase.updateFractions.size());
    std::mt19937_64 rng{kSeed};
    std::vector<PaimonDataFile> files;
    int64_t sequenceNumber{0};
    // The first run holds every key in 'numBaseFiles' files of key ranges.
    for (int32_t i = 0; i < scanCase.numBaseFiles; ++i) {
      std::vector<int64_t> keys;
      for (auto key = numKeys * i / scanCase.numBaseFiles;
           key < numKeys * (i + 1) / scanCase.numBaseFiles;
           ++key) {
        keys.push_back(key);
      }
      // Fewer keys than files leave some files without keys.
      if (keys.empty()) {
        continue;
      }
      auto file = writeFile(
          keys,
          /*partial=*/false,
          /*level=*/5,
          scanCase,
          sequenceNumber,
          rng);
      if (scanCase.deletedFraction > 0) {
        file.deletionFile = writeDeletionVector(
            static_cast<int64_t>(keys.size()), scanCase.deletedFraction, rng);
      }
      files.push_back(std::move(file));
    }
    // Each later run updates a random fraction of the keys. The first is at
    // level 3 and the others at level 0.
    for (int32_t run = 0; run < numUpdateRuns; ++run) {
      std::bernoulli_distribution update(scanCase.updateFractions[run]);
      std::vector<int64_t> keys;
      for (int64_t key = 0; key < numKeys; ++key) {
        if (update(rng)) {
          keys.push_back(key);
        }
      }
      // A run of a small table can update no key.
      if (keys.empty()) {
        continue;
      }
      files.push_back(writeFile(
          keys,
          scanCase.partialUpdates,
          /*level=*/run == 0 && numUpdateRuns > 1 ? 3 : 0,
          scanCase,
          sequenceNumber,
          rng));
    }
    return std::make_shared<PaimonConnectorSplit>(
        kConnectorId,
        /*snapshotId=*/1,
        PaimonTableType::kPrimaryKey,
        std::move(files),
        std::unordered_map<std::string, std::optional<std::string>>{},
        std::nullopt,
        scanCase.rawConvertible);
  }

 private:
  // Writes the rows of 'keys' in the layout of Paimon primary-key files,
  // [_KEY_id, _SEQUENCE_NUMBER, _VALUE_KIND, table columns], with sequence
  // numbers from 'sequenceNumber' on and values drawn from 'rng'.
  PaimonDataFile writeFile(
      const std::vector<int64_t>& keys,
      bool partial,
      int32_t level,
      const ScanCase& scanCase,
      int64_t& sequenceNumber,
      std::mt19937_64& rng) {
    const auto numRows = static_cast<vector_size_t>(keys.size());
    const auto firstSequenceNumber = sequenceNumber;
    sequenceNumber += numRows;
    const auto isNull = [&](vector_size_t /*row*/) {
      return partial && rng() % 2 == 0;
    };
    auto id = maker_.flatVector<int64_t>(
        numRows, [&](vector_size_t row) { return keys[row]; });
    auto rows = maker_.rowVector(
        {"_KEY_id",
         "_SEQUENCE_NUMBER",
         "_VALUE_KIND",
         "id",
         "a",
         "b",
         "c",
         "d"},
        {id,
         maker_.flatVector<int64_t>(
             numRows,
             [&](vector_size_t row) { return firstSequenceNumber + row; }),
         maker_.flatVector<int8_t>(
             numRows, [](vector_size_t /*row*/) { return int8_t{0}; }),
         id,
         maker_.flatVector<int64_t>(
             numRows,
             [&](vector_size_t /*row*/) {
               return static_cast<int64_t>(rng() % 1'000'000);
             },
             isNull),
         maker_.flatVector<double>(
             numRows,
             [&](vector_size_t /*row*/) {
               return static_cast<double>(rng() % 1'000'000) / 7;
             },
             isNull),
         maker_.flatVector<StringView>(
             numRows,
             [&](vector_size_t /*row*/) {
               return StringView(strings_[rng() % strings_.size()]);
             },
             isNull),
         maker_.flatVector<int32_t>(
             numRows,
             [&](vector_size_t /*row*/) {
               return static_cast<int32_t>(rng() % 1'000);
             },
             isNull)});
    const auto path =
        fmt::format("{}/{}-{}.data", directory_, scanCase.name, fileCount_++);
    writeRows(path, rows);

    PaimonDataFile file;
    file.path = path;
    file.fileFormat = fileFormat_;
    file.rowCount = numRows;
    file.level = level;
    file.minSequenceNumber = firstSequenceNumber;
    file.maxSequenceNumber = sequenceNumber - 1;
    return file;
  }

  void writeRows(const std::string& path, const RowVectorPtr& rows) {
    if (fileFormat_ == dwio::common::FileFormat::DWRF) {
      auto dwrfOptions = std::make_shared<dwrf::DwrfWriterOptions>();
      setFileFieldIdAttributes(*rows->rowType(), dwrfOptions->schemaAttributes);
      dwio::common::WriterOptions options;
      options.schema = rows->type();
      options.formatSpecificOptions = std::move(dwrfOptions);
      auto writerPool = rootPool_->addAggregateChild("paimon_scan_writer");
      options.memoryPool = writerPool.get();
      auto sink = std::make_unique<dwio::common::WriteFileSink>(
          filesystems::getFileSystem(path, nullptr)->openFileForWrite(path),
          path);
      dwrf::Writer writer{std::move(sink), options};
      writer.write(rows);
      writer.close();
      return;
    }
#ifdef VELOX_ENABLE_NIMBLE
    nimble::WriterOptions options;
    setFileFieldIdAttributes(*rows->rowType(), options.schemaAttributes);
    nimble::Writer writer(
        rows->rowType(),
        std::make_unique<LocalWriteFile>(path, false, false),
        *pool_,
        std::move(options));
    writer.write(rows);
    writer.close();
#endif
  }

  // Writes a deletion vector of a random 'fraction' of 'numRows' rows as
  // Paimon Java does: a version byte, then a frame of the length, the magic
  // number, the 32-bit Roaring bitmap and the CRC, which readers skip. Returns
  // std::nullopt if no row is deleted, as a file without deleted rows has no
  // deletion vector.
  std::optional<PaimonDeletionFile>
  writeDeletionVector(int64_t numRows, double fraction, std::mt19937_64& rng) {
    std::bernoulli_distribution deleted(fraction);
    std::vector<int64_t> positions;
    for (int64_t row = 0; row < numRows; ++row) {
      if (deleted(rng)) {
        positions.push_back(row);
      }
    }
    if (positions.empty()) {
      return std::nullopt;
    }
    hive::iceberg::DeletionVectorWriter vectorWriter;
    vectorWriter.addDeletedPositions(positions);
    // Positions below 2^32 form a single Roaring64 group. Dropping the group
    // count and key leaves its 32-bit Roaring bitmap.
    const auto bitmap =
        vectorWriter.serialize().substr(sizeof(uint64_t) + sizeof(uint32_t));
    const auto appendBigEndian = [](std::string& data, uint32_t value) {
      value = folly::Endian::big(value);
      data.append(reinterpret_cast<const char*>(&value), sizeof(value));
    };
    std::string data(1, '\1');
    const auto frameLength =
        static_cast<uint32_t>(sizeof(uint32_t) + bitmap.size());
    appendBigEndian(data, frameLength);
    appendBigEndian(data, 1'581'511'376);
    data += bitmap;
    appendBigEndian(data, 0);
    const auto path =
        fmt::format("{}/deletion-vector-{}.index", directory_, fileCount_++);
    std::ofstream out(path, std::ios::binary);
    out.write(data.data(), static_cast<std::streamsize>(data.size()));
    out.close();
    VELOX_CHECK(out.good(), "Failed to write deletion vector: {}", path);
    return PaimonDeletionFile(
        path, /*offset=*/1, frameLength, positions.size());
  }

  memory::MemoryPool* const rootPool_;
  memory::MemoryPool* const pool_;
  const std::string directory_;
  const dwio::common::FileFormat fileFormat_;
  const std::vector<std::string> strings_;
  test::VectorMaker maker_;
  int32_t fileCount_{0};
};

std::shared_ptr<PaimonTableHandle> makeTableHandle(const ScanCase& scanCase) {
  return std::make_shared<PaimonTableHandle>(
      kConnectorId,
      "paimon_table",
      /*schemaId=*/0,
      tableType(),
      tableFieldIds(),
      PaimonTableType::kPrimaryKey,
      /*partitionKeys=*/std::vector<std::string>{},
      scanCase.options,
      common::SubfieldFilters{},
      /*remainingFilter=*/nullptr,
      /*filterColumnHandles=*/std::vector<connector::FileColumnHandlePtr>{},
      /*sampleRate=*/1.0,
      /*dbName=*/"",
      /*primaryKeys=*/std::vector<std::string>{"id"});
}

connector::ColumnHandleMap makeColumnHandles() {
  connector::ColumnHandleMap columns;
  for (column_index_t i = 0; i < tableType()->size(); ++i) {
    const auto& name = tableType()->nameOf(i);
    columns[name] = std::make_shared<PaimonColumnHandle>(
        name,
        i,
        connector::FileColumnHandle::ColumnType::kRegular,
        tableType()->childAt(i));
  }
  return columns;
}

// Rows a scan returns and a checksum of their values in order.
struct ScanResult {
  uint64_t numRows{0};
  uint64_t checksum{0};
};

// A split of a case, with its file rows and the result of its scan, made at
// the first run of the case.
struct ScanInput {
  std::shared_ptr<PaimonConnectorSplit> split;
  std::shared_ptr<PaimonTableHandle> tableHandle;
  uint64_t numFileRows{0};
  ScanResult result;
};

// Scans 'input' with 'connector' through a data source of memory pool 'pool'
// and passes each batch to 'consume'.
void scan(
    Connector& connector,
    const ScanInput& input,
    const connector::ColumnHandleMap& columns,
    memory::MemoryPool* pool,
    const std::function<void(const RowVectorPtr&)>& consume) {
  auto queryCtx = core::QueryCtx::create();
  const config::ConfigBase sessionProperties(
      std::unordered_map<std::string, std::string>{});
  auto connectorQueryCtx =
      ConnectorQueryCtx::Builder()
          .operatorPool(pool)
          .connectorPool(pool->parent())
          .sessionProperties(&sessionProperties)
          .expressionEvaluator(
              std::make_unique<exec::SimpleExpressionEvaluator>(
                  queryCtx.get(), pool))
          .queryId("paimon_scan_benchmark")
          .taskId("paimon_scan_benchmark")
          .planNodeId("scan")
          .build();
  auto source = connector.createDataSource(
      tableType(), input.tableHandle, columns, connectorQueryCtx.get());
  source->addSplit(input.split);
  auto future = ContinueFuture::makeEmpty();
  for (;;) {
    const auto result = source->next(FLAGS_paimon_scan_batch_rows, future);
    VELOX_CHECK(result.has_value());
    if (*result == nullptr) {
      return;
    }
    consume(*result);
  }
}

// Scans 'input' and returns the number of rows of the scan and a checksum of
// their values, which a change must keep.
ScanResult scanWithChecksum(
    Connector& connector,
    const ScanInput& input,
    const connector::ColumnHandleMap& columns,
    memory::MemoryPool* pool) {
  ScanResult result;
  scan(connector, input, columns, pool, [&](const RowVectorPtr& batch) {
    for (const auto& child : batch->children()) {
      child->loadedVector();
    }
    result.numRows += batch->size();
    for (vector_size_t row = 0; row < batch->size(); ++row) {
      result.checksum = bits::hashMix(result.checksum, batch->hashValueAt(row));
    }
  });
  return result;
}

// Registers the benchmark of each case. The benchmarks keep 'connector',
// 'tableWriter' and 'rootPool', which must outlive folly::runBenchmarks().
void registerBenchmarks(
    Connector* connector,
    TableWriter* tableWriter,
    memory::MemoryPool* rootPool) {
  const auto columns = makeColumnHandles();
  for (const auto& scanCase : scanCases()) {
    auto input = std::make_shared<ScanInput>();
    folly::addBenchmark(
        __FILE__,
        scanCase.name,
        [scanCase, input, connector, tableWriter, columns, rootPool](
            folly::UserCounters& counters, unsigned iterations) {
          // Writes the split and scans it for its rows and checksum on the
          // first run only, since a suspender adds noise to every run.
          if (input->split == nullptr) {
            folly::BenchmarkSuspender suspender;
            input->split = tableWriter->write(scanCase);
            input->tableHandle = makeTableHandle(scanCase);
            for (const auto& file : input->split->dataFiles()) {
              input->numFileRows += file.rowCount;
            }
            auto pool = rootPool->addLeafChild(
                fmt::format("{}_checksum", scanCase.name));
            input->result =
                scanWithChecksum(*connector, *input, columns, pool.get());
          }
          int64_t peakBytes{0};
          const auto heapBytes = threadAllocatedBytes();
          for (unsigned i = 0; i < iterations; ++i) {
            auto pool =
                rootPool->addLeafChild(fmt::format("{}_{}", scanCase.name, i));
            // Loads the columns, as a consumer of the scan does.
            scan(
                *connector,
                *input,
                columns,
                pool.get(),
                [](const RowVectorPtr& batch) {
                  for (const auto& child : batch->children()) {
                    folly::doNotOptimizeAway(child->loadedVector());
                  }
                });
            peakBytes = std::max(peakBytes, pool->peakBytes());
          }
          const auto allocatedBytes = threadAllocatedBytes() - heapBytes;
          const auto numFileRows = input->numFileRows * iterations;
          VELOX_CHECK_GT(numFileRows, 0);
          VELOX_CHECK_LE(numFileRows, std::numeric_limits<unsigned>::max());
          counters["out_rows"] = folly::UserMetric(
              static_cast<int64_t>(input->result.numRows),
              folly::UserMetric::Type::METRIC);
          counters["checksum"] = folly::UserMetric(
              static_cast<int64_t>(input->result.checksum % 1'000'000'007));
          counters["peak_B"] =
              folly::UserMetric(peakBytes, folly::UserMetric::Type::METRIC);
          counters["heap_B/row"] = folly::UserMetric(
              static_cast<double>(allocatedBytes) /
                  static_cast<double>(numFileRows),
              folly::UserMetric::Type::METRIC);
          return static_cast<unsigned>(numFileRows);
        });
  }
}

} // namespace
} // namespace facebook::velox::connector::paimon

int main(int argc, char** argv) {
  folly::Init init{&argc, &argv};
  VELOX_USER_CHECK_GT(
      FLAGS_paimon_scan_keys, 0, "--paimon_scan_keys must be positive");
  VELOX_USER_CHECK_GT(
      FLAGS_paimon_scan_batch_rows,
      0,
      "--paimon_scan_batch_rows must be positive");
  using namespace facebook::velox;
  memory::MemoryManager::initialize(memory::MemoryManager::Options{});
  filesystems::registerLocalFileSystem();
  dwrf::registerDwrfReaderFactory();
#ifdef VELOX_ENABLE_NIMBLE
  facebook::nimble::registerSelectiveNimbleReaderFactory();
#endif
  auto rootPool = memory::memoryManager()->addRootPool("paimon_scan_benchmark");
  auto writerPool = rootPool->addLeafChild("paimon_scan_benchmark_writer");
  const auto directory = common::testutil::TempDirectoryPath::create();
  const auto connector =
      connector::paimon::PaimonConnectorFactory().newConnector(
          connector::paimon::kConnectorId,
          std::make_shared<config::ConfigBase>(
              std::unordered_map<std::string, std::string>{}));
  // Reads --paimon_scan_format, so an unsupported format fails here.
  connector::paimon::TableWriter tableWriter(
      rootPool.get(), writerPool.get(), directory->getPath());
  connector::paimon::registerBenchmarks(
      connector.get(), &tableWriter, rootPool.get());
  folly::runBenchmarks();
  return 0;
}
