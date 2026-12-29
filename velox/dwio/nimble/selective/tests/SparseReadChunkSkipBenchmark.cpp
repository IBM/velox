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

/// Measures selective reads that keep a few rows spread over many chunks, on
/// the same data written without and with chunk stats. Without chunk stats, a
/// read batch loads, and so decompresses, the chunk where it starts and every
/// chunk between the kept rows it reads. With them, reads go straight to the
/// chunks of kept rows with the stream index.
///
/// The first part reads ROW(key BIGINT, s VARCHAR, a ARRAY(VARCHAR)). 'key'
/// holds the row numbers in random order, so chunk stats cannot prune chunks
/// for the filter on it, which keeps evenly spaced rows. 's' is a 1 KB string,
/// and 'a' holds 0 to 7 strings of 256 bytes. The writer cuts chunks of 512 KB
/// to 1 MB raw, and stripes of 32 MB raw. A batch never spans stripes, so a
/// batch of all rows reads a whole stripe.
///
/// The second part reads ROW(key BIGINT, v), where 'v' is a VARCHAR of 256
/// bytes or a BIGINT with 64 or 1,024 distinct values, so the writer encodes it
/// as a dictionary, in about 100 chunks. It reads with zero-copy strings,
/// preserved dictionaries and dictionary-aware reads, so VARCHAR values come
/// out as dictionaries.
///
/// The third part reads ROW(key BIGINT, s VARCHAR), where the writer encodes
/// 's' with FSST. 's' holds URLs such as "https://a.com/photo/feed/1234567",
/// of 25 to 37 bytes (33 on average): one per row in 1M rows, or 10 separated
/// by spaces, 335 bytes on average, in 100K rows. Either column holds about
/// 33 MB. Reads keep 1%, 5%, 10% or 20% of the rows, evenly spaced, or all of
/// them, in batches of 1,024 rows. FSST checks the escape codes at the end of
/// each row that a read decodes. Without deferred decoding, it also checks
/// every row that a read skips.
///
/// Run:
///   buck2 run @//mode/opt \
///     fbcode//velox/dwio/nimble/selective/tests:sparse_read_chunk_skip_benchmark
///
/// --parts, --kept_rows, --batch_rows, --chunk_stats, --deferred_decoding,
/// --value_type, --distinct and --urls run one cell or a few, for example to
/// profile it or count its instructions; --decompressions prints the payload
/// decompressions of each column.
///
/// Read wall time in ms (opt mode, 100K rows, ~100 chunks per column) with
/// eager -> deferred decoding, and the payload decompressions of 's' per read
/// in parentheses. Each value is the median of 5 runs per mode, alternating
/// the modes on one pinned CPU, and each run takes the fastest of --num_runs
/// (5) reads. Without chunk stats, deferred decoding decodes only the chunks
/// that reads take rows from. With chunk stats, reads load only those chunks,
/// so both modes decompress the same payloads. With 400 kept rows every chunk
/// holds one, so all chunks are decoded either way.
///  kept rows  batch   no chunk stats          chunk stats
///  4          1024    270 (87) -> 78 (4)      79 (4) -> 78 (4)
///  4          10000   267 (87) -> 81 (4)      79 (4) -> 80 (4)
///  4          stripe  268 (87) -> 80 (4)      81 (4) -> 79 (4)
///  40         1024    294 (98) -> 167 (40)    167 (40) -> 167 (40)
///  40         10000   291 (98) -> 166 (40)    166 (40) -> 167 (40)
///  40         stripe  295 (98) -> 165 (40)    165 (40) -> 165 (40)
///  400        1024    298 (100) -> 297 (100)  301 (100) -> 297 (100)
///  400        10000   297 (100) -> 296 (100)  297 (100) -> 295 (100)
///  400        stripe  296 (100) -> 297 (100)  294 (100) -> 297 (100)
///  all        1024    306 (100) -> 307 (100)  307 (100) -> 307 (100)
///  all        10000   305 (100) -> 306 (100)  306 (100) -> 302 (100)
///  all        stripe  304 (100) -> 303 (100)  304 (100) -> 304 (100)
///
/// Dictionary-encoded 'v' (400K rows, ~100 chunks), the same measures with
/// the payload decompressions of 'v'. A VARCHAR batch read as a dictionary
/// merges the dictionary of every chunk it spans, so a whole-stripe batch
/// decodes every chunk either way. These cells are small, and move by up to
/// 10% between builds that run the same instructions.
///  values       kept batch  no chunk stats           chunk stats
///  VARCHAR/64   4    1024   13.6 (186) -> 8.7 (8)    9.1 (8) -> 8.8 (8)
///  VARCHAR/64   4    10000  13.1 (186) -> 8.1 (8)    8.4 (8) -> 8.2 (8)
///  VARCHAR/64   4    stripe 13.0 (186) -> 13.1 (186) 8.4 (10) -> 8.4 (10)
///  VARCHAR/64   40   1024   15.5 (210) -> 11.7 (90)  12.1 (90) -> 12.2 (90)
///  VARCHAR/64   40   10000  14.6 (210) -> 14.1 (186) 13.3 (160) -> 13.1 (160)
///  VARCHAR/64   40   stripe 14.3 (210) -> 13.6 (210) 10.9 (82) -> 10.2 (82)
///  VARCHAR/1024 4    1024   50 (186) -> 17.3 (8)     19.7 (8) -> 18.0 (8)
///  VARCHAR/1024 4    10000  49 (186) -> 16.4 (8)     18.9 (8) -> 17.2 (8)
///  VARCHAR/1024 4    stripe 51 (186) -> 49 (186)     19.1 (10) -> 17.0 (10)
///  VARCHAR/1024 40   1024   56 (210) -> 34 (90)      36 (90) -> 33 (90)
///  VARCHAR/1024 40   10000  57 (210) -> 51 (186)     48 (160) -> 46 (160)
///  VARCHAR/1024 40   stripe 57 (210) -> 54 (210)     33 (82) -> 32 (82)
///  BIGINT/64    4    1024   9.3 (88) -> 7.8 (4)      8.2 (4) -> 7.7 (4)
///  BIGINT/64    4    10000  8.8 (88) -> 7.1 (4)      7.5 (4) -> 7.1 (4)
///  BIGINT/64    4    stripe 8.6 (88) -> 7.1 (4)      7.5 (4) -> 7.1 (4)
///  BIGINT/64    40   1024   10.2 (99) -> 9.0 (40)    9.4 (40) -> 9.1 (40)
///  BIGINT/64    40   10000  9.6 (99) -> 8.2 (40)     8.8 (40) -> 8.3 (40)
///  BIGINT/64    40   stripe 9.3 (99) -> 8.0 (40)     8.5 (40) -> 8.1 (40)
///  BIGINT/1024  4    1024   11.1 (88) -> 8.5 (4)     8.9 (4) -> 8.2 (4)
///  BIGINT/1024  4    10000  10.3 (88) -> 7.7 (4)     8.2 (4) -> 7.6 (4)
///  BIGINT/1024  4    stripe 10.3 (88) -> 7.5 (4)     8.2 (4) -> 7.5 (4)
///  BIGINT/1024  40   1024   12.0 (99) -> 10.0 (40)   10.6 (40) -> 10.1 (40)
///  BIGINT/1024  40   10000  11.3 (99) -> 9.1 (40)    9.9 (40) -> 9.1 (40)
///  BIGINT/1024  40   stripe 11.0 (99) -> 8.8 (40)    9.6 (40) -> 8.8 (40)
///
/// FSST-encoded 's' of 1 or 10 URLs per row, read wall time in ms and user
/// instructions per read in millions, with eager -> deferred decoding and no
/// chunk stats. Every chunk holds kept rows, so chunk stats skip none, and
/// every read decompresses all chunks of 's' (47 or 34 per read). Read time is
/// the median of 6 runs per mode, alternating the modes on one pinned CPU,
/// each run the fastest of --num_runs (5) reads. Instructions are (6 reads - 1
/// read) / 5 with perf stat, the mean of 2 runs. With short strings, deferred
/// decoding runs 4-8% fewer instructions at 1% to 20% of the rows, but read
/// time moves by less than its spread between runs.
///  urls kept  read ms        instructions (M)
///  1    1%    54.7 -> 53.7   270.8 -> 250.0
///  1    5%    56.2 -> 55.5   284.3 -> 265.1
///  1    10%   57.3 -> 57.6   300.8 -> 282.6
///  1    20%   61.6 -> 60.6   335.4 -> 321.0
///  1    100%  78.3 -> 79.6   390.0 -> 392.8
///  10   1%    22.0 -> 21.2   90.5 -> 87.6
///  10   5%    21.6 -> 21.8   94.3 -> 92.4
///  10   10%   22.4 -> 22.8   98.8 -> 99.0
///  10   20%   23.4 -> 23.5   108.0 -> 105.7
///  10   100%  30.1 -> 30.4   158.9 -> 161.4

#include <algorithm>
#include <numeric>
#include <optional>
#include <random>
#include <string>
#include <string_view>

#include <fmt/format.h>
#include <folly/init/Init.h>

#include "velox/common/time/Timer.h"
#include "velox/dwio/common/Statistics.h"
#include "velox/dwio/nimble/common/Exceptions.h"
#include "velox/dwio/nimble/common/tests/NimbleFileWriter.h"
#include "velox/dwio/nimble/selective/SelectiveNimbleReader.h"
#include "velox/dwio/nimble/writer/FlushPolicy.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::nimble {
namespace {

using namespace facebook::velox;

// The cells to run and how, from command-line arguments that parseCells()
// takes out before folly::Init parses the rest.
struct Cells {
  // Parts to run, comma separated: strings, dictionaries, fsst. Empty runs all
  // of them.
  std::string parts;

  // Runs only the reads keeping this many rows; -1 runs only the reads of all
  // rows. 0 runs every count.
  int keptRows{0};

  // Runs only the reads with this many rows per batch; -1 runs only the reads
  // of whole stripes. 0 runs every size.
  int batchRows{0};

  // Files to read: "without" chunk stats, "with" them, or "both".
  std::string chunkStats{"both"};

  // Reads with deferred decoding "off", "on", or "both".
  std::string deferredDecoding{"both"};

  // Dictionaries part: runs only VARCHAR or BIGINT values. Empty runs both.
  std::string valueType;

  // Dictionaries part: runs only this many distinct values. 0 runs both.
  int distinct{0};

  // FSST part: runs only strings of this many URLs, 1 or 10. 0 runs both.
  int urls{0};

  // Reads per cell; each cell takes the fastest.
  int numRuns{5};

  // Prints the payload decompressions of each measured column.
  bool decompressions{false};
};

Cells& cells() {
  static Cells instance;
  return instance;
}

// Takes the --parts, --kept_rows, --batch_rows, --chunk_stats,
// --deferred_decoding, --value_type, --distinct, --urls, --num_runs and
// --decompressions arguments out of 'argv' into cells().
void parseCells(int& argc, char** argv) {
  auto& result = cells();
  int kept{1};
  for (int index = 1; index < argc; ++index) {
    const std::string_view argument{argv[index]};
    const auto equals = argument.find('=');
    const auto name = argument.substr(0, equals);
    const auto value = equals == std::string_view::npos
        ? std::string_view{}
        : argument.substr(equals + 1);
    if (name == "--parts") {
      result.parts = value;
    } else if (name == "--kept_rows") {
      result.keptRows = std::stoi(std::string(value));
    } else if (name == "--batch_rows") {
      result.batchRows = std::stoi(std::string(value));
    } else if (name == "--chunk_stats") {
      result.chunkStats = value;
    } else if (name == "--deferred_decoding") {
      result.deferredDecoding = value;
    } else if (name == "--value_type") {
      result.valueType = value;
    } else if (name == "--distinct") {
      result.distinct = std::stoi(std::string(value));
    } else if (name == "--urls") {
      result.urls = std::stoi(std::string(value));
    } else if (name == "--num_runs") {
      result.numRuns = std::stoi(std::string(value));
    } else if (name == "--decompressions") {
      result.decompressions = true;
    } else {
      argv[kept++] = argv[index];
    }
  }
  argc = kept;

  // A misspelled value would select no cells, and print nothing, rather than
  // fail.
  std::string_view parts{result.parts};
  while (!parts.empty()) {
    const auto comma = parts.find(',');
    const auto part = parts.substr(0, comma);
    NIMBLE_USER_CHECK(
        part == "strings" || part == "dictionaries" || part == "fsst",
        "--parts must list strings, dictionaries or fsst: {}",
        result.parts);
    parts = comma == std::string_view::npos ? std::string_view{}
                                            : parts.substr(comma + 1);
  }
  NIMBLE_USER_CHECK(
      result.chunkStats == "with" || result.chunkStats == "without" ||
          result.chunkStats == "both",
      "--chunk_stats must be with, without or both: {}",
      result.chunkStats);
  NIMBLE_USER_CHECK(
      result.deferredDecoding == "off" || result.deferredDecoding == "on" ||
          result.deferredDecoding == "both",
      "--deferred_decoding must be off, on or both: {}",
      result.deferredDecoding);
  NIMBLE_USER_CHECK(
      result.valueType.empty() || result.valueType == "VARCHAR" ||
          result.valueType == "BIGINT",
      "--value_type must be VARCHAR or BIGINT: {}",
      result.valueType);
  NIMBLE_USER_CHECK(
      result.urls == 0 || result.urls == 1 || result.urls == 10,
      "--urls must be 1 or 10: {}",
      result.urls);
  NIMBLE_USER_CHECK_GT(result.numRuns, 0, "--num_runs must be positive");
}

constexpr vector_size_t kNumRows{100'000};
constexpr vector_size_t kNumDictionaryRows{400'000};
constexpr vector_size_t kWriteBatchRows{4'096};

// FSST part: rows of one URL; strings of 10 URLs take a tenth of them.
constexpr vector_size_t kNumUrlRows{1'000'000};
constexpr int kUrlBatchRows{1'024};

// Times of one read.
struct ReadTimes {
  // Wall time of the next() loop.
  uint64_t readNanos;
  // Decode CPU time of each measured column, from the reader's decoding stats.
  std::vector<uint64_t> decodeNanos;

  // Payload decompressions of each measured column, from the same stats.
  std::vector<uint64_t> decompressions;
};

// Returns true if 'flag' selects 'value': 0 selects every value, -1 selects
// 'allValue', and any other flag selects itself.
bool selected(int flag, int value, int allValue) {
  return flag == 0 || (flag == -1 ? value == allValue : value == flag);
}

// Returns true if cells().chunkStats selects the file with chunk stats or
// without them, as 'chunkStats' says.
bool chunkStatsSelected(bool chunkStats) {
  return cells().chunkStats == "both" ||
      cells().chunkStats == (chunkStats ? "with" : "without");
}

// Returns true if cells().deferredDecoding selects reads with deferred
// decoding on or off, as 'deferredDecoding' says.
bool deferredDecodingSelected(bool deferredDecoding) {
  return cells().deferredDecoding == "both" ||
      cells().deferredDecoding == (deferredDecoding ? "on" : "off");
}

// Settings of one read.
struct ReadOptions {
  // Rows per next() call; a call never reads past the end of a stripe.
  int batchSize;
  // Reads string dictionaries as dictionaries.
  bool dictionaryReads;
  // Decodes each chunk on its first read instead of when it loads.
  bool deferredDecoding{false};
};

const dwio::common::DecodingStats& decodingStats(
    const dwio::common::RuntimeStats& stats,
    uint32_t node) {
  const auto nodeStats = stats.columnStats.find(node);
  NIMBLE_CHECK(nodeStats != stats.columnStats.end(), "Missing column stats");
  const auto format = nodeStats->second.find(dwio::common::FileFormat::NIMBLE);
  NIMBLE_CHECK(
      format != nodeStats->second.end() &&
          format->second.decodingStats.has_value(),
      "Missing decoding stats");
  return *format->second.decodingStats;
}

// Returns the numbers 0 to 'numRows' - 1 in random order.
std::vector<int64_t> shuffledRowNumbers(vector_size_t numRows) {
  std::vector<int64_t> rowNumbers(numRows);
  std::iota(rowNumbers.begin(), rowNumbers.end(), 0);
  std::shuffle(rowNumbers.begin(), rowNumbers.end(), std::mt19937(7));
  return rowNumbers;
}

// Returns a string of 'length' random lowercase letters.
std::string randomString(std::mt19937& rng, int length) {
  std::uniform_int_distribution<int> letter('a', 'z');
  std::string result(length, ' ');
  for (auto& character : result) {
    character = static_cast<char>(letter(rng));
  }
  return result;
}

// Writes 'batches' to an in-memory file with chunks of half to all of
// 'maxChunkRawSize' raw bytes and stripes of 32 MB raw. 'stringEncoding', if
// set, encodes every string stream; otherwise the writer picks encodings.
std::string writeFile(
    memory::MemoryPool& pool,
    const std::vector<VectorPtr>& batches,
    bool chunkStats,
    uint64_t maxChunkRawSize,
    std::optional<EncodingType> stringEncoding) {
  WriterOptions writerOptions;
  writerOptions.enableChunking = true;
  writerOptions.eagerChunking = true;
  writerOptions.minStreamChunkRawSize = maxChunkRawSize / 2;
  writerOptions.maxStreamChunkRawSize = maxChunkRawSize;
  writerOptions.enableChunkStats = chunkStats;
  writerOptions.flushPolicyFactory = [] {
    return std::make_unique<StripeRawSizeFlushPolicy>(32 << 20);
  };
  if (stringEncoding.has_value()) {
    writerOptions.encodingSelectionPolicyCreator =
        [defaultCreator = writerOptions.encodingSelectionPolicyCreator,
         manual =
             ManualEncodingSelectionPolicyFactory{
                 {{*stringEncoding, 1.0}}, CompressionOptions{}}](
            DataType dataType) -> std::unique_ptr<EncodingSelectionPolicyBase> {
      if (dataType == DataType::String) {
        return manual.createPolicy(dataType);
      }
      return defaultCreator(dataType);
    };
  }
  return test::createNimbleFile(
      pool, batches, writerOptions, /*flushAfterWrite=*/false);
}

std::string batchName(int batchSize, vector_size_t numRows) {
  return batchSize == numRows ? std::string("stripe")
                              : fmt::format("{}", batchSize);
}

// Writes the files of each part and prints the fastest read times of each
// query on the file without and the file with chunk stats, each with deferred
// decoding off and on.
class SparseReadChunkSkipBenchmark : public velox::test::VectorTestBase {
 public:
  SparseReadChunkSkipBenchmark() {
    registerSelectiveNimbleReaderFactory();
  }

  ~SparseReadChunkSkipBenchmark() {
    unregisterSelectiveNimbleReaderFactory();
  }

  // Reads long strings.
  void runLongStrings() {
    fmt::print(
        "{:<11}{:<8}{:>34}{:>34}{:>34}{:>34}\n",
        "keptRows",
        "batch",
        "no chunk stats: read / s / a",
        "deferred",
        "chunk stats: read / s / a",
        "deferred");
    const auto rowType =
        ROW({{"key", BIGINT()}, {"s", VARCHAR()}, {"a", ARRAY(VARCHAR())}});
    // Node ids of 's' and of the elements of 'a'. The root is node 0.
    const std::vector<uint32_t> nodes{2, 4};
    const auto batches = makeLongStrings();
    const auto withoutChunkStats = writeFile(
        *pool()->parent(),
        batches,
        /*chunkStats=*/false,
        1 << 20,
        /*stringEncoding=*/std::nullopt);
    const auto withChunkStats = writeFile(
        *pool()->parent(),
        batches,
        /*chunkStats=*/true,
        1 << 20,
        /*stringEncoding=*/std::nullopt);
    for (const vector_size_t numKept : {4, 40, 400, kNumRows}) {
      if (!selected(cells().keptRows, numKept, kNumRows)) {
        continue;
      }
      for (const int batchSize : {1'024, 10'000, kNumRows}) {
        if (!selected(cells().batchRows, batchSize, kNumRows)) {
          continue;
        }
        const ReadOptions options{batchSize, /*dictionaryReads=*/false};
        fmt::print(
            "{:<11}{:<8}{}\n",
            numKept == kNumRows ? std::string("all")
                                : fmt::format("{}", numKept),
            batchName(batchSize, kNumRows),
            readCells(
                withoutChunkStats,
                withChunkStats,
                rowType,
                nodes,
                keys_,
                numKept,
                options,
                /*width=*/34));
      }
    }
  }

  // Reads a dictionary-encoded VARCHAR and BIGINT column.
  void runDictionaries() {
    fmt::print(
        "\n{:<9}{:<10}{:<10}{:<8}{:>26}{:>26}{:>26}{:>26}\n",
        "type",
        "distinct",
        "keptRows",
        "batch",
        "no chunk stats: read / v",
        "deferred",
        "chunk stats: read / v",
        "deferred");
    for (const auto& type : std::vector<TypePtr>{VARCHAR(), BIGINT()}) {
      if (!cells().valueType.empty() && cells().valueType != type->toString()) {
        continue;
      }
      const auto rowType = ROW({{"key", BIGINT()}, {"v", type}});
      // Node id of 'v'.
      const std::vector<uint32_t> nodes{2};
      // 256-byte strings or 8-byte integers in about 100 chunks.
      const uint64_t maxChunkRawSize =
          (type->isVarchar() ? 256 : 8) * kNumDictionaryRows / 100;
      for (const int numDistinct : {64, 1'024}) {
        if (!selected(cells().distinct, numDistinct, numDistinct)) {
          continue;
        }
        const auto batches = makeDictionaryColumn(type, numDistinct);
        const auto withoutChunkStats = writeFile(
            *pool()->parent(),
            batches,
            /*chunkStats=*/false,
            maxChunkRawSize,
            /*stringEncoding=*/std::nullopt);
        const auto withChunkStats = writeFile(
            *pool()->parent(),
            batches,
            /*chunkStats=*/true,
            maxChunkRawSize,
            /*stringEncoding=*/std::nullopt);
        for (const vector_size_t numKept : {4, 40}) {
          if (!selected(cells().keptRows, numKept, kNumDictionaryRows)) {
            continue;
          }
          for (const int batchSize : {1'024, 10'000, kNumDictionaryRows}) {
            if (!selected(cells().batchRows, batchSize, kNumDictionaryRows)) {
              continue;
            }
            const ReadOptions options{batchSize, /*dictionaryReads=*/true};
            fmt::print(
                "{:<9}{:<10}{:<10}{:<8}{}\n",
                type->toString(),
                numDistinct,
                numKept,
                batchName(batchSize, kNumDictionaryRows),
                readCells(
                    withoutChunkStats,
                    withChunkStats,
                    rowType,
                    nodes,
                    dictionaryKeys_,
                    numKept,
                    options,
                    /*width=*/26));
          }
        }
      }
    }
  }

  // Reads FSST-encoded URLs.
  void runFsst() {
    fmt::print(
        "\n{:<6}{:<6}{:>26}{:>26}{:>26}{:>26}\n",
        "urls",
        "kept",
        "no chunk stats: read / s",
        "deferred",
        "chunk stats: read / s",
        "deferred");
    const auto rowType = ROW({{"key", BIGINT()}, {"s", VARCHAR()}});
    // Node id of 's'.
    const std::vector<uint32_t> nodes{2};
    for (const int numUrls : {1, 10}) {
      if (!selected(cells().urls, numUrls, numUrls)) {
        continue;
      }
      const vector_size_t numRows = kNumUrlRows / numUrls;
      if (!selected(cells().batchRows, kUrlBatchRows, numRows)) {
        continue;
      }
      const auto keys = shuffledRowNumbers(numRows);
      const auto batches = makeUrls(keys, numUrls);
      const auto withoutChunkStats = writeFile(
          *pool()->parent(),
          batches,
          /*chunkStats=*/false,
          1 << 20,
          EncodingType::Fsst);
      const auto withChunkStats = writeFile(
          *pool()->parent(),
          batches,
          /*chunkStats=*/true,
          1 << 20,
          EncodingType::Fsst);
      for (const int percent : {1, 5, 10, 20, 100}) {
        const vector_size_t numKept = numRows / 100 * percent;
        if (!selected(cells().keptRows, numKept, numRows)) {
          continue;
        }
        const ReadOptions options{kUrlBatchRows, /*dictionaryReads=*/false};
        fmt::print(
            "{:<6}{:<6}{}\n",
            numUrls,
            fmt::format("{}%", percent),
            readCells(
                withoutChunkStats,
                withChunkStats,
                rowType,
                nodes,
                keys,
                numKept,
                options,
                /*width=*/26));
      }
    }
  }

 private:
  static std::string format(const ReadTimes& times) {
    auto result =
        fmt::format("{:.1f}", static_cast<double>(times.readNanos) / 1e6);
    for (size_t index = 0; index < times.decodeNanos.size(); ++index) {
      result += fmt::format(
          " / {:.1f}", static_cast<double>(times.decodeNanos[index]) / 1e6);
      if (cells().decompressions) {
        result += fmt::format(" ({}d)", times.decompressions[index]);
      }
    }
    return result;
  }

  // Returns the formatted best reads of the file without and the file with
  // chunk stats, each with deferred decoding off and on, in columns of 'width'
  // characters. A read that --chunk_stats or --deferred_decoding does not
  // select shows "-".
  std::string readCells(
      const std::string& withoutChunkStats,
      const std::string& withChunkStats,
      const RowTypePtr& rowType,
      const std::vector<uint32_t>& nodes,
      const std::vector<int64_t>& keys,
      vector_size_t numKept,
      ReadOptions options,
      int width) {
    std::string result;
    for (const bool chunkStats : {false, true}) {
      for (const bool deferredDecoding : {false, true}) {
        std::string cell{"-"};
        if (chunkStatsSelected(chunkStats) &&
            deferredDecodingSelected(deferredDecoding)) {
          options.deferredDecoding = deferredDecoding;
          cell = format(bestRead(
              chunkStats ? withChunkStats : withoutChunkStats,
              rowType,
              nodes,
              keys,
              numKept,
              options));
        }
        result += fmt::format("{:>{}}", cell, width);
      }
    }
    return result;
  }

  // Returns kNumRows rows in batches of kWriteBatchRows: 'key', a 1 KB string
  // 's', and 'a' with 0 to 7 strings of 256 bytes.
  std::vector<VectorPtr> makeLongStrings() {
    std::mt19937 rng(42);
    std::vector<VectorPtr> batches;
    for (vector_size_t firstRow = 0; firstRow < kNumRows;
         firstRow += kWriteBatchRows) {
      const auto numRows = std::min(kWriteBatchRows, kNumRows - firstRow);
      std::vector<vector_size_t> offsets;
      std::vector<std::string> elements;
      for (vector_size_t row = 0; row < numRows; ++row) {
        offsets.push_back(static_cast<vector_size_t>(elements.size()));
        const int numElements = (firstRow + row) % 8;
        for (int element = 0; element < numElements; ++element) {
          elements.push_back(randomString(rng, 256));
        }
      }
      batches.push_back(makeRowVector(
          {"key", "s", "a"},
          {makeFlatVector<int64_t>(
               numRows, [&](auto row) { return keys_[firstRow + row]; }),
           makeFlatVector<std::string>(
               numRows, [&](auto /*row*/) { return randomString(rng, 1'024); }),
           makeArrayVector(offsets, makeFlatVector<std::string>(elements))}));
    }
    return batches;
  }

  // Returns kNumDictionaryRows rows in batches of kWriteBatchRows: 'key' and
  // 'v' of 'type', which picks one of 'numDistinct' values at random.
  std::vector<VectorPtr> makeDictionaryColumn(
      const TypePtr& type,
      int numDistinct) {
    std::mt19937 rng(42);
    std::vector<std::string> strings;
    std::vector<int64_t> integers;
    for (int index = 0; index < numDistinct; ++index) {
      strings.push_back(randomString(rng, 256));
      integers.push_back(
          static_cast<int64_t>((static_cast<uint64_t>(rng()) << 32) | rng()));
    }
    std::uniform_int_distribution<int> pick(0, numDistinct - 1);
    std::vector<VectorPtr> batches;
    for (vector_size_t firstRow = 0; firstRow < kNumDictionaryRows;
         firstRow += kWriteBatchRows) {
      const auto numRows =
          std::min(kWriteBatchRows, kNumDictionaryRows - firstRow);
      const auto keys = makeFlatVector<int64_t>(
          numRows, [&](auto row) { return dictionaryKeys_[firstRow + row]; });
      VectorPtr values;
      if (type->isVarchar()) {
        values = makeFlatVector<std::string>(
            numRows, [&](auto /*row*/) { return strings[pick(rng)]; });
      } else {
        values = makeFlatVector<int64_t>(
            numRows, [&](auto /*row*/) { return integers[pick(rng)]; });
      }
      batches.push_back(makeRowVector({"key", "v"}, {keys, values}));
    }
    return batches;
  }

  // Returns a row for each of 'keys' in batches of kWriteBatchRows: 'key', and
  // 's' with 'numUrls' random URLs separated by spaces.
  std::vector<VectorPtr> makeUrls(
      const std::vector<int64_t>& keys,
      int numUrls) {
    static const std::vector<std::string> kWords{
        "alpha",
        "beta",
        "gamma",
        "delta",
        "photo",
        "video",
        "story",
        "reel",
        "feed",
        "profile",
        "search",
        "explore",
        "shop",
        "live",
        "news",
        "page"};
    std::mt19937 rng(42);
    std::uniform_int_distribution<size_t> word(0, kWords.size() - 1);
    std::uniform_int_distribution<int> id(0, 9'999'999);
    const auto makeString = [&](auto /*row*/) {
      std::string result;
      for (int index = 0; index < numUrls; ++index) {
        if (index > 0) {
          result += ' ';
        }
        const auto& first = kWords[word(rng)];
        const auto& second = kWords[word(rng)];
        result += fmt::format("https://a.com/{}/{}/{}", first, second, id(rng));
      }
      return result;
    };
    const auto numRows = static_cast<vector_size_t>(keys.size());
    std::vector<VectorPtr> batches;
    for (vector_size_t firstRow = 0; firstRow < numRows;
         firstRow += kWriteBatchRows) {
      const auto batchRows = std::min(kWriteBatchRows, numRows - firstRow);
      batches.push_back(makeRowVector(
          {"key", "s"},
          {makeFlatVector<int64_t>(
               batchRows, [&](auto row) { return keys[firstRow + row]; }),
           makeFlatVector<std::string>(batchRows, makeString)}));
    }
    return batches;
  }

  ReadTimes bestRead(
      const std::string& file,
      const RowTypePtr& rowType,
      const std::vector<uint32_t>& nodes,
      const std::vector<int64_t>& keys,
      vector_size_t numKept,
      const ReadOptions& options) {
    ReadTimes best{
        UINT64_MAX, std::vector<uint64_t>(nodes.size(), UINT64_MAX), {}};
    for (int run = 0; run < cells().numRuns; ++run) {
      const auto times = read(file, rowType, nodes, keys, numKept, options);
      best.readNanos = std::min(best.readNanos, times.readNanos);

      // Every read decompresses the same payloads.
      best.decompressions = times.decompressions;
      for (size_t index = 0; index < nodes.size(); ++index) {
        best.decodeNanos[index] =
            std::min(best.decodeNanos[index], times.decodeNanos[index]);
      }
    }
    return best;
  }

  // Reads 'file' once, keeping 'numKept' evenly spaced rows whose 'key' is in
  // 'keys', and returns the read time and the decode CPU of each of 'nodes'.
  ReadTimes read(
      const std::string& file,
      const RowTypePtr& rowType,
      const std::vector<uint32_t>& nodes,
      const std::vector<int64_t>& keys,
      vector_size_t numKept,
      const ReadOptions& options) {
    auto scanSpec = std::make_shared<common::ScanSpec>("root");
    scanSpec->addAllChildFields(*rowType);
    const auto numRows = static_cast<vector_size_t>(keys.size());
    if (numKept < numRows) {
      std::vector<int64_t> keptKeys;
      const auto step = numRows / numKept;
      for (vector_size_t index = 0; index < numKept; ++index) {
        keptKeys.push_back(keys[index * step + step / 2]);
      }
      scanSpec->childByName("key")->setFilter(
          common::createBigintValues(keptKeys, /*nullAllowed=*/false));
    }

    dwio::common::ReaderOptions readerOptions(pool(), scanSpec);
    auto reader =
        dwio::common::getReaderFactory(dwio::common::FileFormat::NIMBLE)
            ->createReader(
                std::make_unique<dwio::common::BufferedInput>(
                    std::make_shared<InMemoryReadFile>(file),
                    FileIoContext{.pool = pool()}),
                readerOptions);

    // The stripe loads in the timed loop rather than in createRowReader.
    dwio::common::RowReaderOptions rowReaderOptions;
    rowReaderOptions.setRequestedType(rowType);
    rowReaderOptions.setEagerFirstStripeLoad(false);
    rowReaderOptions.setNimblePreserveDictionaryEncoding(
        options.dictionaryReads);
    rowReaderOptions.setNimbleDictionaryAwareReads(options.dictionaryReads);
    rowReaderOptions.setNimbleDeferredDecoding(options.deferredDecoding);
    rowReaderOptions.setCollectColumnStats(true);
    auto rowReader = reader->createRowReader(rowReaderOptions);

    auto result = BaseVector::create(rowType, 0, pool());
    uint64_t readNanos{0};
    {
      NanosecondWallTimer timer(&readNanos);
      while (rowReader->next(options.batchSize, result) > 0) {
        // Projected columns load lazily; load them like a consumer would.
        for (auto& child : result->asUnchecked<RowVector>()->children()) {
          child = BaseVector::loadedVectorShared(child);
        }
      }
    }
    dwio::common::RuntimeStats stats;
    rowReader->updateRuntimeStats(stats);
    ReadTimes times{readNanos, {}, {}};
    for (const auto node : nodes) {
      const auto& nodeStats = decodingStats(stats, node);
      times.decodeNanos.push_back(nodeStats.decodeCPUTimeNanos.sum());
      times.decompressions.push_back(nodeStats.decompressCPUTimeNanos.count());
    }
    return times;
  }

  // The 'key' of each row of the long-string and the dictionary files.
  const std::vector<int64_t> keys_{shuffledRowNumbers(kNumRows)};
  const std::vector<int64_t> dictionaryKeys_{
      shuffledRowNumbers(kNumDictionaryRows)};
};

} // namespace
} // namespace facebook::nimble

int main(int argc, char** argv) {
  facebook::nimble::parseCells(argc, argv);
  folly::Init init{&argc, &argv};
  facebook::velox::memory::initializeMemoryManager(
      facebook::velox::memory::MemoryManager::Options{});
  facebook::nimble::SparseReadChunkSkipBenchmark benchmark;
  const auto partSelected = [](std::string_view part) {
    return facebook::nimble::cells().parts.empty() ||
        facebook::nimble::cells().parts.find(part) != std::string::npos;
  };
  if (partSelected("strings")) {
    benchmark.runLongStrings();
  }
  if (partSelected("dictionaries")) {
    benchmark.runDictionaries();
  }
  if (partSelected("fsst")) {
    benchmark.runFsst();
  }
  return 0;
}
