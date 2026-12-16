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

#include <fmt/format.h>
#include <folly/Benchmark.h>
#include <folly/Random.h>
#include <folly/init/Init.h>

#include <random>

#include "velox/common/memory/Memory.h"
#include "velox/exec/benchmarks/WindowBenchmarkBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"

DEFINE_int64(
    krange_rows,
    1'000'000,
    "Total number of input rows of each benchmark case.");
DEFINE_double(
    krange_null_ratio,
    0.05,
    "Fraction of rows whose ORDER BY key is null.");

using namespace facebook::velox;
using namespace facebook::velox::exec::test;

namespace {

// Rows per input vector.
constexpr vector_size_t kRowsPerVector = 10'000;

// k of the k RANGE frames.
constexpr int64_t kOffset = 10;

// Number of partitions in the multi-partition cases.
constexpr int64_t kNumPartitions = 100;

// Rows per ORDER BY key in the Keys::kPeers cases.
constexpr int64_t kRowsPerKey = 100;

// The aggregated column 'v' cycles through [0, kNumValues).
constexpr int64_t kNumValues = 97;

// Seed of the random keys and nulls.
constexpr uint32_t kSeed = 1;

// ORDER BY keys of a partition.
enum class Keys {
  // 0, 1, 2, ... in input order.
  kUnique,
  // Like kUnique, but each key is on kRowsPerKey consecutive rows. Keys with
  // many peers exercise the end bound search the most.
  kPeers,
  // Drawn uniformly from [0, partition size) in random order, so frames vary
  // in size.
  kRandom,
};

std::string keysName(Keys keys) {
  switch (keys) {
    case Keys::kUnique:
      return "unique";
    case Keys::kPeers:
      return fmt::format("{}peers", kRowsPerKey);
    case Keys::kRandom:
      return "random";
  }
  VELOX_UNREACHABLE();
}

// Measures Window operators with k RANGE PRECEDING / FOLLOWING frames in the
// shape of Presto plans: a project node computes the bound values s - k and
// s + k, and the frame refers to them as columns.
class KRangeWindowBenchmark : public WindowBenchmarkBase {
 public:
  // Adds the cases for one partition and for kNumPartitions partitions, each
  // with every kind of Keys. A fraction --krange_null_ratio of the keys, at
  // random rows, is null.
  void addBenchmarks() {
    const auto numRows = FLAGS_krange_rows;
    VELOX_CHECK_GE(
        numRows,
        kNumPartitions,
        "--krange_rows must be at least the number of partitions");
    for (const auto& [partitionName, rowsPerPartition] :
         std::vector<std::pair<std::string, int64_t>>{
             {"1P", numRows},
             {fmt::format("{}P", kNumPartitions), numRows / kNumPartitions}}) {
      for (const auto keys : {Keys::kUnique, Keys::kPeers, Keys::kRandom}) {
        addCases(
            fmt::format("{}_{}", partitionName, keysName(keys)),
            makeData(numRows, rowsPerPartition, keys),
            numRows);
      }
    }
  }

 private:
  // Makes 'numRows' rows in partitions of 'rowsPerPartition' consecutive rows,
  // with ORDER BY keys as described by 'keys'.
  std::vector<RowVectorPtr>
  makeData(int64_t numRows, int64_t rowsPerPartition, Keys keys) {
    std::mt19937 rng(kSeed);
    std::vector<RowVectorPtr> data;
    for (int64_t offset = 0; offset < numRows; offset += kRowsPerVector) {
      const auto size = static_cast<vector_size_t>(
          std::min<int64_t>(kRowsPerVector, numRows - offset));
      std::vector<std::optional<int64_t>> keyValues(size);
      for (auto row = 0; row < size; ++row) {
        const int64_t position = (offset + row) % rowsPerPartition;
        switch (keys) {
          case Keys::kUnique:
            keyValues[row] = position;
            break;
          case Keys::kPeers:
            keyValues[row] = position / kRowsPerKey;
            break;
          case Keys::kRandom:
            keyValues[row] = folly::Random::rand64(rowsPerPartition, rng);
            break;
        }
        if (folly::Random::randDouble01(rng) < FLAGS_krange_null_ratio) {
          keyValues[row] = std::nullopt;
        }
      }
      data.push_back(makeRowVector(
          {"p", "s", "v"},
          {
              makeFlatVector<int32_t>(
                  size,
                  [offset, rowsPerPartition](auto row) {
                    return (offset + row) / rowsPerPartition;
                  }),
              makeNullableFlatVector<int64_t>(keyValues),
              makeFlatVector<int64_t>(
                  size, [](auto row) { return row % kNumValues; }),
          }));
    }
    return data;
  }

  // Adds a benchmark of first_value() and sum() for each frame shape over
  // 'data', which has 'numRows' rows.
  void addCases(
      const std::string& name,
      const std::vector<RowVectorPtr>& data,
      int64_t numRows) {
    struct Frame {
      std::string name;
      std::string start;
      std::string end;
    };
    const std::vector<Frame> frames{
        {"precToCur", "off0 preceding", "current row"},
        {"curToFoll", "current row", "off1 following"},
        {"precToFoll", "off0 preceding", "off1 following"},
    };
    const std::vector<std::string> projections{
        "p",
        "s",
        "v",
        fmt::format("s - cast({} as bigint) as off0", kOffset),
        fmt::format("s + cast({} as bigint) as off1", kOffset)};
    // first_value() takes constant time per row, so frame bound computation
    // dominates. sum() aggregates over every row of a sliding frame.
    const std::vector<std::pair<std::string, std::string>> functions{
        {"first", "first_value"}, {"sum", "sum"}};
    for (const auto& [functionName, function] : functions) {
      for (const auto& frame : frames) {
        addBenchmark(
            fmt::format("{}_{}_{}", functionName, name, frame.name),
            PlanBuilder()
                .values(data)
                .project(projections)
                .window({fmt::format(
                    "{}(v) over (partition by p order by s range between {} and {})",
                    function,
                    frame.start,
                    frame.end)})
                .planNode(),
            numRows);
      }
    }
  }
};

} // namespace

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  memory::MemoryManager::initialize(memory::MemoryManager::Options{});
  KRangeWindowBenchmark benchmark;
  benchmark.addBenchmarks();
  folly::runBenchmarks();
  return 0;
}
