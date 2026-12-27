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

#include <folly/Benchmark.h>
#include <folly/init/Init.h>

#include "velox/common/memory/Memory.h"
#include "velox/core/QueryConfig.h"
#include "velox/exec/benchmarks/WindowBenchmarkBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"

using namespace facebook::velox;
using namespace facebook::velox::exec::test;

namespace {

constexpr int32_t kRowsPerVector = 10'000;
constexpr int32_t kOutputBatchRows = 1'000;

class RowsStreamingWindowBenchmark : public WindowBenchmarkBase {
 public:
  void addBenchmarks() {
    addBenchmarksForSize("10K", 1, 10'000);
    addBenchmarksForSize("100K", 10, 25'000);
    addBenchmarksForSize("1M", 100, 25'000);
    addStreamingBenchmark(
        "rowsStreamingWindowRankLargePeer_100K",
        makeData(
            /*numVectors=*/10,
            /*rowsPerPartition=*/100'000,
            /*singlePeerGroup=*/true),
        {"rank() over (partition by p order by s)"});
  }

 private:
  std::vector<RowVectorPtr>
  makeData(int32_t numVectors, int32_t rowsPerPartition, bool singlePeerGroup) {
    std::vector<RowVectorPtr> data;
    data.reserve(numVectors);
    const auto rowType = ROW({"p", "s", "v"}, {INTEGER(), INTEGER(), BIGINT()});
    for (auto vectorIndex = 0; vectorIndex < numVectors; ++vectorIndex) {
      data.push_back(makeRowVector(
          rowType->names(),
          {
              makeFlatVector<int32_t>(
                  kRowsPerVector,
                  [vectorIndex, rowsPerPartition](auto row) {
                    const auto globalRow = vectorIndex * kRowsPerVector + row;
                    return globalRow / rowsPerPartition;
                  }),
              makeFlatVector<int32_t>(
                  kRowsPerVector,
                  [vectorIndex, rowsPerPartition, singlePeerGroup](auto row) {
                    const auto globalRow = vectorIndex * kRowsPerVector + row;
                    return singlePeerGroup ? 0 : globalRow % rowsPerPartition;
                  }),
              makeFlatVector<int64_t>(
                  kRowsPerVector, [](auto row) { return row % 97; }),
          }));
    }
    return data;
  }

  void addBenchmarksForSize(
      const std::string& sizeName,
      int32_t numVectors,
      int32_t rowsPerPartition) {
    auto data =
        makeData(numVectors, rowsPerPartition, /*singlePeerGroup=*/false);
    addStreamingBenchmark(
        "rowsStreamingWindowRank_" + sizeName,
        data,
        {"rank() over (partition by p order by s)"});
    addStreamingBenchmark(
        "rowsStreamingWindowSum_" + sizeName,
        data,
        {"sum(v) over (partition by p order by s)"});
    addStreamingBenchmark(
        "rowsStreamingWindowRankAndSum_" + sizeName,
        data,
        {"rank() over (partition by p order by s)",
         "sum(v) over (partition by p order by s)"});
    addStreamingBenchmark(
        "rowsStreamingWindowSevenFunctions_" + sizeName,
        data,
        {"rank() over (partition by p order by s)",
         "dense_rank() over (partition by p order by s)",
         "row_number() over (partition by p order by s)",
         "sum(v) over (partition by p order by s)",
         "count(v) over (partition by p order by s)",
         "min(v) over (partition by p order by s)",
         "max(v) over (partition by p order by s)"});

    // The cases above omit the frame clause, which parses to RANGE. Only a
    // ROWS frame reaches the retained-byte throttle, so these measure it.
    addStreamingBenchmark(
        "rowsStreamingWindowRankRowsFrame_" + sizeName,
        data,
        {rowsFrame("rank()")});
    addStreamingBenchmark(
        "rowsStreamingWindowSumRowsFrame_" + sizeName,
        data,
        {rowsFrame("sum(v)")});
    addStreamingBenchmark(
        "rowsStreamingWindowRankAndSumRowsFrame_" + sizeName,
        data,
        {rowsFrame("rank()"), rowsFrame("sum(v)")});
    addStreamingBenchmark(
        "rowsStreamingWindowSevenFunctionsRowsFrame_" + sizeName,
        data,
        {rowsFrame("rank()"),
         rowsFrame("dense_rank()"),
         rowsFrame("row_number()"),
         rowsFrame("sum(v)"),
         rowsFrame("count(v)"),
         rowsFrame("min(v)"),
         rowsFrame("max(v)")});
  }

  static std::string rowsFrame(const std::string& call) {
    return call +
        " over (partition by p order by s rows between unbounded preceding "
        "and current row)";
  }

  // Registers a benchmark of 'windowFunctions' in a streaming Window over
  // 'data'.
  void addStreamingBenchmark(
      const std::string& name,
      const std::vector<RowVectorPtr>& data,
      const std::vector<std::string>& windowFunctions) {
    addBenchmark(
        name,
        PlanBuilder().values(data).streamingWindow(windowFunctions).planNode(),
        data.size() * kRowsPerVector,
        {{core::QueryConfig::kPreferredOutputBatchRows,
          std::to_string(kOutputBatchRows)}});
  }
};

} // namespace

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  memory::MemoryManager::initialize(memory::MemoryManager::Options{});
  RowsStreamingWindowBenchmark benchmark;
  benchmark.addBenchmarks();
  folly::runBenchmarks();
  return 0;
}
