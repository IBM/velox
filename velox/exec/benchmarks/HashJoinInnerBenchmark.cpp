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
#include <folly/init/Init.h>

#include "velox/common/memory/Memory.h"
#include "velox/core/QueryConfig.h"
#include "velox/exec/benchmarks/HashJoinBenchmarkBase.h"

using namespace facebook::velox;
using namespace facebook::velox::exec::test;

namespace {

constexpr vector_size_t kBatchSize = 10'000;
constexpr int64_t kNumProbeRows = 100'000;
constexpr int32_t kNumBuildRows = 4;
// Elements of the REAL array in each build row: 64 KB.
constexpr vector_size_t kArraySize = 16'384;

class HashJoinInnerBenchmark : public HashJoinBenchmarkBase {
 public:
  HashJoinInnerBenchmark() : HashJoinBenchmarkBase(kBatchSize) {}

  // Returns 'kNumBuildRows' rows with keys 0 and up and a large array each.
  std::vector<RowVectorPtr> makeBuild() {
    return {makeRowVector(
        {"u0", "u1"},
        {makeFlatVector<int64_t>(kNumBuildRows, [](auto row) { return row; }),
         makeArrayVector<float>(
             kNumBuildRows,
             [](auto /*row*/) { return kArraySize; },
             [](auto index) { return index; })})};
  }

  // Returns 'kNumProbeRows' rows that each match one build row.
  std::vector<RowVectorPtr> makeProbe() {
    return makeBatches(
        {"t0"}, kNumProbeRows, [](int64_t row) { return row % kNumBuildRows; });
  }
};

} // namespace

int main(int argc, char** argv) {
  folly::Init init{&argc, &argv};
  memory::MemoryManager::initialize(memory::MemoryManager::Options{});

  HashJoinInnerBenchmark benchmark;
  const auto build = benchmark.makeBuild();
  const auto probe = benchmark.makeProbe();
  for (const auto dictionary : {false, true}) {
    benchmark.addBenchmark(
        fmt::format(
            "build_4_rows_64KB_dictionary_{}", dictionary ? "on" : "off"),
        {.joinType = core::JoinType::kInner,
         .configs =
             {{core::QueryConfig::kHashProbeDictionaryBuildMaxRows,
               dictionary ? std::to_string(kNumBuildRows) : "0"}},
         .expectedNumOutputRows = kNumProbeRows},
        probe,
        build);
  }

  folly::runBenchmarks();
  return 0;
}
