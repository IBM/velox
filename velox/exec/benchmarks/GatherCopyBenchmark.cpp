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

#include "velox/exec/OperatorUtils.h"
#include "velox/vector/fuzzer/VectorFuzzer.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

using namespace facebook::velox;

namespace {

constexpr vector_size_t kBatchSize{1'024};
constexpr int32_t kNumSources{16};

class GatherCopyBenchmark : public test::VectorTestBase {
 public:
  // Copies 'iterations' batches of kBatchSize rows of a column of 'type'. Each
  // batch takes runs of 'runLength' consecutive rows from each of kNumSources
  // sources in turn, as a merge of sorted spill runs does. Returns the number
  // of copied rows.
  unsigned
  run(const TypePtr& type, vector_size_t runLength, unsigned iterations) {
    folly::BenchmarkSuspender suspender;
    const auto rowType = ROW("c0", type);
    VectorFuzzer::Options options;
    options.vectorSize = kBatchSize;
    options.nullRatio = 0;
    options.containerLength = 4;
    options.stringLength = 20;
    options.stringVariableLength = false;
    VectorFuzzer fuzzer(options, pool());
    std::vector<RowVectorPtr> sourceVectors;
    sourceVectors.reserve(kNumSources);
    for (int32_t i = 0; i < kNumSources; ++i) {
      sourceVectors.push_back(fuzzer.fuzzInputFlatRow(rowType));
    }
    std::vector<const RowVector*> sources;
    std::vector<vector_size_t> sourceIndices;
    sources.reserve(kBatchSize);
    sourceIndices.reserve(kBatchSize);
    for (vector_size_t row = 0; row < kBatchSize; ++row) {
      const auto runIndex = row / runLength;
      sources.push_back(sourceVectors.at(runIndex % kNumSources).get());
      sourceIndices.push_back(
          runIndex / kNumSources * runLength + row % runLength);
    }
    for (unsigned i = 0; i < iterations; ++i) {
      auto target = BaseVector::create<RowVector>(rowType, kBatchSize, pool());
      suspender.dismiss();
      exec::gatherCopy(target.get(), 0, kBatchSize, sources, sourceIndices);
      suspender.rehire();
      folly::doNotOptimizeAway(target);
    }
    return iterations * kBatchSize;
  }
};

} // namespace

int main(int argc, char** argv) {
  folly::Init init{&argc, &argv};
  memory::MemoryManager::initialize(memory::MemoryManager::Options{});
  GatherCopyBenchmark benchmark;
  const std::vector<std::pair<std::string, TypePtr>> types{
      {"bigint", BIGINT()},
      {"array", ARRAY(BIGINT())},
      {"map", MAP(INTEGER(), BIGINT())},
      {"row", ROW({BIGINT(), VARCHAR()})},
  };
  for (const auto& [name, type] : types) {
    for (const vector_size_t runLength : {1, 4, 32, kBatchSize}) {
      folly::addBenchmark(
          __FILE__,
          fmt::format("{}_run{}", name, runLength),
          [&benchmark, type, runLength](unsigned iterations) {
            return benchmark.run(type, runLength, iterations);
          });
    }
  }
  folly::runBenchmarks();
  return 0;
}
