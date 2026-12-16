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

#include "velox/exec/benchmarks/WindowBenchmarkBase.h"

#include <folly/Benchmark.h>

#include "velox/exec/Cursor.h"
#include "velox/exec/OperatorType.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"
#include "velox/functions/prestosql/registration/RegistrationFunctions.h"
#include "velox/functions/prestosql/window/WindowFunctionsRegistration.h"
#include "velox/parse/TypeResolver.h"

namespace facebook::velox::exec::test {
namespace {

// Returns 'nanos' per iteration in seconds.
folly::UserMetric toSeconds(uint64_t nanos, unsigned iterations) {
  return folly::UserMetric(
      static_cast<double>(nanos) / iterations / 1e9,
      folly::UserMetric::Type::TIME);
}

} // namespace

WindowBenchmarkBase::WindowBenchmarkBase() {
  functions::prestosql::registerAllScalarFunctions();
  aggregate::prestosql::registerAllAggregateFunctions();
  window::prestosql::registerAllWindowFunctions();
  parse::registerTypeResolver();
}

void WindowBenchmarkBase::addBenchmark(
    std::string name,
    core::PlanNodePtr plan,
    int64_t numOutputRows,
    std::unordered_map<std::string, std::string> configs,
    std::source_location location) {
  plans_.push_back(std::move(plan));
  folly::addBenchmark(
      location.file_name(),
      std::move(name),
      [this, index = plans_.size() - 1, numOutputRows, configs](
          folly::UserCounters& counters, unsigned iterations) {
        CpuWallTiming windowTiming;
        CpuWallTiming outputTiming;
        for (unsigned i = 0; i < iterations; ++i) {
          std::unique_ptr<TaskCursor> cursor;
          BENCHMARK_SUSPEND {
            CursorParameters params;
            params.planNode = plans_[index];
            params.serialExecution = true;
            params.queryConfigs = configs;
            cursor = TaskCursor::create(params);
          }

          const auto numRows = cursor->countRows();

          BENCHMARK_SUSPEND {
            VELOX_CHECK_EQ(static_cast<int64_t>(numRows), numOutputRows);
            for (const auto& pipeline :
                 cursor->task()->taskStats().pipelineStats) {
              for (const auto& operatorStats : pipeline.operatorStats) {
                if (operatorStats.operatorType == OperatorType::kWindow) {
                  // finishTiming holds Window::noMoreInput(), which sorts
                  // the input of a non-streaming Window.
                  windowTiming.add(operatorStats.addInputTiming);
                  windowTiming.add(operatorStats.finishTiming);
                  windowTiming.add(operatorStats.getOutputTiming);
                  outputTiming.add(operatorStats.getOutputTiming);
                }
              }
            }
          }
        }

        BENCHMARK_SUSPEND {
          counters["rows"] =
              folly::UserMetric(numOutputRows, folly::UserMetric::Type::METRIC);
          counters["windowCpu"] = toSeconds(windowTiming.cpuNanos, iterations);
          counters["windowWall"] =
              toSeconds(windowTiming.wallNanos, iterations);
          counters["outputCpu"] = toSeconds(outputTiming.cpuNanos, iterations);
        }
        return iterations;
      });
}

} // namespace facebook::velox::exec::test
