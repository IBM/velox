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

#pragma once

#include <source_location>
#include <string>
#include <unordered_map>
#include <vector>

#include "velox/core/PlanNode.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::exec::test {

/// Base class for Window operator benchmarks. A benchmark registers plans that
/// read Values input, and each one reports per run:
/// - rows: the number of output rows.
/// - windowCpu, windowWall: time in the Window operator.
/// - outputCpu: the part of windowCpu spent producing output, where frames are
///   computed and window functions run. Unlike windowCpu, it excludes the sort
///   in a non-streaming Window.
/// Tasks run serially.
class WindowBenchmarkBase : public velox::test::VectorTestBase {
 public:
  /// Registers a benchmark named 'name' that runs 'plan' with 'configs' and
  /// checks that it returns 'numOutputRows' rows. 'location' gives the file to
  /// list the benchmark under.
  void addBenchmark(
      std::string name,
      core::PlanNodePtr plan,
      int64_t numOutputRows,
      std::unordered_map<std::string, std::string> configs = {},
      std::source_location location = std::source_location::current());

 protected:
  /// Registers the Presto scalar, aggregate and window functions.
  WindowBenchmarkBase();

 private:
  // Plans of the registered benchmarks. They are destroyed before the pool in
  // VectorTestBase that holds their vectors.
  std::vector<core::PlanNodePtr> plans_;
};

} // namespace facebook::velox::exec::test
