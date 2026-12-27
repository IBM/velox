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

#include "velox/functions/FunctionRegistry.h"
#include "velox/functions/prestosql/registration/RegistrationFunctions.h"

// Measures resolving the return type of a call to a Presto scalar function
// from its argument types, with and without implicit coercions.

using namespace facebook::velox;

namespace {

void resolve(
    uint32_t iterations,
    const std::string& name,
    const std::vector<TypePtr>& argTypes) {
  for (auto i = 0; i < iterations; ++i) {
    folly::doNotOptimizeAway(resolveFunction(name, argTypes));
  }
}

void resolveWithCoercions(
    uint32_t iterations,
    const std::string& name,
    const std::vector<TypePtr>& argTypes) {
  std::vector<TypePtr> coercions;
  for (auto i = 0; i < iterations; ++i) {
    folly::doNotOptimizeAway(resolveFunctionWithCoercions(
        name, argTypes, coercions, TypeCoercer::defaults()));
  }
}

BENCHMARK_NAMED_PARAM(resolve, gtDoubleDouble, "gt", {DOUBLE(), DOUBLE()})
BENCHMARK_NAMED_PARAM(resolve, gtBigintDouble, "gt", {BIGINT(), DOUBLE()})
BENCHMARK_NAMED_PARAM(resolve, plusBigintBigint, "plus", {BIGINT(), BIGINT()})
BENCHMARK_NAMED_PARAM(resolve, powerDoubleDouble, "power", {DOUBLE(), DOUBLE()})

BENCHMARK_DRAW_LINE();

BENCHMARK_NAMED_PARAM(
    resolveWithCoercions,
    gtDoubleDouble,
    "gt",
    {DOUBLE(), DOUBLE()})
BENCHMARK_NAMED_PARAM(
    resolveWithCoercions,
    gtBigintDouble,
    "gt",
    {BIGINT(), DOUBLE()})
BENCHMARK_NAMED_PARAM(
    resolveWithCoercions,
    plusBigintBigint,
    "plus",
    {BIGINT(), BIGINT()})
BENCHMARK_NAMED_PARAM(
    resolveWithCoercions,
    powerDoubleDouble,
    "power",
    {DOUBLE(), DOUBLE()})

} // namespace

int main(int argc, char** argv) {
  folly::Init init{&argc, &argv};
  functions::prestosql::registerAllScalarFunctions();
  folly::runBenchmarks();
  return 0;
}
