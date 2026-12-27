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

// Measures buildProjectedNimbleType() projecting keys of a FlatMap column the
// way an index reader does: one key subscript per selected key, such as
// features["618034"], in the order of the keys in the file. A reader that reads
// a FlatMap as a struct or as a map selects every key of the file, and an
// index reader is created for each lookup batch, so each batch pays for this
// projection.

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "folly/Benchmark.h"
#include "folly/init/Init.h"
#include "velox/dwio/nimble/common/SchemaBuilder.h"
#include "velox/dwio/nimble/common/SchemaReader.h"
#include "velox/dwio/nimble/common/SchemaUtils.h"
#include "velox/type/Subfield.h"

using namespace ::facebook;

namespace {

using Subfield = velox::common::Subfield;

// Returns the names of 'numKeys' distinct feature ids, in neither numeric nor
// alphabetical order, as a writer stores the keys of a FlatMap in the order it
// first sees them.
std::vector<std::string> makeKeys(uint32_t numKeys) {
  // i * kMultiplier % kModulus is distinct for every i below kModulus, because
  // kModulus is a prime that does not divide kMultiplier. A multiplier near
  // kModulus divided by the golden ratio spreads consecutive ids over the
  // whole range.
  constexpr uint64_t kMultiplier{618'034};
  constexpr uint64_t kModulus{1'000'003};
  std::vector<std::string> keys;
  keys.reserve(numKeys);
  for (uint64_t i = 0; i < numKeys; ++i) {
    keys.push_back(std::to_string(i * kMultiplier % kModulus));
  }
  return keys;
}

// Returns the schema of a file with one column, 'features', a FlatMap with
// BIGINT keys 'keys' and REAL values.
std::shared_ptr<const nimble::Type> makeSchema(
    const std::vector<std::string>& keys) {
  nimble::SchemaBuilder builder;
  auto features = builder.createFlatMapTypeBuilder(nimble::ScalarKind::Int64);
  auto row = builder.createRowTypeBuilder(/*childrenCount=*/1);
  row->addChild("features", features);
  for (const auto& key : keys) {
    features->addChild(
        key, builder.createScalarTypeBuilder(nimble::ScalarKind::Float));
  }
  return nimble::SchemaReader::getSchema(builder.schemaNodes());
}

// Returns the subfields features["<key>"] of 'numSelected' keys spread evenly
// over 'keys', in the order of 'keys', as an index reader builds them.
std::vector<Subfield> makeSubfields(
    const std::vector<std::string>& keys,
    uint32_t numSelected) {
  const auto stride = keys.size() / numSelected;
  std::vector<Subfield> subfields;
  subfields.reserve(numSelected);
  for (uint32_t i = 0; i < numSelected; ++i) {
    std::vector<std::unique_ptr<Subfield::PathElement>> path;
    path.emplace_back(std::make_unique<Subfield::NestedField>("features"));
    path.emplace_back(
        std::make_unique<Subfield::StringSubscript>(keys[i * stride]));
    subfields.emplace_back(std::move(path));
  }
  return subfields;
}

// Projects 'numSelected' of the 'numKeys' keys of a FlatMap column.
void projectFlatMapKeys(
    uint32_t iterations,
    uint32_t numKeys,
    uint32_t numSelected) {
  std::shared_ptr<const nimble::Type> schema;
  std::vector<Subfield> subfields;
  BENCHMARK_SUSPEND {
    const auto keys = makeKeys(numKeys);
    schema = makeSchema(keys);
    subfields = makeSubfields(keys, numSelected);
  }
  for (uint32_t i = 0; i < iterations; ++i) {
    folly::doNotOptimizeAway(
        nimble::buildProjectedNimbleType(schema.get(), subfields));
  }
}

BENCHMARK_NAMED_PARAM(projectFlatMapKeys, all_100_keys, 100, 100)
BENCHMARK_NAMED_PARAM(projectFlatMapKeys, all_1000_keys, 1'000, 1'000)
BENCHMARK_NAMED_PARAM(projectFlatMapKeys, all_10000_keys, 10'000, 10'000)
BENCHMARK_NAMED_PARAM(projectFlatMapKeys, 10_of_10000_keys, 10'000, 10)

} // namespace

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  folly::runBenchmarks();
  return 0;
}
