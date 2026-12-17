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

// Compares prefix sort configs, to find when key normalization pays off and
// what its defaults should be. sort_benchmark measures sorting with the default
// config; this benchmark varies the config on the same kind of inputs.
//
// Each group sorts one input several ways. The first row sorts with key
// normalization off, comparing whole rows; it is the reference that the other
// rows are shown relative to, so a relative of 200% means that config sorts
// twice as fast as without normalization. Rows named 'default' use the default
// config, as production does.
//
// See sort_benchmark for the columns of the output.

#include <folly/Benchmark.h>
#include <folly/init/Init.h>
#include <gflags/gflags.h>

#include "velox/exec/benchmarks/SortBenchmarkRunner.h"

namespace facebook::velox::exec::sort_benchmark {
namespace {

// A config and its name in case names.
using NamedConfig = std::pair<std::string, common::PrefixSortConfig>;

// Returns the default config with 'change' applied.
template <typename Change>
common::PrefixSortConfig config(Change&& change) {
  common::PrefixSortConfig result;
  change(result);
  return result;
}

// Returns a group that sorts 'input' with key normalization off, as the
// reference, then with each of 'configs'.
SortCaseGroup compareConfigs(
    const SortBenchmarkCase& input,
    const std::vector<NamedConfig>& configs) {
  SortCaseGroup group;
  auto add = [&](const std::string& configName,
                 const common::PrefixSortConfig& prefixSortConfig) {
    auto testCase = input;
    testCase.name = fmt::format("{}-{}", input.name, configName);
    testCase.prefixSortConfig = prefixSortConfig;
    group.push_back(std::move(testCase));
  };
  add("off", config([](auto& off) { off.maxNormalizedKeyBytes = 0; }));
  for (const auto& [configName, prefixSortConfig] : configs) {
    add(configName, prefixSortConfig);
  }
  return group;
}

// Returns a group that sorts 'input' with normalization off, then with the
// default config.
SortCaseGroup offVersusDefault(const SortBenchmarkCase& input) {
  return compareConfigs(input, {{"default", {}}});
}

// Section 1: where normalization starts to pay off as inputs grow. Below the
// 128-row minimum, the default config does not normalize; 'on' normalizes at
// any size.
void addCrossoverSection() {
  const common::PrefixSortConfig always =
      config([](auto& on) { on.minNumRows = 0; });
  const std::vector<
      std::pair<std::string, std::function<void(SortBenchmarkCase&)>>>
      layouts{
          {"bigint", [](auto&) {}},
          {"varchar", [](auto& testCase) { testCase.keyTypes = {VARCHAR()}; }},
          {"4-bigint",
           [](auto& testCase) {
             testCase.keyTypes.assign(4, BIGINT());
             testCase.sortOrders.assign(4, core::kAscNullsLast);
             testCase.cardinality = SortKeyCardinality::kUniform;
           }},
      };
  std::vector<SortCaseGroup> groups;
  for (const auto& [layout, setLayout] : layouts) {
    for (const vector_size_t numRows :
         {16, 32, 64, 128, 256, 512, 1'024, 4'096}) {
      const auto input = variant(
          fmt::format("{}-{}-rows", layout, numRows),
          [&applyLayout = setLayout, numRows](auto& testCase) {
            applyLayout(testCase);
            testCase.numRows = numRows;
          });
      groups.push_back(
          compareConfigs(input, {{"default", {}}, {"on", always}}));
    }
  }
  addSection(
      "1. Crossover: normalization off, default, and always on, by input size",
      "crossover",
      groups);
}

// Section 2: what normalization gains for each key type. Types prefix sort
// cannot normalize show no difference.
void addKeyTypesSection() {
  const std::vector<std::pair<std::string, TypePtr>> types{
      {"bigint", BIGINT()},
      {"tinyint", TINYINT()},
      {"smallint", SMALLINT()},
      {"integer", INTEGER()},
      {"real", REAL()},
      {"double", DOUBLE()},
      {"timestamp", TIMESTAMP()},
      {"short-decimal", DECIMAL(10, 2)},
      {"long-decimal", DECIMAL(38, 2)},
      {"varchar", VARCHAR()},
      {"boolean", BOOLEAN()},
      {"array-bigint", ARRAY(BIGINT())},
  };
  std::vector<SortCaseGroup> groups;
  groups.reserve(types.size());
  for (const auto& [name, type] : types) {
    groups.push_back(
        offVersusDefault(variant(name, [&keyType = type](auto& testCase) {
          testCase.keyTypes = {keyType};
        })));
  }
  addSection(
      "2. Key types: normalization off vs the default config", "types", groups);
}

// Section 3: the string prefix length against how long a prefix the strings
// share. Strings that tie on the whole prefix are compared again from the
// rows.
void addStringPrefixSection() {
  std::vector<NamedConfig> configs;
  for (const uint32_t length : {8, 16, 32, 64}) {
    configs.emplace_back(
        fmt::format("prefix-{}", length), config([&](auto& prefixConfig) {
          prefixConfig.maxStringPrefixLength = length;
        }));
  }
  std::vector<SortCaseGroup> groups;
  for (const size_t shared : {0, 12, 20, 40}) {
    groups.push_back(compareConfigs(
        variant(
            fmt::format("varchar-shared-{}-bytes", shared),
            [&](auto& testCase) {
              testCase.keyTypes = {VARCHAR()};
              testCase.sharedStringPrefixLength = shared;
              testCase.stringLength = 8;
              testCase.variableStringLength = false;
            }),
        configs));
  }
  groups.push_back(compareConfigs(
      variant(
          "varchar-0-to-40-bytes",
          [](auto& testCase) { testCase.keyTypes = {VARCHAR()}; }),
      configs));
  addSection(
      "3. String prefix length: default 16 bytes, against shared prefixes",
      "string-prefix",
      groups);
}

// Section 4: the limit on normalized key bytes against the number of keys.
// Keys that do not fit are compared from the rows.
void addKeyLimitSection() {
  auto limits = [](std::initializer_list<uint32_t> bytes) {
    std::vector<NamedConfig> configs;
    for (const auto limit : bytes) {
      configs.emplace_back(
          fmt::format("limit-{}", limit), config([&](auto& limitConfig) {
            limitConfig.maxNormalizedKeyBytes = limit;
          }));
    }
    return configs;
  };
  auto keys = [](std::string name,
                 const TypePtr& type,
                 int32_t numKeys,
                 SortKeyCardinality cardinality) {
    return variant(std::move(name), [&](auto& testCase) {
      testCase.keyTypes.assign(numKeys, type);
      testCase.sortOrders.assign(numKeys, core::kAscNullsLast);
      testCase.cardinality = cardinality;
    });
  };
  addSection(
      "4. Normalized key limit: default 128 bytes, against key count",
      "key-limit",
      {
          compareConfigs(
              keys(
                  "4-bigint-1K-values",
                  BIGINT(),
                  4,
                  SortKeyCardinality::kUniform),
              limits({16, 32, 64, 128})),
          compareConfigs(
              keys(
                  "4-bigint-distinct",
                  BIGINT(),
                  4,
                  SortKeyCardinality::kDistinct),
              limits({16, 32, 64, 128})),
          compareConfigs(
              keys(
                  "8-timestamp-1K-values",
                  TIMESTAMP(),
                  8,
                  SortKeyCardinality::kUniform),
              limits({32, 64, 128, 256})),
      });
}

// Section 5: inputs where comparing rows may be as fast as normalizing keys.
void addMixesSection() {
  addSection(
      "5. Inputs where normalization may not pay off",
      "mixes",
      {
          offVersusDefault(variant(
              "bigint-10-values",
              [](auto& testCase) {
                testCase.cardinality = SortKeyCardinality::kUniform;
                testCase.numDistinctValues = 10;
              })),
          offVersusDefault(variant(
              "bigint-sorted",
              [](auto& testCase) {
                testCase.order = SortInputOrder::kSorted;
              })),
          offVersusDefault(variant(
              "bigint-reverse-sorted",
              [](auto& testCase) {
                testCase.order = SortInputOrder::kReverseSorted;
              })),
          offVersusDefault(variant(
              "bigint-90%-nulls",
              [](auto& testCase) { testCase.nullRatio = 0.9; })),
          offVersusDefault(variant(
              "varchar-shared-20-bytes,bigint",
              [](auto& testCase) {
                testCase.keyTypes = {VARCHAR(), BIGINT()};
                testCase.sortOrders.assign(2, core::kAscNullsLast);
                testCase.sharedStringPrefixLength = 20;
              })),
          offVersusDefault(variant(
              "bigint+16-bigint-payload",
              [](auto& testCase) {
                testCase.payloadTypes.assign(16, BIGINT());
              })),
          offVersusDefault(variant(
              "bigint-sorts-of-256-rows",
              [](auto& testCase) { testCase.rowsPerSort = 256; })),
      });
}
} // namespace
} // namespace facebook::velox::exec::sort_benchmark

int main(int argc, char** argv) {
  using namespace facebook::velox;
  using namespace facebook::velox::exec::sort_benchmark;

  // Widen the results table to fit the case names.
  gflags::SetCommandLineOptionWithMode(
      "bm_result_width_chars", "110", gflags::SET_FLAGS_DEFAULT);
  folly::Init init{&argc, &argv};
  initialize();

  const common::PrefixSortConfig defaults;
  printSettings({
      fmt::format(
          "Default prefix sort config: {} normalized key bytes, {} minimum "
          "rows, {}-byte string prefix",
          defaults.maxNormalizedKeyBytes,
          defaults.minNumRows,
          defaults.maxStringPrefixLength),
      "Rows ending in 'off' sort without key normalization and are the "
      "reference of their group.",
  });
  addControlSection();
  addCrossoverSection();
  addKeyTypesSection();
  addStringPrefixSection();
  addKeyLimitSection();
  addMixesSection();
  folly::runBenchmarks();
  releaseInputs();
  return 0;
}
