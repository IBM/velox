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

// Benchmarks sorting through SortBuffer: vectors in, sorted vectors out.
//
// Each section varies one dimension of a baseline case: one BIGINT key with
// random values in ascending order, 5% nulls, no payload, flat input in batches
// of 1'024 rows, one thread, and the default prefix sort config. Every case
// uses the default config.
//
// The baseline sorts as many rows as fit half the L3 cache in prefix sort
// entries, and so does every case that does not set its own size, so that
// per-row times compare across cases. Cases that set their own size do so in
// working-set bytes relative to the machine's caches. The first case of each
// group is the reference that the group's other cases are shown relative to.
//
// Columns of the output:
//   time/iter   Wall time per sorted row: loading, sorting and output.
//   iters/s     Sorted rows per second.
//   1-load      Time per row to copy the input into the sort buffer.
//   2-sort      Time per row to sort, including the check for sorted input.
//   3-output    Time per row to copy the sorted rows out.
//   normKeys    Keys normalized into the prefix sort buffer. 0 means the rows
//               were sorted with std::sort.
//   peakMem     Peak memory of one sort, in bytes.
//   presorted   Percent of rows found already in order. At 100, 2-sort is
//               only the check for sorted input.
//   rows        Rows per sort.
//
// Running part of the suite: folly shows a case relative to the last
// reference case that ran before it, and names relative cases with a leading
// '%'. To run a whole section, allow the '%': --bm_regex='^%?order/'. A filter
// that picks single cases must keep their group's first case, or they show
// relative to an unrelated case.

#include <folly/Benchmark.h>
#include <folly/init/Init.h>
#include <gflags/gflags.h>

#include "velox/exec/benchmarks/SortBenchmarkRunner.h"

namespace facebook::velox::exec::sort_benchmark {
namespace {

// Section 1: one key of each type, including types prefix sort cannot
// normalize.
void addKeyTypesSection() {
  std::vector<SortBenchmarkCase> cases;
  const std::vector<std::pair<std::string, TypePtr>> types{
      {"bigint", BIGINT()},
      {"tinyint", TINYINT()},
      {"smallint", SMALLINT()},
      {"integer", INTEGER()},
      {"real", REAL()},
      {"double", DOUBLE()},
      {"timestamp", TIMESTAMP()},
      {"date", DATE()},
      {"short-decimal", DECIMAL(10, 2)},
      {"long-decimal", DECIMAL(38, 2)},
      {"varchar", VARCHAR()},
      {"varbinary", VARBINARY()},
      {"boolean", BOOLEAN()},
  };
  cases.reserve(types.size());
  for (const auto& [name, type] : types) {
    cases.push_back(variant(name, [&keyType = type](auto& testCase) {
      testCase.keyTypes = {keyType};
    }));
  }
  addSection("1. Key types: one key of each type", "types", {cases});
}

// Section 2: several keys. Keys repeat 1'000 values, so later keys break
// ties.
void addKeyMixesSection() {
  auto keys = [](std::string name, std::vector<TypePtr> types) {
    return variant(std::move(name), [&](auto& testCase) {
      testCase.sortOrders.assign(types.size(), core::kAscNullsLast);
      testCase.keyTypes = std::move(types);
      testCase.cardinality = SortKeyCardinality::kUniform;
    });
  };
  auto counts = [&](const std::string& typeName, const TypePtr& type) {
    SortCaseGroup group;
    for (const size_t numKeys : {1, 2, 3, 4}) {
      group.push_back(keys(
          fmt::format("{}-{}", numKeys, typeName),
          std::vector<TypePtr>(numKeys, type)));
    }
    return group;
  };
  addSection(
      "2. Key count and mixes: keys repeat 1'000 values",
      "keys",
      {
          counts("bigint", BIGINT()),
          counts("smallint", SMALLINT()),
          counts("varchar", VARCHAR()),
          {
              keys("bigint,varchar", {BIGINT(), VARCHAR()}),
              keys("varchar,bigint", {VARCHAR(), BIGINT()}),
              keys("date,varchar,bigint", {DATE(), VARCHAR(), BIGINT()}),
              keys("integer,bigint,double", {INTEGER(), BIGINT(), DOUBLE()}),
              keys(
                  "8-timestamp-past-key-limit",
                  std::vector<TypePtr>(8, TIMESTAMP())),
          },
      });
}

// Section 3: sort direction and null order.
void addSortOrderSection() {
  auto order = [](std::string name,
                  std::vector<TypePtr> types,
                  std::vector<core::SortOrder> orders) {
    return variant(std::move(name), [&](auto& testCase) {
      testCase.keyTypes = std::move(types);
      testCase.sortOrders = std::move(orders);
      testCase.cardinality = SortKeyCardinality::kUniform;
    });
  };
  addSection(
      "3. Sort order: direction and null order",
      "order",
      {
          {
              order("bigint-asc-nulls-last", {BIGINT()}, {core::kAscNullsLast}),
              order(
                  "bigint-asc-nulls-first", {BIGINT()}, {core::kAscNullsFirst}),
              order(
                  "bigint-desc-nulls-last", {BIGINT()}, {core::kDescNullsLast}),
              order(
                  "bigint-desc-nulls-first",
                  {BIGINT()},
                  {core::kDescNullsFirst}),
          },
          {
              order("varchar-asc", {VARCHAR()}, {core::kAscNullsLast}),
              order("varchar-desc", {VARCHAR()}, {core::kDescNullsLast}),
          },
          {
              order(
                  "2-bigint-asc,asc",
                  {BIGINT(), BIGINT()},
                  {core::kAscNullsLast, core::kAscNullsLast}),
              order(
                  "2-bigint-asc,desc",
                  {BIGINT(), BIGINT()},
                  {core::kAscNullsLast, core::kDescNullsFirst}),
          },
      });
}

// Section 4: payload columns carried along with the key.
void addPayloadSection() {
  addSection(
      "4. Payload: columns carried along with a BIGINT key",
      "payload",
      {{
          variant("none", [](auto&) {}),
          variant(
              "4-bigint",
              [](auto& testCase) {
                testCase.payloadTypes.assign(4, BIGINT());
              }),
          variant(
              "16-bigint",
              [](auto& testCase) {
                testCase.payloadTypes.assign(16, BIGINT());
              }),
          variant(
              "2-varchar-200-bytes",
              [](auto& testCase) {
                testCase.payloadTypes.assign(2, VARCHAR());
                testCase.stringLength = 200;
                testCase.variableStringLength = false;
              }),
      }});
}

// Section 5: working sets from L1 to well beyond L3 for several key layouts,
// and small inputs around the minimum rows for prefix sort.
void addSizeSection() {
  const auto& caches = cacheSizes();
  const std::vector<std::pair<std::string, uint64_t>> sizes{
      {"L1/2", caches.l1 / 2},
      {"L2/2", caches.l2 / 2},
      {"L3/2", caches.l3 / 2},
      {"4xL3", caches.l3 * 4},
      {"16xL3", caches.l3 * 16},
  };

  // Key layouts of the size sweeps.
  using Layout = std::function<void(SortBenchmarkCase&)>;
  const std::vector<std::pair<std::string, Layout>> layouts{
      {"bigint", [](auto&) {}},
      {"4-bigint",
       [](auto& testCase) {
         testCase.keyTypes.assign(4, BIGINT());
         testCase.sortOrders.assign(4, core::kAscNullsLast);
         testCase.cardinality = SortKeyCardinality::kUniform;
       }},
      {"varchar", [](auto& testCase) { testCase.keyTypes = {VARCHAR()}; }},
      {"bigint+2-varchar-payload",
       [](auto& testCase) { testCase.payloadTypes.assign(2, VARCHAR()); }},
  };

  // Working sets from L1 to memory, for each layout.
  std::vector<SortCaseGroup> groups;
  for (const auto& [layout, setLayout] : layouts) {
    SortCaseGroup group;
    for (const auto& [level, bytes] : sizes) {
      group.push_back(variant(
          layout + "-" + sizeName(level, bytes),
          [&applyLayout = setLayout, workingSetBytes = bytes](auto& testCase) {
            applyLayout(testCase);
            testCase.workingSetBytes = workingSetBytes;
            testCase.numRows.reset();
          }));
    }
    groups.push_back(std::move(group));
  }

  // Small inputs around the 128-row minimum for prefix sort, for the first
  // three layouts.
  for (size_t i = 0; i < 3; ++i) {
    const auto& [layout, setLayout] = layouts[i];
    SortCaseGroup group;
    for (const vector_size_t numRows : {16, 64, 127, 128, 512}) {
      group.push_back(variant(
          fmt::format("{}-{}-rows", layout, numRows),
          [&applyLayout = setLayout, numRows](auto& testCase) {
            applyLayout(testCase);
            testCase.numRows = numRows;
          }));
    }
    groups.push_back(std::move(group));
  }
  addSection(
      "5. Size: working set from L1 to memory, and small inputs",
      "size",
      groups);
}

// Section 6: null ratios.
void addNullsSection() {
  auto nulls = [](std::string name, double ratio) {
    return variant(
        std::move(name), [&](auto& testCase) { testCase.nullRatio = ratio; });
  };
  addSection(
      "6. Nulls: fraction of null keys",
      "nulls",
      {{
          nulls("5%", 0.05),
          nulls("0%", 0),
          nulls("50%", 0.5),
          nulls("70%", 0.7),
          nulls("90%", 0.9),
          nulls("100%", 1),
      }});
}
} // namespace
} // namespace facebook::velox::exec::sort_benchmark

int main(int argc, char** argv) {
  using namespace facebook::velox::exec::sort_benchmark;

  // Widen the results table to fit the case names.
  gflags::SetCommandLineOptionWithMode(
      "bm_result_width_chars", "110", gflags::SET_FLAGS_DEFAULT);
  folly::Init init{&argc, &argv};
  initialize();

  printSettings({});
  addControlSection();
  addKeyTypesSection();
  addKeyMixesSection();
  addSortOrderSection();
  addPayloadSection();
  addSizeSection();
  addNullsSection();
  folly::runBenchmarks();
  releaseInputs();
  return 0;
}
