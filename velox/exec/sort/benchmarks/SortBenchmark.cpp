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

// Benchmarks sorting with Sorter: vectors in, sorted vectors out.
//
// Each section varies one dimension of a baseline case: one BIGINT key with
// random values in ascending order, 5% nulls, no payload, flat input in batches
// of 1'024 rows, one thread, and the default prefix sort config. Every case
// uses the default config.
// sort_config_benchmark compares configs.
//
// The baseline sorts as many rows as fit half the L3 cache in prefix sort
// entries, and so does every case that does not set its own size, so that
// per-row times compare across cases. Cases that set their own size do so in
// working-set bytes relative to the machine's caches. The first case of each
// group is the reference that the group's other cases are shown relative to.
//
// The cardinality section sorts a fixed number of rows instead, so that a
// count of distinct values gives the same repeats per value on every machine.
//
// Columns of the output:
//   time/iter   Wall time per sorted row, all phases included.
//   iters/s     Sorted rows per second.
//   1-load      Time per row to create the sorter and copy the input into it.
//   2-sort      Time per row to sort, including the check for sorted input.
//   3-output    Time per row to copy the sorted rows out.
//   4-teardown  Time per row to free the sorted rows.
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

#include <numeric>

#include <fmt/ranges.h>
#include <folly/Benchmark.h>
#include <folly/init/Init.h>
#include <folly/system/HardwareConcurrency.h>
#include <gflags/gflags.h>

#include "velox/exec/sort/benchmarks/SortBenchmarkRunner.h"
#include "velox/tpch/gen/TpchGen.h"

DEFINE_int32(
    sort_benchmark_threads,
    0,
    "Number of threads of the threads section. 0 means half the hardware "
    "threads.");

DEFINE_double(
    sort_benchmark_tpch_scale_factor,
    0.1,
    "TPC-H scale factor of the lineitem section");

namespace facebook::velox::exec::sort_benchmark {
namespace {

// Rows of the cardinality section.
constexpr vector_size_t kCardinalityRows{500'000};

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
      {"array-bigint", ARRAY(BIGINT())},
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
          variant(
              "array-bigint-10-elements",
              [](auto& testCase) {
                testCase.payloadTypes = {ARRAY(BIGINT())};
                testCase.averageArraySize = 10;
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

// Section 7: how many distinct values the key takes.
void addCardinalitySection() {
  auto cardinality =
      [](std::string name, SortKeyCardinality kind, vector_size_t numDistinct) {
        return variant(std::move(name), [&](auto& testCase) {
          testCase.numRows = kCardinalityRows;
          testCase.cardinality = kind;
          testCase.numDistinctValues = numDistinct;
        });
      };
  addSection(
      "7. Key cardinality: distinct values of the key",
      "cardinality",
      {{
          cardinality("all-distinct", SortKeyCardinality::kDistinct, 0),
          cardinality("100K-values", SortKeyCardinality::kUniform, 100'000),
          cardinality("1K-values", SortKeyCardinality::kUniform, 1'000),
          cardinality("10-values", SortKeyCardinality::kUniform, 10),
          cardinality("1-value", SortKeyCardinality::kUniform, 1),
          cardinality("zipf-100K-values", SortKeyCardinality::kZipf, 100'000),
      }});
}

// Section 8: how sorted the input already is.
void addPresortednessSection() {
  auto order = [](std::string name, SortInputOrder inputOrder) {
    return variant(
        std::move(name), [&](auto& testCase) { testCase.order = inputOrder; });
  };
  addSection(
      "8. Presortedness: how sorted the input already is",
      "presorted",
      {{
          order("random", SortInputOrder::kRandom),
          order("sorted", SortInputOrder::kSorted),
          order("reverse-sorted", SortInputOrder::kReverseSorted),
          order(
              "nearly-sorted-1-swap-per-100-rows",
              SortInputOrder::kNearlySorted),
          order("16-sorted-runs", SortInputOrder::kSortedRuns),
          order("sorted-except-last-row", SortInputOrder::kSortedExceptLast),
      }});
}

// Section 9: where string keys first differ, against the 16-byte string
// prefix of prefix sort. Keys that tie on the whole prefix are compared again
// from the rows, from the first byte.
void addFirstDifferenceSection() {
  // One key of 72-byte strings that differ first at byte 'shared'. The length
  // stays the same, so that the entry layout does too.
  auto sharedPrefix = [](size_t shared) {
    return variant(
        fmt::format("varchar-72-bytes-shared-{}", shared), [&](auto& testCase) {
          testCase.keyTypes = {VARCHAR()};
          testCase.sharedStringPrefixLength = shared;
          testCase.stringLength = 72 - shared;
          testCase.variableStringLength = false;
        });
  };

  // A key of 24-byte strings that differ first at byte 'shared', then a BIGINT
  // key that decides between equal strings.
  auto stringThenBigint = [](std::string name, size_t shared) {
    return variant(std::move(name), [&](auto& testCase) {
      testCase.keyTypes = {VARCHAR(), BIGINT()};
      testCase.sortOrders.assign(2, core::kAscNullsLast);
      testCase.sharedStringPrefixLength = shared;
      testCase.stringLength = 24 - shared;
      testCase.variableStringLength = false;
    });
  };
  addSection(
      "9. Where keys first differ, against the 16-byte string prefix",
      "difference",
      {
          {
              sharedPrefix(0),
              sharedPrefix(8),
              sharedPrefix(15),
              sharedPrefix(16),
              sharedPrefix(24),
              sharedPrefix(64),
          },
          {
              stringThenBigint("varchar-differs-in-prefix,bigint", 0),
              stringThenBigint("varchar-differs-past-prefix,bigint", 16),
              stringThenBigint("varchar-ties,bigint-decides", 24),
          },
      });
}

// Section 10: string key lengths: inline (up to 12 bytes), up to the
// 16-byte prefix, and longer. Random strings longer than the prefix almost
// never tie on it, so the longer cases differ in loading and output rather
// than in comparisons.
void addStringLengthSection() {
  SortCaseGroup group;
  for (const size_t length : {4, 12, 16, 32, 128, 1'024}) {
    group.push_back(
        variant(fmt::format("varchar-{}-bytes", length), [&](auto& testCase) {
          testCase.keyTypes = {VARCHAR()};
          testCase.stringLength = length;
          testCase.variableStringLength = false;
        }));
  }
  addSection(
      "10. String lengths: inline, within the prefix, longer",
      "strings",
      {group});
}

// Section 11: vector encodings of keys and payload.
void addEncodingSection() {
  auto encoded = [](std::string name,
                    SortInputEncoding encoding,
                    SortEncodedColumns columns,
                    auto&& change) {
    return variant(std::move(name), [&](auto& testCase) {
      testCase.encoding = encoding;
      testCase.encodedColumns = columns;
      change(testCase);
    });
  };
  auto keys = [&](std::string name, SortInputEncoding encoding) {
    return encoded(
        std::move(name), encoding, SortEncodedColumns::kKeys, [](auto&) {});
  };
  auto twoKeys = [&](std::string name, bool flatten) {
    return encoded(
        std::move(name),
        SortInputEncoding::kConstant,
        SortEncodedColumns::kKeys,
        [flatten](auto& testCase) {
          testCase.keyTypes.assign(2, BIGINT());
          testCase.sortOrders.assign(2, core::kAscNullsLast);
          testCase.flattenEncoded = flatten;
        });
  };
  auto payload = [&](std::string name, SortInputEncoding encoding) {
    return encoded(
        std::move(name),
        encoding,
        SortEncodedColumns::kPayload,
        [](auto& testCase) { testCase.payloadTypes.assign(4, BIGINT()); });
  };
  addSection(
      "11. Input encodings",
      "encoding",
      {
          {
              keys("key-flat", SortInputEncoding::kFlat),
              keys("key-dictionary", SortInputEncoding::kDictionary),
              encoded(
                  "key-dictionary-adds-nulls",
                  SortInputEncoding::kDictionaryWithNulls,
                  SortEncodedColumns::kKeys,
                  [](auto& testCase) { testCase.nullRatio = 0; }),
          },
          {
              encoded(
                  "key-dictionary-repeated-flattened",
                  SortInputEncoding::kDictionaryRepeated,
                  SortEncodedColumns::kKeys,
                  [](auto& testCase) { testCase.flattenEncoded = true; }),
              keys(
                  "key-dictionary-repeated",
                  SortInputEncoding::kDictionaryRepeated),
          },
          {
              twoKeys("2-keys-constant-flattened", true),
              twoKeys("2-keys-constant", false),
          },
          {
              payload("4-bigint-payload-flat", SortInputEncoding::kFlat),
              payload(
                  "4-bigint-payload-dictionary",
                  SortInputEncoding::kDictionary),
              payload(
                  "4-bigint-payload-constant", SortInputEncoding::kConstant),
          },
      });
}

// Section 12: input batch sizes.
void addBatchingSection() {
  auto batches = [](std::string name, vector_size_t batchSize) {
    return variant(std::move(name), [&](auto& testCase) {
      testCase.batchSize = batchSize;
    });
  };
  addSection(
      "12. Batching: rows per input batch",
      "batching",
      {{
          batches("1K-rows", 1'024),
          batches("128-rows", 128),
          batches("16K-rows", 16'384),
          batches("one-batch", std::numeric_limits<vector_size_t>::max()),
      }});
}

// Section 13: edge-case values and non-ASCII strings.
void addSpecialValuesSection() {
  auto special = [](std::string name, TypePtr type, double ratio) {
    return variant(std::move(name), [&](auto& testCase) {
      testCase.keyTypes = {type};
      testCase.specialValueRatio = ratio;
    });
  };
  addSection(
      "13. Edge-case values: NaN, infinities, zeros, 0x00/0xFF, UTF-8",
      "special",
      {
          {
              special("double", DOUBLE(), 0),
              special("double-nan-inf-zero", DOUBLE(), 0.1),
          },
          {
              special("real", REAL(), 0),
              special("real-nan-inf-zero", REAL(), 0.1),
          },
          {
              special("varchar", VARCHAR(), 0),
              special("varchar-10%-0x00-0xff", VARCHAR(), 0.1),
              variant(
                  "varchar-utf8",
                  [](auto& testCase) {
                    testCase.keyTypes = {VARCHAR()};
                    testCase.stringCharset = SortStringCharset::kUtf8;
                  }),
          },
          {
              special("timestamp", TIMESTAMP(), 0),
              special("timestamp-50%-same-second", TIMESTAMP(), 0.5),
          },
      });
}

int32_t numBenchmarkThreads() {
  if (FLAGS_sort_benchmark_threads > 0) {
    return FLAGS_sort_benchmark_threads;
  }
  return std::max<int32_t>(
      2, static_cast<int32_t>(folly::available_concurrency() / 2));
}

// Section 14: input in cache from the previous sort, or cold in memory.
void addCacheStateSection() {
  const auto& caches = cacheSizes();
  std::vector<SortCaseGroup> groups;
  for (const auto& [level, bytes] :
       std::vector<std::pair<std::string, uint64_t>>{
           {"L1/2", caches.l1 / 2},
           {"L2/2", caches.l2 / 2},
           {"L3/2", caches.l3 / 2}}) {
    groups.push_back({
        variant(
            "warm-" + sizeName(level, bytes),
            [&, workingSetBytes = bytes](auto& testCase) {
              testCase.workingSetBytes = workingSetBytes;
              testCase.numRows.reset();
            }),
        variant(
            "cold-" + sizeName(level, bytes),
            [&, workingSetBytes = bytes](auto& testCase) {
              testCase.workingSetBytes = workingSetBytes;
              testCase.numRows.reset();
              testCase.coldInput = true;
            }),
    });
  }
  addSection(
      "14. Cache state: input warm from the previous sort, or cold",
      "cache",
      groups);
}

// Section 15: one thread, or many threads each sorting its own input.
void addThreadsSection() {
  const auto& caches = cacheSizes();
  const auto numThreads = numBenchmarkThreads();
  std::vector<SortCaseGroup> groups;
  for (const auto& [level, bytes] :
       std::vector<std::pair<std::string, uint64_t>>{
           {"L2/2", caches.l2 / 2}, {"L3/2", caches.l3 / 2}}) {
    groups.push_back({
        variant(
            "1-thread-" + sizeName(level, bytes),
            [&, workingSetBytes = bytes](auto& testCase) {
              testCase.workingSetBytes = workingSetBytes;
              testCase.numRows.reset();
            }),
        variant(
            fmt::format(
                "{}-threads-{}-each", numThreads, sizeName(level, bytes)),
            [&, workingSetBytes = bytes](auto& testCase) {
              testCase.workingSetBytes = workingSetBytes;
              testCase.numRows.reset();
              testCase.numThreads = numThreads;
            }),
    });
  }
  addSection(
      fmt::format(
          "15. Threads: {} sort at once; time/iter is per row of all threads",
          numThreads),
      "threads",
      groups);
}

// Section 16: one sort, or many small sorts of the same rows.
void addSmallSortsSection() {
  SortCaseGroup group{baseline("one-sort")};
  for (const vector_size_t rows : {16, 128, 1'024, 8'192}) {
    group.push_back(variant(
        fmt::format("sorts-of-{}-rows", rows),
        [&](auto& testCase) { testCase.rowsPerSort = rows; }));
  }
  addSection("16. Many small sorts of the same rows", "small-sorts", {group});
}

// Builds TPC-H lineitem batches with 'keys' as the first columns.
std::vector<RowVectorPtr> makeLineItemInput(
    const std::vector<std::string>& keys,
    const SortBenchmarkCase& testCase,
    memory::MemoryPool* pool) {
  // Column order: the keys, then the other columns in schema order.
  const auto schema = tpch::getTableSchema(tpch::Table::TBL_LINEITEM);
  std::vector<column_index_t> columns(schema->size());
  std::iota(columns.begin(), columns.end(), 0);
  auto next = columns.begin();
  for (const auto& key : keys) {
    const auto column =
        std::find(next, columns.end(), schema->getChildIdx(key));
    std::rotate(next, column, column + 1);
    ++next;
  }

  // Generate 256 orders, about 1'000 lineitems, per batch.
  constexpr size_t kOrdersPerBatch{256};
  const auto scaleFactor = FLAGS_sort_benchmark_tpch_scale_factor;
  const auto numOrders =
      tpch::getRowCount(tpch::Table::TBL_ORDERS, scaleFactor);
  std::vector<RowVectorPtr> batches;
  for (size_t offset = 0; offset < numOrders; offset += kOrdersPerBatch) {
    const auto lineItems =
        tpch::genTpchLineItem(pool, kOrdersPerBatch, offset, scaleFactor);
    std::vector<VectorPtr> children;
    children.reserve(columns.size());
    for (const auto column : columns) {
      children.push_back(lineItems->childAt(column));
    }
    batches.push_back(
        std::make_shared<RowVector>(
            pool,
            testCase.rowType(),
            nullptr,
            lineItems->size(),
            std::move(children)));
  }
  return batches;
}

// Returns a case that sorts TPC-H lineitem on 'keys', with all other columns
// as payload.
SortBenchmarkCase lineItemCase(std::vector<std::string> keys) {
  const auto schema = tpch::getTableSchema(tpch::Table::TBL_LINEITEM);
  SortBenchmarkCase testCase;
  testCase.name = fmt::format("lineitem-by-{}", fmt::join(keys, ","));
  testCase.keyTypes.clear();
  for (const auto& key : keys) {
    testCase.keyTypes.push_back(schema->findChild(key));
  }
  for (const auto& name : schema->names()) {
    if (std::find(keys.begin(), keys.end(), name) == keys.end()) {
      testCase.payloadTypes.push_back(schema->findChild(name));
    }
  }
  testCase.sortOrders.assign(keys.size(), core::kAscNullsLast);
  testCase.customInput = [keys](const auto& self, auto* pool) {
    return makeLineItemInput(keys, self, pool);
  };
  return testCase;
}

// Section 17: realistic tables, in the style of DuckDB's sorting benchmarks.
void addReferenceSection() {
  auto integers = [](std::string name, SortInputOrder order) {
    return variant(std::move(name), [&](auto& testCase) {
      testCase.numRows = 10'000'000;
      testCase.nullRatio = 0;
      testCase.order = order;
    });
  };
  addSection(
      fmt::format(
          "17. Reference: 10M integers and TPC-H lineitem at scale factor {}",
          FLAGS_sort_benchmark_tpch_scale_factor),
      "reference",
      {
          {
              integers("10M-bigint-random", SortInputOrder::kRandom),
              integers("10M-bigint-sorted", SortInputOrder::kSorted),
          },
          {
              lineItemCase({"l_shipdate"}),
              lineItemCase({"l_comment"}),
              lineItemCase({"l_returnflag", "l_linestatus", "l_shipdate"}),
              lineItemCase({"l_orderkey", "l_linenumber"}),
          },
      });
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

  printSettings({
      fmt::format("Threads section: {} threads", numBenchmarkThreads()),
      fmt::format(
          "TPC-H scale factor: {}", FLAGS_sort_benchmark_tpch_scale_factor),
  });
  addControlSection();
  addKeyTypesSection();
  addKeyMixesSection();
  addSortOrderSection();
  addPayloadSection();
  addSizeSection();
  addNullsSection();
  addCardinalitySection();
  addPresortednessSection();
  addFirstDifferenceSection();
  addStringLengthSection();
  addEncodingSection();
  addBatchingSection();
  addSpecialValuesSection();
  addCacheStateSection();
  addThreadsSection();
  addSmallSortsSection();
  addReferenceSection();
  folly::runBenchmarks();
  releaseInputs();
  return 0;
}
