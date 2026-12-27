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

#include "velox/exec/sort/benchmarks/SortBenchmarkRunner.h"

#include <fmt/format.h>
#include <folly/Benchmark.h>
#include <folly/ScopeGuard.h>
#include <folly/system/HardwareConcurrency.h>
#include <gflags/gflags.h>

#include <fstream>
#include <iostream>
#include <random>
#include <thread>

#include "velox/common/base/ConcurrentRuntimeStatWriter.h"
#include "velox/common/base/SuccinctPrinter.h"
#include "velox/common/memory/Memory.h"
#include "velox/common/time/Timer.h"
#include "velox/exec/sort/RowSorter.h"
#include "velox/exec/sort/Sorter.h"

DEFINE_bool(
    sort_benchmark_mmap_allocator,
    false,
    "Allocates memory with the mmap allocator instead of malloc");

DEFINE_uint64(
    sort_benchmark_allocator_capacity_gb,
    32,
    "Most memory the allocator hands out, in GB. A case that needs more fails "
    "instead of exhausting the host");

namespace facebook::velox::exec::sort_benchmark {
namespace {

// Rows per output batch.
constexpr vector_size_t kOutputBatchRows{1'024};

// Bytes of cold input copies, as a multiple of the L3 cache.
constexpr uint64_t kColdInputL3Multiple{4};

// Parses a sysfs cache size such as "32K" or "28160K".
uint64_t parseCacheSize(const std::string& text) {
  const uint64_t value = std::stoull(text);
  switch (text.back()) {
    case 'K':
      return value << 10;
    case 'M':
      return value << 20;
    case 'G':
      return value << 30;
    default:
      return value;
  }
}

// Reads the sizes of the L1, L2 and L3 data caches of CPU 0 from sysfs. Keeps
// the defaults for levels that sysfs does not list.
CacheSizes detectCacheSizes() {
  CacheSizes sizes;
  for (int index = 0;; ++index) {
    const auto directory =
        fmt::format("/sys/devices/system/cpu/cpu0/cache/index{}/", index);
    std::ifstream levelFile(directory + "level");
    std::ifstream typeFile(directory + "type");
    std::ifstream sizeFile(directory + "size");
    if (!levelFile || !typeFile || !sizeFile) {
      break;
    }
    int level;
    std::string type;
    std::string size;
    levelFile >> level;
    typeFile >> type;
    sizeFile >> size;
    if (type == "Instruction" || level > 3) {
      continue;
    }
    auto& target = level == 1 ? sizes.l1 : level == 2 ? sizes.l2 : sizes.l3;
    target = parseCacheSize(size);
  }
  return sizes;
}

// Returns true if folly interleaves the benchmarks, as --bm_mode=adaptive
// does, instead of running them one after another.
bool interleavesBenchmarks() {
  std::string mode;
  return gflags::GetCommandLineOption("bm_mode", &mode) && mode == "adaptive";
}

// Pool of the inputs of all cases.
memory::MemoryPool& inputPool() {
  static const auto kPool =
      memory::memoryManager()->addLeafPool("sort_benchmark_input");
  return *kPool;
}

// Returns a new pool for sorts, under a root that all sorts share.
std::shared_ptr<memory::MemoryPool> makeSortPool() {
  static const auto kRoot =
      memory::memoryManager()->addRootPool("sort_benchmark");
  static std::atomic<uint64_t> numPools{0};
  return kRoot->addLeafChild(fmt::format("sort{}", numPools++));
}

// Time spent in each phase of one or more sorts.
struct PhaseNanos {
  uint64_t load{0};
  uint64_t sort{0};
  uint64_t output{0};
  uint64_t teardown{0};

  PhaseNanos& operator+=(const PhaseNanos& other) {
    load += other.load;
    sort += other.sort;
    output += other.output;
    teardown += other.teardown;
    return *this;
  }
};

// Sorts 'batches' with a Sorter that allocates from 'pool', and passes each
// output batch to 'consumeOutput'.
PhaseNanos sortOnce(
    const SortBenchmarkCase& testCase,
    std::span<const RowVectorPtr> batches,
    const std::function<void(const RowVector&)>& consumeOutput,
    memory::MemoryPool& pool) {
  const auto rowType = testCase.rowType();
  std::vector<column_index_t> sortColumns(testCase.numKeys());
  std::iota(sortColumns.begin(), sortColumns.end(), 0);
  PhaseNanos nanos;

  // Load: create the sorter and copy the input into it.
  std::optional<Sorter> sorter;
  {
    NanosecondWallTimer timer(&nanos.load);
    sorter.emplace(
        rowType,
        sortColumns,
        testCase.compareFlags(),
        testCase.prefixSortConfig,
        &pool);
    for (const auto& batch : batches) {
      sorter->addInput(*batch);
    }
  }

  // Sort.
  {
    NanosecondWallTimer timer(&nanos.sort);
    sorter->sort();
  }

  // Output: copy the sorted rows out in batches. Each batch is a new vector,
  // as for an operator that passes its output on.
  {
    NanosecondWallTimer timer(&nanos.output);
    while (!sorter->remainingSortedRows().empty()) {
      const auto numRows = std::min<size_t>(
          sorter->remainingSortedRows().size(), kOutputBatchRows);
      const auto output = std::static_pointer_cast<RowVector>(
          BaseVector::create(rowType, numRows, &pool));
      sorter->copyNextRows(*output);
      if (consumeOutput) {
        consumeOutput(*output);
      }
    }
  }

  // Teardown: free the rows.
  {
    NanosecondWallTimer timer(&nanos.teardown);
    sorter.reset();
  }
  return nanos;
}

// How the sorts of a case ran.
struct SortPath {
  // Rows that a sort found already in order and left as they were.
  int64_t numPresortedRows{0};

  // Keys normalized into the prefix sort buffer. 0 when the rows were sorted
  // with std::sort.
  int64_t numNormalizedKeys{0};

  SortPath& operator+=(const SortPath& other) {
    numPresortedRows += other.numPresortedRows;
    numNormalizedKeys = std::max(numNormalizedKeys, other.numNormalizedKeys);
    return *this;
  }
};

// Returns the sum of the hashes of all rows of 'batch'. Sums of two sets of
// rows match when the sets hold the same rows, in any order.
uint64_t sumRowHashes(const RowVector& batch) {
  uint64_t sum{0};
  for (vector_size_t row = 0; row < batch.size(); ++row) {
    sum += batch.hashValueAt(row);
  }
  return sum;
}

// Throws if sorting 'batches' does not output their rows in order, each row
// once with its payload. Returns how the sort ran.
SortPath checkSorted(
    const SortBenchmarkCase& testCase,
    std::span<const RowVectorPtr> batches) {
  const auto flags = testCase.compareFlags();
  RowVectorPtr previousRow;
  vector_size_t numInputRows{0};
  vector_size_t numOutputRows{0};
  uint64_t inputHashes{0};
  uint64_t outputHashes{0};
  for (const auto& batch : batches) {
    numInputRows += batch->size();
    inputHashes += sumRowHashes(*batch);
  }

  // Compare each output row with the one before, across batches.
  auto check = [&](const RowVector& output) {
    for (vector_size_t row = 0; row < output.size(); ++row) {
      const auto order = row == 0
          ? (previousRow
                 ? testCase.compareRows(flags, *previousRow, 0, output, 0)
                 : 0)
          : testCase.compareRows(flags, output, row - 1, output, row);
      VELOX_CHECK_LE(order, 0, "Sort benchmark output is out of order");
    }
    numOutputRows += output.size();
    outputHashes += sumRowHashes(output);
    previousRow = std::static_pointer_cast<RowVector>(
        BaseVector::copy(*output.slice(output.size() - 1, 1), &inputPool()));
  };

  // Sort, collecting the sort's runtime stats.
  ConcurrentRuntimeStatWriter statWriter;
  setThreadLocalRunTimeStatWriter(&statWriter);
  SCOPE_EXIT {
    setThreadLocalRunTimeStatWriter(nullptr);
  };
  sortOnce(testCase, batches, check, *makeSortPool());
  VELOX_CHECK_EQ(
      numOutputRows, numInputRows, "Sort benchmark output misses rows");
  VELOX_CHECK_EQ(
      outputHashes,
      inputHashes,
      "Sort benchmark output does not hold the input rows");

  // Read how the sort ran.
  const auto stats = statWriter.runtimeStats();
  const auto statSum = [&](std::string_view name) -> int64_t {
    const auto it = stats.find(std::string(name));
    return it == stats.end() ? 0 : it->second.sum;
  };
  return {
      .numPresortedRows = statSum(Sorter::kNumPresortedRows),
      .numNormalizedKeys = statSum(RowSorter::kNumPrefixSortKeys),
  };
}

// Runs one case. Builds its input on first use and checks once that it sorts
// correctly.
class SortCaseRunner {
 public:
  explicit SortCaseRunner(SortBenchmarkCase testCase)
      : testCase_{std::move(testCase)} {}

  // Sorts the input 'times' times and returns the number of sorted rows.
  unsigned run(folly::UserCounters& counters, unsigned times) {
    BENCHMARK_SUSPEND {
      prepare();
    }

    // Sort on one thread, or on each thread its own input.
    PhaseNanos nanos;
    if (testCase_.numThreads == 1) {
      for (unsigned i = 0; i < times; ++i) {
        nanos += sortInput(nextInput(), *pools_[0]);
      }
    } else {
      nanos = runThreads(times);
    }

    // Report phase times per row.
    const uint64_t numSortedRows =
        static_cast<uint64_t>(times) * numRows_ * testCase_.numThreads;
    VELOX_CHECK_LE(numSortedRows, std::numeric_limits<unsigned>::max());
    const auto perRow = [&](uint64_t phaseNanos) {
      return folly::UserMetric(
          static_cast<double>(phaseNanos) / 1e9 /
              static_cast<double>(numSortedRows),
          folly::UserMetric::Type::TIME);
    };
    counters["1-load"] = perRow(nanos.load);
    counters["2-sort"] = perRow(nanos.sort);
    counters["3-output"] = perRow(nanos.output);
    counters["4-teardown"] = perRow(nanos.teardown);
    counters["rows"] = folly::UserMetric(
        static_cast<int64_t>(testCase_.rowsPerSort.value_or(numRows_)),
        folly::UserMetric::Type::METRIC);
    counters["peakMem"] =
        folly::UserMetric(peakBytes(), folly::UserMetric::Type::METRIC);

    // Report how the sort ran, as plain integers.
    counters["presorted"] = folly::UserMetric(
        static_cast<int64_t>(
            100 * sortPath_.numPresortedRows /
            std::max<uint64_t>(1, numRows_)));
    counters["normKeys"] = folly::UserMetric(sortPath_.numNormalizedKeys);
    return static_cast<unsigned>(numSortedRows);
  }

  // Frees the input.
  void releaseInput() {
    inputs_.clear();
  }

 private:
  // Builds the input and checks the sort, unless done already. When folly
  // runs the benchmarks one after another, frees the input of the case that
  // ran before; when it interleaves them, keeps every input.
  void prepare() {
    if (!inputs_.empty()) {
      return;
    }
    if (lastPrepared_ != nullptr && !interleavesBenchmarks()) {
      lastPrepared_->releaseInput();
    }
    lastPrepared_ = this;

    // Build and check the input.
    auto input = testCase_.makeInput(&inputPool());
    numRows_ = 0;
    for (const auto& batch : input) {
      numRows_ += batch->size();
    }
    sortPath_ = {};
    if (testCase_.rowsPerSort.has_value()) {
      for (const auto& batch : input) {
        sortPath_ += checkSorted(testCase_, std::span(&batch, 1));
      }
    } else {
      sortPath_ = checkSorted(testCase_, input);
    }

    // Copies: one per thread, or enough to exceed the L3 cache.
    const auto numCopies = numInputCopies(input);
    inputs_.push_back(std::move(input));
    for (size_t i = 1; i < numCopies; ++i) {
      std::vector<RowVectorPtr> copy;
      for (const auto& batch : inputs_[0]) {
        copy.push_back(
            std::static_pointer_cast<RowVector>(
                BaseVector::copy(*batch, &inputPool())));
      }
      inputs_.push_back(std::move(copy));
    }

    // Create a pool for each thread, once.
    if (pools_.empty()) {
      pools_.reserve(testCase_.numThreads);
      for (int32_t thread = 0; thread < testCase_.numThreads; ++thread) {
        pools_.push_back(makeSortPool());
      }
    }
  }

  // Returns how many copies of 'input' the case sorts.
  size_t numInputCopies(const std::vector<RowVectorPtr>& input) const {
    if (testCase_.numThreads > 1) {
      return testCase_.numThreads;
    }
    if (!testCase_.coldInput) {
      return 1;
    }
    uint64_t inputBytes{0};
    for (const auto& batch : input) {
      inputBytes += batch->estimateFlatSize();
    }
    const auto coldBytes = kColdInputL3Multiple * cacheSizes().l3;
    return std::max<uint64_t>(2, (coldBytes + inputBytes - 1) / inputBytes);
  }

  // Returns the input of the next sort on one thread. Cold inputs cycle
  // through all copies, continuing where the previous call stopped.
  const std::vector<RowVectorPtr>& nextInput() {
    const auto& input = inputs_.at(nextInput_);
    nextInput_ = (nextInput_ + 1) % inputs_.size();
    return input;
  }

  // Sorts 'input' as one sort, or as one sort per batch with 'rowsPerSort'.
  PhaseNanos sortInput(
      const std::vector<RowVectorPtr>& input,
      memory::MemoryPool& pool) const {
    if (!testCase_.rowsPerSort.has_value()) {
      return sortOnce(testCase_, input, nullptr, pool);
    }
    PhaseNanos nanos;
    for (const auto& batch : input) {
      nanos += sortOnce(testCase_, std::span(&batch, 1), nullptr, pool);
    }
    return nanos;
  }

  // Returns the peak memory of one sort.
  int64_t peakBytes() const {
    int64_t peak{0};
    for (const auto& pool : pools_) {
      peak = std::max(peak, pool->peakBytes());
    }
    return peak;
  }

  // Sorts 'times' times on each thread, each thread its own input copy.
  PhaseNanos runThreads(unsigned times) {
    std::vector<PhaseNanos> threadNanos(testCase_.numThreads);
    std::vector<std::thread> threads;
    threads.reserve(testCase_.numThreads);
    for (int32_t thread = 0; thread < testCase_.numThreads; ++thread) {
      threads.emplace_back([&, thread]() {
        for (unsigned i = 0; i < times; ++i) {
          threadNanos[thread] += sortInput(inputs_[thread], *pools_[thread]);
        }
      });
    }
    for (auto& thread : threads) {
      thread.join();
    }

    // Sum the phases.
    PhaseNanos nanos;
    for (const auto& phases : threadNanos) {
      nanos += phases;
    }
    return nanos;
  }

  // The case that built its input last.
  static inline SortCaseRunner* lastPrepared_{nullptr};

  const SortBenchmarkCase testCase_;

  // The input, then its copies.
  std::vector<std::vector<RowVectorPtr>> inputs_;

  // Rows of one input.
  uint64_t numRows_{0};

  // How the check of the input sorted it.
  SortPath sortPath_;

  // The pool of the sorts on each thread, kept across sorts as an operator
  // keeps its pool.
  std::vector<std::shared_ptr<memory::MemoryPool>> pools_;

  // Index in 'inputs_' of the next input to sort on one thread.
  size_t nextInput_{0};
};

// The runners of all registered cases.
std::vector<std::unique_ptr<SortCaseRunner>>& runners() {
  static std::vector<std::unique_ptr<SortCaseRunner>> kRunners;
  return kRunners;
}
} // namespace

const CacheSizes& cacheSizes() {
  static const CacheSizes kSizes = detectCacheSizes();
  return kSizes;
}

void initialize() {
  memory::MemoryManager::Options options;
  options.allocatorCapacity =
      static_cast<int64_t>(FLAGS_sort_benchmark_allocator_capacity_gb << 30);
  options.useMmapAllocator = FLAGS_sort_benchmark_mmap_allocator;
  memory::MemoryManager::initialize(options);
}

void printSettings(const std::vector<std::string>& lines) {
  const auto& caches = cacheSizes();
  std::string cpu;
  std::ifstream cpuInfo("/proc/cpuinfo");
  for (std::string line; std::getline(cpuInfo, line);) {
    if (line.starts_with("model name")) {
      cpu = line.substr(line.find(':') + 2);
      break;
    }
  }
  std::cout << fmt::format(
      "CPU: {} ({} hardware threads)\n"
      "Data caches per core: L1 {}, L2 {}, L3 {}\n"
      "Allocator: {}, capacity {}\n",
      cpu.empty() ? "unknown" : cpu,
      folly::available_concurrency(),
      succinctBytes(caches.l1, 0),
      succinctBytes(caches.l2, 0),
      succinctBytes(caches.l3, 0),
      FLAGS_sort_benchmark_mmap_allocator ? "mmap" : "malloc",
      succinctBytes(FLAGS_sort_benchmark_allocator_capacity_gb << 30, 0));
  if (interleavesBenchmarks()) {
    std::cout << "Adaptive mode keeps the input of every case in memory; "
                 "select one section with --bm_regex.\n";
  }
  for (const auto& line : lines) {
    std::cout << line << "\n";
  }
  std::cout << std::endl;
}

void releaseInputs() {
  for (auto& runner : runners()) {
    runner->releaseInput();
  }
}

void addSection(
    const std::string& title,
    const std::string& tag,
    const std::vector<SortCaseGroup>& groups) {
  for (size_t group = 0; group < groups.size(); ++group) {
    // Line between groups.
    if (group > 0) {
      folly::addBenchmark(title, "-", []() -> unsigned { return 0; });
    }

    // The group's cases, all but the first relative to the first.
    for (size_t i = 0; i < groups[group].size(); ++i) {
      const auto& testCase = groups[group][i];
      const auto name =
          fmt::format("{}{}/{}", i == 0 ? "" : "%", tag, testCase.name);
      runners().push_back(std::make_unique<SortCaseRunner>(testCase));
      folly::addBenchmark(
          title,
          name,
          [runner = runners().back().get()](
              folly::UserCounters& counters, unsigned times) {
            return runner->run(counters, times);
          });
    }
  }
}

void addControlSection() {
  static std::vector<int64_t> values = [] {
    std::vector<int64_t> result(1'000'000);
    std::mt19937_64 rng{1};
    for (auto& value : result) {
      value = static_cast<int64_t>(rng());
    }
    return result;
  }();
  folly::addBenchmark(
      "0. Control: std::sort of 1M random int64, unaffected by Velox",
      "control/std-sort-1M-int64",
      []() -> unsigned {
        std::vector<int64_t> copy;
        BENCHMARK_SUSPEND {
          copy = values;
        }
        std::sort(copy.begin(), copy.end());
        folly::doNotOptimizeAway(copy);
        return static_cast<unsigned>(values.size());
      });
}

SortBenchmarkCase baseline(std::string name) {
  SortBenchmarkCase testCase;
  testCase.name = std::move(name);
  testCase.workingSetBytes = cacheSizes().l3 / 2;
  testCase.numRows = testCase.resolveNumRows();
  return testCase;
}

std::string sizeName(std::string_view level, uint64_t bytes) {
  return fmt::format("{}-{}", level, succinctBytes(bytes, 0));
}
} // namespace facebook::velox::exec::sort_benchmark
