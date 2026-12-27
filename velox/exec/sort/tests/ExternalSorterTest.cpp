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

#include "velox/exec/sort/ExternalSorter.h"
#include <folly/system/HardwareConcurrency.h>
#include <gtest/gtest.h>
#include <algorithm>
#include <numeric>
#include <thread>
#include "velox/common/base/ConcurrentRuntimeStatWriter.h"

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/file/FileSystems.h"
#include "velox/common/testutil/TempDirectoryPath.h"
#include "velox/exec/sort/RowSorter.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/type/Type.h"
#include "velox/vector/fuzzer/VectorFuzzer.h"
#include "velox/vector/tests/utils/VectorAssertions.h"

using namespace facebook::velox::exec;
using namespace facebook::velox::exec::test;
using namespace facebook::velox;
using namespace facebook::velox::memory;

namespace facebook::velox::functions::test {
using namespace facebook::velox::common::testutil;

class ExternalSorterTest : public OperatorTestBase,
                           public testing::WithParamInterface<bool> {
 protected:
  void SetUp() override {
    OperatorTestBase::SetUp();
    filesystems::registerLocalFileSystem();
    rng_.seed(123);
    setThreadLocalRunTimeStatWriter(&statWriter_);
  }

  void TearDown() override {
    setThreadLocalRunTimeStatWriter(nullptr);
    pool_.reset();
    rootPool_.reset();
    OperatorTestBase::TearDown();
  }

  common::SpillConfig getSpillConfig(
      const std::string& spillDir,
      bool enableSpillPrefixSort = true) const {
    std::optional<common::PrefixSortConfig> spillPrefixSortConfig =
        enableSpillPrefixSort
        ? std::optional<common::PrefixSortConfig>(prefixSortConfig_)
        : std::nullopt;
    return common::SpillConfig(
        [spillDir]() -> const std::string& { return spillDir; },
        [&](uint64_t) {},
        "0.0.0",
        0,
        0,
        1 << 20,
        executor_.get(),
        5,
        10,
        0,
        0,
        0,
        0,
        0,
        "none",
        0,
        spillPrefixSortConfig);
  }

  const bool enableSpillPrefixSort_{GetParam()};
  const velox::common::PrefixSortConfig prefixSortConfig_ =
      velox::common::PrefixSortConfig{
          std::numeric_limits<uint32_t>::max(),
          GetParam() ? 8 : std::numeric_limits<uint32_t>::max(),
          12,
          false};
  const std::optional<common::PrefixSortConfig> spillPrefixSortConfig_ =
      enableSpillPrefixSort_
      ? std::optional<common::PrefixSortConfig>(prefixSortConfig_)
      : std::nullopt;

  const RowTypePtr inputType_ = ROW(
      {{"c0", BIGINT()},
       {"c1", INTEGER()},
       {"c2", SMALLINT()},
       {"c3", REAL()},
       {"c4", DOUBLE()},
       {"c5", VARCHAR()}});
  // Specifies the sort columns ["c4", "c1"].
  std::vector<column_index_t> sortColumnIndices_{4, 1};
  std::vector<CompareFlags> sortCompareFlags_{
      {true, true, false, CompareFlags::NullHandlingMode::kNullAsValue},
      {true, true, false, CompareFlags::NullHandlingMode::kNullAsValue}};

  const std::shared_ptr<folly::Executor> executor_{
      std::make_shared<folly::CPUThreadPoolExecutor>(
          folly::available_concurrency())};
  const std::shared_ptr<memory::MemoryPool> fuzzerPool_ =
      memory::memoryManager()->addLeafPool("ExternalSorterTest");

  tsan_atomic<bool> nonReclaimableSection_{false};
  folly::Random::DefaultGenerator rng_;
  ConcurrentRuntimeStatWriter statWriter_;
};

TEST_P(ExternalSorterTest, singleKey) {
  const RowVectorPtr data = makeRowVector(
      {makeFlatVector<int64_t>({1, 2, 3, 4, 5, 6, 8, 10, 12, 15}),
       makeFlatVector<int32_t>(
           {15, 17, 16, 13, 14, 10, 8, 7, 3, 4}), // sorted column
       makeFlatVector<int16_t>({1, 2, 3, 4, 5, 6, 8, 10, 12, 15}),
       makeFlatVector<float>(
           {1.1, 2.2, 3.3, 4.4, 5.5, 6.6, 7.7, 8.8, 9.9, 10.1}),
       makeFlatVector<double>(
           {1.1, 2.2, 2.2, 5.5, 5.5, 6.6, 7.7, 8.8, 9.9, 10.1}),
       makeFlatVector<std::string>(
           {"hello",
            "world",
            "today",
            "is",
            "great",
            "hello",
            "world",
            "is",
            "great",
            "today"})});

  struct {
    std::vector<CompareFlags> sortCompareFlags;
    std::vector<int32_t> expectedResult;

    std::string debugString() const {
      const std::string expectedResultStr = folly::join(",", expectedResult);
      std::stringstream sortCompareFlagsStr;
      for (const auto sortCompareFlag : sortCompareFlags) {
        sortCompareFlagsStr << sortCompareFlag.toString();
      }
      return fmt::format(
          "sortCompareFlags:{}, expectedResult:{}",
          sortCompareFlagsStr.str(),
          expectedResultStr);
    }
  } testSettings[] = {
      {{{true,
         true,
         false,
         CompareFlags::NullHandlingMode::kNullAsValue}}, // Ascending
       {3, 4, 7, 8, 10, 13, 14, 15, 16, 17}},
      {{{true,
         false,
         false,
         CompareFlags::NullHandlingMode::kNullAsValue}}, // Descending
       {17, 16, 15, 14, 13, 10, 8, 7, 4, 3}}};

  // Specifies the sort columns ["c1"].
  sortColumnIndices_ = {1};
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    auto sorter = std::make_unique<ExternalSorter>(
        inputType_,
        sortColumnIndices_,
        testData.sortCompareFlags,
        pool_.get(),
        &nonReclaimableSection_,
        prefixSortConfig_);

    sorter->addInput(data);
    sorter->noMoreInput();
    auto output = sorter->getOutput(10000);
    ASSERT_EQ(output->size(), 10);
    int resultIndex = 0;
    for (int expectedValue : testData.expectedResult) {
      ASSERT_EQ(
          output->childAt(1)->asFlatVector<int32_t>()->valueAt(resultIndex++),
          expectedValue);
    }
    const auto stats = statWriter_.runtimeStats();
    if (GetParam()) {
      ASSERT_EQ(
          stats.at(std::string(RowSorter::kNumPrefixSortKeys)).sum,
          sortColumnIndices_.size());
      ASSERT_EQ(
          stats.at(std::string(RowSorter::kNumPrefixSortKeys)).max,
          sortColumnIndices_.size());
      ASSERT_EQ(
          stats.at(std::string(RowSorter::kNumPrefixSortKeys)).min,
          sortColumnIndices_.size());
    } else {
      ASSERT_EQ(stats.count(std::string(RowSorter::kNumPrefixSortKeys)), 0);
    }
    statWriter_.clear();
  }
}

TEST_P(ExternalSorterTest, multipleKeys) {
  auto sorter = std::make_unique<ExternalSorter>(
      inputType_,
      sortColumnIndices_,
      sortCompareFlags_,
      pool_.get(),
      &nonReclaimableSection_,
      prefixSortConfig_);

  RowVectorPtr data = makeRowVector(
      {makeFlatVector<int64_t>({1, 2, 3, 4, 5, 6, 8, 10, 12, 15}),
       makeFlatVector<int32_t>(
           {15, 12, 9, 8, 7, 6, 5, 4, 3, 1}), // sorted-2 column
       makeFlatVector<int16_t>({1, 2, 3, 4, 5, 6, 8, 10, 12, 15}),
       makeFlatVector<float>(
           {1.1, 2.2, 3.3, 4.4, 5.5, 6.6, 7.7, 8.8, 9.9, 10.1}),
       makeFlatVector<double>(
           {1.1, 2.2, 2.2, 5.5, 5.5, 7.7, 8.1, 8, 8.1, 8.1, 10.0}), // sorted-1
                                                                    // column
       makeFlatVector<std::string>(
           {"hello",
            "world",
            "today",
            "is",
            "great",
            "hello",
            "world",
            "is",
            "sort",
            "sorted"})});

  sorter->addInput(data);
  sorter->noMoreInput();
  auto output = sorter->getOutput(10000);
  ASSERT_EQ(output->size(), 10);
  ASSERT_EQ(output->childAt(1)->asFlatVector<int32_t>()->valueAt(0), 15);
  ASSERT_EQ(output->childAt(1)->asFlatVector<int32_t>()->valueAt(1), 9);
  ASSERT_EQ(output->childAt(1)->asFlatVector<int32_t>()->valueAt(2), 12);
  ASSERT_EQ(output->childAt(1)->asFlatVector<int32_t>()->valueAt(3), 7);
  ASSERT_EQ(output->childAt(1)->asFlatVector<int32_t>()->valueAt(4), 8);
  ASSERT_EQ(output->childAt(1)->asFlatVector<int32_t>()->valueAt(5), 6);
  ASSERT_EQ(output->childAt(1)->asFlatVector<int32_t>()->valueAt(6), 4);
  ASSERT_EQ(output->childAt(1)->asFlatVector<int32_t>()->valueAt(7), 1);
  ASSERT_EQ(output->childAt(1)->asFlatVector<int32_t>()->valueAt(8), 3);
  ASSERT_EQ(output->childAt(1)->asFlatVector<int32_t>()->valueAt(9), 5);
  const auto stats = statWriter_.runtimeStats();
  if (GetParam()) {
    ASSERT_EQ(
        stats.at(std::string(RowSorter::kNumPrefixSortKeys)).sum,
        sortColumnIndices_.size());
    ASSERT_EQ(
        stats.at(std::string(RowSorter::kNumPrefixSortKeys)).max,
        sortColumnIndices_.size());
    ASSERT_EQ(
        stats.at(std::string(RowSorter::kNumPrefixSortKeys)).min,
        sortColumnIndices_.size());
  } else {
    ASSERT_EQ(stats.count(std::string(RowSorter::kNumPrefixSortKeys)), 0);
  }
}

TEST_P(ExternalSorterTest, presortedInput) {
  // The rows take more than 256KB, so RowContainer stores them in both small
  // and huge page allocations. Input order must hold across both.
  constexpr vector_size_t kNumRows{10'000};
  constexpr vector_size_t kBatchSize{1'000};
  struct {
    std::string name;
    // The sort keys, c4 and c1, of the row at each input position.
    std::function<double(vector_size_t)> firstKey;
    std::function<int32_t(vector_size_t)> secondKey;
    bool firstAscending;
    bool secondAscending;
    bool presorted;

    std::string debugString() const {
      return fmt::format(
          "{}, ascending: {}, {}, presorted: {}",
          name,
          firstAscending,
          secondAscending,
          presorted);
    }
  } testSettings[] = {
      {"in order, ties in runs of 100",
       [](auto position) { return position / 100; },
       [](auto) { return 7; },
       true,
       true,
       true},
      {"in descending order, ties in runs of 100",
       [](auto position) { return -(position / 100); },
       [](auto) { return 7; },
       false,
       false,
       true},
      {"in order except the last row",
       [](auto position) { return position == kNumRows - 1 ? -1 : position; },
       [](auto) { return 7; },
       true,
       true,
       false},
      {"sorted runs of 2500 rows",
       [](auto position) { return position % 2'500; },
       [](auto) { return 7; },
       true,
       true,
       false},
      {"second key in descending order within ties",
       [](auto position) { return position / 100; },
       [](auto position) { return -(position % 100); },
       true,
       false,
       true},
      {"second key out of order within ties",
       [](auto position) { return position / 100; },
       [](auto position) { return -(position % 100); },
       true,
       true,
       false},
  };

  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    const std::vector<CompareFlags> compareFlags{
        {true,
         testData.firstAscending,
         false,
         CompareFlags::NullHandlingMode::kNullAsValue},
        {true,
         testData.secondAscending,
         false,
         CompareFlags::NullHandlingMode::kNullAsValue}};
    auto sorter = std::make_unique<ExternalSorter>(
        inputType_,
        sortColumnIndices_,
        compareFlags,
        pool_.get(),
        &nonReclaimableSection_,
        prefixSortConfig_);
    // c0 is the input position.
    for (vector_size_t offset = 0; offset < kNumRows; offset += kBatchSize) {
      const vector_size_t numRows = std::min(kBatchSize, kNumRows - offset);
      sorter->addInput(makeRowVector({
          makeFlatVector<int64_t>(
              numRows, [&](auto row) { return offset + row; }),
          makeFlatVector<int32_t>(
              numRows,
              [&](auto row) { return testData.secondKey(offset + row); }),
          makeFlatVector<int16_t>(numRows, [](auto) { return int16_t{0}; }),
          makeFlatVector<float>(numRows, [](auto) { return 0.0f; }),
          makeFlatVector<double>(
              numRows,
              [&](auto row) { return testData.firstKey(offset + row); }),
          makeFlatVector<std::string>(
              numRows, [](auto row) { return std::to_string(row); }),
      }));
    }
    sorter->noMoreInput();

    std::vector<int64_t> positions;
    // The sort keys, negated where descending, so that they are in ascending
    // order when the rows are sorted.
    std::vector<std::pair<double, int32_t>> keys;
    while (auto output = sorter->getOutput(300)) {
      for (vector_size_t row = 0; row < output->size(); ++row) {
        positions.push_back(
            output->childAt(0)->asFlatVector<int64_t>()->valueAt(row));
        const auto firstKey =
            output->childAt(4)->asFlatVector<double>()->valueAt(row);
        const auto secondKey =
            output->childAt(1)->asFlatVector<int32_t>()->valueAt(row);
        keys.emplace_back(
            testData.firstAscending ? firstKey : -firstKey,
            testData.secondAscending ? secondKey : -secondKey);
      }
    }
    std::vector<int64_t> inputPositions(kNumRows);
    std::iota(inputPositions.begin(), inputPositions.end(), 0);
    const auto stats = statWriter_.runtimeStats();
    if (testData.presorted) {
      // Rows that tie stay in input order, since the sort is skipped.
      ASSERT_EQ(positions, inputPositions);
      ASSERT_EQ(
          stats.at(std::string(ExternalSorter::kNumPresortedRows)).sum,
          kNumRows);
      ASSERT_EQ(stats.count(std::string(RowSorter::kNumPrefixSortKeys)), 0);
    } else {
      ASSERT_TRUE(std::is_sorted(keys.begin(), keys.end()));
      std::sort(positions.begin(), positions.end());
      ASSERT_EQ(positions, inputPositions);
      ASSERT_EQ(stats.count(std::string(ExternalSorter::kNumPresortedRows)), 0);
    }
    statWriter_.clear();
  }
}

TEST_P(ExternalSorterTest, randomData) {
  struct {
    std::vector<column_index_t> sortColumnIndices;
    std::vector<CompareFlags> sortCompareFlags;

    std::string debugString() const {
      const std::string sortColumnIndicesStr =
          folly::join(",", sortColumnIndices);
      std::stringstream sortCompareFlagsStr;
      for (auto sortCompareFlag : sortCompareFlags) {
        sortCompareFlagsStr << sortCompareFlag.toString() << ";";
      }
      return fmt::format(
          "sortColumnIndices:{}, sortCompareFlags:{}",
          sortColumnIndicesStr,
          sortCompareFlagsStr.str());
    }
  } testSettings[] = {
      {{2},
       {{true, true, false, CompareFlags::NullHandlingMode::kNullAsValue}}},
      {{4, 1},
       {{true, true, false, CompareFlags::NullHandlingMode::kNullAsValue},
        {true, true, false, CompareFlags::NullHandlingMode::kNullAsValue}}},
      {{4, 1},
       {{true, true, false, CompareFlags::NullHandlingMode::kNullAsValue},
        {false, false, false, CompareFlags::NullHandlingMode::kNullAsValue}}}};

  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    auto sorter = std::make_unique<ExternalSorter>(
        inputType_,
        testData.sortColumnIndices,
        testData.sortCompareFlags,
        pool_.get(),
        &nonReclaimableSection_,
        prefixSortConfig_);

    std::vector<RowVectorPtr> inputVectors;
    inputVectors.reserve(3);
    for (size_t inputRows : {1000, 1000, 1000}) {
      VectorFuzzer fuzzer({.vectorSize = inputRows}, fuzzerPool_.get());
      RowVectorPtr input = fuzzer.fuzzRow(inputType_);
      sorter->addInput(input);
      inputVectors.push_back(input);
    }
    sorter->noMoreInput();

    std::vector<RowVectorPtr> outputs;
    while (auto output = sorter->getOutput(1'000)) {
      outputs.push_back(output);
    }

    std::vector<std::string> orderBy;
    for (size_t i = 0; i < testData.sortColumnIndices.size(); ++i) {
      const auto& flags = testData.sortCompareFlags[i];
      orderBy.push_back(
          fmt::format(
              "{} {} {}",
              inputType_->nameOf(testData.sortColumnIndices[i]),
              flags.ascending ? "ASC" : "DESC",
              flags.nullsFirst ? "NULLS FIRST" : "NULLS LAST"));
    }
    createDuckDbTable(inputVectors);
    velox::test::VectorAssertions::equalOrderedBy(
        duckDbQueryRunner_.executeOrdered(
            fmt::format(
                "SELECT * FROM tmp ORDER BY {}", folly::join(", ", orderBy)),
            inputType_),
        inputType_,
        outputs,
        testData.sortColumnIndices);
    statWriter_.clear();
  }
}

TEST_P(ExternalSorterTest, batchOutput) {
  struct {
    bool triggerSpill;
    std::vector<size_t> numInputRows;
    size_t maxOutputRows;
    std::vector<size_t> expectedOutputRowCount;

    std::string debugString() const {
      const std::string numInputRowsStr = folly::join(",", numInputRows);
      const std::string expectedOutputRowCountStr =
          folly::join(",", expectedOutputRowCount);
      return fmt::format(
          "triggerSpill:{}, numInputRows:{}, maxOutputRows:{}, expectedOutputRowCount:{}",
          triggerSpill,
          numInputRowsStr,
          maxOutputRows,
          expectedOutputRowCountStr);
    }
  } testSettings[] = {
      {false, {2, 3, 3}, 1, {1, 1, 1, 1, 1, 1, 1, 1}},
      {true, {2, 3, 3}, 1, {1, 1, 1, 1, 1, 1, 1, 1}},
      {false, {2000, 2000}, 10000, {4000}},
      {true, {2000, 2000}, 10000, {4000}},
      {false, {2000, 2000}, 2000, {2000, 2000}},
      {true, {2000, 2000}, 2000, {2000, 2000}},
      {false, {1024, 1024, 1024}, 1000, {1000, 1000, 1000, 72}},
      {true, {1024, 1024, 1024}, 1000, {1000, 1000, 1000, 72}}};

  TestScopedSpillInjection scopedSpillInjection(100);
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    auto spillDirectory = TempDirectoryPath::create();
    auto spillConfig = common::SpillConfig(
        [&]() -> const std::string& { return spillDirectory->getPath(); },
        [&](uint64_t) {},
        "0.0.0",
        1000,
        0,
        1 << 20,
        executor_.get(),
        5,
        10,
        0,
        0,
        0,
        0,
        0,
        "none",
        0,
        prefixSortConfig_);
    exec::SpillStats spillStats;
    auto sorter = std::make_unique<ExternalSorter>(
        inputType_,
        sortColumnIndices_,
        sortCompareFlags_,
        pool_.get(),
        &nonReclaimableSection_,
        prefixSortConfig_,
        testData.triggerSpill ? &spillConfig : nullptr,
        &spillStats);
    ASSERT_EQ(sorter->canSpill(), testData.triggerSpill);
    std::vector<RowVectorPtr> inputVectors;
    inputVectors.reserve(testData.numInputRows.size());
    uint64_t totalNumInput = 0;
    for (size_t inputRows : testData.numInputRows) {
      VectorFuzzer fuzzer({.vectorSize = inputRows}, fuzzerPool_.get());
      RowVectorPtr input = fuzzer.fuzzRow(inputType_);
      sorter->addInput(input);
      inputVectors.push_back(input);
      totalNumInput += inputRows;
    }
    sorter->noMoreInput();
    int expectedOutputBufferIndex = 0;
    RowVectorPtr output = sorter->getOutput(testData.maxOutputRows);
    while (output != nullptr) {
      ASSERT_EQ(
          output->size(),
          testData.expectedOutputRowCount[expectedOutputBufferIndex++]);
      output = sorter->getOutput(testData.maxOutputRows);
    }

    if (!testData.triggerSpill) {
      ASSERT_TRUE(spillStats.empty());
    } else {
      ASSERT_FALSE(spillStats.empty());
      ASSERT_GT(spillStats.spilledRows, 0);
      ASSERT_LE(spillStats.spilledRows, totalNumInput);
      ASSERT_GT(spillStats.spilledBytes, 0);
      ASSERT_EQ(spillStats.spilledPartitions, 1);
      ASSERT_GT(spillStats.spilledFiles, 0);
    }
  }
}

namespace {
// Covers the variable-width and complex extraction paths as well as the fixed
// width one, so that releasing the accumulated rows is exercised against every
// way a column can be materialized into the output.
const RowTypePtr& releaseTestInputType() {
  static const RowTypePtr type = ROW(
      {{"c0", BIGINT()},
       {"c1", INTEGER()},
       {"c2", VARCHAR()},
       {"c3", ARRAY(BIGINT())},
       {"c4", MAP(INTEGER(), REAL())}});
  return type;
}

const std::vector<column_index_t> kReleaseTestSortColumnIndices{1};
const std::vector<CompareFlags> kReleaseTestSortCompareFlags{
    {true, true, false, CompareFlags::NullHandlingMode::kNullAsValue}};
} // namespace

TEST_P(ExternalSorterTest, releaseAfterOutput) {
  exec::SpillStats spillStats;
  auto sorter = std::make_unique<ExternalSorter>(
      releaseTestInputType(),
      kReleaseTestSortColumnIndices,
      kReleaseTestSortCompareFlags,
      pool_.get(),
      &nonReclaimableSection_,
      prefixSortConfig_,
      nullptr,
      &spillStats);

  VectorFuzzer fuzzer({.vectorSize = 1'024}, fuzzerPool_.get());
  for (int i = 0; i < 64; ++i) {
    sorter->addInput(fuzzer.fuzzRow(releaseTestInputType()));
  }
  sorter->noMoreInput();

  const uint64_t usedBytesAfterInput = pool_->usedBytes();
  ASSERT_GT(usedBytesAfterInput, 0);

  while (sorter->getOutput(1'024) != nullptr) {
  }

  // A driver only closes its operators once the last one finishes, so in a
  // pipeline that fuses several sorts the accumulated rows have to be freed as
  // soon as the last output batch is produced. Otherwise every upstream sort
  // keeps its rows resident for the lifetime of the task.
  ASSERT_LT(pool_->usedBytes(), usedBytesAfterInput / 10);
}

TEST_P(ExternalSorterTest, releaseAfterOutputKeepsOutputReadable) {
  exec::SpillStats spillStats;
  auto sorter = std::make_unique<ExternalSorter>(
      releaseTestInputType(),
      kReleaseTestSortColumnIndices,
      kReleaseTestSortCompareFlags,
      pool_.get(),
      &nonReclaimableSection_,
      prefixSortConfig_,
      nullptr,
      &spillStats);

  VectorFuzzer fuzzer({.vectorSize = 256}, fuzzerPool_.get());
  constexpr int32_t kNumInputVectors = 4;
  for (int i = 0; i < kNumInputVectors; ++i) {
    sorter->addInput(fuzzer.fuzzRow(releaseTestInputType()));
  }
  sorter->noMoreInput();

  // A streaming window keeps the batches it was fed by reference long after the
  // sort has handed out its last row, so releasing the rows must not invalidate
  // anything reachable from the output.
  std::vector<RowVectorPtr> outputs;
  while (auto output = sorter->getOutput(128)) {
    outputs.push_back(std::move(output));
  }

  vector_size_t numOutputRows = 0;
  for (const auto& output : outputs) {
    output->validate({});
    numOutputRows += output->size();
    // Reading every value dereferences the string and complex payloads, so a
    // stale reference into the freed row container is caught under ASAN.
    for (vector_size_t row = 0; row < output->size(); ++row) {
      output->toString(row);
    }
  }
  ASSERT_EQ(numOutputRows, kNumInputVectors * 256);
}

TEST_P(ExternalSorterTest, spill) {
  struct {
    bool spillEnabled;
    bool memoryReservationFailure;
    bool triggerSpill;
    bool spillTriggered;

    std::string debugString() const {
      return fmt::format(
          "spillEnabled:{}, memoryReservationFailure:{}, triggerSpill:{}, spillTriggered:{}",
          spillEnabled,
          memoryReservationFailure,
          triggerSpill,
          spillTriggered);
    }
  } testSettings[] = {
      {false, true, 0, false}, // spilling is not enabled.
      {true,
       true,
       0,
       false}, // memory reservation failure won't trigger spilling.
      {true, false, true, true},
      {true, false, false, false}};

  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    auto spillDirectory = TempDirectoryPath::create();
    // memory pool limit is 20M
    // Set 'kSpillableReservationGrowthPct' to an extreme large value to trigger
    // memory reservation failure and thus trigger disk spilling.
    auto spillableReservationGrowthPct =
        testData.memoryReservationFailure ? 100000 : 100;
    auto spillConfig = common::SpillConfig(
        [&]() -> const std::string& { return spillDirectory->getPath(); },
        [&](uint64_t) {},
        "0.0.0",
        1000,
        0,
        1 << 20,
        executor_.get(),
        100,
        spillableReservationGrowthPct,
        0,
        0,
        0,
        0,
        0,
        "none",
        0,
        prefixSortConfig_);
    exec::SpillStats spillStats;
    auto sorter = std::make_unique<ExternalSorter>(
        inputType_,
        sortColumnIndices_,
        sortCompareFlags_,
        pool_.get(),
        &nonReclaimableSection_,
        prefixSortConfig_,
        testData.spillEnabled ? &spillConfig : nullptr,
        &spillStats);

    VectorFuzzer fuzzer({.vectorSize = 1024}, fuzzerPool_.get());
    uint64_t totalNumInput = 0;

    ASSERT_EQ(memory::spillMemoryPool()->stats().usedBytes, 0);
    const auto peakSpillMemoryUsage =
        memory::spillMemoryPool()->stats().peakBytes;

    TestScopedSpillInjection scopedSpillInjection(
        testData.triggerSpill ? 100 : 0);
    for (int i = 0; i < 3; ++i) {
      sorter->addInput(fuzzer.fuzzRow(inputType_));
      totalNumInput += 1024;
    }
    sorter->noMoreInput();

    if (!testData.spillTriggered) {
      ASSERT_TRUE(spillStats.empty());
      if (!testData.spillEnabled) {
        VELOX_ASSERT_THROW(sorter->spill(), "spill config is null");
      }
    } else {
      ASSERT_FALSE(spillStats.empty());
      ASSERT_GT(spillStats.spilledRows, 0);
      ASSERT_LE(spillStats.spilledRows, totalNumInput);
      ASSERT_GT(spillStats.spilledBytes, 0);
      ASSERT_EQ(spillStats.spilledPartitions, 1);
      // ExternalSorter shall not respect maxFileSize. Total files should be num
      // addInput() calls minus one which is the first one that has nothing to
      // spill.
      ASSERT_EQ(spillStats.spilledFiles, 3);
      sorter.reset();
      ASSERT_EQ(memory::spillMemoryPool()->stats().usedBytes, 0);
      if (memory::spillMemoryPool()->trackUsage()) {
        ASSERT_GT(memory::spillMemoryPool()->stats().peakBytes, 0);
        ASSERT_GE(
            memory::spillMemoryPool()->stats().peakBytes, peakSpillMemoryUsage);
      }
    }
    const auto stats = statWriter_.runtimeStats();
    if (GetParam()) {
      ASSERT_GE(
          stats.at(std::string(RowSorter::kNumPrefixSortKeys)).sum,
          sortColumnIndices_.size());
      ASSERT_EQ(
          stats.at(std::string(RowSorter::kNumPrefixSortKeys)).max,
          sortColumnIndices_.size());
      ASSERT_EQ(
          stats.at(std::string(RowSorter::kNumPrefixSortKeys)).min,
          sortColumnIndices_.size());
    } else {
      ASSERT_EQ(stats.count(std::string(RowSorter::kNumPrefixSortKeys)), 0);
    }
    statWriter_.clear();
  }
}

// Spills after some sorted rows have been returned, so that the other rows come
// from the spilled run.
TEST_P(ExternalSorterTest, spillAfterPartialOutput) {
  constexpr vector_size_t kBatchRows{1'000};
  constexpr int kNumInputs{3};
  VectorFuzzer fuzzer({.vectorSize = kBatchRows}, fuzzerPool_.get());
  std::vector<RowVectorPtr> inputs;
  inputs.reserve(kNumInputs);
  for (int i = 0; i < kNumInputs; ++i) {
    inputs.push_back(fuzzer.fuzzRow(inputType_));
  }

  // Sorts 'inputs' and returns the output batches. With a spill config, spills
  // after the first batch.
  auto sort = [&](const common::SpillConfig* spillConfig,
                  exec::SpillStats* spillStats) {
    ExternalSorter sorter(
        inputType_,
        sortColumnIndices_,
        sortCompareFlags_,
        pool_.get(),
        &nonReclaimableSection_,
        prefixSortConfig_,
        spillConfig,
        spillStats);
    for (const auto& input : inputs) {
      sorter.addInput(input);
    }
    sorter.noMoreInput();
    std::vector<RowVectorPtr> outputs;
    while (auto output = sorter.getOutput(kBatchRows)) {
      outputs.push_back(output);
      if (spillConfig != nullptr && outputs.size() == 1) {
        sorter.spill();
      }
    }
    return outputs;
  };

  // Sort without spilling, then with a spill after the first batch.
  const auto expected = sort(nullptr, nullptr);
  const auto spillDirectory = TempDirectoryPath::create();
  const auto spillConfig = getSpillConfig(spillDirectory->getPath());
  exec::SpillStats spillStats;
  const auto actual = sort(&spillConfig, &spillStats);

  // The rows after the first batch are spilled, and come back in the same
  // order.
  ASSERT_EQ(spillStats.spilledRows, (kNumInputs - 1) * kBatchRows);
  ASSERT_EQ(actual.size(), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    facebook::velox::test::assertEqualVectors(expected[i], actual[i]);
  }
}

TEST_P(ExternalSorterTest, spillPrefixSortScratchCap) {
  if (!GetParam()) {
    GTEST_SKIP() << "Applies only when spill prefix-sort is enabled.";
  }

  for (uint64_t scratchCapBytes :
       {uint64_t{0}, uint64_t{64}, uint64_t{128} << 10}) {
    SCOPED_TRACE(fmt::format("scratchCapBytes {}", scratchCapBytes));
    statWriter_.clear();
    auto spillDirectory = TempDirectoryPath::create();
    auto spillConfig = getSpillConfig(spillDirectory->getPath(), true);
    spillConfig.prefixSortMaxBytes = scratchCapBytes;
    exec::SpillStats spillStats;
    auto sorter = std::make_unique<ExternalSorter>(
        inputType_,
        sortColumnIndices_,
        sortCompareFlags_,
        pool_.get(),
        &nonReclaimableSection_,
        prefixSortConfig_,
        &spillConfig,
        &spillStats);

    VectorFuzzer fuzzer({.vectorSize = 1'024}, fuzzerPool_.get());
    std::vector<RowVectorPtr> inputs;
    constexpr int kNumInputs{10};
    for (int i{0}; i < kNumInputs; ++i) {
      inputs.push_back(fuzzer.fuzzRow(inputType_));
      sorter->addInput(inputs.back());
    }
    sorter->spill();
    sorter->noMoreInput();

    const auto stats = statWriter_.runtimeStats();
    if (scratchCapBytes == 0) {
      // Zero disables the byte cap, spilling all 10,240 rows in a single run.
      ASSERT_EQ(spillStats.spillRuns, 1);
      ASSERT_GT(stats.count(std::string(RowSorter::kNumPrefixSortKeys)), 0);
    } else if (scratchCapBytes == 64) {
      // Cap is smaller than 'minNumRows', so Spiller avoids splitting into tiny
      // runs and falls back cleanly to timsort in a single run.
      ASSERT_EQ(spillStats.spillRuns, 1);
      ASSERT_EQ(stats.count(std::string(RowSorter::kNumPrefixSortKeys)), 0);
    } else {
      // Cap fits >= 'minNumRows' and splits into multiple bounded PrefixSort
      // runs without falling back to timsort.
      ASSERT_GT(spillStats.spillRuns, 1);
      ASSERT_GT(stats.count(std::string(RowSorter::kNumPrefixSortKeys)), 0);
    }

    RowVectorPtr output = sorter->getOutput(kNumInputs * 1'024);
    ASSERT_NE(output, nullptr);
    ASSERT_EQ(output->size(), kNumInputs * 1'024);
    for (vector_size_t row{1}; row < output->size(); ++row) {
      int32_t cmp{0};
      for (size_t k{0}; k < sortColumnIndices_.size() && cmp == 0; ++k) {
        cmp = output->childAt(sortColumnIndices_[k])
                  ->compare(
                      output->childAt(sortColumnIndices_[k]).get(),
                      row - 1,
                      row,
                      sortCompareFlags_[k])
                  .value();
      }
      ASSERT_LE(cmp, 0);
    }
  }
}

// Regression test for an addInput OOM. Enabling 'useListRowIndex' on
// ExternalSorter's RowContainer (Velox #15698) makes RowContainer::newRow()
// push each row pointer into a pool-backed 'rowPointers_' vector as input is
// accumulated. That vector grows by doubling reallocation, is not spillable,
// and can OOM addInput on a large/skewed sort -- the sort cannot spill its way
// out. ExternalSorter never uses listRowsFast (noMoreInput() uses the scanning
// listRows()), so the index must stay disabled. Guard the invariant directly:
// no row-pointer index is built while accumulating input.
TEST_P(ExternalSorterTest, noRowPointerIndexDuringInput) {
  exec::SpillStats spillStats;
  auto sorter = std::make_unique<ExternalSorter>(
      inputType_,
      sortColumnIndices_,
      sortCompareFlags_,
      pool_.get(),
      &nonReclaimableSection_,
      prefixSortConfig_,
      /*spillConfig=*/nullptr,
      &spillStats);

  VectorFuzzer fuzzer({.vectorSize = 1024}, fuzzerPool_.get());
  constexpr int kNumInputs = 10;
  for (int i = 0; i < kNumInputs; ++i) {
    sorter->addInput(fuzzer.fuzzRow(inputType_));
  }

  // Rows accumulated, but the non-spillable row-pointer index must be empty:
  // populating it here is what regresses addInput into an unspillable OOM.
  EXPECT_EQ(sorter->testingData()->numRows(), kNumInputs * 1024);
  EXPECT_TRUE(sorter->testingData()->testingRowPointers().empty());
}

DEBUG_ONLY_TEST_P(ExternalSorterTest, spillDuringInput) {
  auto spillDirectory = TempDirectoryPath::create();
  const auto spillConfig = getSpillConfig(spillDirectory->getPath());
  exec::SpillStats spillStats;
  auto sorter = std::make_unique<ExternalSorter>(
      inputType_,
      sortColumnIndices_,
      sortCompareFlags_,
      pool_.get(),
      &nonReclaimableSection_,
      prefixSortConfig_,
      &spillConfig,
      &spillStats);

  const int numInputs = 10;
  const int numSpilledInputs = 10 / 2;
  std::atomic_int processedInputs{0};
  SCOPED_TESTVALUE_SET(
      "facebook::velox::exec::ExternalSorter::addInput",
      std::function<void(ExternalSorter*)>(([&](ExternalSorter* sorter) {
        if (processedInputs++ != numSpilledInputs) {
          return;
        }
        ASSERT_GT(sorter->pool()->usedBytes(), 0);
        sorter->spill();
        ASSERT_EQ(sorter->pool()->usedBytes(), 0);
      })));

  VectorFuzzer fuzzer({.vectorSize = 1024}, fuzzerPool_.get());

  ASSERT_EQ(memory::spillMemoryPool()->stats().usedBytes, 0);
  const auto peakSpillMemoryUsage =
      memory::spillMemoryPool()->stats().peakBytes;

  for (int i = 0; i < numInputs; ++i) {
    sorter->addInput(fuzzer.fuzzRow(inputType_));
  }
  sorter->noMoreInput();

  ASSERT_FALSE(spillStats.empty());
  ASSERT_GT(spillStats.spilledRows, 0);
  ASSERT_EQ(spillStats.spilledRows, numInputs * 1024);
  ASSERT_GT(spillStats.spilledBytes, 0);
  ASSERT_EQ(spillStats.spilledPartitions, 1);
  ASSERT_EQ(spillStats.spilledFiles, 2);

  ASSERT_EQ(memory::spillMemoryPool()->stats().usedBytes, 0);
  if (memory::spillMemoryPool()->trackUsage()) {
    ASSERT_GT(memory::spillMemoryPool()->stats().peakBytes, 0);
    ASSERT_GE(
        memory::spillMemoryPool()->stats().peakBytes, peakSpillMemoryUsage);
  }
  ASSERT_EQ(pool_->usedBytes(), 0);
}

DEBUG_ONLY_TEST_P(ExternalSorterTest, spillDuringOutput) {
  auto spillDirectory = TempDirectoryPath::create();
  const auto spillConfig = getSpillConfig(spillDirectory->getPath());
  exec::SpillStats spillStats;
  auto sorter = std::make_unique<ExternalSorter>(
      inputType_,
      sortColumnIndices_,
      sortCompareFlags_,
      pool_.get(),
      &nonReclaimableSection_,
      prefixSortConfig_,
      &spillConfig,
      &spillStats);

  const int numInputs = 10;
  SCOPED_TESTVALUE_SET(
      "facebook::velox::exec::ExternalSorter::noMoreInput",
      std::function<void(ExternalSorter*)>(([&](ExternalSorter* sorter) {
        ASSERT_GT(sorter->pool()->usedBytes(), 0);
        sorter->spill();
        ASSERT_EQ(sorter->pool()->usedBytes(), 0);
      })));
  VectorFuzzer fuzzer({.vectorSize = 1024}, fuzzerPool_.get());

  ASSERT_EQ(memory::spillMemoryPool()->stats().usedBytes, 0);
  const auto peakSpillMemoryUsage =
      memory::spillMemoryPool()->stats().peakBytes;

  for (int i = 0; i < numInputs; ++i) {
    sorter->addInput(fuzzer.fuzzRow(inputType_));
  }
  sorter->noMoreInput();

  ASSERT_FALSE(spillStats.empty());
  ASSERT_GT(spillStats.spilledRows, 0);
  ASSERT_EQ(spillStats.spilledRows, numInputs * 1024);
  ASSERT_GT(spillStats.spilledBytes, 0);
  ASSERT_EQ(spillStats.spilledPartitions, 1);
  ASSERT_EQ(spillStats.spilledFiles, 1);

  ASSERT_EQ(memory::spillMemoryPool()->stats().usedBytes, 0);
  if (memory::spillMemoryPool()->trackUsage()) {
    ASSERT_GT(memory::spillMemoryPool()->stats().peakBytes, 0);
    ASSERT_GE(
        memory::spillMemoryPool()->stats().peakBytes, peakSpillMemoryUsage);
  }
}

DEBUG_ONLY_TEST_P(ExternalSorterTest, reserveMemorySortGetOutput) {
  for (bool spillEnabled : {false, true}) {
    SCOPED_TRACE(fmt::format("spillEnabled {}", spillEnabled));

    auto spillDirectory = TempDirectoryPath::create();
    const auto spillConfig = getSpillConfig(spillDirectory->getPath());
    exec::SpillStats spillStats;
    auto sorter = std::make_unique<ExternalSorter>(
        inputType_,
        sortColumnIndices_,
        sortCompareFlags_,
        pool_.get(),
        &nonReclaimableSection_,
        prefixSortConfig_,
        spillEnabled ? &spillConfig : nullptr,
        &spillStats);
    VectorFuzzer fuzzer({.vectorSize = 1024}, fuzzerPool_.get());

    const int numInputs{10};
    for (int i = 0; i < numInputs; ++i) {
      sorter->addInput(fuzzer.fuzzRow(inputType_));
    }

    std::atomic_bool noMoreInput{false};
    SCOPED_TESTVALUE_SET(
        "facebook::velox::exec::ExternalSorter::noMoreInput",
        std::function<void(ExternalSorter*)>(
            ([&](ExternalSorter* sorter) { noMoreInput.store(true); })));

    std::atomic_int numReserves{0};
    SCOPED_TESTVALUE_SET(
        "facebook::velox::common::memory::MemoryPoolImpl::maybeReserve",
        std::function<void(memory::MemoryPoolImpl*)>(
            ([&](memory::MemoryPoolImpl* pool) {
              if (noMoreInput) {
                ++numReserves;
              }
            })));

    sorter->noMoreInput();
    // Sets an extreme large value to get output once to avoid test flakiness.
    sorter->getOutput(1'000'000);
    if (spillEnabled) {
      // Reserve memory for sort and getOutput.
      ASSERT_EQ(numReserves, 2);
    } else {
      ASSERT_EQ(numReserves, 0);
    }
  }
}

DEBUG_ONLY_TEST_P(ExternalSorterTest, reserveMemorySort) {
  struct {
    bool usePrefixSort;
    bool spillEnabled;
  } testSettings[] = {{false, true}, {true, false}, {true, true}};

  for (const auto [usePrefixSort, spillEnabled] : testSettings) {
    SCOPED_TRACE(
        fmt::format(
            "usePrefixSort: {}, spillEnabled: {}, ",
            usePrefixSort,
            spillEnabled));
    auto spillDirectory = TempDirectoryPath::create();
    auto spillConfig = getSpillConfig(spillDirectory->getPath(), usePrefixSort);
    exec::SpillStats spillStats;
    auto sorter = std::make_unique<ExternalSorter>(
        inputType_,
        sortColumnIndices_,
        sortCompareFlags_,
        pool_.get(),
        &nonReclaimableSection_,
        prefixSortConfig_,
        spillEnabled ? &spillConfig : nullptr,
        &spillStats);

    const std::shared_ptr<memory::MemoryPool> spillSource =
        memory::memoryManager()->addLeafPool("spillSource");
    VectorFuzzer fuzzer({.vectorSize = 100}, spillSource.get());

    TestScopedSpillInjection scopedSpillInjection(0);
    sorter->addInput(fuzzer.fuzzRow(inputType_));

    std::atomic_bool hasReserveMemory = false;
    // Reserve memory for sort.
    SCOPED_TESTVALUE_SET(
        "facebook::velox::common::memory::MemoryPoolImpl::maybeReserve",
        std::function<void(memory::MemoryPoolImpl*)>(
            ([&](memory::MemoryPoolImpl* pool) {
              hasReserveMemory.store(true);
            })));

    sorter->noMoreInput();
    if (spillEnabled) {
      // Reserve memory for sort.
      ASSERT_TRUE(hasReserveMemory);
    } else {
      ASSERT_FALSE(hasReserveMemory);
    }
  }
}

TEST_P(ExternalSorterTest, emptySpill) {
  for (bool hasPostSpillData : {false, true}) {
    SCOPED_TRACE(fmt::format("hasPostSpillData {}", hasPostSpillData));
    auto spillDirectory = TempDirectoryPath::create();
    auto spillConfig = getSpillConfig(spillDirectory->getPath());
    exec::SpillStats spillStats;
    auto sorter = std::make_unique<ExternalSorter>(
        inputType_,
        sortColumnIndices_,
        sortCompareFlags_,
        pool_.get(),
        &nonReclaimableSection_,
        prefixSortConfig_,
        &spillConfig,
        &spillStats);

    sorter->spill();
    if (hasPostSpillData) {
      VectorFuzzer fuzzer({.vectorSize = 1024}, fuzzerPool_.get());
      sorter->addInput(fuzzer.fuzzRow(inputType_));
    }
    sorter->noMoreInput();
    ASSERT_TRUE(spillStats.empty());
  }
}

TEST_P(ExternalSorterTest, parallelGatherMerge) {
  statWriter_.clear();
  auto spillDirectory = TempDirectoryPath::create();
  auto spillConfig = getSpillConfig(spillDirectory->getPath());
  spillConfig.parallelMergeEnabled = true;
  // Use small write/read buffers to exercise frequent batch detach boundaries
  // across concurrent background gatherCopy tasks.
  spillConfig.writeBufferSize = 4'096;
  spillConfig.readBufferSize = 4'096;
  exec::SpillStats spillStats;
  auto sorter = std::make_unique<ExternalSorter>(
      inputType_,
      sortColumnIndices_,
      sortCompareFlags_,
      pool_.get(),
      &nonReclaimableSection_,
      prefixSortConfig_,
      &spillConfig,
      &spillStats);
  auto referenceDirectory = TempDirectoryPath::create();
  auto syncSpillConfig = getSpillConfig(referenceDirectory->getPath());
  syncSpillConfig.parallelMergeEnabled = false;
  syncSpillConfig.writeBufferSize = 4'096;
  syncSpillConfig.readBufferSize = 4'096;
  exec::SpillStats syncSpillStats;
  auto referenceSorter = std::make_unique<ExternalSorter>(
      inputType_,
      sortColumnIndices_,
      sortCompareFlags_,
      pool_.get(),
      &nonReclaimableSection_,
      prefixSortConfig_,
      &syncSpillConfig,
      &syncSpillStats);

  VectorFuzzer::Options fuzzerOpts;
  fuzzerOpts.vectorSize = 1'024;
  fuzzerOpts.nullRatio = 0.1;
  fuzzerOpts.stringLength = 32;
  VectorFuzzer fuzzer(fuzzerOpts, fuzzerPool_.get());

  constexpr int kNumSpillRuns{8};
  // Include an all-null run and a uniform duplicate-key run alongside fuzzed
  // runs to verify null handling and tie ordering across spilled streams.
  auto allNullBatch = makeRowVector({
      makeNullableFlatVector<int64_t>(
          std::vector<std::optional<int64_t>>(1'024, std::nullopt)),
      makeNullableFlatVector<int32_t>(
          std::vector<std::optional<int32_t>>(1'024, std::nullopt)),
      makeNullableFlatVector<int16_t>(
          std::vector<std::optional<int16_t>>(1'024, std::nullopt)),
      makeNullableFlatVector<float>(
          std::vector<std::optional<float>>(1'024, std::nullopt)),
      makeNullableFlatVector<double>(
          std::vector<std::optional<double>>(1'024, std::nullopt)),
      makeNullableFlatVector<std::string>(
          std::vector<std::optional<std::string>>(1'024, std::nullopt)),
  });
  auto constantValueBatch = makeRowVector({
      makeFlatVector<int64_t>(1'024, [](auto) { return 42; }),
      makeFlatVector<int32_t>(1'024, [](auto) { return 7; }),
      makeFlatVector<int16_t>(1'024, [](auto) { return 3; }),
      makeFlatVector<float>(1'024, [](auto) { return 1.5f; }),
      makeFlatVector<double>(1'024, [](auto) { return 2.5; }),
      makeFlatVector<std::string>(
          1'024, [](auto) { return std::string(32, 'c'); }),
  });
  for (const auto& specialBatch : {allNullBatch, constantValueBatch}) {
    sorter->addInput(specialBatch);
    sorter->spill();
    referenceSorter->addInput(specialBatch);
    referenceSorter->spill();
  }

  for (int i{0}; i < kNumSpillRuns; ++i) {
    auto batch = fuzzer.fuzzRow(inputType_);
    sorter->addInput(batch);
    sorter->spill();
    referenceSorter->addInput(batch);
    referenceSorter->spill();
  }
  sorter->noMoreInput();
  referenceSorter->noMoreInput();
  ASSERT_EQ(spillStats.spilledFiles, kNumSpillRuns + 2);

  // Exercise every mid-flight batch-size transition: steady fast path, shrink
  // leaving 'gatherOutput', full 4-slot tiny queue jumping to 2'500 rows
  // (draining the queue mid-stitch), cross-batch stitch, mid-merge reclaim,
  // and oversized final request exceeding remaining rows.
  const std::vector<vector_size_t> batchSizes{
      2,
      1,
      1,
      2'500,
      333,
      333,
      17,
      500,
      100'000,
  };
  vector_size_t totalRows{0};
  size_t step{0};
  for (;;) {
    const vector_size_t reqRows{batchSizes[step % batchSizes.size()]};
    ++step;
    auto actual = sorter->getOutput(reqRows);
    auto expected = referenceSorter->getOutput(reqRows);
    if (expected == nullptr) {
      ASSERT_EQ(actual, nullptr);
      break;
    }
    ASSERT_NE(actual, nullptr);
    ASSERT_LE(actual->size(), reqRows);
    ASSERT_EQ(actual->size(), expected->size());
    if (step == 2 || step == 5) {
      sorter->spill();
      pool_->release();
    }
    for (vector_size_t row{0}; row < expected->size(); ++row) {
      ASSERT_EQ(
          expected->compare(
              actual.get(),
              row,
              row,
              CompareFlags{
                  true,
                  true,
                  false,
                  CompareFlags::NullHandlingMode::kNullAsValue,
              }),
          0)
          << "Mismatch at row " << (totalRows + row);
    }
    totalRows += actual->size();
  }
  ASSERT_EQ(totalRows, (kNumSpillRuns + 2) * 1'024);
  const auto stats = statWriter_.runtimeStats();
  ASSERT_GT(
      stats.count(std::string(ExternalSorter::kNumParallelGatherBatches)), 0);
  ASSERT_GT(
      stats.at(std::string(ExternalSorter::kNumParallelGatherBatches)).sum, 0);
  sorter.reset();
  referenceSorter.reset();
  allNullBatch.reset();
  constantValueBatch.reset();
  ASSERT_EQ(pool_->usedBytes(), 0);

  // Also verify early destruction mid-merge while background gather tasks are
  // actively in flight releases all memory cleanly.
  auto abortDirectory = TempDirectoryPath::create();
  auto abortConfig = getSpillConfig(abortDirectory->getPath());
  abortConfig.parallelMergeEnabled = true;
  abortConfig.writeBufferSize = 4'096;
  abortConfig.readBufferSize = 4'096;
  exec::SpillStats abortStats;
  auto abortSorter = std::make_unique<ExternalSorter>(
      inputType_,
      sortColumnIndices_,
      sortCompareFlags_,
      pool_.get(),
      &nonReclaimableSection_,
      prefixSortConfig_,
      &abortConfig,
      &abortStats);
  for (int i{0}; i < 6; ++i) {
    abortSorter->addInput(fuzzer.fuzzRow(inputType_));
    abortSorter->spill();
  }
  abortSorter->noMoreInput();
  auto firstBatch = abortSorter->getOutput(500);
  ASSERT_NE(firstBatch, nullptr);
  firstBatch.reset();
  abortSorter.reset();
  ASSERT_EQ(pool_->usedBytes(), 0);
}

DEBUG_ONLY_TEST_P(ExternalSorterTest, parallelGatherMergeWorkerFailure) {
  auto spillDirectory = TempDirectoryPath::create();
  auto spillConfig = getSpillConfig(spillDirectory->getPath());
  spillConfig.parallelMergeEnabled = true;
  spillConfig.writeBufferSize = 4'096;
  spillConfig.readBufferSize = 4'096;
  exec::SpillStats spillStats;
  auto sorter = std::make_unique<ExternalSorter>(
      inputType_,
      sortColumnIndices_,
      sortCompareFlags_,
      pool_.get(),
      &nonReclaimableSection_,
      prefixSortConfig_,
      &spillConfig,
      &spillStats);

  VectorFuzzer fuzzer({.vectorSize = 1'024}, fuzzerPool_.get());
  for (int i{0}; i < 6; ++i) {
    sorter->addInput(fuzzer.fuzzRow(inputType_));
    sorter->spill();
  }
  sorter->noMoreInput();

  SCOPED_TESTVALUE_SET(
      "facebook::velox::exec::ExternalSorter::parallelGather",
      std::function<void(uint64_t*)>([](uint64_t* batchOrdinal) {
        if (*batchOrdinal == 1) {
          VELOX_FAIL("Injected parallel gatherCopy failure");
        }
      }));

  // Batch 1 succeeds while Batch 2 fails in the background and Batches 3..4
  // are concurrently queued; Batch 2's getOutput() must surface the error and
  // teardown must release all pinned/output memory cleanly.
  auto batch1 = sorter->getOutput(500);
  ASSERT_NE(batch1, nullptr);
  VELOX_ASSERT_THROW(
      sorter->getOutput(500), "Injected parallel gatherCopy failure");
  batch1.reset();
  sorter.reset();
  ASSERT_EQ(pool_->usedBytes(), 0);

  // Also verify that a worker exception encountered during mid-merge spill()
  // reclamation is deferred cleanly and rethrown on the next getOutput().
  auto deferredDirectory = TempDirectoryPath::create();
  auto deferredConfig = getSpillConfig(deferredDirectory->getPath());
  deferredConfig.parallelMergeEnabled = true;
  deferredConfig.writeBufferSize = 4'096;
  deferredConfig.readBufferSize = 4'096;
  exec::SpillStats deferredStats;
  auto deferredSorter = std::make_unique<ExternalSorter>(
      inputType_,
      sortColumnIndices_,
      sortCompareFlags_,
      pool_.get(),
      &nonReclaimableSection_,
      prefixSortConfig_,
      &deferredConfig,
      &deferredStats);
  for (int i{0}; i < 6; ++i) {
    deferredSorter->addInput(fuzzer.fuzzRow(inputType_));
    deferredSorter->spill();
  }
  deferredSorter->noMoreInput();

  auto deferredBatch1 = deferredSorter->getOutput(500);
  ASSERT_NE(deferredBatch1, nullptr);
  ASSERT_NO_THROW(deferredSorter->spill());
  VELOX_ASSERT_THROW(
      deferredSorter->getOutput(500), "Injected parallel gatherCopy failure");
  deferredBatch1.reset();
  deferredSorter.reset();
  ASSERT_EQ(pool_->usedBytes(), 0);
}

TEST_P(ExternalSorterTest, parallelGatherMergeExecutorRejection) {
  // Executor that rejects every submission to exercise the inline driver-thread
  // fallback path in scheduleParallelGatherBatch().
  class RejectingExecutor : public folly::Executor {
   public:
    // Throws on every task submission to simulate executor queue rejection.
    void add(folly::Func /*func*/) override {
      throw std::runtime_error("executor rejected");
    }
  };

  statWriter_.clear();
  auto spillDirectory = TempDirectoryPath::create();
  auto syncDirectory = TempDirectoryPath::create();
  RejectingExecutor rejectingExecutor;
  auto spillConfig = getSpillConfig(spillDirectory->getPath());
  spillConfig.parallelMergeEnabled = true;
  spillConfig.executor = &rejectingExecutor;
  spillConfig.writeBufferSize = 4'096;
  spillConfig.readBufferSize = 4'096;

  auto syncConfig = getSpillConfig(syncDirectory->getPath());
  syncConfig.parallelMergeEnabled = false;
  syncConfig.writeBufferSize = 4'096;
  syncConfig.readBufferSize = 4'096;

  exec::SpillStats spillStats;
  exec::SpillStats syncStats;
  auto sorter = std::make_unique<ExternalSorter>(
      inputType_,
      sortColumnIndices_,
      sortCompareFlags_,
      pool_.get(),
      &nonReclaimableSection_,
      prefixSortConfig_,
      &spillConfig,
      &spillStats);
  auto referenceSorter = std::make_unique<ExternalSorter>(
      inputType_,
      sortColumnIndices_,
      sortCompareFlags_,
      pool_.get(),
      &nonReclaimableSection_,
      prefixSortConfig_,
      &syncConfig,
      &syncStats);

  VectorFuzzer fuzzer({.vectorSize = 1'024}, fuzzerPool_.get());
  for (int i{0}; i < 5; ++i) {
    auto batch = fuzzer.fuzzRow(inputType_);
    sorter->addInput(batch);
    sorter->spill();
    referenceSorter->addInput(batch);
    referenceSorter->spill();
  }
  sorter->noMoreInput();
  referenceSorter->noMoreInput();

  vector_size_t totalRows{0};
  for (;;) {
    auto actual = sorter->getOutput(1'024);
    auto expected = referenceSorter->getOutput(1'024);
    if (expected == nullptr) {
      ASSERT_EQ(actual, nullptr);
      break;
    }
    ASSERT_NE(actual, nullptr);
    velox::test::assertEqualVectors(expected, actual);
    totalRows += actual->size();
  }
  ASSERT_EQ(totalRows, 5 * 1'024);
  const auto stats = statWriter_.runtimeStats();
  ASSERT_EQ(
      stats.count(std::string(ExternalSorter::kNumParallelGatherBatches)), 0);
  ASSERT_EQ(
      stats.count(std::string(ExternalSorter::kParallelGatherCpuNanos)), 0);
  sorter.reset();
  referenceSorter.reset();
  ASSERT_EQ(pool_->usedBytes(), 0);
}

TEST_P(ExternalSorterTest, parallelGatherMergeZeroWorkerAlloc) {
  // Executes each submitted gather task on a background worker thread while the
  // driver is blocked in add(), asserting that worker gatherCopy() performs
  // zero allocations against 'pool_'.
  class ZeroAllocCheckingExecutor : public folly::Executor {
   public:
    explicit ZeroAllocCheckingExecutor(memory::MemoryPool* pool)
        : pool_(pool) {}

    // Runs 'func' on a dedicated worker thread and verifies 'pool_' observes
    // zero allocations and zero net byte delta while 'func' executes.
    void add(folly::Func func) override {
      const auto driverThreadId = std::this_thread::get_id();
      const auto allocsBefore = pool_->stats().numAllocs;
      const auto bytesBefore = pool_->usedBytes();
      bool ranOnWorker{false};
      std::thread worker([&, func = std::move(func)]() mutable {
        ranOnWorker = (std::this_thread::get_id() != driverThreadId);
        func();
      });
      worker.join();
      EXPECT_TRUE(ranOnWorker);
      EXPECT_EQ(pool_->stats().numAllocs, allocsBefore);
      EXPECT_EQ(pool_->usedBytes(), bytesBefore);
      ++numExecuted_;
    }

    // Returns the number of gather tasks executed on worker threads.
    int numExecuted() const {
      return numExecuted_;
    }

   private:
    // Sorter memory pool checked for zero allocations on worker threads.
    memory::MemoryPool* const pool_;
    // Count of tasks executed via add().
    int numExecuted_{0};
  };

  const auto schema = ROW({
      {"c0", BIGINT()},
      {"c1", INTEGER()},
      {"c2", SMALLINT()},
      {"c3", REAL()},
      {"c4", DOUBLE()},
      {"c5", BOOLEAN()},
      {"c6", VARCHAR()},
  });
  const std::vector<column_index_t> sortCols{4, 1};
  const std::vector<CompareFlags> sortFlags{
      {true, true, false, CompareFlags::NullHandlingMode::kNullAsValue},
      {true, true, false, CompareFlags::NullHandlingMode::kNullAsValue},
  };

  auto spillDirectory = TempDirectoryPath::create();
  auto syncDirectory = TempDirectoryPath::create();
  ZeroAllocCheckingExecutor checkingExecutor(pool_.get());
  auto spillConfig = getSpillConfig(spillDirectory->getPath());
  spillConfig.parallelMergeEnabled = true;
  spillConfig.executor = &checkingExecutor;
  spillConfig.writeBufferSize = 4'096;
  spillConfig.readBufferSize = 4'096;
  auto syncSpillConfig = getSpillConfig(syncDirectory->getPath());
  syncSpillConfig.parallelMergeEnabled = false;
  syncSpillConfig.writeBufferSize = 4'096;
  syncSpillConfig.readBufferSize = 4'096;

  exec::SpillStats spillStats;
  exec::SpillStats syncSpillStats;
  auto sorter = std::make_unique<ExternalSorter>(
      schema,
      sortCols,
      sortFlags,
      pool_.get(),
      &nonReclaimableSection_,
      prefixSortConfig_,
      &spillConfig,
      &spillStats);
  auto referenceSorter = std::make_unique<ExternalSorter>(
      schema,
      sortCols,
      sortFlags,
      pool_.get(),
      &nonReclaimableSection_,
      prefixSortConfig_,
      &syncSpillConfig,
      &syncSpillStats);

  VectorFuzzer::Options fuzzerOpts;
  fuzzerOpts.vectorSize = 1'024;
  fuzzerOpts.nullRatio = 0.25;
  fuzzerOpts.stringLength = 64;
  fuzzerOpts.stringVariableLength = true;
  VectorFuzzer fuzzer(fuzzerOpts, fuzzerPool_.get());

  constexpr int kNumSpillRuns{6};
  for (int i{0}; i < kNumSpillRuns; ++i) {
    auto batch = fuzzer.fuzzRow(schema);
    sorter->addInput(batch);
    sorter->spill();
    referenceSorter->addInput(batch);
    referenceSorter->spill();
  }
  sorter->noMoreInput();
  referenceSorter->noMoreInput();

  vector_size_t totalRows{0};
  for (;;) {
    auto actual = sorter->getOutput(2'048);
    auto expected = referenceSorter->getOutput(2'048);
    if (expected == nullptr) {
      ASSERT_EQ(actual, nullptr);
      break;
    }
    ASSERT_NE(actual, nullptr);
    ASSERT_EQ(actual->size(), expected->size());
    for (vector_size_t row{0}; row < expected->size(); ++row) {
      ASSERT_EQ(
          expected->compare(
              actual.get(),
              row,
              row,
              CompareFlags{
                  true,
                  true,
                  false,
                  CompareFlags::NullHandlingMode::kNullAsValue,
              }),
          0)
          << "Mismatch at row " << (totalRows + row);
    }
    totalRows += actual->size();
  }
  ASSERT_EQ(totalRows, kNumSpillRuns * 1'024);
  ASSERT_EQ(checkingExecutor.numExecuted(), 3);
  sorter.reset();
  referenceSorter.reset();
  ASSERT_EQ(pool_->usedBytes(), 0);
}

VELOX_INSTANTIATE_TEST_SUITE_P(
    ExternalSorterTest,
    ExternalSorterTest,
    testing::ValuesIn({false, true}));
} // namespace facebook::velox::functions::test
