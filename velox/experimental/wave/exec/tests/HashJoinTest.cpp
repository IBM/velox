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
#include <cuda_runtime.h> // @manual
#include "velox/common/base/tests/GTestUtils.h"

#include "velox/exec/ExchangeSource.h"
#include "velox/exec/PlanNodeStats.h"
#include "velox/exec/tests/utils/AssertQueryBuilder.h"
#include "velox/exec/tests/utils/HashJoinTestBase.h"
#include "velox/exec/tests/utils/HiveConnectorTestBase.h"
#include "velox/exec/tests/utils/LocalExchangeSource.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/experimental/wave/exec/ToWave.h"
#include "velox/experimental/wave/exec/WaveHiveDataSource.h"
#include "velox/experimental/wave/exec/tests/utils/FileFormat.h"
#include "velox/experimental/wave/exec/tests/utils/WaveTestSplitReader.h"
#include "velox/vector/fuzzer/VectorFuzzer.h"

DECLARE_int32(wave_max_reader_batch_rows);
DECLARE_int32(max_streams_per_driver);
DECLARE_int32(wave_reader_rows_per_tb);
DECLARE_bool(wave_join_filter_kernel);

using namespace facebook::velox;
using namespace facebook::velox::core;
using namespace facebook::velox::exec;
using namespace facebook::velox::exec::test;

class HashJoinTest : public virtual exec::test::HashJoinTestBase {
 protected:
  void SetUp() override {
    HashJoinTestBase::SetUp();
    if (int device; cudaGetDevice(&device) != cudaSuccess) {
      GTEST_SKIP() << "No CUDA detected, skipping all tests";
    }
    wave::registerWave();
    wave::WaveHiveDataSource::registerConnector();
    wave::test::WaveTestSplitReader::registerTestSplitReader();
    exec::ExchangeSource::factories().clear();
    exec::ExchangeSource::registerFactory(createLocalExchangeSource);
  }

  static void SetUpTestCase() {
    OperatorTestBase::SetUpTestCase();
  }

  void TearDown() override {
    wave::test::Table::dropAll();
    HiveConnectorTestBase::TearDown();
  }

  // Runs a join of 'numProbeRows' probe rows with keys 3 * i against 15000
  // build rows, 20 per key 9 * i, so a third of the probe rows with keys below
  // 6750 has 20 hits and the rest has none.
  void runManyHits(
      core::JoinType joinType,
      const std::string& filter,
      std::vector<std::string> outputLayout,
      const std::string& referenceQuery,
      int32_t numDrivers = 1,
      int32_t numProbeRows = 1'000) {
    probeType_ =
        ROW({"t_k1", "t_k2", "t_data"}, {BIGINT(), BIGINT(), BIGINT()});
    buildType_ =
        ROW({"u_k1", "u_k2", "u_data"}, {BIGINT(), BIGINT(), BIGINT()});
    constexpr int32_t kNumRepeats = 20;
    auto build = makeRowVector(
        {"u_k1", "u_k2", "u_data"},
        {makeFlatVector<int64_t>(
             15'000, [&](auto row) { return (row / kNumRepeats) * 9; }),
         makeFlatVector<int64_t>(
             15'000, [&](auto row) { return (row / kNumRepeats) * 9; }),
         makeFlatVector<int64_t>(15'000, [&](auto row) { return row; })});
    auto probe = makeRowVector(
        {"t_k1", "t_k2", "t_data"},
        {makeFlatVector<int64_t>(
             numProbeRows, [&](auto row) { return row * 3; }),
         makeFlatVector<int64_t>(
             numProbeRows, [&](auto row) { return row * 3; }),
         makeFlatVector<int64_t>(numProbeRows, [&](auto row) { return row; })});
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers)
        .probeType(probeType_)
        .probeKeys({"t_k1", "t_k2"})
        .probeVectors({probe})
        .joinType(joinType)
        .joinFilter(filter)
        .joinOutputLayout(std::move(outputLayout))
        .buildType(buildType_)
        .buildKeys({"u_k1", "u_k2"})
        .buildVectors({build})
        .injectSpill(false)
        .referenceQuery(referenceQuery)
        .run();
  }
};

TEST_F(HashJoinTest, twoKeys) {
  probeType_ = ROW({"t_k1", "t_k2", "t_data"}, {BIGINT(), BIGINT(), BIGINT()});
  buildType_ = ROW({"u_k1", "u_k2", "u_data"}, {BIGINT(), BIGINT(), BIGINT()});

  auto build = makeRowVector(
      {"u_k1", "u_k2", "u_data"},
      {makeFlatVector<int64_t>(1000, [&](auto r) { return r; }),
       makeFlatVector<int64_t>(1000, [&](auto r) { return r; }),
       makeFlatVector<int64_t>(1000, [&](auto r) { return r; })});
  auto probe = makeRowVector(
      {"t_k1", "t_k2", "t_data"},
      {makeFlatVector<int64_t>(1000, [&](auto r) { return r + 100; }),
       makeFlatVector<int64_t>(1000, [&](auto r) { return r + 100; }),
       makeFlatVector<int64_t>(1000, [&](auto r) { return r + 2; })});

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(1)
      .probeType(probeType_)
      .probeKeys({"t_k1", "t_k2"})
      .probeVectors({probe})

      .buildType(buildType_)
      .buildKeys({"u_k1", "u_k2"})
      .buildVectors({build})
      .injectSpill(false)
      .referenceQuery(
          "SELECT t_k1, t_k2, t_data, u_k1, u_k2, u_data FROM t, u WHERE t_k1 = u_k1 AND t_k2 = u_k2")
      .run();
}

TEST_F(HashJoinTest, manyHits) {
  probeType_ = ROW({"t_k1", "t_k2", "t_data"}, {BIGINT(), BIGINT(), BIGINT()});
  buildType_ = ROW({"u_k1", "u_k2", "u_data"}, {BIGINT(), BIGINT(), BIGINT()});

  int32_t numRepeats = 20;
  auto build = makeRowVector(
      {"u_k1", "u_k2", "u_data"},
      {makeFlatVector<int64_t>(
           15000, [&](auto r) { return (r / numRepeats) * 9; }),
       makeFlatVector<int64_t>(
           15000, [&](auto r) { return (r / numRepeats) * 9; }),
       makeFlatVector<int64_t>(15000, [&](auto r) { return r; })});
  auto probe = makeRowVector(
      {"t_k1", "t_k2", "t_data"},
      {makeFlatVector<int64_t>(1000, [&](auto r) { return r * 3; }),
       makeFlatVector<int64_t>(1000, [&](auto r) { return r * 3; }),
       makeFlatVector<int64_t>(1000, [&](auto r) { return r; })});

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(1)
      .probeType(probeType_)
      .probeKeys({"t_k1", "t_k2"})
      .probeVectors({probe})

      .buildType(buildType_)
      .buildKeys({"u_k1", "u_k2"})
      .buildVectors({build})
      .injectSpill(false)
      .referenceQuery(
          "SELECT t_k1, t_k2, t_data, u_k1, u_k2, u_data FROM t, u WHERE t_k1 = u_k1 AND t_k2 = u_k2")
      .run();
}

TEST_F(HashJoinTest, twoKeysLeft) {
  probeType_ = ROW({"t_k1", "t_k2", "t_data"}, {BIGINT(), BIGINT(), BIGINT()});
  buildType_ = ROW({"u_k1", "u_k2", "u_data"}, {BIGINT(), BIGINT(), BIGINT()});

  auto build = makeRowVector(
      {"u_k1", "u_k2", "u_data"},
      {makeFlatVector<int64_t>(1000, [&](auto r) { return r; }),
       makeFlatVector<int64_t>(1000, [&](auto r) { return r; }),
       makeFlatVector<int64_t>(1000, [&](auto r) { return r; })});
  auto probe = makeRowVector(
      {"t_k1", "t_k2", "t_data"},
      {makeFlatVector<int64_t>(1000, [&](auto r) { return r + 100; }),
       makeFlatVector<int64_t>(1000, [&](auto r) { return r + 100; }),
       makeFlatVector<int64_t>(1000, [&](auto r) { return r + 2; })});

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(1)
      .probeType(probeType_)
      .probeKeys({"t_k1", "t_k2"})
      .probeVectors({probe})
      .joinType(core::JoinType::kLeft)
      .buildType(buildType_)
      .buildKeys({"u_k1", "u_k2"})
      .buildVectors({build})
      .injectSpill(false)
      .referenceQuery(
          "SELECT t_k1, t_k2, t_data, u_k1, u_k2, u_data FROM t LEFT JOIN u ON t_k1 = u_k1 AND t_k2 = u_k2")
      .run();
}

TEST_F(HashJoinTest, manyHitsLeft) {
  probeType_ = ROW({"t_k1", "t_k2", "t_data"}, {BIGINT(), BIGINT(), BIGINT()});
  buildType_ = ROW({"u_k1", "u_k2", "u_data"}, {BIGINT(), BIGINT(), BIGINT()});

  int32_t numRepeats = 20;
  auto build = makeRowVector(
      {"u_k1", "u_k2", "u_data"},
      {makeFlatVector<int64_t>(
           15000, [&](auto r) { return (r / numRepeats) * 9; }),
       makeFlatVector<int64_t>(
           15000, [&](auto r) { return (r / numRepeats) * 9; }),
       makeFlatVector<int64_t>(15000, [&](auto r) { return r; })});
  auto probe = makeRowVector(
      {"t_k1", "t_k2", "t_data"},
      {makeFlatVector<int64_t>(1000, [&](auto r) { return r * 3; }),
       makeFlatVector<int64_t>(1000, [&](auto r) { return r * 3; }),
       makeFlatVector<int64_t>(1000, [&](auto r) { return r; })});

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(1)
      .probeType(probeType_)
      .probeKeys({"t_k1", "t_k2"})
      .probeVectors({probe})
      .joinType(core::JoinType::kLeft)
      .buildType(buildType_)
      .buildKeys({"u_k1", "u_k2"})
      .buildVectors({build})
      .injectSpill(false)
      .referenceQuery(
          "SELECT t_k1, t_k2, t_data, u_k1, u_k2, u_data FROM t LEFT JOIN u ON t_k1 = u_k1 AND t_k2 = u_k2")
      .run();
}

TEST_F(HashJoinTest, leftNullKeys) {
  probeType_ = ROW({"t_k1", "t_data"}, {BIGINT(), BIGINT()});
  buildType_ = ROW({"u_k1", "u_data"}, {BIGINT(), BIGINT()});
  auto build = makeRowVector(
      {"u_k1", "u_data"},
      {makeFlatVector<int64_t>(100, [&](auto row) { return row; }),
       makeFlatVector<int64_t>(100, [&](auto row) { return row * 10; })});
  auto probe = makeRowVector(
      {"t_k1", "t_data"},
      {makeFlatVector<int64_t>(
           1'000, [&](auto row) { return row % 200; }, nullEvery(7)),
       makeFlatVector<int64_t>(1'000, [&](auto row) { return row; })});

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(1)
      .probeType(probeType_)
      .probeKeys({"t_k1"})
      .probeVectors({probe})
      .joinType(core::JoinType::kLeft)
      .buildType(buildType_)
      .buildKeys({"u_k1"})
      .buildVectors({build})
      .injectSpill(false)
      .referenceQuery(
          "SELECT t_k1, t_data, u_k1, u_data FROM t LEFT JOIN u ON t_k1 = u_k1")
      .run();
}

TEST_F(HashJoinTest, leftEmptyBuild) {
  probeType_ = ROW({"t_k1", "t_data"}, {BIGINT(), BIGINT()});
  buildType_ = ROW({"u_k1", "u_data"}, {BIGINT(), BIGINT()});
  auto build = makeRowVector(
      {"u_k1", "u_data"},
      {makeFlatVector<int64_t>({}), makeFlatVector<int64_t>({})});
  auto probe = makeRowVector(
      {"t_k1", "t_data"},
      {makeFlatVector<int64_t>(1'000, [&](auto row) { return row; }),
       makeFlatVector<int64_t>(1'000, [&](auto row) { return row; })});

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(1)
      .probeType(probeType_)
      .probeKeys({"t_k1"})
      .probeVectors({probe})
      .joinType(core::JoinType::kLeft)
      .buildType(buildType_)
      .buildKeys({"u_k1"})
      .buildVectors({build})
      .injectSpill(false)
      .referenceQuery(
          "SELECT t_k1, t_data, u_k1, u_data FROM t LEFT JOIN u ON t_k1 = u_k1")
      .run();
}

TEST_F(HashJoinTest, leftFilter) {
  // The filter is false for all hits of the probe rows with t_data % 25 = 0.
  runManyHits(
      core::JoinType::kLeft,
      "u_data % 20 < t_data % 25",
      {"t_k1", "t_k2", "t_data", "u_k1", "u_k2", "u_data"},
      "SELECT t_k1, t_k2, t_data, u_k1, u_k2, u_data FROM t LEFT JOIN u "
      "ON t_k1 = u_k1 AND t_k2 = u_k2 AND u_data % 20 < t_data % 25");
}

TEST_F(HashJoinTest, leftFilterOnBuildColumnNotInOutput) {
  runManyHits(
      core::JoinType::kLeft,
      "u_data % 7 = 1",
      {"t_k1", "t_data", "u_k2"},
      "SELECT t_k1, t_data, u_k2 FROM t LEFT JOIN u "
      "ON t_k1 = u_k1 AND t_k2 = u_k2 AND u_data % 7 = 1");
}

TEST_F(HashJoinTest, innerFilter) {
  runManyHits(
      core::JoinType::kInner,
      "u_data % 20 < t_data % 25",
      {"t_k1", "t_k2", "t_data", "u_k1", "u_k2", "u_data"},
      "SELECT t_k1, t_k2, t_data, u_k1, u_k2, u_data FROM t, u "
      "WHERE t_k1 = u_k1 AND t_k2 = u_k2 AND u_data % 20 < t_data % 25");
}

TEST_F(HashJoinTest, leftManyDrivers) {
  runManyHits(
      core::JoinType::kLeft,
      "",
      {"t_k1", "t_k2", "t_data", "u_k1", "u_k2", "u_data"},
      "SELECT t_k1, t_k2, t_data, u_k1, u_k2, u_data FROM t LEFT JOIN u "
      "ON t_k1 = u_k1 AND t_k2 = u_k2",
      4);
}

// Probe rows with hits in several thread blocks of one launch. Each block
// keeps its own join state between continues.
TEST_F(HashJoinTest, manyHitsManyBlocks) {
  runManyHits(
      core::JoinType::kInner,
      "",
      {"t_k1", "t_k2", "t_data", "u_k1", "u_k2", "u_data"},
      "SELECT t_k1, t_k2, t_data, u_k1, u_k2, u_data FROM t, u "
      "WHERE t_k1 = u_k1 AND t_k2 = u_k2",
      1,
      20'000);
  runManyHits(
      core::JoinType::kLeft,
      "",
      {"t_k1", "t_k2", "t_data", "u_k1", "u_k2", "u_data"},
      "SELECT t_k1, t_k2, t_data, u_k1, u_k2, u_data FROM t LEFT JOIN u "
      "ON t_k1 = u_k1 AND t_k2 = u_k2",
      1,
      20'000);
  runManyHits(
      core::JoinType::kInner,
      "u_data % 20 < t_data % 25",
      {"t_k1", "t_k2", "t_data", "u_k1", "u_k2", "u_data"},
      "SELECT t_k1, t_k2, t_data, u_k1, u_k2, u_data FROM t, u "
      "WHERE t_k1 = u_k1 AND t_k2 = u_k2 AND u_data % 20 < t_data % 25",
      1,
      20'000);
}

// The probe is a Values with a multiple of kBlockSize rows, so that its last
// thread block is full.
TEST_F(HashJoinTest, probeOfFullBlocks) {
  for (auto numProbeRows : {256, 512}) {
    SCOPED_TRACE(fmt::format("numProbeRows {}", numProbeRows));
    runManyHits(
        core::JoinType::kInner,
        "",
        {"t_k1", "t_k2", "t_data", "u_k1", "u_k2", "u_data"},
        "SELECT t_k1, t_k2, t_data, u_k1, u_k2, u_data FROM t, u "
        "WHERE t_k1 = u_k1 AND t_k2 = u_k2",
        1,
        numProbeRows);
    runManyHits(
        core::JoinType::kLeft,
        "",
        {"t_k1", "t_k2", "t_data", "u_k1", "u_k2", "u_data"},
        "SELECT t_k1, t_k2, t_data, u_k1, u_k2, u_data FROM t LEFT JOIN u "
        "ON t_k1 = u_k1 AND t_k2 = u_k2",
        1,
        numProbeRows);
  }
}

// The filter runs in its own kernel between the probe and the result, with
// one host round per further hit of a probe row.
TEST_F(HashJoinTest, filterKernel) {
  gflags::FlagSaver saver;
  FLAGS_wave_join_filter_kernel = true;
  runManyHits(
      core::JoinType::kLeft,
      "u_data % 20 < t_data % 25",
      {"t_k1", "t_k2", "t_data", "u_k1", "u_k2", "u_data"},
      "SELECT t_k1, t_k2, t_data, u_k1, u_k2, u_data FROM t LEFT JOIN u "
      "ON t_k1 = u_k1 AND t_k2 = u_k2 AND u_data % 20 < t_data % 25");
  runManyHits(
      core::JoinType::kLeft,
      "u_data % 7 = 1",
      {"t_k1", "t_data", "u_k2"},
      "SELECT t_k1, t_data, u_k2 FROM t LEFT JOIN u "
      "ON t_k1 = u_k1 AND t_k2 = u_k2 AND u_data % 7 = 1");
  runManyHits(
      core::JoinType::kLeft,
      "t_data % 3 = 0",
      {"t_k1", "t_data", "u_data"},
      "SELECT t_k1, t_data, u_data FROM t LEFT JOIN u "
      "ON t_k1 = u_k1 AND t_k2 = u_k2 AND t_data % 3 = 0");
  runManyHits(
      core::JoinType::kInner,
      "u_data % 20 < t_data % 25",
      {"t_k1", "t_k2", "t_data", "u_k1", "u_k2", "u_data"},
      "SELECT t_k1, t_k2, t_data, u_k1, u_k2, u_data FROM t, u "
      "WHERE t_k1 = u_k1 AND t_k2 = u_k2 AND u_data % 20 < t_data % 25",
      4);
}

// A filter with an allocating call runs in its own kernel.
TEST_F(HashJoinTest, leftRetriableFilter) {
  probeType_ = ROW({"t_k1", "t_data", "t_s"}, {BIGINT(), BIGINT(), VARCHAR()});
  buildType_ = ROW({"u_k1", "u_data"}, {BIGINT(), BIGINT()});
  constexpr int32_t kNumRepeats = 20;
  auto build = makeRowVector(
      {"u_k1", "u_data"},
      {makeFlatVector<int64_t>(
           15'000, [&](auto row) { return (row / kNumRepeats) * 9; }),
       makeFlatVector<int64_t>(15'000, [&](auto row) { return row; })});
  auto probe = makeRowVector(
      {"t_k1", "t_data", "t_s"},
      {makeFlatVector<int64_t>(1'000, [&](auto row) { return row * 3; }),
       makeFlatVector<int64_t>(1'000, [&](auto row) { return row; }),
       makeFlatVector<std::string>(
           1'000, [&](auto row) { return fmt::format("a{}", row % 5); })});

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(1)
      .probeType(probeType_)
      .probeKeys({"t_k1"})
      .probeVectors({probe})
      .joinType(core::JoinType::kLeft)
      .joinFilter("concat(t_s, 'x') <> 'a3x' AND u_data % 4 < 2")
      .buildType(buildType_)
      .buildKeys({"u_k1"})
      .buildVectors({build})
      .injectSpill(false)
      .referenceQuery(
          "SELECT t_k1, t_data, t_s, u_k1, u_data FROM t LEFT JOIN u "
          "ON t_k1 = u_k1 AND concat(t_s, 'x') <> 'a3x' AND u_data % 4 < 2")
      .run();
}
