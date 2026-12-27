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

#include "velox/common/testutil/TempDirectoryPath.h"
#include "velox/exec/PlanNodeStats.h"
#include "velox/exec/Spill.h"
#include "velox/functions/lib/aggregates/tests/utils/AggregationTestBase.h"
#include "velox/functions/sparksql/aggregates/Register.h"

using namespace facebook::velox::common::testutil;
using namespace facebook::velox::functions::aggregate::test;
using facebook::velox::exec::test::AssertQueryBuilder;
using facebook::velox::exec::test::PlanBuilder;

namespace facebook::velox::functions::aggregate::sparksql::test {

namespace {
class RegrReplacementAggregationTest : public AggregationTestBase {
 protected:
  void SetUp() override {
    AggregationTestBase::SetUp();
    registerAggregateFunctions("spark_");
  }
};

TEST_F(RegrReplacementAggregationTest, groupBy) {
  vector_size_t size = 1'000;
  auto data = makeRowVector({
      makeFlatVector<int32_t>(size, [](auto row) { return row % 10; }),
      makeFlatVector<double>(size, [](auto row) { return row * 0.1; }),
  });

  createDuckDbTable({data});
  // m2 is equal to the population variance divided by the size of the group.
  AggregationTester(*this)
      .inputs(data)
      .groupBy({"c0"})
      .aggregates({"spark_regr_replacement(c1)"})
      .project({"c0", "a0 / 100.0"})
      .withCompanion()
      .assertResults("select c0, var_pop(c1) from tmp group by c0");
}

// Squaring 1.5e154 overflows to infinity. Merging must skip the empty side
// instead of multiplying infinity by its count of 0, which gives NaN.
TEST_F(RegrReplacementAggregationTest, mergeEmptyState) {
  auto data = makeRowVector({
      makeFlatVector<int32_t>({0, 1}),
      makeFlatVector<double>({1.5e154, -1.5e154}),
  });
  auto expected = makeRowVector({
      makeFlatVector<int32_t>({0, 1}),
      makeFlatVector<double>({0.0, 0.0}),
  });

  AggregationTester(*this)
      .inputs(data)
      .groupBy({"c0"})
      .aggregates({"spark_regr_replacement(c1)"})
      .withCompanion()
      .assertResults(expected);

  {
    // Restoring spilled groups merges each spilled state into an empty one.
    core::PlanNodeId aggregationId;
    auto plan = PlanBuilder()
                    .values({data, data})
                    .singleAggregation({"c0"}, {"spark_regr_replacement(c1)"})
                    .capturePlanNodeId(aggregationId)
                    .planNode();
    auto spillDirectory = TempDirectoryPath::create();
    exec::TestScopedSpillInjection scopedSpillInjection(100);
    auto task = AssertQueryBuilder(plan)
                    .config(core::QueryConfig::kSpillEnabled, true)
                    .config(core::QueryConfig::kAggregationSpillEnabled, true)
                    .spillDirectory(spillDirectory->getPath())
                    .assertResults(expected);
    ASSERT_GT(
        exec::toPlanStats(task->taskStats()).at(aggregationId).spilledBytes, 0);
  }

  {
    // Spark writes an empty state for a group whose inputs are all null.
    auto states = makeRowVector({
        makeFlatVector<int32_t>({0, 0}),
        makeRowVector({
            makeFlatVector<double>({2.0, 0.0}),
            makeFlatVector<double>({1.5e154, 0.0}),
            makeFlatVector<double>({0.0, 0.0}),
        }),
    });
    auto plan = PlanBuilder()
                    .values({states})
                    .singleAggregation(
                        {"c0"}, {"spark_regr_replacement_merge_extract(c1)"})
                    .planNode();
    AssertQueryBuilder(plan).assertResults(makeRowVector({
        makeFlatVector<int32_t>({0}),
        makeFlatVector<double>({0.0}),
    }));
  }
}

// After the first batch, partial aggregation is abandoned and each row becomes
// a state on its own. NaN or infinity must still give NaN, as it does in Spark,
// whether or not the group has other rows.
TEST_F(RegrReplacementAggregationTest, abandonPartialAggregation) {
  constexpr double kInf = std::numeric_limits<double>::infinity();
  constexpr double kNaN = std::numeric_limits<double>::quiet_NaN();
  std::vector<RowVectorPtr> data = {
      makeRowVector({
          makeFlatVector<int32_t>({0, 0, 2}),
          makeFlatVector<double>({1.0, 2.0, 1.0}),
      }),
      makeRowVector({
          makeFlatVector<int32_t>({1, 2, 3}),
          makeFlatVector<double>({kNaN, kInf, -kInf}),
      }),
  };
  AggregationTester(*this)
      .inputs(data)
      .groupBy({"c0"})
      .aggregates({"spark_regr_replacement(c1)"})
      .withCompanion()
      .assertResults(makeRowVector({
          makeFlatVector<int32_t>({0, 1, 2, 3}),
          makeFlatVector<double>({0.5, kNaN, kNaN, kNaN}),
      }));
}

TEST_F(RegrReplacementAggregationTest, global) {
  vector_size_t size = 1'000;
  auto data = makeRowVector({
      makeFlatVector<double>(size, [](auto row) { return row * 0.3; }),
  });

  createDuckDbTable({data});
  // m2 is equal to the population variance divided by the size of the group.
  AggregationTester(*this)
      .inputs(data)
      .aggregates({"spark_regr_replacement(c0)"})
      .project({"a0 / 1000.0"})
      .withCompanion()
      .assertResults("select var_pop(c0) from tmp");
}

} // namespace
} // namespace facebook::velox::functions::aggregate::sparksql::test
