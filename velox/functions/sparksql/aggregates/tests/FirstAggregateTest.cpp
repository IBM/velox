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

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/testutil/TempDirectoryPath.h"
#include "velox/exec/Spill.h"
#include "velox/exec/tests/utils/AssertQueryBuilder.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/functions/lib/aggregates/tests/utils/AggregationTestBase.h"
#include "velox/functions/sparksql/aggregates/Register.h"

using namespace facebook::velox::common::testutil;
using namespace facebook::velox::functions::aggregate::test;
using facebook::velox::exec::test::AssertQueryBuilder;
using facebook::velox::exec::test::PlanBuilder;

namespace facebook::velox::functions::aggregate::sparksql::test {

namespace {

class FirstAggregateTest : public AggregationTestBase {
 protected:
  void SetUp() override {
    AggregationTestBase::SetUp();
    registerAggregateFunctions("spark_");
  }

  AggregationTester tester() {
    return AggregationTester(*this);
  }

  void assertMergedPartials(
      const std::vector<RowVectorPtr>& inputs,
      const std::vector<std::string>& keys,
      std::optional<int64_t> first,
      std::optional<int64_t> last) {
    auto plan = PlanBuilder()
                    .values(inputs)
                    .finalAggregation(
                        keys,
                        {"spark_first(a0)", "spark_last(a1)"},
                        {{BIGINT()}, {BIGINT()}})
                    .planNode();
    std::vector<VectorPtr> expected;
    if (!keys.empty()) {
      expected.push_back(makeFlatVector<int32_t>({0}));
    }
    expected.push_back(makeNullableFlatVector<int64_t>({first}));
    expected.push_back(makeNullableFlatVector<int64_t>({last}));
    AssertQueryBuilder(plan).maxDrivers(1).assertResults(
        makeRowVector(expected));
  }

  template <typename T>
  void testAggregate() {
    {
      auto vectors = {makeRowVector({
          makeFlatVector<int32_t>(98, [](auto row) { return row % 7; }),
          makeFlatVector<T>(
              98, // size
              [](auto row) { return row; }, // valueAt
              [](auto row) { return row % 3 == 0; }), // nullAt
      })};

      createDuckDbTable(vectors);

      // We do not test with TableScan because having two input splits makes the
      // result non-deterministic.
      {
        SCOPED_TRACE("ignore null + group by");
        tester()
            .inputs(vectors)
            .groupBy({"c0"})
            .aggregates({"spark_first_ignore_null(c1)"})
            .assertResults(
                "SELECT c0, first(c1 ORDER BY c1 NULLS LAST) FROM tmp GROUP BY c0");
      }
      {
        // Expected result should have first 7 rows including nulls.
        SCOPED_TRACE("not ignore null + group by");
        auto expected = {makeRowVector({
            makeFlatVector<int32_t>(7, [](auto row) { return row; }),
            makeFlatVector<T>(
                7, // size
                [](auto row) { return row; }, // valueAt
                [](auto row) { return row % 3 == 0; }), // nullAt
        })};
        tester()
            .inputs(vectors)
            .groupBy({"c0"})
            .aggregates({"spark_first(c1)"})
            .assertResults(expected);
      }
    }

    {
      auto vectors = {makeRowVector({
          makeNullableFlatVector<T>({std::nullopt, 1, 2, std::nullopt}),
      })};

      {
        SCOPED_TRACE("ignore null + global");
        auto expectedTrue = {makeRowVector({makeNullableFlatVector<T>({1})})};
        tester()
            .inputs(vectors)
            .aggregates({"spark_first_ignore_null(c0)"})
            .assertResults(expectedTrue);
      }
      {
        SCOPED_TRACE("not ignore null + global");
        auto expectedFalse = {
            makeRowVector({makeNullableFlatVector<T>({std::nullopt})})};
        tester()
            .inputs(vectors)
            .aggregates({"spark_first(c0)"})
            .assertResults(expectedFalse);
      }
    }
  }

  void testGroupBy(
      std::vector<RowVectorPtr> data,
      std::vector<RowVectorPtr> ignoreNullData,
      std::vector<RowVectorPtr> hasNullData) {
    {
      SCOPED_TRACE("ignore null + group by");
      tester()
          .inputs(data)
          .groupBy({"c0"})
          .aggregates({"spark_first_ignore_null(c1)"})
          .assertResults(ignoreNullData);
    }

    {
      SCOPED_TRACE("not ignore null + group by");
      tester()
          .inputs(data)
          .groupBy({"c0"})
          .aggregates({"spark_first(c1)"})
          .assertResults(hasNullData);
    }
  }

  void testGlobalAggregate(
      std::vector<RowVectorPtr> data,
      std::vector<RowVectorPtr> ignoreNullData,
      std::vector<RowVectorPtr> hasNullData) {
    {
      SCOPED_TRACE("ignore null + global");
      tester()
          .inputs(data)
          .aggregates({"spark_first_ignore_null(c0)"})
          .assertResults(ignoreNullData);
    }

    {
      SCOPED_TRACE("not ignore null + global");
      tester()
          .inputs(data)
          .aggregates({"spark_first(c0)"})
          .assertResults(hasNullData);
    }
  }
};

TEST_F(FirstAggregateTest, boolean) {
  testAggregate<bool>();
}

TEST_F(FirstAggregateTest, tinyInt) {
  testAggregate<int8_t>();
}

TEST_F(FirstAggregateTest, smallInt) {
  testAggregate<int16_t>();
}

TEST_F(FirstAggregateTest, integer) {
  testAggregate<int32_t>();
}

TEST_F(FirstAggregateTest, bigint) {
  testAggregate<int64_t>();
}

TEST_F(FirstAggregateTest, mergeEmptyAndNullPartials) {
  for (const auto& keys :
       {std::vector<std::string>{}, std::vector<std::string>{"c0"}}) {
    SCOPED_TRACE(keys.empty() ? "global" : "grouped");
    const auto partial = [&](std::optional<int64_t> value, bool mask) {
      auto input = makeRowVector({
          makeFlatVector<int32_t>({0}),
          makeNullableFlatVector<int64_t>({value}),
          makeFlatVector<bool>({mask}),
      });
      auto plan =
          PlanBuilder()
              .values({input})
              .partialAggregation(
                  keys, {"spark_first(c1)", "spark_last(c1)"}, {"c2", "c2"})
              .planNode();
      return AssertQueryBuilder(plan).copyResults(pool());
    };
    const auto filtered = partial(42, false);
    const auto selected = partial(7, true);
    const auto selectedNull = partial(std::nullopt, true);

    assertMergedPartials({filtered, selected}, keys, 7, 7);
    assertMergedPartials({selected, filtered}, keys, 7, 7);
    assertMergedPartials({selectedNull, selected}, keys, std::nullopt, 7);
    assertMergedPartials({selected, selectedNull}, keys, 7, std::nullopt);
  }
}

TEST_F(FirstAggregateTest, mergeNullableIntermediateRows) {
  const auto indices = makeIndices({1, 0});
  auto flags = BaseVector::wrapInDictionary(
      nullptr, indices, 2, makeFlatVector<bool>({false, true}));
  auto intermediate = makeRowVector({
      makeFlatVector<int64_t>({42, 7}),
      BaseVector::wrapInDictionary(nullptr, indices, 2, flags),
  });
  intermediate->appendNulls(1);
  // Leave only the valueSet child shorter than the parent.
  intermediate->childAt(0)->resize(intermediate->size());

  for (const auto& keys :
       {std::vector<std::string>{}, std::vector<std::string>{"c0"}}) {
    SCOPED_TRACE(keys.empty() ? "global" : "grouped");
    const auto checkMerge = [&](const VectorPtr& partials,
                                std::optional<int64_t> first,
                                std::optional<int64_t> last) {
      auto input = makeRowVector(
          {"c0", "a0", "a1"},
          {makeFlatVector<int32_t>(partials->size(), [](auto) { return 0; }),
           partials,
           partials});
      assertMergedPartials({input}, keys, first, last);
    };

    checkMerge(intermediate, 7, std::nullopt);
    checkMerge(
        BaseVector::wrapInDictionary(
            nullptr, makeIndices({2, 1, 0}), 3, intermediate),
        std::nullopt,
        7);
    checkMerge(BaseVector::wrapInConstant(3, 1, intermediate), 7, 7);
    checkMerge(
        BaseVector::wrapInConstant(3, 2, intermediate),
        std::nullopt,
        std::nullopt);
  }
}

TEST_F(FirstAggregateTest, rejectsNullValueSet) {
  auto input = makeRowVector({
      makeFlatVector<int32_t>({0}),
      makeRowVector({
          makeFlatVector<int64_t>({7}),
          makeNullableFlatVector<bool>({std::nullopt}),
      }),
  });
  for (const auto& keys :
       {std::vector<std::string>{}, std::vector<std::string>{"c0"}}) {
    SCOPED_TRACE(keys.empty() ? "global" : "grouped");
    for (const auto* function : {"spark_first(c1)", "spark_last(c1)"}) {
      SCOPED_TRACE(function);
      auto plan = PlanBuilder()
                      .values({input})
                      .finalAggregation(keys, {function}, {{BIGINT()}})
                      .planNode();
      VELOX_ASSERT_THROW(
          AssertQueryBuilder(plan).copyResults(pool()),
          "valueSet must not be NULL");
    }
  }
}

TEST_F(FirstAggregateTest, unknownInput) {
  const std::vector<std::string> aggregates{
      "spark_first(c1)", "spark_first_ignore_null(c1)"};
  auto expectedGlobal = makeRowVector({
      makeAllNullFlatVector<UnknownValue>(1),
      makeAllNullFlatVector<UnknownValue>(1),
  });

  const std::vector<VectorPtr> inputs{
      makeAllNullFlatVector<UnknownValue>(4),
      BaseVector::createNullConstant(UNKNOWN(), 4, pool()),
      makeAllNullFlatVector<UnknownValue>(0),
  };
  for (const auto& values : inputs) {
    SCOPED_TRACE(values->toString());
    auto input = makeRowVector({
        makeFlatVector<int32_t>(
            values->size(), [](auto row) { return row % 2; }),
        values,
    });
    const auto numGroups = values->size() == 0 ? 0 : 2;
    auto expectedGrouped = makeRowVector({
        makeFlatVector<int32_t>(numGroups, [](auto row) { return row; }),
        makeAllNullFlatVector<UnknownValue>(numGroups),
        makeAllNullFlatVector<UnknownValue>(numGroups),
    });

    tester().inputs(input).aggregates(aggregates).assertResults(expectedGlobal);
    tester()
        .inputs(input)
        .groupBy({"c0"})
        .aggregates(aggregates)
        .assertResults(expectedGrouped);
  }
}

TEST_F(FirstAggregateTest, unknownIntermediateAndFinalInputs) {
  auto intermediateRows = makeRowVector({
      makeAllNullFlatVector<UnknownValue>(2),
      makeFlatVector<bool>({false, true}),
  });
  auto intermediateInput = makeRowVector({intermediateRows});
  auto intermediatePlan =
      PlanBuilder()
          .values({intermediateInput})
          .singleAggregation(
              {},
              {"spark_first_merge(c0)", "spark_first_ignore_null_merge(c0)"})
          .planNode();
  AssertQueryBuilder(intermediatePlan)
      .assertResults(makeRowVector({
          makeRowVector({
              makeAllNullFlatVector<UnknownValue>(1),
              makeFlatVector<bool>({true}),
          }),
          makeRowVector({
              makeAllNullFlatVector<UnknownValue>(1),
              makeFlatVector<bool>({false}),
          }),
      }));

  auto finalPlan = PlanBuilder()
                       .values({intermediateInput})
                       .finalAggregation(
                           {},
                           {"spark_first(c0)", "spark_first_ignore_null(c0)"},
                           {{UNKNOWN()}, {UNKNOWN()}})
                       .planNode();
  AssertQueryBuilder(finalPlan).assertResults(makeRowVector({
      makeAllNullFlatVector<UnknownValue>(1),
      makeAllNullFlatVector<UnknownValue>(1),
  }));
}

TEST_F(FirstAggregateTest, real) {
  testAggregate<float>();
}

TEST_F(FirstAggregateTest, double) {
  testAggregate<double>();
}

TEST_F(FirstAggregateTest, alias) {
  // One row per group, so the result doesn't depend on the order of the rows.
  auto data = makeRowVector({
      makeFlatVector<int32_t>({0, 1, 2}),
      makeFlatVector<int32_t>({10, 11, 12}),
  });
  tester()
      .inputs(data)
      .groupBy({"c0"})
      .aggregates({"spark_first_value(c1)"})
      .assertResults(data);
}

TEST_F(FirstAggregateTest, timestampGroupBy) {
  auto vectors = {makeRowVector({
      makeFlatVector<int32_t>(98, [](auto row) { return row % 7; }),
      makeFlatVector<Timestamp>(
          98, // size
          [](auto row) { return Timestamp(row, row); }, // valueAt
          nullEvery(3)),
  })};

  auto ignoreNullData = {makeRowVector({
      makeFlatVector<int32_t>(7, [](auto row) { return row; }),
      makeFlatVector<Timestamp>(
          7, // size
          [](auto row) {
            return row % 3 == 0 ? Timestamp(row + 7, row + 7)
                                : Timestamp(row, row);
          } // valueAt
          ),
  })};

  // Expected result should have first 7 rows including nulls.
  auto hasNullData = {makeRowVector({
      makeFlatVector<int32_t>(7, [](auto row) { return row; }),
      makeFlatVector<Timestamp>(
          7, // size
          [](auto row) { return Timestamp(row, row); }, // valueAt
          [](auto row) { return row % 3 == 0; }), // nullAt
  })};

  testGroupBy(vectors, ignoreNullData, hasNullData);
}

TEST_F(FirstAggregateTest, timestampGlobal) {
  auto vectors = {makeRowVector({
      makeNullableFlatVector<Timestamp>(
          {std::nullopt, Timestamp(1, 1), Timestamp(2, 2), std::nullopt}),
  })};

  auto ignoreNullData = {
      makeRowVector({makeNullableFlatVector<Timestamp>({Timestamp(1, 1)})})};

  auto hasNullData = {
      makeRowVector({makeNullableFlatVector<Timestamp>({std::nullopt})})};

  testGlobalAggregate(vectors, ignoreNullData, hasNullData);
}

TEST_F(FirstAggregateTest, dateGroupBy) {
  auto vectors = {makeRowVector({
      makeFlatVector<int32_t>(98, [](auto row) { return row % 7; }),
      makeFlatVector<int32_t>(
          98, // size
          [](auto row) { return row; }, // valueAt
          nullEvery(3),
          DATE()),
  })};

  auto ignoreNullData = {makeRowVector({
      makeFlatVector<int32_t>(7, [](auto row) { return row; }),
      makeFlatVector<int32_t>(
          7, // size
          [](auto row) { return row % 3 == 0 ? row + 7 : row; }, // valueAt
          nullptr,
          DATE()),
  })};

  // Expected result should have first 7 rows including nulls.
  auto hasNullData = {makeRowVector({
      makeFlatVector<int32_t>(7, [](auto row) { return row; }),
      makeFlatVector<int32_t>(
          7, // size
          [](auto row) { return row; }, // valueAt
          [](auto row) { return row % 3 == 0; },
          DATE()), // nullAt
  })};

  testGroupBy(vectors, ignoreNullData, hasNullData);
}

TEST_F(FirstAggregateTest, dateGlobal) {
  auto vectors = {makeRowVector({
      makeNullableFlatVector<int32_t>(
          {std::nullopt, 1, 2, std::nullopt}, DATE()),
  })};

  auto ignoreNullData = {
      makeRowVector({makeNullableFlatVector<int32_t>({1}, DATE())})};

  auto hasNullData = {
      makeRowVector({makeNullableFlatVector<int32_t>({std::nullopt}, DATE())})};

  testGlobalAggregate(vectors, ignoreNullData, hasNullData);
}

TEST_F(FirstAggregateTest, shortDecimalGroupBy) {
  auto vectors = {makeRowVector({
      makeFlatVector<int32_t>({0, 1, 0, 1}),
      makeNullableFlatVector<int64_t>(
          {1, std::nullopt, std::nullopt, 2}, DECIMAL(8, 2)),
  })};

  auto ignoreNullData = {makeRowVector({
      makeFlatVector<int32_t>({0, 1}),
      makeFlatVector<int64_t>({1, 2}, DECIMAL(8, 2)),
  })};

  auto hasNullData = {makeRowVector({
      makeFlatVector<int32_t>({0, 1}),
      makeNullableFlatVector<int64_t>({1, std::nullopt}, DECIMAL(8, 2)),
  })};

  testGroupBy(vectors, ignoreNullData, hasNullData);
}

TEST_F(FirstAggregateTest, shortDecimalGlobal) {
  auto vectors = {makeRowVector({
      makeNullableFlatVector<int64_t>({std::nullopt, 1}, DECIMAL(8, 2)),
  })};

  std::vector<int64_t> shortDecimalRawVector = {1};
  auto ignoreNullData = {makeRowVector(
      {makeFlatVector<int64_t>(shortDecimalRawVector, DECIMAL(8, 2))})};

  auto hasNullData = {makeRowVector(
      {makeNullableFlatVector<int64_t>({std::nullopt}, DECIMAL(8, 2))})};

  testGlobalAggregate(vectors, ignoreNullData, hasNullData);
}

TEST_F(FirstAggregateTest, longDecimalGroupBy) {
  auto vectors = {makeRowVector({
      makeFlatVector<int32_t>({0, 1, 0, 1}),
      makeNullableFlatVector<int128_t>(
          {1, std::nullopt, std::nullopt, 2}, DECIMAL(38, 8)),
  })};

  auto ignoreNullData = {makeRowVector({
      makeFlatVector<int32_t>({0, 1}),
      makeFlatVector<int128_t>({1, 2}, DECIMAL(38, 8)),
  })};

  auto hasNullData = {makeRowVector({
      makeFlatVector<int32_t>({0, 1}),
      makeNullableFlatVector<int128_t>({1, std::nullopt}, DECIMAL(38, 8)),
  })};

  testGroupBy(vectors, ignoreNullData, hasNullData);
}

TEST_F(FirstAggregateTest, longDecimalGlobal) {
  auto vectors = {makeRowVector({
      makeNullableFlatVector<int128_t>({std::nullopt, 1}, DECIMAL(28, 2)),
  })};

  std::vector<int128_t> longDecimalRawVector = {1};
  auto ignoreNullData = {makeRowVector(
      {makeFlatVector<int128_t>(longDecimalRawVector, DECIMAL(28, 2))})};

  auto hasNullData = {makeRowVector(
      {makeNullableFlatVector<int128_t>({std::nullopt}, DECIMAL(28, 2))})};

  testGlobalAggregate(vectors, ignoreNullData, hasNullData);
}

TEST_F(FirstAggregateTest, intervalGroupBy) {
  auto vectors = {makeRowVector({
      makeFlatVector<int32_t>(98, [](auto row) { return row % 7; }),
      makeFlatVector<int64_t>(
          98, // size
          [](auto row) { return row; }, // valueAt
          [](auto row) { return row % 3 == 0; }, // nullAt
          INTERVAL_DAY_TIME()),
  })};

  auto ignoreNullData = {makeRowVector({
      makeFlatVector<int32_t>(7, [](auto row) { return row; }),
      makeFlatVector<int64_t>(
          7, // size
          [](auto row) { return row % 3 == 0 ? (row + 7) : (row); }, // valueAt
          nullptr, // nullAt
          INTERVAL_DAY_TIME()),
  })};

  // Expected result should have first 7 rows including nulls.
  auto hasNullData = {makeRowVector({
      makeFlatVector<int32_t>(7, [](auto row) { return row; }),
      makeFlatVector<int64_t>(
          7, // size
          [](auto row) { return row; }, // valueAt
          nullEvery(3),
          INTERVAL_DAY_TIME()),
  })};

  testGroupBy(vectors, ignoreNullData, hasNullData);
}

TEST_F(FirstAggregateTest, intervalGlobal) {
  auto vectors = {makeRowVector({
      makeNullableFlatVector<int64_t>(
          {std::nullopt, 1, 2, std::nullopt}, INTERVAL_DAY_TIME()),
  })};

  auto ignoreNullData = {makeRowVector(
      {makeNullableFlatVector<int64_t>({1}, INTERVAL_DAY_TIME())})};

  auto hasNullData = {makeRowVector(
      {makeNullableFlatVector<int64_t>({std::nullopt}, INTERVAL_DAY_TIME())})};

  testGlobalAggregate(vectors, ignoreNullData, hasNullData);
}

TEST_F(FirstAggregateTest, varcharGroupBy) {
  std::vector<std::string> data(98);
  auto vectors = {makeRowVector({
      makeFlatVector<int32_t>(98, [](auto row) { return row % 7; }),
      makeFlatVector<StringView>(
          98, // size
          [&data](auto row) {
            data[row] = std::to_string(row);
            return StringView(data[row]);
          }, // valueAt
          [](auto row) { return row % 3 == 0; }), // nullAt
  })};

  createDuckDbTable(vectors);

  {
    SCOPED_TRACE("ignore null + group by");
    tester()
        .inputs(vectors)
        .groupBy({"c0"})
        .aggregates({"spark_first_ignore_null(c1)"})
        .assertResults(
            "SELECT c0, first(c1) FROM tmp WHERE c1 IS NOT NULL GROUP BY c0");
  }

  {
    SCOPED_TRACE("not ignore null + group by");
    auto expected = {makeRowVector({
        makeFlatVector<int32_t>(7, [](auto row) { return row; }),
        makeFlatVector<StringView>(
            7, // size
            [&data](auto row) { return StringView(data[row]); }, // valueAt
            nullEvery(3)),
    })};
    tester()
        .inputs(vectors)
        .groupBy({"c0"})
        .aggregates({"spark_first(c1)"})
        .assertResults(expected);
  }
}

TEST_F(FirstAggregateTest, varcharGlobal) {
  auto vectors = {makeRowVector({
      makeNullableFlatVector<StringView>(
          {std::nullopt, "a", "b", std::nullopt}),
  })};

  auto ignoreNullData = {makeRowVector({makeFlatVector<StringView>({"a"})})};

  auto hasNullData = {
      makeRowVector({makeNullableFlatVector<std::string>({std::nullopt})})};

  testGlobalAggregate(vectors, ignoreNullData, hasNullData);
}

TEST_F(FirstAggregateTest, arrayGroupBy) {
  auto vectors = {makeRowVector({
      makeFlatVector<int32_t>(98, [](auto row) { return row % 7; }),
      makeArrayVector<int64_t>(
          98, // size
          [](auto row) { return row % 3; }, // sizeAt
          [](auto row, auto idx) { return row * 100 + idx; }, // valueAt
          // Even rows are null.
          nullEvery(2)),
  })};

  auto hasNullData = {makeRowVector({
      makeFlatVector<int32_t>(7, [](auto row) { return row; }),
      makeArrayVector<int64_t>(
          7,
          [](auto row) {
            // Even rows are null, for these return values for (row + 7)
            return (row % 2) ? row % 3 : (row + 7) % 3;
          },
          [](auto row, auto idx) {
            // Even rows are null, for these return values for (row + 7)
            return (row % 2) ? row * 100 + idx : (row + 7) * 100 + idx;
          }),
  })};

  auto ignoreNullData = {makeRowVector({
      makeFlatVector<int32_t>(7, [](auto row) { return row; }),
      makeArrayVector<int64_t>(
          7, // size
          [](auto row) { return row % 3; }, // sizeAt
          [](auto row, auto idx) { return row * 100 + idx; }, // valueAt
          nullEvery(2)),
  })};

  testGroupBy(vectors, hasNullData, ignoreNullData);
}

TEST_F(FirstAggregateTest, arrayGlobal) {
  auto vectors = {makeRowVector({
      makeNullableArrayVector<int64_t>(
          {std::nullopt, {{1, 2}}, {{3, 4}}, std::nullopt}),
  })};

  auto ignoreNullData = {makeRowVector({
      makeArrayVector<int64_t>({{1, 2}}),
  })};

  auto hasNullData = {makeRowVector({
      makeNullableArrayVector<int64_t>({std::nullopt}),
  })};

  testGlobalAggregate(vectors, ignoreNullData, hasNullData);
}

TEST_F(FirstAggregateTest, mapGroupBy) {
  auto vectors = {makeRowVector({
      makeFlatVector<int32_t>(98, [](auto row) { return row % 7; }),
      makeMapVector<int64_t, float>(
          98, // size
          [](auto row) { return row % 2 ? 0 : 2; }, // sizeAt
          [](auto idx) { return idx; }, // keyAt
          [](auto idx) { return idx * 0.1; }), // valueAt
  })};

  auto expected = {makeRowVector({
      makeFlatVector<int32_t>(7, [](auto row) { return row; }),
      makeMapVector<int64_t, float>(
          7, // size
          [](auto row) { return row % 2 ? 0 : 2; }, // sizeAt
          [](auto idx) { return idx; }, // keyAt
          [](auto idx) { return idx * 0.1; }), // valueAt
  })};

  tester()
      .inputs(vectors)
      .groupBy({"c0"})
      .aggregates({"spark_first(c1)"})
      .assertResults(expected);
}

TEST_F(FirstAggregateTest, mapGlobal) {
  auto O = [](const std::vector<std::pair<int64_t, std::optional<float>>>& m) {
    return std::make_optional(m);
  };
  auto vectors = {makeRowVector({
      makeNullableMapVector<int64_t, float>(
          {std::nullopt, O({{1, 2.0}}), O({{2, 4.0}}), std::nullopt}),
  })};

  auto ignoreNullData = {makeRowVector({
      makeNullableMapVector<int64_t, float>({O({{1, 2.0}})}),
  })};

  auto hasNullData = {makeRowVector({
      makeNullableMapVector<int64_t, float>({std::nullopt}),
  })};

  testGlobalAggregate(vectors, ignoreNullData, hasNullData);
}

TEST_F(FirstAggregateTest, spillingAndSorting) {
  auto data = makeRowVector({
      makeFlatVector<int32_t>({1, 1, 1, 1, 1, 1, 1, 2, 2, 2}),
      makeFlatVector<int32_t>({3, 2, 1, 0, 6, 5, 4, 5, 1, 3}),
  });

  auto plan = PlanBuilder()
                  .values(split(data))
                  .singleAggregation({"c0"}, {"spark_first(c1 ORDER BY c1)"})
                  .planNode();

  auto expected = makeRowVector({
      makeFlatVector<int32_t>({1, 2}),
      makeFlatVector<int32_t>({0, 1}),
  });

  auto results = AssertQueryBuilder(plan).copyResults(pool());
  exec::test::assertEqualResults({expected}, {results});

  auto spillDirectory = TempDirectoryPath::create();

  exec::TestScopedSpillInjection scopedSpillInjection(100);
  results = AssertQueryBuilder(plan)
                .config(core::QueryConfig::kSpillEnabled, true)
                .config(core::QueryConfig::kAggregationSpillEnabled, true)
                .spillDirectory(spillDirectory->getPath())
                .copyResults(pool());
  exec::test::assertEqualResults({expected}, {results});
}

} // namespace
} // namespace facebook::velox::functions::aggregate::sparksql::test
