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

#include "velox/experimental/cudf/connectors/hive/CudfRowGroupPruning.h"
#include "velox/experimental/cudf/connectors/hive/CudfSplitReader.h"
#include "velox/experimental/cudf/expression/SubfieldFiltersToAst.h"
#include "velox/experimental/cudf/tests/utils/CudfHiveConnectorTestBase.h"

#include "velox/type/tests/SubfieldFiltersBuilder.h"

#include <cudf/io/datasource.hpp>
#include <cudf/io/parquet.hpp>
#include <cudf/io/parquet_metadata.hpp>
#include <cudf/utilities/default_stream.hpp>

#include <folly/json.h>
#include <gmock/gmock.h>

#include <algorithm>
#include <cstring>
#include <iterator>
#include <limits>
#include <numeric>
#include <random>

namespace facebook::velox::cudf_velox::connector::hive {
namespace {

namespace pq = cudf::io::parquet;
using Indices = std::vector<cudf::size_type>;
using Footers = std::vector<pq::FileMetaData>;
using common::test::SubfieldFiltersBuilder;
using ::facebook::velox::common::testutil::TempFilePath;

class CudfRowGroupPruningTest : public exec::test::CudfHiveConnectorTestBase {
 protected:
  static Footers readFooters(const std::string& path) {
    std::vector<std::unique_ptr<cudf::io::datasource>> sources;
    sources.push_back(cudf::io::datasource::create(path));
    return cudf::io::read_parquet_footers(sources);
  }

  static std::vector<Indices> allRowGroups(const Footers& files) {
    std::vector<Indices> indices(files.size());
    for (size_t fileIdx = 0; fileIdx < files.size(); ++fileIdx) {
      indices[fileIdx].resize(files[fileIdx].row_groups.size());
      std::iota(indices[fileIdx].begin(), indices[fileIdx].end(), 0);
    }
    return indices;
  }

  // Writes one row group per vector and returns the file's path. The file
  // lives until the test ends.
  std::string write(const std::vector<RowVectorPtr>& vectors) {
    tempFiles_.push_back(TempFilePath::create());
    writeToFile(tempFiles_.back()->getPath(), vectors);
    return tempFiles_.back()->getPath();
  }

  // Host decision over every row group of 'files'.
  static HostRowGroupPruning prune(
      const Footers& files,
      const common::SubfieldFilters& filters,
      const RowTypePtr& tableType,
      bool caseInsensitiveColumnNames = false) {
    return pruneRowGroupsWithStatistics(
        files,
        allRowGroups(files),
        prepareRowGroupPruningFilters(filters, *tableType),
        caseInsensitiveColumnNames);
  }

  // Returns the row groups of 'rowGroupIndices', each list ascending, that
  // the host decision 'result' over them keeps. Fails when the decision rules
  // out a row group it was not given.
  static std::vector<Indices> keptRowGroups(
      const std::vector<Indices>& rowGroupIndices,
      const HostRowGroupPruning& result) {
    const auto& pruned = result.prunedRowGroupIndices;
    VELOX_CHECK_EQ(pruned.size(), rowGroupIndices.size());
    std::vector<Indices> kept(rowGroupIndices.size());
    for (size_t fileIdx = 0; fileIdx < rowGroupIndices.size(); ++fileIdx) {
      EXPECT_THAT(
          pruned[fileIdx], testing::IsSubsetOf(rowGroupIndices[fileIdx]));
      std::ranges::set_difference(
          rowGroupIndices[fileIdx],
          pruned[fileIdx],
          std::back_inserter(kept[fileIdx]));
    }
    return kept;
  }

  // Row groups of the single file of 'files' that cuDF's statistics pass
  // keeps for the same filters, through the call CudfSplitReader makes on its
  // reader unless the host decides. 'rowType' lists the file's columns in
  // file order; 'decimalTypes' gives the storage type of decimals the file
  // does not store at their Velox width.
  static Indices cudfKeptRowGroups(
      Footers files,
      const common::SubfieldFilters& filters,
      const RowTypePtr& rowType,
      const SubfieldFilterDecimalTypes* decimalTypes = nullptr) {
    cudf::ast::tree tree;
    std::vector<std::unique_ptr<cudf::scalar>> scalars;
    const auto& expr = createAstFromSubfieldFilters(
        filters, tree, scalars, rowType, {.decimalTypes = decimalTypes});
    auto options = cudf::io::parquet_reader_options::builder().build();
    options.set_filter(expr);
    CudfParquetReader reader(std::move(files), options);
    const auto rowGroups = reader.all_row_groups(options);
    auto kept = reader.filter_row_groups_with_stats(
        rowGroups, options, cudf::get_default_stream());
    VELOX_CHECK_EQ(kept.size(), 1);
    return std::move(kept.front());
  }

  // Checks that the host keeps exactly 'expected' of the file's row groups
  // and decides every filter, and that cuDF's statistics pass keeps the same
  // row groups.
  void expectPruned(
      const std::string& path,
      const common::SubfieldFilters& filters,
      const RowTypePtr& rowType,
      const Indices& expected,
      const SubfieldFilterDecimalTypes* decimalTypes = nullptr) {
    auto files = readFooters(path);
    const auto result = prune(files, filters, rowType);
    const auto kept = keptRowGroups(allRowGroups(files), result);
    ASSERT_EQ(kept.size(), 1);
    EXPECT_EQ(kept.front(), expected);
    EXPECT_TRUE(result.complete);
    EXPECT_EQ(
        cudfKeptRowGroups(std::move(files), filters, rowType, decimalTypes),
        expected);
  }

  // Checks that the host keeps exactly 'expected' of the file's row groups
  // and decides every filter, for footers the test patched. Those are not
  // compared with cuDF's statistics pass: the cuDF reader rejects a patched
  // footer whose row counts no longer agree.
  static void expectDecided(
      const Footers& files,
      const common::SubfieldFilters& filters,
      const RowTypePtr& tableType,
      const Indices& expected) {
    const auto result = prune(files, filters, tableType);
    const auto kept = keptRowGroups(allRowGroups(files), result);
    ASSERT_EQ(kept.size(), 1);
    EXPECT_EQ(kept.front(), expected);
    EXPECT_TRUE(result.complete);
  }

  // Checks that the host keeps every row group and leaves the decision to
  // cuDF's statistics pass.
  static void expectLeftToCudf(
      const Footers& files,
      const common::SubfieldFilters& filters,
      const RowTypePtr& tableType) {
    const auto result = prune(files, filters, tableType);
    EXPECT_EQ(keptRowGroups(allRowGroups(files), result), allRowGroups(files));
    EXPECT_FALSE(result.complete);
  }

  // Checks that the host keeps every row group with nothing left to decide.
  static void expectKept(
      const Footers& files,
      const common::SubfieldFilters& filters,
      const RowTypePtr& tableType,
      bool caseInsensitiveColumnNames = false) {
    const auto result =
        prune(files, filters, tableType, caseInsensitiveColumnNames);
    EXPECT_EQ(keptRowGroups(allRowGroups(files), result), allRowGroups(files));
    EXPECT_TRUE(result.complete);
  }

  static common::SubfieldFilters filters(
      const std::string& column,
      std::unique_ptr<common::Filter> filter) {
    return SubfieldFiltersBuilder().add(column, std::move(filter)).build();
  }

  static std::unique_ptr<common::Filter> bigintRange(int64_t min, int64_t max) {
    return std::make_unique<common::BigintRange>(min, max, false);
  }

  static std::unique_ptr<common::Filter> bytesRange(
      const std::string& min,
      const std::string& max) {
    return std::make_unique<common::BytesRange>(
        min, false, false, max, false, false, false);
  }

  // The DOUBLE or REAL ranges > or >= 'lower' and < or <= 'upper'.
  template <typename T>
  static std::unique_ptr<common::Filter> above(T lower, bool exclusive) {
    return std::make_unique<common::FloatingPointRange<T>>(
        lower, false, exclusive, T{}, true, false, false);
  }

  template <typename T>
  static std::unique_ptr<common::Filter> below(T upper, bool exclusive) {
    return std::make_unique<common::FloatingPointRange<T>>(
        T{}, true, false, upper, false, exclusive, false);
  }

  static std::unique_ptr<common::Filter> anyOf(
      std::unique_ptr<common::Filter> first,
      std::unique_ptr<common::Filter> second,
      bool nullAllowed = false) {
    std::vector<std::unique_ptr<common::Filter>> filters;
    filters.push_back(std::move(first));
    filters.push_back(std::move(second));
    return std::make_unique<common::MultiRange>(
        std::move(filters), nullAllowed);
  }

  // A number in [0, bound) drawn from 'rng'. Two draws never sit in the
  // arguments of one call, which a compiler evaluates in the order it likes;
  // the items of a braced list are evaluated in order. A seed then gives the
  // same filters with every compiler.
  static int64_t draw(std::mt19937& rng, int64_t bound) {
    return static_cast<int64_t>(rng() % static_cast<uint64_t>(bound));
  }

  static bool drawBool(std::mt19937& rng) {
    return draw(rng, 2) == 1;
  }

  // The string a VARCHAR column holds for 'value': "a" for 0 to "j" for 9.
  static std::string letter(int64_t value) {
    return std::string(1, static_cast<char>('a' + value));
  }

  // The four rows of a column in one row group, holding what 'toValue' makes
  // of values of 0..9: all null, none null or about a third null, the others
  // within a span of up to three values.
  template <typename T, typename ToValue>
  VectorPtr randomColumn(
      std::mt19937& rng,
      ToValue toValue,
      const TypePtr& type = CppToType<T>::create()) {
    const auto nulls = draw(rng, 3);
    const auto low = draw(rng, 10);
    const auto span = draw(rng, 3) + 1;
    std::vector<std::optional<T>> values;
    for (int row = 0; row < 4; ++row) {
      const auto value = std::min<int64_t>(low + draw(rng, span), 9);
      const bool isNull = nulls == 0 || (nulls == 1 && draw(rng, 3) == 0);
      values.push_back(
          isNull ? std::nullopt : std::optional<T>(toValue(value)));
    }
    return makeNullableFlatVector<T>(values, type);
  }

  // A random filter of a kind the host decides, on a column of 'type' that
  // holds 0..9: IS NULL or IS NOT NULL one time in eight, else one of the
  // type's kinds. A bound is one of -1..10, a value of the column or the next
  // one on either side. cuDF's AST then keeps every bound as a comparison
  // with a literal: it folds a bound outside the column's type away.
  static std::unique_ptr<common::Filter> randomFilter(
      std::mt19937& rng,
      const TypePtr& type) {
    if (draw(rng, 8) == 0) {
      if (drawBool(rng)) {
        return std::make_unique<common::IsNull>();
      }
      return std::make_unique<common::IsNotNull>();
    }
    if (type->isDouble()) {
      return randomDoubleFilter(rng);
    }
    if (type->isVarchar()) {
      return randomStringFilter(rng);
    }
    return randomIntegerFilter(rng, type->isDecimal() ? 100 : 1);
  }

  // A filter on a BIGINT column, or on a short decimal column whose unscaled
  // 1 is 'unit': a range, NOT BETWEEN, an IN list or an OR of two ranges.
  static std::unique_ptr<common::Filter> randomIntegerFilter(
      std::mt19937& rng,
      int64_t unit) {
    const auto sortedBounds = [&](size_t numBounds) {
      std::vector<int64_t> bounds(numBounds);
      for (auto& bound : bounds) {
        bound = unit * (draw(rng, 12) - 1);
      }
      std::ranges::sort(bounds);
      return bounds;
    };
    const bool nullAllowed = drawBool(rng);
    switch (draw(rng, 4)) {
      case 0: {
        const auto bounds = sortedBounds(2);
        return std::make_unique<common::BigintRange>(
            bounds[0], bounds[1], nullAllowed);
      }
      case 1: {
        const auto bounds = sortedBounds(2);
        return std::make_unique<common::NegatedBigintRange>(
            bounds[0], bounds[1], nullAllowed);
      }
      case 2: {
        auto values = sortedBounds(3);
        // A value far from the others makes the list a hash table, not a
        // bitmask.
        if (drawBool(rng)) {
          values.push_back(unit * 1'000'000'000);
        }
        values.erase(std::ranges::unique(values).begin(), values.end());
        return common::createBigintValues(values, nullAllowed);
      }
      default: {
        const auto bounds = sortedBounds(4);
        std::vector<std::unique_ptr<common::BigintRange>> ranges;
        ranges.push_back(
            std::make_unique<common::BigintRange>(
                bounds[0], bounds[1], drawBool(rng)));
        ranges.push_back(
            std::make_unique<common::BigintRange>(
                bounds[2], bounds[3], drawBool(rng)));
        return std::make_unique<common::BigintMultiRange>(
            std::move(ranges), nullAllowed);
      }
    }
  }

  // A range on a DOUBLE or a VARCHAR column, whose bounds 'toBound' makes of
  // -1..10: either side unbounded or neither, each bound exclusive or not.
  template <typename Range, typename ToBound>
  static std::unique_ptr<common::Filter> randomRange(
      std::mt19937& rng,
      ToBound toBound) {
    const auto [lower, upper] =
        std::minmax({draw(rng, 12) - 1, draw(rng, 12) - 1});
    const auto unbounded = draw(rng, 3);
    const bool lowerExclusive = drawBool(rng);
    const bool upperExclusive = drawBool(rng);
    return std::make_unique<Range>(
        toBound(lower),
        unbounded == 1,
        lowerExclusive,
        toBound(upper),
        unbounded == 2,
        upperExclusive,
        drawBool(rng));
  }

  // A filter on a DOUBLE column: a range, or an OR of two ranges or of IS NULL
  // and a range.
  static std::unique_ptr<common::Filter> randomDoubleFilter(std::mt19937& rng) {
    const auto range = [&] {
      return randomRange<common::DoubleRange>(
          rng, [](int64_t bound) { return static_cast<double>(bound); });
    };
    switch (draw(rng, 3)) {
      case 0:
        return range();
      case 1: {
        auto first = range();
        auto second = range();
        return anyOf(std::move(first), std::move(second), drawBool(rng));
      }
      default: {
        const bool nullAllowed = drawBool(rng);
        return anyOf(std::make_unique<common::IsNull>(), range(), nullAllowed);
      }
    }
  }

  // A filter on a VARCHAR column that holds "a".."j": a range, an IN list, a
  // NOT IN list or an OR of two ranges.
  static std::unique_ptr<common::Filter> randomStringFilter(std::mt19937& rng) {
    const auto range = [&] {
      return randomRange<common::BytesRange>(rng, letter);
    };
    const auto values = [&] {
      std::vector<std::string> values(draw(rng, 3) + 1);
      for (auto& value : values) {
        value = letter(draw(rng, 12) - 1);
      }
      return values;
    };
    switch (draw(rng, 4)) {
      case 0:
        return range();
      case 1: {
        const auto list = values();
        return std::make_unique<common::BytesValues>(list, drawBool(rng));
      }
      case 2: {
        const auto list = values();
        return std::make_unique<common::NegatedBytesValues>(
            list, drawBool(rng));
      }
      default: {
        auto first = range();
        auto second = range();
        return anyOf(std::move(first), std::move(second), drawBool(rng));
      }
    }
  }

  // Three row groups of three ascending values, 1..9, in the column of 'type'
  // built by 'makeColumn(firstValue)'.
  template <typename MakeColumn>
  std::string writeAscending(MakeColumn makeColumn) {
    std::vector<RowVectorPtr> vectors;
    for (int group = 0; group < 3; ++group) {
      vectors.push_back(makeRowVector({"c0"}, {makeColumn(3 * group + 1)}));
    }
    return write(vectors);
  }

  // The file of writeAscending() for integer-backed Velox types.
  template <typename T>
  std::string writeAscendingIntegers(
      const TypePtr& type = CppToType<T>::create()) {
    return writeAscending([&](int64_t first) {
      return makeFlatVector<T>(
          {static_cast<T>(first),
           static_cast<T>(first + 1),
           static_cast<T>(first + 2)},
          type);
    });
  }

  // The file of writeAscending() for DOUBLE and REAL.
  template <typename T>
  std::string writeAscendingFloatingPoints() {
    return writeAscending([&](int64_t first) {
      return makeFlatVector<T>(
          {static_cast<T>(first),
           static_cast<T>(first + 1),
           static_cast<T>(first + 2)});
    });
  }

  // The file of writeAscending() for VARCHAR and VARBINARY: "a".."i".
  std::string writeAscendingStrings(const TypePtr& type = VARCHAR()) {
    return writeAscending([&](int64_t first) {
      return makeFlatVector<std::string>(
          {std::string(1, 'a' + first - 1),
           std::string(1, 'a' + first),
           std::string(1, 'a' + first + 1)},
          type);
    });
  }

  // Applies 'patch' to the statistics of every chunk of the single column.
  template <typename Patch>
  static void patchStatistics(Footers& files, Patch patch) {
    for (auto& rowGroup : files.front().row_groups) {
      patch(rowGroup.columns.front().meta_data.statistics);
    }
  }

  std::vector<std::shared_ptr<TempFilePath>> tempFiles_;
};

TEST_F(CudfRowGroupPruningTest, integerRanges) {
  const auto rowType = ROW({"c0"}, {BIGINT()});
  const auto path = writeAscendingIntegers<int64_t>();
  // Every row group lies below the range, overlaps it, or only the second.
  expectPruned(path, filters("c0", bigintRange(1'000, 1'000)), rowType, {});
  expectPruned(
      path,
      filters("c0", bigintRange(0, std::numeric_limits<int64_t>::max())),
      rowType,
      {0, 1, 2});
  expectPruned(path, filters("c0", bigintRange(4, 6)), rowType, {1});
  expectPruned(
      path,
      filters("c0", std::make_unique<common::NegatedBigintRange>(1, 3, false)),
      rowType,
      {1, 2});
  // An OR of integer ranges keeps the row groups either range reaches.
  {
    std::vector<std::unique_ptr<common::BigintRange>> ranges;
    ranges.push_back(std::make_unique<common::BigintRange>(0, 2, false));
    ranges.push_back(std::make_unique<common::BigintRange>(8, 80, false));
    expectPruned(
        path,
        filters(
            "c0",
            std::make_unique<common::BigintMultiRange>(
                std::move(ranges), false)),
        rowType,
        {0, 2});
  }
  // Narrower integer types read INT32 chunks.
  expectPruned(
      writeAscendingIntegers<int32_t>(),
      filters("c0", bigintRange(4, 6)),
      ROW({"c0"}, {INTEGER()}),
      {1});
  expectPruned(
      writeAscendingIntegers<int16_t>(),
      filters("c0", bigintRange(4, 6)),
      ROW({"c0"}, {SMALLINT()}),
      {1});
  expectPruned(
      writeAscendingIntegers<int32_t>(DATE()),
      filters("c0", bigintRange(4, 6)),
      ROW({"c0"}, {DATE()}),
      {1});
}

// IN lists are tested value by value: a bitmask for a narrow span of values,
// a hash table for a wide one.
TEST_F(CudfRowGroupPruningTest, integerInLists) {
  const auto rowType = ROW({"c0"}, {BIGINT()});
  const auto path = writeAscendingIntegers<int64_t>();
  expectPruned(
      path,
      filters("c0", common::createBigintValues({2, 8}, false)),
      rowType,
      {0, 2});
  expectPruned(
      path,
      filters(
          "c0", common::createBigintValues({2, 8, 1'000'000'000'000}, false)),
      rowType,
      {0, 2});
  expectPruned(
      path,
      filters("c0", common::createBigintValues({10, 11}, false)),
      rowType,
      {});
}

TEST_F(CudfRowGroupPruningTest, stringFilters) {
  const auto rowType = ROW({"c0"}, {VARCHAR()});
  const auto path = writeAscendingStrings();
  expectPruned(path, filters("c0", bytesRange("d", "f")), rowType, {1});
  expectPruned(path, filters("c0", bytesRange("x", "z")), rowType, {});
  expectPruned(
      path,
      filters(
          "c0",
          std::make_unique<common::BytesValues>(
              std::vector<std::string>{"b", "h"}, false)),
      rowType,
      {0, 2});
  // An OR of ranges keeps the row groups either range reaches, and NOT IN
  // prunes only a row group that holds one excluded value alone.
  expectPruned(
      path,
      filters("c0", anyOf(bytesRange("a", "b"), bytesRange("h", "i"))),
      rowType,
      {0, 2});
  const auto constantPath = write(
      {makeRowVector({"c0"}, {makeFlatVector<std::string>({"a", "a", "a"})}),
       makeRowVector({"c0"}, {makeFlatVector<std::string>({"e", "e", "e"})}),
       makeRowVector({"c0"}, {makeFlatVector<std::string>({"i", "i", "i"})})});
  expectPruned(
      constantPath,
      filters(
          "c0",
          std::make_unique<common::NegatedBytesValues>(
              std::vector<std::string>{"e", "x"}, false)),
      rowType,
      {0, 2});
  // VARBINARY compares bytes like VARCHAR.
  expectPruned(
      writeAscendingStrings(VARBINARY()),
      filters("c0", bytesRange("d", "f")),
      ROW({"c0"}, {VARBINARY()}),
      {1});
}

// Exclusive bounds prune the row group whose bound equals the literal, as
// cuDF's pass does, and an OR of ranges keeps the union.
TEST_F(CudfRowGroupPruningTest, floatingPointRanges) {
  const auto doubleType = ROW({"c0"}, {DOUBLE()});
  const auto doublePath = writeAscendingFloatingPoints<double>();
  expectPruned(
      doublePath,
      filters(
          "c0",
          std::make_unique<common::DoubleRange>(
              4.0, false, false, 6.0, false, false, false)),
      doubleType,
      {1});
  expectPruned(doublePath, filters("c0", above(3.0, true)), doubleType, {1, 2});
  expectPruned(
      doublePath, filters("c0", above(3.0, false)), doubleType, {0, 1, 2});
  expectPruned(doublePath, filters("c0", below(7.0, true)), doubleType, {0, 1});
  expectPruned(
      doublePath, filters("c0", below(7.0, false)), doubleType, {0, 1, 2});
  expectPruned(
      doublePath,
      filters(
          "c0",
          std::make_unique<common::DoubleRange>(
              6.0, false, true, 7.0, false, true, false)),
      doubleType,
      {});
  expectPruned(
      doublePath,
      filters("c0", anyOf(below(2.0, true), above(8.0, true))),
      doubleType,
      {0, 2});
  // Both bounds are bounds of the second row group.
  expectPruned(
      doublePath,
      filters("c0", anyOf(below(4.0, true), above(6.0, true))),
      doubleType,
      {0, 2});
  expectPruned(
      doublePath,
      filters("c0", anyOf(below(1.0, true), above(9.0, true))),
      doubleType,
      {});
  // c0 <> 5.0 prunes only a row group of 5.0 alone.
  const auto constantPath = write(
      {makeRowVector({"c0"}, {makeFlatVector<double>({1.0, 1.0, 1.0})}),
       makeRowVector({"c0"}, {makeFlatVector<double>({5.0, 5.0, 5.0})}),
       makeRowVector({"c0"}, {makeFlatVector<double>({9.0, 9.0, 9.0})})});
  expectPruned(
      constantPath,
      filters("c0", anyOf(below(5.0, true), above(5.0, true))),
      doubleType,
      {0, 2});

  const auto floatType = ROW({"c0"}, {REAL()});
  const auto floatPath = writeAscendingFloatingPoints<float>();
  expectPruned(
      floatPath,
      filters(
          "c0",
          std::make_unique<common::FloatRange>(
              4.0f, false, false, 6.0f, false, false, false)),
      floatType,
      {1});
  expectPruned(floatPath, filters("c0", above(3.0f, true)), floatType, {1, 2});
  expectPruned(floatPath, filters("c0", below(7.0f, true)), floatType, {0, 1});
}

// Nulls decide a floating-point filter as they do the others.
TEST_F(CudfRowGroupPruningTest, floatingPointNulls) {
  const auto rowType = ROW({"c0"}, {DOUBLE()});
  const auto path = write(
      {makeRowVector(
           {"c0"},
           {makeNullableFlatVector<double>(
               {std::nullopt, std::nullopt, std::nullopt})}),
       makeRowVector(
           {"c0"}, {makeNullableFlatVector<double>({4.0, std::nullopt, 6.0})}),
       makeRowVector({"c0"}, {makeFlatVector<double>({7.0, 8.0, 9.0})})});
  expectPruned(path, filters("c0", above(3.0, true)), rowType, {1, 2});
  // A filter that accepts nulls: c0 > 100.0 OR c0 IS NULL as a range, and
  // c0 < 2.0 OR c0 > 100.0 OR c0 IS NULL as an OR of ranges, with the IS NULL
  // as the OR's flag or as one of its filters.
  expectPruned(
      path,
      filters(
          "c0",
          std::make_unique<common::DoubleRange>(
              100.0, false, true, 0.0, true, false, true)),
      rowType,
      {0, 1});
  expectPruned(
      path,
      filters("c0", anyOf(below(2.0, true), above(100.0, true), true)),
      rowType,
      {0, 1});
  expectPruned(
      path,
      filters(
          "c0",
          anyOf(std::make_unique<common::IsNull>(), above(100.0, true), true)),
      rowType,
      {0, 1});
}

// A chunk with only one of its bounds is left to cuDF's pass, whatever the
// type. The writer here records both, so the footers are patched.
TEST_F(CudfRowGroupPruningTest, oneSidedBounds) {
  const auto dropMax = [](pq::Statistics& stats) {
    stats.max_value.reset();
    stats.max.reset();
  };
  const auto dropMin = [](pq::Statistics& stats) {
    stats.min_value.reset();
    stats.min.reset();
  };
  constexpr double kInf = std::numeric_limits<double>::infinity();

  // Values from 1 up: none is below 0, and infinity may be among them.
  const auto doubleType = ROW({"c0"}, {DOUBLE()});
  const auto doublePath = writeAscendingFloatingPoints<double>();
  auto files = readFooters(doublePath);
  patchStatistics(files, dropMax);
  expectLeftToCudf(files, filters("c0", below(0.0, true)), doubleType);
  expectLeftToCudf(
      files,
      filters(
          "c0",
          std::make_unique<common::DoubleRange>(
              kInf, false, false, kInf, false, false, false)),
      doubleType);
  files = readFooters(doublePath);
  patchStatistics(files, dropMin);
  expectLeftToCudf(files, filters("c0", above(100.0, true)), doubleType);

  files = readFooters(writeAscendingFloatingPoints<float>());
  patchStatistics(files, dropMax);
  expectLeftToCudf(
      files, filters("c0", below(0.0f, true)), ROW({"c0"}, {REAL()}));

  files = readFooters(writeAscendingIntegers<int64_t>());
  patchStatistics(files, dropMax);
  expectLeftToCudf(
      files, filters("c0", bigintRange(-10, 0)), ROW({"c0"}, {BIGINT()}));

  files = readFooters(writeAscendingStrings());
  patchStatistics(files, dropMax);
  expectLeftToCudf(
      files, filters("c0", bytesRange("x", "z")), ROW({"c0"}, {VARCHAR()}));
}

// Some writers put a NaN into a floating-point bound; such a chunk is left to
// cuDF's pass too.
TEST_F(CudfRowGroupPruningTest, nanBound) {
  const auto doubleType = ROW({"c0"}, {DOUBLE()});
  const auto path = writeAscendingFloatingPoints<double>();
  constexpr double kNaN = std::numeric_limits<double>::quiet_NaN();
  std::vector<uint8_t> nanBytes(sizeof(double));
  std::memcpy(nanBytes.data(), &kNaN, sizeof(double));

  auto files = readFooters(path);
  patchStatistics(
      files, [&](pq::Statistics& stats) { stats.max_value = nanBytes; });
  expectLeftToCudf(files, filters("c0", below(0.0, true)), doubleType);
  files = readFooters(path);
  patchStatistics(
      files, [&](pq::Statistics& stats) { stats.min_value = nanBytes; });
  expectLeftToCudf(files, filters("c0", above(100.0, true)), doubleType);
}

// A row group of only false values cannot hold true, and the other way round.
TEST_F(CudfRowGroupPruningTest, booleanValues) {
  const auto rowType = ROW({"c0"}, {BOOLEAN()});
  const auto path = write(
      {makeRowVector({"c0"}, {makeFlatVector<bool>({false, false, false})}),
       makeRowVector({"c0"}, {makeFlatVector<bool>({false, true, false})}),
       makeRowVector({"c0"}, {makeFlatVector<bool>({true, true, true})})});
  expectPruned(
      path,
      filters("c0", std::make_unique<common::BoolValue>(true, false)),
      rowType,
      {1, 2});
  expectPruned(
      path,
      filters("c0", std::make_unique<common::BoolValue>(false, false)),
      rowType,
      {0, 1});

  // The bounds decide without a null count too.
  auto files = readFooters(path);
  patchStatistics(
      files, [](pq::Statistics& stats) { stats.null_count.reset(); });
  expectDecided(
      files,
      filters("c0", std::make_unique<common::BoolValue>(true, false)),
      rowType,
      {1, 2});
  expectDecided(
      files,
      filters("c0", std::make_unique<common::BoolValue>(false, false)),
      rowType,
      {0, 1});
}

// Decimals stored as INT64 (short) and FIXED_LEN_BYTE_ARRAY (long).
TEST_F(CudfRowGroupPruningTest, decimalFilters) {
  const auto rowType =
      ROW({"c_short", "c_long"}, {DECIMAL(12, 2), DECIMAL(20, 2)});
  // The long decimals in the three groups have identical low 64 bits.
  constexpr int128_t kOffset = int128_t{1} << 64;
  std::vector<RowVectorPtr> vectors;
  for (int group = 0; group < 3; ++group) {
    const int64_t base = 3 * group + 1;
    const int128_t offset = (group - 1) * kOffset;
    vectors.push_back(makeRowVector(
        rowType->names(),
        {makeFlatVector<int64_t>(
             {100 * base, 100 * (base + 1), 100 * (base + 2)}, DECIMAL(12, 2)),
         makeFlatVector<int128_t>(
             {offset + 400, offset + 500, offset + 600}, DECIMAL(20, 2))}));
  }
  const auto path = write(vectors);
  expectPruned(path, filters("c_short", bigintRange(400, 600)), rowType, {1});
  expectPruned(
      path,
      filters("c_short", common::createBigintValues({200, 800}, false)),
      rowType,
      {0, 2});

  // cuDF writes 16-byte bounds. Velox uses 9 bytes for precision 20, so
  // decoding the negative bounds in the first group requires sign extension.
  auto compact = TempFilePath::create();
  writeCompactDecimalParquet(compact, vectors);
  const auto files = readFooters(compact->getPath());
  const auto& chunk = files.front().row_groups.front().columns[1].meta_data;
  ASSERT_TRUE(chunk.statistics.min_value.has_value());
  ASSERT_EQ(chunk.statistics.min_value->size(), 9);
  for (const auto& decimalPath : {path, compact->getPath()}) {
    SCOPED_TRACE(decimalPath);
    expectPruned(
        decimalPath,
        filters(
            "c_long", std::make_unique<common::HugeintRange>(400, 600, false)),
        rowType,
        {1});
    expectPruned(
        decimalPath,
        filters(
            "c_long",
            std::make_unique<common::HugeintRange>(
                -kOffset + 400, -kOffset + 600, false)),
        rowType,
        {0});
    expectPruned(
        decimalPath,
        filters(
            "c_long", std::make_unique<common::HugeintRange>(-100, 50, false)),
        rowType,
        {});
    expectPruned(
        decimalPath,
        filters(
            "c_long",
            common::createHugeintValues(
                {-kOffset + 500, kOffset + 500}, false)),
        rowType,
        {0, 2});
  }
}

// Short decimals stored as INT32 by Velox's Parquet writer, including
// negative values.
TEST_F(CudfRowGroupPruningTest, int32Decimals) {
  const auto rowType = ROW({"c0"}, {DECIMAL(5, 2)});
  auto file = TempFilePath::create();
  writeCompactDecimalParquet(
      file,
      {makeRowVector(
           {"c0"},
           {makeFlatVector<int64_t>({-300, -200, -100}, DECIMAL(5, 2))}),
       makeRowVector(
           {"c0"}, {makeFlatVector<int64_t>({-50, 0, 50}, DECIMAL(5, 2))}),
       makeRowVector(
           {"c0"}, {makeFlatVector<int64_t>({100, 200, 300}, DECIMAL(5, 2))})});
  const auto path = file->getPath();
  const auto files = readFooters(path);
  ASSERT_EQ(files.front().row_groups.size(), 3);
  ASSERT_EQ(
      files.front().row_groups.front().columns.front().meta_data.type,
      pq::Type::INT32);
  // cuDF reads the column as DECIMAL32, so its filter literal must be one.
  const SubfieldFilterDecimalTypes decimalTypes{
      {"c0", SubfieldFilterDecimalType{cudf::type_id::DECIMAL32, 2}}};
  expectPruned(
      path,
      filters("c0", bigintRange(-250, -150)),
      rowType,
      {0},
      &decimalTypes);
  expectPruned(
      path, filters("c0", bigintRange(-60, 60)), rowType, {1}, &decimalTypes);
  expectPruned(
      path,
      filters("c0", bigintRange(-100, 100)),
      rowType,
      {0, 1, 2},
      &decimalTypes);
  expectPruned(
      path, filters("c0", bigintRange(301, 400)), rowType, {}, &decimalTypes);
}

// Nulls: an all-null row group, a row group with some nulls and one without.
TEST_F(CudfRowGroupPruningTest, nulls) {
  const auto rowType = ROW({"c0"}, {BIGINT()});
  const auto path = write(
      {makeRowVector(
           {"c0"},
           {makeNullableFlatVector<int64_t>(
               {std::nullopt, std::nullopt, std::nullopt})}),
       makeRowVector(
           {"c0"}, {makeNullableFlatVector<int64_t>({4, std::nullopt, 6})}),
       makeRowVector({"c0"}, {makeFlatVector<int64_t>({7, 8, 9})})});
  expectPruned(
      path, filters("c0", std::make_unique<common::IsNull>()), rowType, {0, 1});
  expectPruned(
      path,
      filters("c0", std::make_unique<common::IsNotNull>()),
      rowType,
      {1, 2});
  // An all-null row group holds no value in any range, unless the filter
  // accepts nulls.
  expectPruned(path, filters("c0", bigintRange(4, 6)), rowType, {1});
  expectPruned(
      path,
      filters("c0", std::make_unique<common::BigintRange>(4, 6, true)),
      rowType,
      {0, 1});
  expectPruned(path, filters("c0", bigintRange(100, 200)), rowType, {});
  // The ranges of an OR may allow nulls the OR itself rejects. cuDF's AST
  // ignores their flags, so the row group holding a null is not kept for them,
  // on an integer or a short decimal column.
  const auto outside = [](int64_t below, int64_t above) {
    std::vector<std::unique_ptr<common::BigintRange>> ranges;
    ranges.push_back(std::make_unique<common::BigintRange>(0, below, true));
    ranges.push_back(
        std::make_unique<common::BigintRange>(above, 10 * above, true));
    return std::make_unique<common::BigintMultiRange>(std::move(ranges), false);
  };
  expectPruned(path, filters("c0", outside(3, 10)), rowType, {});
  expectPruned(
      write({makeRowVector(
          {"c0"},
          {makeNullableFlatVector<int64_t>(
              {400, std::nullopt, 600}, DECIMAL(12, 2))})}),
      filters("c0", outside(300, 1'000)),
      ROW({"c0"}, {DECIMAL(12, 2)}),
      {});
  // A column without nulls: IS NULL rules out every row group, IS NOT NULL
  // none.
  const auto noNullsPath = writeAscendingIntegers<int64_t>();
  expectPruned(
      noNullsPath,
      filters("c0", std::make_unique<common::IsNull>()),
      rowType,
      {});
  expectPruned(
      noNullsPath,
      filters("c0", std::make_unique<common::IsNotNull>()),
      rowType,
      {0, 1, 2});

  // An empty row group holds no row, null or not.
  auto files = readFooters(noNullsPath);
  files.front().row_groups[1].num_rows = 0;
  expectDecided(
      files, filters("c0", std::make_unique<common::IsNull>()), rowType, {});

  // Without a null count neither filter can rule a row group out.
  files = readFooters(noNullsPath);
  patchStatistics(
      files, [](pq::Statistics& stats) { stats.null_count.reset(); });
  expectDecided(
      files,
      filters("c0", std::make_unique<common::IsNull>()),
      rowType,
      {0, 1, 2});
  expectDecided(
      files,
      filters("c0", std::make_unique<common::IsNotNull>()),
      rowType,
      {0, 1, 2});
}

// Filters on two columns prune the union of what each rules out.
TEST_F(CudfRowGroupPruningTest, severalFilters) {
  const auto rowType = ROW({"c0", "c1"}, {BIGINT(), VARCHAR()});
  std::vector<RowVectorPtr> vectors;
  for (int group = 0; group < 3; ++group) {
    const int64_t base = 3 * group + 1;
    vectors.push_back(makeRowVector(
        rowType->names(),
        {makeFlatVector<int64_t>({base, base + 1, base + 2}),
         makeFlatVector<std::string>(
             {std::string(1, 'a' + 3 * group),
              std::string(1, 'b' + 3 * group),
              std::string(1, 'c' + 3 * group)})}));
  }
  const auto path = write(vectors);
  expectPruned(
      path,
      SubfieldFiltersBuilder()
          .add("c0", bigintRange(4, 9))
          .add("c1", bytesRange("a", "c"))
          .build(),
      rowType,
      {});
  expectPruned(
      path,
      SubfieldFiltersBuilder()
          .add("c0", bigintRange(4, 9))
          .add("c1", bytesRange("a", "f"))
          .build(),
      rowType,
      {1});
}

// A one-sided bound needs cuDF's statistics pass only if the row group
// survives the other filters, regardless of the order of the filters.
TEST_F(CudfRowGroupPruningTest, undecidedFilterOnPrunedRowGroup) {
  const auto low = makeFlatVector<int64_t>({1, 2, 3});
  const auto high = makeFlatVector<int64_t>({4, 5, 6});
  auto files = readFooters(write(
      {makeRowVector({"c0", "c1"}, {low, low}),
       makeRowVector({"c0", "c1"}, {high, high})}));
  const auto rowGroups = allRowGroups(files);
  const auto c0 = bigintRange(1, 6);
  const auto c1 = bigintRange(4, 6);
  HostRowGroupPruningFilters prepared;
  prepared.columns = {
      {"c0", BIGINT(), c0.get(), std::nullopt},
      {"c1", BIGINT(), c1.get(), std::nullopt}};
  const auto dropMax = [&](size_t rowGroupIdx) {
    auto& stats =
        files.front().row_groups[rowGroupIdx].columns[0].meta_data.statistics;
    stats.max_value.reset();
    stats.max.reset();
  };
  const auto checkBothOrders = [&](bool expectedComplete) {
    for (int i = 0; i < 2; ++i) {
      SCOPED_TRACE(prepared.columns.front().name);
      const auto result =
          pruneRowGroupsWithStatistics(files, rowGroups, prepared, false);
      EXPECT_EQ(result.prunedRowGroupIndices, (std::vector<Indices>{{0}}));
      EXPECT_EQ(result.complete, expectedComplete);
      std::swap(prepared.columns[0], prepared.columns[1]);
    }
  };

  // c1 rules out group 0, but keeps group 1.
  dropMax(0);
  checkBothOrders(/*expectedComplete=*/true);
  dropMax(1);
  checkBothOrders(/*expectedComplete=*/false);
}

// Random filters of the kinds the host decides, on files of random values with
// nulls. The host decides each filter, never rules out a row group cuDF's
// statistics pass keeps, and keeps the same row groups as that pass. The seeds
// are fixed, and a failure names the seed, the filter's number and the filter.
TEST_F(CudfRowGroupPruningTest, randomFilters) {
  const auto rowType = ROW(
      {{"c0", BIGINT()},
       {"c1", DOUBLE()},
       {"c2", VARCHAR()},
       {"c3", DECIMAL(12, 2)}});
  constexpr int kNumRowGroups = 8;
  constexpr int kNumFilters = 200;
  for (const uint32_t seed : {1, 2, 3}) {
    std::mt19937 rng(seed);
    std::vector<RowVectorPtr> vectors;
    for (int group = 0; group < kNumRowGroups; ++group) {
      vectors.push_back(makeRowVector(
          rowType->names(),
          {randomColumn<int64_t>(rng, [](int64_t value) { return value; }),
           randomColumn<double>(
               rng, [](int64_t value) { return static_cast<double>(value); }),
           randomColumn<std::string>(rng, letter),
           randomColumn<int64_t>(
               rng,
               [](int64_t value) { return 100 * value; },
               DECIMAL(12, 2))}));
    }
    const auto files = readFooters(write(vectors));
    const auto rowGroups = allRowGroups(files);
    ASSERT_EQ(rowGroups.front().size(), kNumRowGroups);

    int numPruning{0};
    for (int i = 0; i < kNumFilters; ++i) {
      const auto column = static_cast<uint32_t>(draw(rng, rowType->size()));
      auto filter = randomFilter(rng, rowType->childAt(column));
      SCOPED_TRACE(
          fmt::format(
              "seed {}, filter {}: {} {}",
              seed,
              i,
              rowType->nameOf(column),
              folly::toJson(filter->serialize())));
      const auto columnFilters =
          filters(rowType->nameOf(column), std::move(filter));
      const auto result = prune(files, columnFilters, rowType);
      const auto hostKept = keptRowGroups(rowGroups, result).front();
      const auto cudfKept = cudfKeptRowGroups(files, columnFilters, rowType);
      EXPECT_THAT(cudfKept, testing::IsSubsetOf(hostKept));
      // Every kind drawn is one the host decides.
      EXPECT_TRUE(result.complete);
      if (result.complete) {
        EXPECT_EQ(hostKept, cudfKept);
      }
      if (!hostKept.empty() && hostKept.size() < kNumRowGroups) {
        ++numPruning;
      }
    }
    // The comparison says little unless many filters rule out some row groups
    // but not all.
    EXPECT_GT(numPruning, kNumFilters / 4);
  }
}

// Columns the statistics say nothing about keep their row groups: a column the
// file lacks, a nested column, a one-level list, a chunk without statistics.
TEST_F(CudfRowGroupPruningTest, keptWithoutStatistics) {
  const auto rowType = ROW({"c0", "c1"}, {BIGINT(), BIGINT()});
  auto files = readFooters(writeAscendingIntegers<int64_t>());
  expectKept(files, filters("c1", bigintRange(1'000, 1'000)), rowType);
  expectKept(
      files,
      filters("c0", std::make_unique<common::IsNotNull>()),
      ROW({"c0"}, {ARRAY(BIGINT())}));

  // A one-level list is a repeated leaf whose null count counts its empty
  // lists; it is not tested either.
  auto& element = files.front().schema[1];
  ASSERT_EQ(element.name, "c0");
  element.repetition_type = pq::FieldRepetitionType::REPEATED;
  for (auto& rowGroup : files.front().row_groups) {
    rowGroup.columns.front().meta_data.statistics.null_count =
        rowGroup.num_rows;
  }
  expectKept(
      files, filters("c0", std::make_unique<common::IsNotNull>()), rowType);

  // No statistics at all.
  files = readFooters(writeAscendingIntegers<int64_t>());
  for (auto& rowGroup : files.front().row_groups) {
    rowGroup.columns.front().meta_data.statistics = pq::Statistics{};
  }
  expectKept(files, filters("c0", bigintRange(1'000, 1'000)), rowType);
}

// Storage the host test does not decode leaves the decision to cuDF's pass.
TEST_F(CudfRowGroupPruningTest, leftToCudf) {
  const auto rowType = ROW({"c0"}, {BIGINT()});
  const auto path = writeAscendingIntegers<int64_t>();
  const auto unmatched = filters("c0", bigintRange(1'000, 1'000));

  // An unsigned integer, by logical and by converted type.
  auto files = readFooters(path);
  files.front().schema[1].logical_type =
      pq::LogicalType(pq::LogicalType::INTEGER);
  files.front().schema[1].logical_type->int_type = pq::IntType{64, false};
  expectLeftToCudf(files, unmatched, rowType);
  files = readFooters(path);
  files.front().schema[1].converted_type = pq::ConvertedType::UINT_64;
  expectLeftToCudf(files, unmatched, rowType);

  // A column stored as another physical type than the table reads.
  files = readFooters(path);
  expectLeftToCudf(files, unmatched, ROW({"c0"}, {DOUBLE()}));
  expectLeftToCudf(files, unmatched, ROW({"c0"}, {VARCHAR()}));

  // An OR of ranges on an integer column, which has no range test.
  expectLeftToCudf(
      readFooters(path),
      filters("c0", anyOf(bigintRange(100, 200), bigintRange(300, 400))),
      rowType);

  // An IN list inside an OR, whose range test answers from the list's span.
  expectLeftToCudf(
      readFooters(writeAscendingStrings()),
      filters(
          "c0",
          anyOf(
              std::make_unique<common::BytesValues>(
                  std::vector<std::string>{"b", "h"}, false),
              bytesRange("x", "z"))),
      ROW({"c0"}, {VARCHAR()}));

  // A comparison on a TIMESTAMP column, which cuDF's pass tests at the unit
  // the split reads the column at. IS NULL needs no unit and is decided.
  const auto timestampType = ROW("c0", TIMESTAMP());
  const auto timestampPath = writeAscending([&](int64_t first) {
    return makeFlatVector<Timestamp>(
        {Timestamp(first, 0),
         Timestamp(first + 1, 0),
         Timestamp(first + 2, 0)});
  });
  expectLeftToCudf(
      readFooters(timestampPath),
      filters(
          "c0",
          std::make_unique<common::TimestampRange>(
              Timestamp(4, 0), Timestamp(6, 0), false)),
      timestampType);
  expectPruned(
      timestampPath,
      filters("c0", std::make_unique<common::IsNull>()),
      timestampType,
      {});

  // Decimals: a long decimal the file stores at another scale, and one with
  // only the deprecated bounds.
  const auto decimalType = ROW({"c0", "c1"}, {DECIMAL(20, 2), BIGINT()});
  const auto decimalPath = write(
      {makeRowVector(
           decimalType->names(),
           {makeFlatVector<int128_t>({100, 200, 300}, DECIMAL(20, 2)),
            makeFlatVector<int64_t>({1, 2, 3})}),
       makeRowVector(
           decimalType->names(),
           {makeFlatVector<int128_t>({400, 500, 600}, DECIMAL(20, 2)),
            makeFlatVector<int64_t>({4, 5, 6})})});
  const auto decimalFilter = filters(
      "c0",
      std::make_unique<common::HugeintRange>(
          int128_t{1'000}, int128_t{2'000}, false));
  files = readFooters(decimalPath);
  expectLeftToCudf(
      files, decimalFilter, ROW({"c0", "c1"}, {DECIMAL(20, 3), BIGINT()}));
  for (auto& rowGroup : files.front().row_groups) {
    auto& stats = rowGroup.columns.front().meta_data.statistics;
    stats.min = std::move(stats.min_value);
    stats.max = std::move(stats.max_value);
    stats.min_value.reset();
    stats.max_value.reset();
  }
  expectLeftToCudf(files, decimalFilter, decimalType);
  // ... or with the maximum alone in the deprecated field, which cuDF's pass
  // reads and the host does not.
  files = readFooters(decimalPath);
  for (auto& rowGroup : files.front().row_groups) {
    auto& stats = rowGroup.columns.front().meta_data.statistics;
    stats.max = std::move(stats.max_value);
    stats.max_value.reset();
  }
  expectLeftToCudf(files, decimalFilter, decimalType);

  // A decided filter still prunes beside one left to cuDF.
  files = readFooters(decimalPath);
  files.front().schema[1].decimal_scale = 3;
  const auto result = pruneRowGroupsWithStatistics(
      files,
      allRowGroups(files),
      prepareRowGroupPruningFilters(
          SubfieldFiltersBuilder()
              .add("c0", decimalFilter.begin()->second->clone())
              .add("c1", bigintRange(4, 6))
              .build(),
          *decimalType),
      false);
  EXPECT_EQ(keptRowGroups(allRowGroups(files), result).front(), Indices{1});
  EXPECT_FALSE(result.complete);
}

// Mixed-case file names match lower-case table names only when the reader
// lower-cases file names. A table name with upper-case letters matches then
// as well, because cuDF's reader compares names without their case.
TEST_F(CudfRowGroupPruningTest, columnNames) {
  const auto files = readFooters(write(
      {makeRowVector({"C0"}, {makeFlatVector<int64_t>({1, 2, 3})}),
       makeRowVector({"C0"}, {makeFlatVector<int64_t>({7, 8, 9})})}));
  const auto unmatched = [](const std::string& column) {
    return filters(column, bigintRange(1'000, 1'000));
  };
  expectKept(files, unmatched("c0"), ROW("c0", BIGINT()), false);
  for (const auto* tableName : {"c0", "C0"}) {
    SCOPED_TRACE(tableName);
    const auto result =
        prune(files, unmatched(tableName), ROW(tableName, BIGINT()), true);
    EXPECT_EQ(keptRowGroups(allRowGroups(files), result).front(), Indices{});
    EXPECT_TRUE(result.complete);
  }
}

// A filter finds its column by name: the first top-level primitive column of
// that name and the first chunk whose path is that name, wherever the chunk
// sits in the row group.
TEST_F(CudfRowGroupPruningTest, columnLookup) {
  // c0 ascends over the two row groups and c1 descends, so the same filter
  // keeps a different row group on each column.
  const auto rowType = ROW({"c0", "c1"}, BIGINT());
  const auto path = write(
      {makeRowVector(
           rowType->names(),
           {makeFlatVector<int64_t>({1, 2, 3}),
            makeFlatVector<int64_t>({7, 8, 9})}),
       makeRowVector(
           rowType->names(),
           {makeFlatVector<int64_t>({7, 8, 9}),
            makeFlatVector<int64_t>({1, 2, 3})})});
  const auto low = [](const std::string& column) {
    return filters(column, bigintRange(1, 3));
  };
  const auto unmatched = filters("c0", bigintRange(1'000, 1'000));
  expectDecided(readFooters(path), low("c0"), rowType, {0});
  expectDecided(readFooters(path), low("c1"), rowType, {1});

  // Chunks in another order than the schema are matched by their path.
  {
    auto files = readFooters(path);
    for (auto& rowGroup : files.front().row_groups) {
      std::swap(rowGroup.columns[0], rowGroup.columns[1]);
    }
    expectDecided(files, low("c0"), rowType, {0});
    expectDecided(files, low("c1"), rowType, {1});
  }

  // Of two columns of one name, the first one and its chunk are tested: an
  // unsigned first column is left to cuDF although the second is signed.
  {
    auto files = readFooters(path);
    ASSERT_EQ(files.front().schema[2].name, "c1");
    files.front().schema[2].name = "c0";
    for (auto& rowGroup : files.front().row_groups) {
      rowGroup.columns[1].meta_data.path_in_schema = {"c0"};
    }
    expectDecided(files, low("c0"), rowType, {0});
    files.front().schema[1].converted_type = pq::ConvertedType::UINT_64;
    expectLeftToCudf(files, low("c0"), rowType);
  }

  // Names that differ only by case: the exact one when names are
  // case-sensitive, the first one when file names are lower-cased.
  {
    auto files = readFooters(path);
    ASSERT_EQ(files.front().schema[1].name, "c0");
    files.front().schema[1].name = "C1";
    for (auto& rowGroup : files.front().row_groups) {
      rowGroup.columns[0].meta_data.path_in_schema = {"C1"};
    }
    expectDecided(files, low("c1"), rowType, {1});
    const auto result = prune(files, low("c1"), rowType, true);
    EXPECT_EQ(keptRowGroups(allRowGroups(files), result).front(), Indices{0});
    EXPECT_TRUE(result.complete);
  }

  // Each of several filters finds its own column among lower-cased names.
  {
    auto files = readFooters(path);
    files.front().schema[1].name = "C0";
    files.front().schema[2].name = "C1";
    for (auto& rowGroup : files.front().row_groups) {
      rowGroup.columns[0].meta_data.path_in_schema = {"C0"};
      rowGroup.columns[1].meta_data.path_in_schema = {"C1"};
    }
    const auto result = prune(
        files,
        SubfieldFiltersBuilder()
            .add("c0", bigintRange(1, 3))
            .add("c1", bigintRange(7, 9))
            .build(),
        rowType,
        true);
    EXPECT_EQ(keptRowGroups(allRowGroups(files), result).front(), Indices{0});
    EXPECT_TRUE(result.complete);
  }

  // A column without a chunk is not tested, and the next column's chunk is
  // then the first of its row group.
  {
    auto files = readFooters(path);
    for (auto& rowGroup : files.front().row_groups) {
      rowGroup.columns.erase(rowGroup.columns.begin());
    }
    expectKept(files, unmatched, rowType);
    expectDecided(files, low("c1"), rowType, {1});
  }

  // A chunk of a nested column, whose path has several parts, is not the
  // chunk of a top-level column.
  {
    auto files = readFooters(path);
    for (auto& rowGroup : files.front().row_groups) {
      rowGroup.columns[0].meta_data.path_in_schema = {"s", "c0"};
    }
    expectKept(files, unmatched, rowType);
  }

  // A file without row groups has nothing to look up.
  {
    auto files = readFooters(path);
    files.front().row_groups.clear();
    expectKept(files, unmatched, rowType);
  }
}

// Several files, each with a subset of its row groups. Only a row group that
// was given is ruled out: the statistics rule out the first row group of the
// second file as well, which is not given.
TEST_F(CudfRowGroupPruningTest, severalSources) {
  Footers files;
  for (int i = 0; i < 2; ++i) {
    auto footers = readFooters(writeAscendingIntegers<int64_t>());
    files.push_back(std::move(footers.front()));
  }
  const std::vector<Indices> rowGroups{Indices{0, 2}, Indices{1, 2}};
  const auto result = pruneRowGroupsWithStatistics(
      files,
      rowGroups,
      prepareRowGroupPruningFilters(
          filters("c0", bigintRange(5, 8)), *ROW({"c0"}, {BIGINT()})),
      false);
  EXPECT_EQ(
      result.prunedRowGroupIndices,
      (std::vector<Indices>{Indices{0}, Indices{}}));
  EXPECT_EQ(
      keptRowGroups(rowGroups, result),
      (std::vector<Indices>{Indices{2}, Indices{1, 2}}));
  EXPECT_TRUE(result.complete);
}

} // namespace
} // namespace facebook::velox::cudf_velox::connector::hive
