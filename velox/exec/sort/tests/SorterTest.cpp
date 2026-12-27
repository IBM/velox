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

#include "velox/exec/sort/Sorter.h"

#include <gtest/gtest.h>

#include "velox/common/base/ConcurrentRuntimeStatWriter.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"

namespace facebook::velox::exec {
namespace {

class SorterTest : public test::OperatorTestBase {
 protected:
  // Input rows: a VARCHAR payload, then the INTEGER sort key, so that the sort
  // column is not the first column.
  const RowTypePtr inputType_ = ROW({{"c0", VARCHAR()}, {"c1", INTEGER()}});

  // Returns a Sorter that sorts rows of 'inputType' by the columns at
  // 'sortColumns', in the order of 'compareFlags'.
  std::unique_ptr<Sorter> makeSorter(
      const RowTypePtr& inputType,
      const std::vector<column_index_t>& sortColumns,
      const std::vector<CompareFlags>& compareFlags,
      memory::MemoryPool* pool) {
    return std::make_unique<Sorter>(
        inputType, sortColumns, compareFlags, common::PrefixSortConfig{}, pool);
  }

  // Returns a Sorter that sorts 'inputType_' by 'c1' in ascending order.
  std::unique_ptr<Sorter> makeSorter(memory::MemoryPool* pool) {
    return makeSorter(inputType_, {1}, {CompareFlags{}}, pool);
  }

  std::unique_ptr<Sorter> makeSorter() {
    return makeSorter(pool());
  }

  // Returns the next 'numRows' sorted rows of 'sorter', as a vector of 'type'.
  RowVectorPtr
  copyNextRows(Sorter& sorter, vector_size_t numRows, const RowTypePtr& type) {
    auto output = std::static_pointer_cast<RowVector>(
        BaseVector::create(type, numRows, pool()));
    sorter.copyNextRows(*output);
    return output;
  }

  RowVectorPtr copyNextRows(Sorter& sorter, vector_size_t numRows) {
    return copyNextRows(sorter, numRows, inputType_);
  }

  // Returns rows of 'inputType_' with 'keys' in 'c1', and in 'c0' a payload
  // made from each key, so that the payload shows which key it came with.
  RowVectorPtr makeKeyedRows(const std::vector<int32_t>& keys) {
    std::vector<std::string> payloads;
    payloads.reserve(keys.size());
    for (const auto key : keys) {
      payloads.push_back(fmt::format("payload of {}", key));
    }
    return makeRowVector({
        makeFlatVector<std::string>(payloads),
        makeFlatVector<int32_t>(keys),
    });
  }

  // Returns 0, 1, ..., 'numKeys' - 1.
  static std::vector<int32_t> ascendingKeys(int32_t numKeys) {
    std::vector<int32_t> keys(numKeys);
    std::iota(keys.begin(), keys.end(), 0);
    return keys;
  }
};

TEST_F(SorterTest, sort) {
  auto sorter = makeSorter();

  // The payloads are in the opposite order of the keys, so that sorting by
  // the payload column gives a different result.
  sorter->addInput(*makeRowVector({
      makeFlatVector<std::string>({"y", "w"}),
      makeFlatVector<int32_t>({2, 4}),
  }));
  sorter->addInput(*makeRowVector({
      makeFlatVector<std::string>({"z", "x"}),
      makeFlatVector<int32_t>({1, 3}),
  }));
  EXPECT_EQ(sorter->numRows(), 4);

  sorter->sort();

  const auto expected = makeRowVector({
      makeFlatVector<std::string>({"z", "y", "x", "w"}),
      makeFlatVector<int32_t>({1, 2, 3, 4}),
  });
  velox::test::assertEqualVectors(expected, copyNextRows(*sorter, 4));
}

TEST_F(SorterTest, multipleKeys) {
  // Sorts by 'c2' descending with nulls last, then by 'c0' ascending with
  // nulls first. The payload column 'c1' sits between the two keys.
  const auto inputType =
      ROW({{"c0", BIGINT()}, {"c1", VARCHAR()}, {"c2", INTEGER()}});
  auto sorter = makeSorter(
      inputType,
      {2, 0},
      {CompareFlags{.nullsFirst = false, .ascending = false},
       CompareFlags{.nullsFirst = true, .ascending = true}},
      pool());

  // The rows hold the keys first, in key order, then the payload.
  EXPECT_EQ(
      sorter->rowContainerType()->names(),
      (std::vector<std::string>{"c2", "c0", "c1"}));
  std::vector<std::pair<uint32_t, uint32_t>> columnMap;
  for (const auto& projection : sorter->columnMap()) {
    columnMap.emplace_back(projection.inputChannel, projection.outputChannel);
  }
  EXPECT_EQ(
      columnMap,
      (std::vector<std::pair<uint32_t, uint32_t>>{{0, 2}, {1, 0}, {2, 1}}));
  ASSERT_EQ(sorter->sortCompareFlags().size(), 2);
  EXPECT_FALSE(sorter->sortCompareFlags()[0].ascending);
  EXPECT_TRUE(sorter->sortCompareFlags()[1].ascending);

  sorter->addInput(*makeRowVector({
      makeNullableFlatVector<int64_t>({1, std::nullopt, 2, 3, 1, std::nullopt}),
      makeFlatVector<std::string>({"a", "b", "c", "d", "e", "f"}),
      makeNullableFlatVector<int32_t>({1, 2, std::nullopt, 2, 2, std::nullopt}),
  }));
  sorter->sort();

  // Rows tied on 'c2' are ordered by 'c0'.
  const auto expected = makeRowVector({
      makeNullableFlatVector<int64_t>({std::nullopt, 1, 3, 1, std::nullopt, 2}),
      makeFlatVector<std::string>({"b", "e", "d", "a", "f", "c"}),
      makeNullableFlatVector<int32_t>({2, 2, 2, 1, std::nullopt, std::nullopt}),
  });
  velox::test::assertEqualVectors(
      expected, copyNextRows(*sorter, 6, inputType));
}

TEST_F(SorterTest, invalidSortColumns) {
  VELOX_ASSERT_THROW(makeSorter(inputType_, {}, {}, pool()), "(0 vs. 0)");
  VELOX_ASSERT_THROW(
      makeSorter(inputType_, {0, 1}, {CompareFlags{}}, pool()), "(2 vs. 1)");
  VELOX_ASSERT_THROW(
      makeSorter(
          inputType_,
          {0, 1, 0},
          {CompareFlags{}, CompareFlags{}, CompareFlags{}},
          pool()),
      "(2 vs. 3)");
}

TEST_F(SorterTest, rowContainerForSpill) {
  auto sorter = makeSorter();
  auto* rowContainer = sorter->rowContainerForSpill();
  sorter->addInput(*makeKeyedRows({2, 1}));
  EXPECT_EQ(rowContainer->numRows(), 2);

  // clear() empties the container and keeps it at the same address, so a
  // spiller may hold on to it.
  sorter->clear();
  EXPECT_EQ(sorter->rowContainerForSpill(), rowContainer);
  EXPECT_EQ(rowContainer->numRows(), 0);
  sorter->addInput(*makeKeyedRows({3}));
  EXPECT_EQ(rowContainer->numRows(), 1);
}

TEST_F(SorterTest, encodedInput) {
  auto sorter = makeSorter();

  // A constant payload and a dictionary-encoded key: 4, 3, 2, 1.
  sorter->addInput(*makeRowVector({
      makeConstant<std::string>("p", 4),
      wrapInDictionary(
          makeIndicesInReverse(4), makeFlatVector<int32_t>({1, 2, 3, 4})),
  }));

  // A dictionary-encoded payload, "s", "r", "q", with keys 7, 6, 5.
  sorter->addInput(*makeRowVector({
      wrapInDictionary(
          makeIndicesInReverse(3),
          makeFlatVector<std::string>({"q", "r", "s"})),
      makeFlatVector<int32_t>({7, 6, 5}),
  }));
  sorter->sort();

  const auto expected = makeRowVector({
      makeFlatVector<std::string>({"p", "p", "p", "p", "q", "r", "s"}),
      makeFlatVector<int32_t>({1, 2, 3, 4, 5, 6, 7}),
  });
  velox::test::assertEqualVectors(expected, copyNextRows(*sorter, 7));
}

TEST_F(SorterTest, presortedInput) {
  // 1,000 rows in sort order, with keys in pairs that tie. Enough rows to use
  // prefix sort, which does not keep ties in input order.
  constexpr int32_t kNumRows{1'000};
  std::vector<int32_t> keys(kNumRows);
  for (int32_t i = 0; i < kNumRows; ++i) {
    keys[i] = i / 2;
  }
  const auto input = makeRowVector({
      makeFlatVector<std::string>(
          kNumRows, [](auto row) { return fmt::format("row {}", row); }),
      makeFlatVector<int32_t>(keys),
  });
  auto sorter = makeSorter();
  sorter->addInput(*input);

  // sort() finds the rows in order and skips sorting them.
  ConcurrentRuntimeStatWriter statWriter;
  {
    RuntimeStatWriterScopeGuard guard(&statWriter);
    sorter->sort();
  }
  const auto stats = statWriter.runtimeStats();
  ASSERT_EQ(stats.count(std::string(Sorter::kNumPresortedRows)), 1);
  EXPECT_EQ(stats.at(std::string(Sorter::kNumPresortedRows)).sum, kNumRows);

  // The tied rows keep their input order.
  velox::test::assertEqualVectors(input, copyNextRows(*sorter, kNumRows));
}

TEST_F(SorterTest, unsortedInput) {
  // Returns the rows of 'keys' sorted, and checks that sort() did not report
  // them as presorted.
  const auto sortAndCheck = [&](const std::vector<int32_t>& keys) {
    auto sorter = makeSorter();
    sorter->addInput(*makeKeyedRows(keys));
    ConcurrentRuntimeStatWriter statWriter;
    {
      RuntimeStatWriterScopeGuard guard(&statWriter);
      sorter->sort();
    }
    EXPECT_EQ(
        statWriter.runtimeStats().count(std::string(Sorter::kNumPresortedRows)),
        0);
    return copyNextRows(*sorter, keys.size());
  };

  // 1,000 rows, enough to use prefix sort.
  constexpr int32_t kNumRows{1'000};
  const auto expected = makeKeyedRows(ascendingKeys(kNumRows));

  // Rows in reverse order fail the comparison of rows sampled across the
  // input.
  {
    auto keys = ascendingKeys(kNumRows);
    std::reverse(keys.begin(), keys.end());
    velox::test::assertEqualVectors(expected, sortAndCheck(keys));
  }

  // Rows in order but for two neighbors pass the sampled comparison and fail
  // the comparison of every row with the next.
  {
    auto keys = ascendingKeys(kNumRows);
    std::swap(keys[1], keys[2]);
    velox::test::assertEqualVectors(expected, sortAndCheck(keys));
  }
}

TEST_F(SorterTest, outputInBatches) {
  auto sorter = makeSorter();
  sorter->addInput(*makeRowVector({
      makeFlatVector<std::string>({"a", "c", "e", "b", "d"}),
      makeFlatVector<int32_t>({5, 3, 1, 4, 2}),
  }));
  sorter->sort();

  // Each batch continues where the previous one stopped.
  velox::test::assertEqualVectors(
      makeRowVector({
          makeFlatVector<std::string>({"e", "d"}),
          makeFlatVector<int32_t>({1, 2}),
      }),
      copyNextRows(*sorter, 2));
  EXPECT_EQ(sorter->remainingSortedRows().size(), 3);

  velox::test::assertEqualVectors(
      makeRowVector({
          makeFlatVector<std::string>({"c", "b", "a"}),
          makeFlatVector<int32_t>({3, 4, 5}),
      }),
      copyNextRows(*sorter, 3));
  EXPECT_TRUE(sorter->remainingSortedRows().empty());
}

TEST_F(SorterTest, copyMoreRowsThanRemain) {
  auto sorter = makeSorter();
  sorter->addInput(*makeKeyedRows({2, 1}));
  sorter->sort();

  VELOX_ASSERT_THROW(copyNextRows(*sorter, 3), "(3 vs. 2)");
}

TEST_F(SorterTest, sortOnceUntilClear) {
  auto sorter = makeSorter();
  const auto input = makeRowVector({
      makeFlatVector<std::string>({"a", "b"}),
      makeFlatVector<int32_t>({2, 1}),
  });

  // Sorting no rows still ends the input.
  sorter->sort();
  EXPECT_TRUE(sorter->isSorted());
  EXPECT_TRUE(sorter->remainingSortedRows().empty());
  VELOX_ASSERT_THROW(
      sorter->addInput(*input), "addInput() after sort() is not allowed");
  VELOX_ASSERT_THROW(
      sorter->sort(), "sort() must not be called twice before clear()");

  // clear() allows input and sorting again.
  sorter->clear();
  EXPECT_FALSE(sorter->isSorted());
  sorter->addInput(*input);
  VELOX_ASSERT_THROW(
      copyNextRows(*sorter, 2), "copyNextRows() before sort() is not allowed");

  // The rows sort and copy out as before.
  sorter->sort();
  velox::test::assertEqualVectors(
      makeRowVector({
          makeFlatVector<std::string>({"b", "a"}),
          makeFlatVector<int32_t>({1, 2}),
      }),
      copyNextRows(*sorter, 2));
}

TEST_F(SorterTest, clearAfterPartialOutput) {
  const auto sorterPool = rootPool_->addLeafChild("sorter");
  auto sorter = makeSorter(sorterPool.get());
  const auto emptyBytes = sorterPool->usedBytes();

  // Copy out 2 of 5 rows.
  sorter->addInput(*makeKeyedRows({5, 3, 1, 4, 2}));
  sorter->sort();
  copyNextRows(*sorter, 2);

  // clear() frees the rows and the sort order.
  sorter->clear();
  EXPECT_EQ(sorter->numRows(), 0);
  EXPECT_FALSE(sorter->estimateRowSize().has_value());
  EXPECT_TRUE(sorter->remainingSortedRows().empty());
  EXPECT_EQ(sorterPool->usedBytes(), emptyBytes);

  // New input copies out from its first row.
  sorter->addInput(*makeKeyedRows({20, 10}));
  sorter->sort();
  velox::test::assertEqualVectors(
      makeKeyedRows({10, 20}), copyNextRows(*sorter, 2));
}

TEST_F(SorterTest, sortRequiredBytes) {
  // 1,000 rows, enough for prefix sort to allocate its buffer.
  constexpr int32_t kNumRows{1'000};
  const auto sorterPool = rootPool_->addLeafChild("sorter");
  auto sorter = makeSorter(sorterPool.get());
  auto keys = ascendingKeys(kNumRows);
  std::reverse(keys.begin(), keys.end());
  sorter->addInput(*makeKeyedRows(keys));

  // The bound covers at least a pointer per row.
  const auto requiredBytes = sorter->sortRequiredBytes();
  EXPECT_GE(requiredBytes, kNumRows * sizeof(char*));

  // sort() allocates no more than the bound at its peak.
  const auto bytesBeforeSort = sorterPool->usedBytes();
  ASSERT_EQ(sorterPool->peakBytes(), bytesBeforeSort);
  sorter->sort();
  EXPECT_LE(sorterPool->peakBytes() - bytesBeforeSort, requiredBytes);
}

TEST_F(SorterTest, estimateInputGrowthBytes) {
  auto sorter = makeSorter();
  const auto* rowContainer = sorter->testingRowContainer();

  // Returns 'numRows' rows whose payloads are too long to store inline.
  const auto makeLongStrings = [&](vector_size_t numRows) {
    return makeRowVector({
        makeFlatVector<std::string>(
            numRows, [](auto row) { return fmt::format("{:0>100}", row); }),
        makeFlatVector<int32_t>(numRows, [](auto row) { return row; }),
    });
  };
  const auto input = makeLongStrings(1'000);

  // While the rows hold only inline strings, the estimate leaves out the
  // strings of the input.
  sorter->addInput(*makeRowVector({
      makeFlatVector<std::string>({"a"}),
      makeFlatVector<int32_t>({1}),
  }));
  EXPECT_EQ(
      sorter->estimateInputGrowthBytes(*input),
      rowContainer->maxGrowthBytes(input->size(), 0));

  // Once the rows hold strings out of line, it counts the flat size of the
  // input.
  sorter->addInput(*makeLongStrings(1));
  EXPECT_EQ(
      sorter->estimateInputGrowthBytes(*input),
      rowContainer->maxGrowthBytes(input->size(), input->estimateFlatSize()));
}

} // namespace
} // namespace facebook::velox::exec
