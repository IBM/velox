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

#include "velox/exec/sort/NormalizedKeyLayout.h"

#include <fmt/ranges.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"

namespace facebook::velox::exec::test {
namespace {

class NormalizedKeyLayoutTest : public testing::Test {
 protected:
  static constexpr CompareFlags kAsc{
      true,
      true,
      false,
      CompareFlags::NullHandlingMode::kNullAsValue};

  static constexpr CompareFlags kDesc{
      true,
      false,
      false,
      CompareFlags::NullHandlingMode::kNullAsValue};
};

TEST_F(NormalizedKeyLayoutTest, checkMaxNormalizedKeySizeForMultipleKeys) {
  // Test the normalizedKeySize doesn't exceed the MaxNormalizedKeySize.
  // The normalizedKeySize for BIGINT should be 8 + 1.
  std::vector<TypePtr> keyTypes = {BIGINT(), BIGINT()};
  std::vector<CompareFlags> compareFlags = {kAsc, kDesc};
  std::vector<std::optional<uint32_t>> maxStringLengths = {
      std::nullopt, std::nullopt};
  std::vector<bool> columnHasNulls = {true, true};
  auto sortLayout = NormalizedKeyLayout::generate(
      keyTypes, columnHasNulls, compareFlags, 8, 9, maxStringLengths);
  ASSERT_FALSE(sortLayout.hasNormalizedKeys);

  auto sortLayoutOneKey = NormalizedKeyLayout::generate(
      keyTypes, columnHasNulls, compareFlags, 9, 9, maxStringLengths);
  ASSERT_TRUE(sortLayoutOneKey.hasNormalizedKeys);
  ASSERT_TRUE(sortLayoutOneKey.hasNonNormalizedKey);
  ASSERT_EQ(sortLayoutOneKey.keyOffsets.size(), 1);
  ASSERT_EQ(sortLayoutOneKey.keyOffsets[0], 0);

  auto sortLayoutOneKey1 = NormalizedKeyLayout::generate(
      keyTypes, columnHasNulls, compareFlags, 17, 12, maxStringLengths);
  ASSERT_TRUE(sortLayoutOneKey1.hasNormalizedKeys);
  ASSERT_TRUE(sortLayoutOneKey1.hasNonNormalizedKey);
  ASSERT_EQ(sortLayoutOneKey1.keyOffsets.size(), 1);
  ASSERT_EQ(sortLayoutOneKey1.keyOffsets[0], 0);

  auto sortLayoutTwoKeys = NormalizedKeyLayout::generate(
      keyTypes, columnHasNulls, compareFlags, 18, 12, maxStringLengths);
  ASSERT_TRUE(sortLayoutTwoKeys.hasNormalizedKeys);
  ASSERT_FALSE(sortLayoutTwoKeys.hasNonNormalizedKey);
  ASSERT_FALSE(
      sortLayoutTwoKeys.firstTieBreakKey < sortLayoutTwoKeys.numNormalizedKeys);
  ASSERT_EQ(sortLayoutTwoKeys.keyOffsets.size(), 2);
  ASSERT_EQ(sortLayoutTwoKeys.keyOffsets[0], 0);
  ASSERT_EQ(sortLayoutTwoKeys.keyOffsets[1], 9);
  ASSERT_TRUE(sortLayoutTwoKeys.normalizedKeyHasNullByte[0]);
  ASSERT_TRUE(sortLayoutTwoKeys.normalizedKeyHasNullByte[1]);

  columnHasNulls = {false, false};
  auto sortLayoutTwoKeysNoNulls = NormalizedKeyLayout::generate(
      keyTypes, columnHasNulls, compareFlags, 18, 12, maxStringLengths);
  ASSERT_TRUE(sortLayoutTwoKeysNoNulls.hasNormalizedKeys);
  ASSERT_FALSE(sortLayoutTwoKeysNoNulls.hasNonNormalizedKey);
  ASSERT_EQ(sortLayoutTwoKeysNoNulls.keyOffsets.size(), 2);
  ASSERT_EQ(sortLayoutTwoKeysNoNulls.keyOffsets[0], 0);
  ASSERT_EQ(sortLayoutTwoKeysNoNulls.keyOffsets[1], 8);
  ASSERT_FALSE(sortLayoutTwoKeysNoNulls.normalizedKeyHasNullByte[0]);
  ASSERT_FALSE(sortLayoutTwoKeysNoNulls.normalizedKeyHasNullByte[1]);
}

TEST_F(NormalizedKeyLayoutTest, optimizeSortKeysOrder) {
  struct {
    RowTypePtr inputType;
    std::vector<column_index_t> keyChannels;
    std::vector<column_index_t> expectedSortedKeyChannels;

    std::string debugString() const {
      return fmt::format(
          "inputType {}, keyChannels {}, expectedSortedKeyChannels {}",
          inputType->toString(),
          fmt::join(keyChannels, ":"),
          fmt::join(expectedSortedKeyChannels, ":"));
    }
  } testSettings[] = {
      {ROW({BIGINT(), BIGINT()}), {0, 1}, {0, 1}},
      {ROW({BIGINT(), BIGINT()}), {1, 0}, {1, 0}},
      {ROW({BIGINT(), BIGINT(), BIGINT()}), {1, 0}, {1, 0}},
      {ROW({BIGINT(), BIGINT(), BIGINT()}), {1, 0}, {1, 0}},
      {ROW({BIGINT(), SMALLINT(), BIGINT()}), {0, 1}, {1, 0}},
      {ROW({BIGINT(), SMALLINT(), VARCHAR()}), {0, 1, 2}, {1, 0, 2}},
      {ROW({TINYINT(), BIGINT(), VARCHAR(), TINYINT(), INTEGER(), VARCHAR()}),
       {2, 1, 0, 4, 5, 3},
       {4, 1, 2, 5, 0, 3}},
      {ROW({INTEGER(), BIGINT(), VARCHAR(), TINYINT(), INTEGER(), VARCHAR()}),
       {5, 4, 3, 2, 1, 0},
       {4, 0, 1, 5, 2, 3}}};

  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());

    std::vector<IdentityProjection> projections;
    for (auto i = 0; i < testData.keyChannels.size(); ++i) {
      projections.emplace_back(testData.keyChannels[i], i);
    }
    NormalizedKeyLayout::optimizeSortKeysOrder(testData.inputType, projections);
    for (auto i = 0; i < projections.size(); ++i) {
      ASSERT_EQ(
          projections[i].inputChannel, testData.expectedSortedKeyChannels[i]);
      ASSERT_EQ(
          testData.keyChannels[projections[i].outputChannel],
          projections[i].inputChannel);
    }
  }
}

TEST_F(NormalizedKeyLayoutTest, makeSortLayoutForString) {
  std::vector<TypePtr> keyTypes = {VARCHAR(), BIGINT()};
  std::vector<CompareFlags> compareFlags = {kAsc, kDesc};
  std::vector<std::optional<uint32_t>> maxStringLengths = {9, std::nullopt};
  std::vector<bool> columnHasNulls = {true, true};

  auto sortLayoutOneKey = NormalizedKeyLayout::generate(
      keyTypes, columnHasNulls, compareFlags, 24, 8, maxStringLengths);
  ASSERT_TRUE(sortLayoutOneKey.hasNormalizedKeys);
  ASSERT_TRUE(sortLayoutOneKey.hasNonNormalizedKey);
  ASSERT_TRUE(
      sortLayoutOneKey.firstTieBreakKey < sortLayoutOneKey.numNormalizedKeys);
  ASSERT_EQ(sortLayoutOneKey.encodeSizes.size(), 1);
  ASSERT_EQ(sortLayoutOneKey.encodeSizes[0], 9);

  auto sortLayoutTwoCompleteKeys = NormalizedKeyLayout::generate(
      keyTypes, columnHasNulls, compareFlags, 26, 9, maxStringLengths);
  ASSERT_TRUE(sortLayoutTwoCompleteKeys.hasNormalizedKeys);
  ASSERT_FALSE(sortLayoutTwoCompleteKeys.hasNonNormalizedKey);
  ASSERT_TRUE(
      sortLayoutTwoCompleteKeys.firstTieBreakKey ==
      sortLayoutTwoCompleteKeys.numNormalizedKeys);
  ASSERT_EQ(sortLayoutTwoCompleteKeys.encodeSizes.size(), 2);
  ASSERT_EQ(sortLayoutTwoCompleteKeys.encodeSizes[0], 10);
  ASSERT_EQ(sortLayoutTwoCompleteKeys.encodeSizes[1], 9);

  // The last key type is VARBINARY, indicating that only partial data is
  // encoded in the prefix.
  std::vector<TypePtr> keyTypes1 = {BIGINT(), VARBINARY()};
  maxStringLengths = {std::nullopt, 9};
  auto sortLayoutTwoKeys = NormalizedKeyLayout::generate(
      keyTypes1, columnHasNulls, compareFlags, 26, 8, maxStringLengths);
  ASSERT_TRUE(sortLayoutTwoKeys.hasNormalizedKeys);
  ASSERT_FALSE(sortLayoutTwoKeys.hasNonNormalizedKey);
  ASSERT_TRUE(
      sortLayoutTwoKeys.firstTieBreakKey < sortLayoutTwoKeys.numNormalizedKeys);
  ASSERT_EQ(sortLayoutTwoKeys.encodeSizes.size(), 2);
  ASSERT_EQ(sortLayoutTwoKeys.encodeSizes[0], 9);
  ASSERT_EQ(sortLayoutTwoKeys.encodeSizes[1], 9);
}

TEST_F(NormalizedKeyLayoutTest, packedLayout) {
  static constexpr CompareFlags kEqualsOnly{
      true, true, true, CompareFlags::NullHandlingMode::kNullAsValue};
  static constexpr CompareFlags kNullIndeterminate{
      true, true, false, CompareFlags::NullHandlingMode::kNullAsIndeterminate};

  struct TestCase {
    std::string name;
    std::vector<TypePtr> types;
    std::vector<bool> columnHasNulls;
    std::vector<CompareFlags> compareFlags;
    uint32_t maxNormalizedKeySize;
    uint32_t maxStringPrefixLength;
    std::vector<std::optional<uint32_t>> maxStringLengths;
    uint32_t expectedNumNormalizedKeys;
    uint32_t expectedNormalizedBufferSize;
    bool expectedHasFooter;
    bool expectedHasNonNormalizedKey;
    uint32_t expectedFirstTieBreakKey;
  };

  const std::vector<TestCase> cases = {
      // 1B null + 40B string + 1B '\0' + 1B footer = 43B -> 48B aligned.
      {"singleVarcharRightSized",
       {VARCHAR()},
       {true},
       {kAsc},
       64,
       16,
       {40},
       1,
       48,
       true,
       true,
       0},
      // (1 + 40 + 1) * 2 + 1 footer = 85B -> 88B aligned.
      {"twoVarcharsRightSized",
       {VARCHAR(), VARCHAR()},
       {true, true},
       {kAsc, kAsc},
       96,
       16,
       {40, 40},
       2,
       88,
       true,
       true,
       0},
      // 56B key cap produces 64B entry (55B payload + 1B footer + 8B row*).
      {"composite56ByteCap",
       {BIGINT(), VARCHAR(), VARCHAR(), BIGINT()},
       {false, true, false, true},
       {kAsc, kAsc, kAsc, kDesc},
       56,
       16,
       {std::nullopt, 40, 40, std::nullopt},
       4,
       56,
       true,
       true,
       0},
      // Non-multiple-of-8 budget (60B) rounds down to 56B (64B entry).
      {"nonAligned60ByteBudget",
       {VARCHAR(), VARCHAR()},
       {false, false},
       {kAsc, kAsc},
       60,
       16,
       {40, 40},
       2,
       56,
       true,
       true,
       0},
      // Unknown maxStringLength falls back to maxStringPrefixLength:
      // 1B null + 36B estimate + 1B '\0' + 1B footer = 39B -> 40B aligned.
      {"unknownMaxStringLength",
       {VARCHAR()},
       {true},
       {kAsc},
       64,
       36,
       {std::nullopt},
       1,
       40,
       true,
       true,
       0},
      // Nullable fixed-width overflow admits both keys with a footer.
      {"nullableFixedWidthOverflow",
       {BIGINT(), BIGINT()},
       {true, false},
       {kAsc, kAsc},
       16,
       16,
       {std::nullopt, std::nullopt},
       2,
       16,
       true,
       true,
       0},
      // Non-null fixed-width keys that fit skip the footer and stop before the
      // third BIGINT.
      {"fixedWidthStaticTieBreak",
       {BIGINT(), BIGINT(), BIGINT()},
       {false, false, true},
       {kAsc, kAsc, kAsc},
       16,
       16,
       {std::nullopt, std::nullopt, std::nullopt},
       2,
       16,
       false,
       true,
       2},
      // All fixed-width keys fitting completely (including BOOLEAN, TINYINT).
      {"allFixedWidthComplete",
       {BOOLEAN(), TINYINT(), BIGINT()},
       {false, true, false},
       {kAsc, kDesc, kAsc},
       16,
       16,
       {std::nullopt, std::nullopt, std::nullopt},
       3,
       16,
       false,
       false,
       3},
      // Non-encodable complex key in the middle stops admission cleanly.
      {"nonEncodableMiddleKey",
       {BIGINT(), ARRAY(BIGINT()), BIGINT()},
       {true, false, true},
       {kAsc, kAsc, kAsc},
       64,
       16,
       {std::nullopt, std::nullopt, std::nullopt},
       1,
       16,
       false,
       true,
       1},
      // Flag rejection: equalsOnly and kNullAsIndeterminate stop admission.
      {"rejectedEqualsOnlyFlag",
       {BIGINT(), BIGINT()},
       {false, false},
       {kAsc, kEqualsOnly},
       64,
       16,
       {std::nullopt, std::nullopt},
       1,
       8,
       false,
       true,
       1},
      {"rejectedNullHandlingFlag",
       {BIGINT()},
       {true},
       {kNullIndeterminate},
       64,
       16,
       {std::nullopt},
       0,
       0,
       false,
       true,
       0},
      // Non-encodable leading key or tiny budget disables normalized keys.
      {"leadingComplexKey",
       {ARRAY(BIGINT())},
       {false},
       {kAsc},
       64,
       16,
       {std::nullopt},
       0,
       0,
       false,
       true,
       0},
      {"tinyBudget",
       {BIGINT()},
       {false},
       {kAsc},
       4,
       16,
       {std::nullopt},
       0,
       0,
       false,
       true,
       0},
  };

  for (const auto& testCase : cases) {
    SCOPED_TRACE(testCase.name);
    const auto layout = NormalizedKeyLayout::generate(
        testCase.types,
        testCase.columnHasNulls,
        testCase.compareFlags,
        testCase.maxNormalizedKeySize,
        testCase.maxStringPrefixLength,
        testCase.maxStringLengths,
        /*packed=*/true);
    EXPECT_TRUE(layout.packed);
    EXPECT_TRUE(layout.keyOffsets.empty());
    EXPECT_TRUE(layout.encodeSizes.empty());
    EXPECT_EQ(layout.numPaddingBytes, 0);
    EXPECT_EQ(layout.numNormalizedKeys, testCase.expectedNumNormalizedKeys);
    EXPECT_EQ(layout.hasNormalizedKeys, testCase.expectedNumNormalizedKeys > 0);
    EXPECT_EQ(
        layout.normalizedBufferSize, testCase.expectedNormalizedBufferSize);
    EXPECT_EQ(
        layout.entrySize,
        testCase.expectedNormalizedBufferSize + sizeof(char*));
    EXPECT_EQ(layout.hasCompleteKeysFooter, testCase.expectedHasFooter);
    EXPECT_EQ(layout.hasNonNormalizedKey, testCase.expectedHasNonNormalizedKey);
    EXPECT_EQ(layout.firstTieBreakKey, testCase.expectedFirstTieBreakKey);
    EXPECT_EQ(
        layout.packedPayloadSize(),
        testCase.expectedNormalizedBufferSize -
            (testCase.expectedHasFooter ? 1u : 0u));
    const std::vector<bool> expectedHasNullByte(
        testCase.columnHasNulls.begin(),
        testCase.columnHasNulls.begin() +
            static_cast<std::ptrdiff_t>(testCase.expectedNumNormalizedKeys));
    EXPECT_EQ(layout.normalizedKeyHasNullByte, expectedHasNullByte);
  }

  // Verify completeKeysAt reads the low byte of the last swapped word, and
  // DCHECKs when hasCompleteKeysFooter is false.
  {
    const auto layout56 = NormalizedKeyLayout::generate(
        {VARCHAR()}, {false}, {kAsc}, 56, 16, {80}, /*packed=*/true);
    alignas(8) uint64_t entry[8]{};
    reinterpret_cast<uint8_t*>(entry)[55] = 1;
    entry[6] = __builtin_bswap64(entry[6]);
    EXPECT_EQ(layout56.completeKeysAt(reinterpret_cast<const char*>(entry)), 1);
#ifndef NDEBUG
    const auto noFooterLayout = NormalizedKeyLayout::generate(
        {BIGINT()}, {false}, {kAsc}, 16, 16, {std::nullopt}, /*packed=*/true);
    VELOX_ASSERT_THROW(
        noFooterLayout.completeKeysAt(reinterpret_cast<const char*>(entry)),
        "Packed layout has no complete-keys footer");
#endif
  }

  // Trailing keys after a string that can never fit on any row are excluded,
  // and >255 encodable keys cap at 255 (uint8_t limit).
  {
    std::vector<TypePtr> types = {VARCHAR()};
    std::vector<bool> hasNulls = {false};
    std::vector<CompareFlags> flags = {kAsc};
    std::vector<std::optional<uint32_t>> maxLens = {20};
    for (int i{0}; i < 10; ++i) {
      types.push_back(BIGINT());
      hasNulls.push_back(false);
      flags.push_back(kAsc);
      maxLens.emplace_back(std::nullopt);
    }
    const auto layout = NormalizedKeyLayout::generate(
        types, hasNulls, flags, 16, 16, maxLens, /*packed=*/true);
    EXPECT_EQ(layout.numNormalizedKeys, 2);
    EXPECT_TRUE(layout.hasCompleteKeysFooter);
    EXPECT_EQ(
        layout.normalizedKeyHasNullByte, (std::vector<bool>{false, false}));

    constexpr uint32_t kNumKeys{300};
    const auto wideLayout = NormalizedKeyLayout::generate(
        std::vector<TypePtr>(kNumKeys, BOOLEAN()),
        std::vector<bool>(kNumKeys, false),
        std::vector<CompareFlags>(kNumKeys, kAsc),
        512,
        16,
        std::vector<std::optional<uint32_t>>(kNumKeys, std::nullopt),
        /*packed=*/true);
    EXPECT_EQ(wideLayout.numNormalizedKeys, 255);
    EXPECT_FALSE(wideLayout.hasCompleteKeysFooter);
    EXPECT_TRUE(wideLayout.hasNonNormalizedKey);
    EXPECT_EQ(wideLayout.firstTieBreakKey, 255);
  }
}

} // namespace
} // namespace facebook::velox::exec::test
