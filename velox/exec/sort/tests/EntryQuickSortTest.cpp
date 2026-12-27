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

#include <cstring>
#include <string>

#include <folly/Random.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include "velox/exec/sort/EntryQuickSort.h"
#include "velox/exec/sort/tests/utils/EncoderTestUtils.h"
#include "velox/vector/tests/VectorTestUtils.h"

namespace facebook::velox::exec::test {

class EntryQuickSortTest : public testing::Test,
                           public velox::test::VectorTestBase {
 public:
  void testQuickSort(size_t size) {
    // Data1 will be sorted by quickSort.
    std::vector<int64_t> data1(size);
    std::generate(
        data1.begin(), data1.end(), [&]() { return folly::Random::rand64(); });

    // Data2 will be sorted by std::sort.
    std::vector<int64_t> data2 = data1;

    // Sort data1 with quick-sort.
    {
      char* start = (char*)data1.data();
      char* end = start + sizeof(int64_t) * data1.size();
      uint32_t entrySize = sizeof(int64_t);
      auto swapBuffer = AlignedBuffer::allocate<char>(entrySize, pool());
      EntryQuickSort quickSort(entrySize, swapBuffer->asMutable<char>());
      encodeInPlace(data1);
      quickSort.quickSort(
          start, end, [&](char* a, char* b) { return memcmp(a, b, 8); });
    }

    // Sort data2 with std::sort.
    std::sort(data2.begin(), data2.end());
    decodeInPlace(data1);
    ASSERT_EQ(data1, data2);
  }

  // Sorts 'numEntries' random entries of 'kEntrySize' bytes with the size
  // known at compile time and at run time. Checks that both orders match
  // std::sort.
  template <uint32_t kEntrySize>
  void testCompileTimeEntrySize(size_t numEntries) {
    // Each word of an entry takes one of 4 values, so that entries often tie on
    // their first words.
    std::vector<char> entries(numEntries * kEntrySize);
    for (size_t i = 0; i < entries.size(); i += sizeof(uint64_t)) {
      const uint64_t word = folly::Random::rand32() % 4;
      std::memcpy(entries.data() + i, &word, sizeof(word));
    }
    std::vector<std::string> expected;
    expected.reserve(numEntries);
    for (size_t i = 0; i < numEntries; ++i) {
      expected.emplace_back(entries.data() + i * kEntrySize, kEntrySize);
    }
    std::sort(expected.begin(), expected.end());

    // Sort a copy with each size and compare it with std::sort.
    const auto swapBuffer = AlignedBuffer::allocate<char>(kEntrySize, pool());
    const auto compare = [](char* left, char* right) {
      return std::memcmp(left, right, kEntrySize);
    };
    auto fixed = entries;
    BasicEntryQuickSort<kEntrySize>(kEntrySize, nullptr)
        .quickSort(fixed.data(), fixed.data() + fixed.size(), compare);
    auto runTime = entries;
    EntryQuickSort(kEntrySize, swapBuffer->asMutable<char>())
        .quickSort(runTime.data(), runTime.data() + runTime.size(), compare);
    for (size_t i = 0; i < numEntries; ++i) {
      ASSERT_EQ(
          std::string(fixed.data() + i * kEntrySize, kEntrySize), expected[i])
          << i;
      ASSERT_EQ(
          std::string(runTime.data() + i * kEntrySize, kEntrySize), expected[i])
          << i;
    }
  }

 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }
};

TEST_F(EntryQuickSortTest, quickSort) {
  testQuickSort(EntryQuickSort::kSmallSort - 1);
  testQuickSort(EntryQuickSort::kSmallSort);
  testQuickSort(EntryQuickSort::kSmallSort + 1);
  testQuickSort(EntryQuickSort::kMediumSort);
  // Any number bigger than kMediumSort is sufficient for testing.
  testQuickSort(EntryQuickSort::kMediumSort + 1000);
}

TEST_F(EntryQuickSortTest, compileTimeEntrySize) {
  for (const size_t numEntries :
       {size_t{1},
        size_t{EntryQuickSort::kSmallSort - 1},
        size_t{EntryQuickSort::kMediumSort + 1000}}) {
    SCOPED_TRACE(numEntries);
    testCompileTimeEntrySize<16>(numEntries);
    testCompileTimeEntrySize<40>(numEntries);
    testCompileTimeEntrySize<64>(numEntries);
  }
}

TEST_F(EntryQuickSortTest, testingMedian3) {
  // Generate 3 elements randomly as input data.
  std::vector<int64_t> data1(3);
  std::generate(
      data1.begin(), data1.end(), [&]() { return folly::Random::rand64(); });
  std::vector<int64_t> data2(data1);
  encodeInPlace(data1);

  size_t entrySize = sizeof(int64_t);
  auto ptr1 = (char*)data1.data();
  auto ptr2 = ptr1 + entrySize;
  auto ptr3 = ptr2 + entrySize;
  auto medianPtr = EntryQuickSort::testingMedian3(
      ptr1, ptr2, ptr3, entrySize, [&](char* a, char* b) {
        return memcmp(a, b, entrySize);
      });
  decodeInPlace(data1);
  auto median = *(reinterpret_cast<int64_t*>(medianPtr));
  // Sort the input vector data, the middle element must be equal to the
  // median we calculated.
  std::sort(data2.begin(), data2.end());
  ASSERT_EQ(median, data2[1]);
}

} // namespace facebook::velox::exec::test
