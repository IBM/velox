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

#include <gtest/gtest.h>

#include "velox/exec/sort/NormalizedKeyBuffer.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::exec::test {
namespace {

class NormalizedKeyBufferTest : public testing::Test,
                                public velox::test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  // Returns the layout of one BIGINT key without nulls.
  static NormalizedKeyLayout bigintLayout() {
    return NormalizedKeyLayout::generate(
        {BIGINT()}, {false}, {CompareFlags{}}, 1'024, 12, {std::nullopt});
  }
};

TEST_F(NormalizedKeyBufferTest, allocation) {
  const auto layout = bigintLayout();
  const size_t numRows{1'000};

  const auto usedBytes = pool()->usedBytes();
  const NormalizedKeyBuffer buffer(layout, numRows, pool());

  EXPECT_EQ(
      pool()->usedBytes() - usedBytes,
      NormalizedKeyBuffer::requiredBytes(layout, numRows));
  EXPECT_EQ(buffer.end() - buffer.begin(), numRows * layout.entrySize);
  EXPECT_EQ(buffer.entryAt(numRows), buffer.end());
}

TEST_F(NormalizedKeyBufferTest, empty) {
  const auto layout = bigintLayout();

  const auto usedBytes = pool()->usedBytes();
  const NormalizedKeyBuffer buffer(layout, 0, pool());

  EXPECT_EQ(NormalizedKeyBuffer::requiredBytes(layout, 0), 0);
  EXPECT_EQ(pool()->usedBytes(), usedBytes);
  EXPECT_EQ(buffer.begin(), buffer.end());
}

} // namespace
} // namespace facebook::velox::exec::test
