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
#include "velox/connectors/paimon/PaimonBloomFilterIndex.h"

#include <folly/String.h>
#include <gtest/gtest.h>

#include <bit>
#include <memory>
#include <numeric>
#include <string>
#include <vector>

#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::connector::paimon {
namespace {

using FileIndex = PaimonInsertTableHandle::WriteOptions::FileIndex;

// The expected bytes are those of Paimon Java 1.4.1's BloomFilterFileIndex of
// the same values, sized for 5 items at fpp 0.1: 24 bits and 3 hash functions.
class PaimonBloomFilterIndexTest : public testing::Test,
                                   public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  // Returns a bloom filter of values of 'type', of Paimon precision
  // 'timestampPrecision' for TIMESTAMP values, sized for 5 items at fpp 0.1.
  std::unique_ptr<PaimonBloomFilterIndex> makeIndex(
      const TypePtr& type,
      int32_t timestampPrecision) {
    return std::make_unique<PaimonBloomFilterIndex>(
        FileIndex{
            .kind = FileIndex::Kind::kBloomFilter,
            .bloomFilterItems = 5,
            .bloomFilterFpp = 0.1},
        *type,
        timestampPrecision,
        pool());
  }

  // Adds 'rows' of 'values' to 'index'.
  static void add(
      PaimonColumnIndex& index,
      const VectorPtr& values,
      const std::vector<vector_size_t>& rows) {
    const DecodedVector decoded(*values);
    index.add(decoded, rows);
  }

  // Adds the rows of 'values' to 'index', and returns the index in hex.
  static std::string serialize(
      PaimonColumnIndex& index,
      const VectorPtr& values) {
    std::vector<vector_size_t> rows(values->size());
    std::iota(rows.begin(), rows.end(), 0);
    add(index, values, rows);
    return folly::hexlify(index.serialize());
  }
};

TEST_F(PaimonBloomFilterIndexTest, javaBytes) {
  struct TestParam {
    std::string testName;
    VectorPtr values;
    int32_t timestampPrecision;
    std::string expected;

    std::string debugString() const {
      return testName;
    }
  };
  // A NaN with other bits than Java's canonical NaN.
  const auto nan = std::bit_cast<double>(uint64_t{0x7ff8'0000'0000'0001});
  const std::vector<Timestamp> timestamps{
      Timestamp(1'704'067'200, 123'456'789), Timestamp(-1, 0)};
  const std::vector<TestParam> testSettings{
      {"integers",
       makeNullableFlatVector<int32_t>({0, 1, std::nullopt, 42}),
       0,
       "00000003814281"},
      {"strings", makeFlatVector<std::string>({"a", "b"}), 0, "00000003782200"},
      // Java hashes the bytes of a binary as it hashes those of a string.
      {"binaries",
       makeFlatVector<std::string>({"a", "b"}, VARBINARY()),
       0,
       "00000003782200"},
      {"floats", makeFlatVector<float>({-1.5f, 2.0f}), 0, "00000003441108"},
      // Java hashes the bits of its canonical NaN for each NaN.
      {"doubles",
       makeFlatVector<double>({1.5, nan, -0.0}),
       0,
       "000000038d3062"},
      // Java hashes the milliseconds of a timestamp of precision up to 3, and
      // its microseconds above.
      {"milliseconds",
       makeFlatVector<Timestamp>(timestamps),
       3,
       "00000003028125"},
      {"microseconds",
       makeFlatVector<Timestamp>(timestamps),
       6,
       "00000003404700"},
      {"no values",
       makeFlatVector<int32_t>(std::vector<int32_t>{}),
       0,
       "00000003000000"},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    auto index =
        makeIndex(testData.values->type(), testData.timestampPrecision);
    EXPECT_EQ(serialize(*index, testData.values), testData.expected);
  }
}

TEST_F(PaimonBloomFilterIndexTest, batches) {
  // Rows added in several calls, with a null of kNullRow, make the filter of
  // the rows added at once: 0, 1, null, 42.
  auto index = makeIndex(INTEGER(), /*timestampPrecision=*/0);
  add(*index, makeFlatVector<int32_t>({0, 1}), {0, 1});
  add(*index, makeFlatVector<int32_t>(std::vector<int32_t>{}), {});
  add(*index, makeFlatVector<int32_t>({42}), {PaimonColumnIndex::kNullRow, 0});
  EXPECT_EQ(folly::hexlify(index->serialize()), "00000003814281");
}

} // namespace
} // namespace facebook::velox::connector::paimon
