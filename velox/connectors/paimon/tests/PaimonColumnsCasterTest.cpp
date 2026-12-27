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
#include "velox/connectors/paimon/PaimonColumnsCaster.h"

#include <gtest/gtest.h>

#include "velox/type/Filter.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::connector::paimon {
namespace {

class PaimonColumnsCasterTest : public testing::Test,
                                public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  // Returns the ScanSpec of a scan that reads all of 'columns'.
  static std::shared_ptr<common::ScanSpec> readAll(const RowTypePtr& columns) {
    auto scanSpec = std::make_shared<common::ScanSpec>("<root>");
    scanSpec->addAllChildFields(*columns);
    return scanSpec;
  }

  // Returns a batch that a file of BIGINT columns 'a' and 'b' reads, where the
  // table has changed 'b' to INTEGER.
  RowVectorPtr makeFileBatch() {
    return makeRowVector(
        {"a", "b"},
        {makeFlatVector<int64_t>({1, 2, 3}),
         makeFlatVector<int64_t>({4, 4'294'967'297, 6})});
  }

  static std::vector<PaimonSchemaEvolution::CastColumn> castB() {
    return {{.name = "b", .tableType = INTEGER(), .readType = BIGINT()}};
  }
};

TEST_F(PaimonColumnsCasterTest, castsColumns) {
  const auto outputType = ROW({{"a", BIGINT()}, {"b", INTEGER()}});
  const auto scanSpec = readAll(outputType);
  const PaimonColumnsCaster caster(castB(), *scanSpec, outputType);
  const auto fileType = ROW({{"a", BIGINT()}, {"b", BIGINT()}});
  EXPECT_EQ(*caster.readType(outputType), *fileType);
  EXPECT_EQ(*caster.inputType(), *fileType);

  // BIGINT narrows to INTEGER as Paimon Java casts it, to the low 32 bits.
  test::assertEqualVectors(
      makeRowVector(
          {"a", "b"},
          {makeFlatVector<int64_t>({1, 2, 3}),
           makeFlatVector<int32_t>({4, 1, 6})}),
      caster.cast(*makeFileBatch(), pool()));
}

TEST_F(PaimonColumnsCasterTest, filtersCastValues) {
  const auto outputType = ROW({{"a", BIGINT()}, {"b", INTEGER()}});
  const auto scanSpec = readAll(outputType);
  auto* b = scanSpec->childByName("b");
  b->setFilter(
      std::make_shared<common::BigintRange>(0, 4, /*nullAllowed=*/false));
  {
    const PaimonColumnsCaster caster(castB(), *scanSpec, outputType);
    // The readers do not test the filter while the file is read.
    EXPECT_EQ(b->filter(), nullptr);

    // The filter tests the cast values: 4'294'967'297 casts to 1, which
    // passes.
    test::assertEqualVectors(
        makeRowVector(
            {"a", "b"},
            {makeFlatVector<int64_t>({1, 2}), makeFlatVector<int32_t>({4, 1})}),
        caster.cast(*makeFileBatch(), pool()));
  }
  // The next file of the scan reads with the filter again.
  EXPECT_NE(b->filter(), nullptr);
}

TEST_F(PaimonColumnsCasterTest, filterOnlyColumn) {
  const auto scanSpec = readAll(ROW({{"a", BIGINT()}, {"b", INTEGER()}}));
  auto* b = scanSpec->childByName("b");
  b->setProjectOut(false);
  b->setChannel(5);
  b->setFilter(
      std::make_shared<common::BigintRange>(0, 4, /*nullAllowed=*/false));
  const auto outputType = ROW("a", BIGINT());
  {
    const PaimonColumnsCaster caster(castB(), *scanSpec, outputType);
    // The row reader returns 'b' after the output columns.
    EXPECT_TRUE(b->projectOut());
    EXPECT_EQ(b->channel(), 1);
    EXPECT_EQ(*caster.inputType(), *ROW({{"a", BIGINT()}, {"b", BIGINT()}}));

    test::assertEqualVectors(
        makeRowVector({"a"}, {makeFlatVector<int64_t>({1, 2})}),
        caster.cast(*makeFileBatch(), pool()));
  }
  EXPECT_FALSE(b->projectOut());
  EXPECT_EQ(b->channel(), 5);
  EXPECT_NE(b->filter(), nullptr);
}

} // namespace
} // namespace facebook::velox::connector::paimon
