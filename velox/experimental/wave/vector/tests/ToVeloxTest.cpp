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
#include <fmt/format.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/experimental/wave/common/Cuda.h"
#include "velox/experimental/wave/common/StringView.h"
#include "velox/experimental/wave/vector/ToVelox.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::wave {
namespace {

class ToVeloxTest : public testing::Test, public velox::test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  void SetUp() override {
    if (int device; cudaGetDevice(&device) != cudaSuccess) {
      GTEST_SKIP() << "No CUDA detected, skipping GPU test";
    }
    setDevice(getDevice());
    arena_ = std::make_unique<GpuArena>(1 << 26, getAllocator(getDevice()));
  }

  // Returns a WaveVector in unified memory with the rows of 'vector', whose
  // encodings are flat.
  std::unique_ptr<WaveVector> toWave(const VectorPtr& vector) {
    const auto& type = vector->type();
    const auto size = vector->size();
    auto result = WaveVector::create(type, *arena_);
    result->resize(size, vector->mayHaveNulls());
    if (vector->mayHaveNulls()) {
      for (auto i = 0; i < size; ++i) {
        result->nulls()[i] = vector->isNullAt(i) ? kNull : kNotNull;
      }
    }
    std::vector<std::unique_ptr<WaveVector>> children;
    if (auto* row = vector->as<RowVector>()) {
      for (const auto& child : row->children()) {
        children.push_back(toWave(child));
      }
      result->setChildren(std::move(children));
      return result;
    }
    if (type->isArray() || type->isMap()) {
      const auto* base = vector->asUnchecked<ArrayVectorBase>();
      for (auto i = 0; i < size; ++i) {
        result->offsets()[i] = base->offsetAt(i);
        result->sizes()[i] = base->sizeAt(i);
      }
      if (type->isArray()) {
        children.push_back(toWave(vector->as<ArrayVector>()->elements()));
      } else {
        children.push_back(toWave(vector->as<MapVector>()->mapKeys()));
        children.push_back(toWave(vector->as<MapVector>()->mapValues()));
      }
      result->setChildren(std::move(children));
      return result;
    }
    if (type->isBoolean()) {
      for (auto i = 0; i < size; ++i) {
        result->values<uint8_t>()[i] = !vector->isNullAt(i) &&
            vector->asUnchecked<FlatVector<bool>>()->valueAt(i);
      }
      return result;
    }
    if (size == 0) {
      return result;
    }
    memcpy(
        result->values<char>(),
        vector->valuesAsVoid(),
        static_cast<int64_t>(size) *
            waveTypeKindSize(static_cast<WaveTypeKind>(type->kind())));
    if (type->isVarchar()) {
      // The kernels read the bytes from device memory.
      int64_t bytes = 0;
      auto* strings = result->values<StringView>();
      auto isOutOfLine = [&](auto i) {
        return !vector->isNullAt(i) && !strings[i].isInline();
      };
      for (auto i = 0; i < size; ++i) {
        bytes += isOutOfLine(i) ? strings[i].size() : 0;
      }
      auto buffer = arena_->allocate<char>(bytes + 1);
      auto* data = buffer->as<char>();
      for (auto i = 0; i < size; ++i) {
        if (isOutOfLine(i)) {
          memcpy(data, strings[i].data(), strings[i].size());
          strings[i].setData(data);
          data += strings[i].size();
        }
      }
      result->addStringBuffer(std::move(buffer));
    }
    return result;
  }

  // Checks a copy of all rows of 'vector'.
  void testCopy(const VectorPtr& vector) {
    velox::test::assertEqualVectors(vector, toWave(vector)->toVelox(pool()));
  }

  VectorPtr makeStrings(vector_size_t size) {
    return makeFlatVector<std::string>(
        size,
        [](auto row) {
          return row % 3 == 0
              ? fmt::format("s{}", row)
              : fmt::format("a string that is not inline {}", row);
        },
        nullEvery(7));
  }

  // Offsets of 'numRows' arrays of 0 to 4 elements. Sets 'numElements'.
  static std::vector<vector_size_t> makeOffsets(
      vector_size_t numRows,
      vector_size_t& numElements) {
    std::vector<vector_size_t> offsets;
    offsets.reserve(numRows);
    numElements = 0;
    for (auto row = 0; row < numRows; ++row) {
      offsets.push_back(numElements);
      numElements += row % 5;
    }
    return offsets;
  }

  std::unique_ptr<GpuArena> arena_;
};

TEST_F(ToVeloxTest, scalars) {
  for (const auto size : {0, 1, 31, 256, 257, 10'000}) {
    SCOPED_TRACE(size);
    testCopy(makeRowVector({
        makeFlatVector<bool>(size, [](auto row) { return row % 3 == 0; }),
        makeFlatVector<bool>(
            size, [](auto row) { return row % 5 != 0; }, nullEvery(4)),
        makeFlatVector<int8_t>(size, [](auto row) { return row % 128; }),
        makeFlatVector<int16_t>(
            size, [](auto row) { return row; }, nullEvery(3)),
        makeFlatVector<int32_t>(size, [](auto row) { return row * 5; }),
        makeFlatVector<int64_t>(
            size, [](auto row) { return row * 1'000'000'007L; }, nullEvery(2)),
        makeFlatVector<double>(size, [](auto row) { return row * 0.1; }),
        makeFlatVector<int128_t>(
            size,
            [](auto row) { return static_cast<int128_t>(row) << 70; },
            nullEvery(9)),
        makeFlatVector<Timestamp>(
            size, [](auto row) { return Timestamp(row, row * 1'000); }),
        makeAllNullFlatVector<int64_t>(size),
        makeStrings(size),
    }));
  }
}

// Structs with nulls at each level and an empty struct.
TEST_F(ToVeloxTest, structs) {
  constexpr vector_size_t kSize = 1'000;
  VectorPtr nested = makeStrings(kSize);
  for (auto level = 0; level < 5; ++level) {
    nested = makeRowVector(
        {makeFlatVector<int32_t>(kSize, [&](auto row) { return row + level; }),
         nested},
        nullEvery(level + 5));
  }
  testCopy(nested);
  testCopy(makeRowVector(ROW({}), kSize));
}

// More columns than fit in the shared memory of a thread block.
TEST_F(ToVeloxTest, wideStruct) {
  constexpr vector_size_t kSize = 300;
  std::vector<VectorPtr> fields;
  fields.reserve(1'000);
  for (auto i = 0; i < 1'000; ++i) {
    fields.push_back(
        i % 3 == 0
            ? makeStrings(kSize)
            : makeFlatVector<int64_t>(
                  kSize, [&](auto row) { return row * i; }, nullEvery(i + 1)));
  }
  testCopy(makeRowVector(fields));
}

TEST_F(ToVeloxTest, deepNesting) {
  constexpr int32_t kNumLevels = 12;
  std::vector<std::vector<vector_size_t>> offsets(kNumLevels);
  vector_size_t numElements = 20;
  for (auto& levelOffsets : offsets) {
    levelOffsets = makeOffsets(numElements, numElements);
  }
  VectorPtr nested = makeStrings(numElements);
  for (auto level = kNumLevels - 1; level >= 0; --level) {
    std::vector<vector_size_t> nulls;
    for (auto row = 0; row < offsets[level].size(); row += 11) {
      nulls.push_back(row);
    }
    if (level % 2 == 0) {
      nested = makeArrayVector(offsets[level], nested, nulls);
    } else {
      auto keys =
          makeFlatVector<int32_t>(nested->size(), [](auto row) { return row; });
      nested = makeMapVector(offsets[level], keys, nested, nulls);
    }
    nested = makeRowVector({nested}, nullEvery(13));
  }
  testCopy(nested);
}

// Empty arrays, no elements at all and one array with all the elements.
TEST_F(ToVeloxTest, unevenArrays) {
  auto elements = makeFlatVector<int64_t>(
      20'000, [](auto row) { return row; }, nullEvery(6));
  constexpr vector_size_t kSize = 700;
  for (const auto longRow : {0, 300, kSize - 1}) {
    SCOPED_TRACE(longRow);
    std::vector<vector_size_t> offsets(kSize);
    for (auto row = longRow + 1; row < kSize; ++row) {
      offsets[row] = elements->size();
    }
    testCopy(makeArrayVector(offsets, elements));
  }
  testCopy(makeArrayVector(
      std::vector<vector_size_t>(kSize), makeFlatVector<int64_t>({})));
}

// Blocks with different numbers of rows, with and without a wrap.
TEST_F(ToVeloxTest, selection) {
  constexpr int32_t kNumBlocks = 5;
  constexpr vector_size_t kSize = kNumBlocks * kBlockSize - 20;
  vector_size_t numElements;
  const auto offsets = makeOffsets(kSize, numElements);
  const auto vector = makeRowVector(
      {makeFlatVector<int64_t>(kSize, [](auto row) { return row; }),
       makeArrayVector(offsets, makeStrings(numElements))},
      nullEvery(17));
  const auto wave = toWave(vector);
  std::vector<BlockStatus> status(kNumBlocks);
  const std::vector<int32_t> blockRows = {0, 256, 1, 33, 100};
  for (auto i = 0; i < kNumBlocks; ++i) {
    status[i].numRows = blockRows[i];
  }
  for (const bool wrapped : {false, true}) {
    SCOPED_TRACE(wrapped);
    std::vector<std::vector<int32_t>> indices(kNumBlocks);
    std::vector<int32_t*> blocks(kNumBlocks);
    std::vector<vector_size_t> rows;
    for (auto block = 0; block < kNumBlocks; ++block) {
      const bool hasIndices = wrapped && block != 3;
      for (auto i = 0; i < blockRows[block]; ++i) {
        indices[block].push_back(
            hasIndices ? (block * 300 + i * 7) % kSize
                       : block * kBlockSize + i);
        rows.push_back(indices[block].back());
      }
      blocks[block] = hasIndices ? indices[block].data() : nullptr;
    }
    Operand operand{};
    operand.indices = wrapped ? blocks.data() : nullptr;
    velox::test::assertEqualVectors(
        wrapInDictionary(makeIndices(rows), vector),
        wave->toVelox(pool(), kNumBlocks, status.data(), &operand));
  }
}

// The copy does not reference or change the Wave vector.
TEST_F(ToVeloxTest, isCopy) {
  const auto vector = makeRowVector(
      {makeStrings(500),
       makeFlatVector<bool>(
           500, [](auto row) { return row % 2 == 0; }, nullEvery(3))});
  auto wave = toWave(vector);
  const auto numBuffers = arena_->checkBuffers().numBuffers;
  const auto first = wave->toVelox(pool());
  const auto second = wave->toVelox(pool());
  EXPECT_EQ(arena_->checkBuffers().numBuffers, numBuffers);
  wave.reset();
  EXPECT_EQ(arena_->checkBuffers().numBuffers, 0);
  arena_.reset();
  velox::test::assertEqualVectors(vector, first);
  velox::test::assertEqualVectors(vector, second);
}

TEST_F(ToVeloxTest, missingFields) {
  auto wave = WaveVector::create(ROW("a", BIGINT()), *arena_);
  wave->resize(10);
  VELOX_ASSERT_THROW(
      wave->toVelox(pool()),
      "The fields of a Wave struct are not in its vector");
}

} // namespace
} // namespace facebook::velox::wave
