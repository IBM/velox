/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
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
#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>

#include "velox/connectors/hive/HiveConnector.h"
#include "velox/exec/HashPartitionFunction.h"
#include "velox/experimental/wave/exchange/DevicePartitioner.h"
#include "velox/vector/fuzzer/VectorFuzzer.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::wave {
namespace {

class DevicePartitionerTest : public testing::Test,
                              public velox::test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  void SetUp() override {
    if (int device; cudaGetDevice(&device) != cudaSuccess) {
      GTEST_SKIP() << "No CUDA detected, skipping GPU test";
    }
    arena_ = std::make_unique<GpuArena>(1 << 28, getAllocator(getDevice()));
    stream_ = std::make_unique<Stream>();
  }

  // Random rows of 'type' with nulls, and with zeros, -0, NaN, empty and
  // long strings in the first rows, the values whose hashes have special
  // cases.
  RowVectorPtr makeInput(const RowTypePtr& type, int32_t numRows) {
    VectorFuzzer::Options options;
    options.vectorSize = numRows;
    options.nullRatio = 0.1;
    options.stringLength = 40;
    options.stringVariableLength = true;
    VectorFuzzer fuzzer(options, pool(), 7);
    std::vector<VectorPtr> columns;
    for (const auto& columnType : type->children()) {
      auto column = fuzzer.fuzzFlat(columnType);
      setSpecialValues(*column);
      columns.push_back(std::move(column));
    }
    return makeRowVector(type->names(), columns);
  }

  static void setSpecialValues(BaseVector& column) {
    switch (column.typeKind()) { // NOLINT(clang-diagnostic-switch-enum)
      case TypeKind::REAL: {
        auto* flat = column.asFlatVector<float>();
        flat->set(0, 0.0f);
        flat->set(1, -0.0f);
        flat->set(2, std::numeric_limits<float>::quiet_NaN());
        flat->set(3, -std::numeric_limits<float>::quiet_NaN());
        break;
      }
      case TypeKind::DOUBLE: {
        auto* flat = column.asFlatVector<double>();
        flat->set(0, 0.0);
        flat->set(1, -0.0);
        flat->set(2, std::numeric_limits<double>::quiet_NaN());
        flat->set(3, -std::numeric_limits<double>::quiet_NaN());
        break;
      }
      case TypeKind::VARCHAR: {
        auto* flat = column.asFlatVector<StringView>();
        flat->set(0, StringView(""));
        flat->set(1, StringView("1234567"));
        flat->set(2, StringView("12345678"));
        flat->set(3, StringView("abcdefghijklmnopqrstuvwxyz0123456789-+"));
        break;
      }
      default:
        break;
    }
  }

  // Device copy of 'column', a flat vector of a key type.
  std::unique_ptr<WaveVector> toWave(const VectorPtr& column) {
    const auto numRows = column->size();
    auto result = std::make_unique<WaveVector>(column->type(), *arena_);
    result->resize(numRows, column->mayHaveNulls());
    if (column->mayHaveNulls()) {
      for (auto row = 0; row < numRows; ++row) {
        result->nulls()[row] = column->isNullAt(row) ? kNull : kNotNull;
      }
    }
    if (column->typeKind() == TypeKind::VARCHAR ||
        column->typeKind() == TypeKind::VARBINARY) {
      const auto* strings = column->asFlatVector<StringView>();
      int64_t totalBytes = 1;
      for (auto row = 0; row < numRows; ++row) {
        totalBytes += static_cast<int64_t>(strings->valueAt(row).size());
      }
      auto bytes = arena_->allocateBytes(totalBytes);
      char* next = bytes->as<char>();
      for (auto row = 0; row < numRows; ++row) {
        const auto value = strings->valueAt(row);
        std::memcpy(next, value.data(), value.size());
        result->values<StringView>()[row] =
            StringView(next, static_cast<int32_t>(value.size()));
        next += value.size();
      }
      result->addStringBuffer(std::move(bytes));
    } else if (column->typeKind() == TypeKind::BOOLEAN) {
      // Velox has a bit per row, Wave a byte.
      const auto* flags = column->asFlatVector<bool>();
      for (auto row = 0; row < numRows; ++row) {
        result->values<bool>()[row] = flags->valueAt(row);
      }
    } else {
      const auto width = column->type()->cppSizeInBytes();
      std::memcpy(
          result->values<char>(),
          column->values()->as<char>(),
          width * numRows);
    }
    return result;
  }

  // Partitions of the rows of 'input' computed on the device. Rows at or
  // after 'numActive[b]' in block b are inactive. 'replicated' selects rows
  // for kReplicatedRow, whose number goes to 'numReplicated_'.
  std::vector<int32_t> devicePartitions(
      const core::PartitionFunctionSpec& spec,
      const RowVectorPtr& input,
      int32_t numPartitions,
      const std::vector<int32_t>& numActive = {},
      ReplicatedRows replicated = {}) {
    DevicePartitioner partitioner(
        spec, asRowType(input->type()), numPartitions, *arena_, pool());
    std::vector<std::unique_ptr<WaveVector>> vectors;
    auto operands = arena_->allocate<Operand>(input->childrenSize());
    for (auto i = 0; i < input->childrenSize(); ++i) {
      vectors.push_back(toWave(input->childAt(i)));
      vectors.back()->toOperand(&operands->as<Operand>()[i]);
    }
    WaveBufferPtr status;
    if (!numActive.empty()) {
      status = arena_->allocate<BlockStatus>(numActive.size());
      for (auto i = 0; i < numActive.size(); ++i) {
        status->as<BlockStatus>()[i].numRows = numActive[i];
      }
    }
    auto partitions = arena_->allocate<int32_t>(input->size());
    auto numReplicated = arena_->allocate<int32_t>(1);
    replicated.numRows = numReplicated->as<int32_t>();
    partitioner.partition(
        operands->as<Operand>(),
        input->size(),
        status ? status->as<BlockStatus>() : nullptr,
        replicated,
        partitions->as<int32_t>(),
        nullptr,
        *stream_);
    stream_->wait();
    numReplicated_ = *numReplicated->as<int32_t>();
    const auto* data = partitions->as<int32_t>();
    return std::vector<int32_t>(data, data + input->size());
  }

  static std::vector<int32_t> cpuPartitions(
      const core::PartitionFunctionSpec& spec,
      const RowVectorPtr& input,
      int32_t numPartitions) {
    auto function = spec.create(numPartitions, /*localExchange=*/false);
    std::vector<uint32_t> partitions(input->size());
    if (auto single = function->partition(*input, partitions)) {
      std::fill(partitions.begin(), partitions.end(), *single);
    }
    return std::vector<int32_t>(partitions.begin(), partitions.end());
  }

  static RowTypePtr keyTypes() {
    return ROW({
        {"boolean", BOOLEAN()},
        {"tinyint", TINYINT()},
        {"smallint", SMALLINT()},
        {"integer", INTEGER()},
        {"date", DATE()},
        {"bigint", BIGINT()},
        {"shortDecimal", DECIMAL(10, 2)},
        {"real", REAL()},
        {"double", DOUBLE()},
        {"varchar", VARCHAR()},
        {"varbinary", VARBINARY()},
        {"timestamp", TIMESTAMP()},
    });
  }

  std::unique_ptr<GpuArena> arena_;
  std::unique_ptr<Stream> stream_;
  int32_t numReplicated_{0};
};

// Each key type alone and all together, as one HashPartitionFunction.
TEST_F(DevicePartitionerTest, hashMatchesCpu) {
  auto names = keyTypes()->names();
  auto types = keyTypes()->children();
  names.emplace_back("longDecimal");
  types.push_back(DECIMAL(30, 4));
  const auto type = ROW(std::move(names), std::move(types));
  const auto input = makeInput(type, 1'000);
  for (const int32_t numPartitions : {7, 64}) {
    for (column_index_t channel = 0; channel < type->size(); ++channel) {
      SCOPED_TRACE(fmt::format("{} {}", type->nameOf(channel), numPartitions));
      exec::HashPartitionFunctionSpec spec(type, {channel});
      EXPECT_EQ(
          devicePartitions(spec, input, numPartitions),
          cpuPartitions(spec, input, numPartitions));
    }
    std::vector<column_index_t> allChannels(type->size());
    std::iota(allChannels.begin(), allChannels.end(), 0);
    exec::HashPartitionFunctionSpec spec(type, allChannels);
    EXPECT_EQ(
        devicePartitions(spec, input, numPartitions),
        cpuPartitions(spec, input, numPartitions));
  }
}

// String hashes use a table in the constant memory of each device.
TEST_F(DevicePartitionerTest, stringHashOnSecondDevice) {
  int numDevices = 0;
  ASSERT_EQ(cudaGetDeviceCount(&numDevices), cudaSuccess);
  if (numDevices < 2) {
    GTEST_SKIP() << "Needs 2 GPUs";
  }
  const auto type = ROW("varchar", VARCHAR());
  const auto input = makeInput(type, 1'000);
  exec::HashPartitionFunctionSpec spec(type, {0});
  const auto expected = cpuPartitions(spec, input, 64);
  EXPECT_EQ(devicePartitions(spec, input, 64), expected);

  auto* const firstDevice = currentDevice();
  setDevice(getDevice(1));
  arena_ = std::make_unique<GpuArena>(1 << 28, getAllocator(getDevice(1)));
  stream_ = std::make_unique<Stream>();
  EXPECT_EQ(devicePartitions(spec, input, 64), expected);
  stream_.reset();
  arena_.reset();
  setDevice(firstDevice);
}

TEST_F(DevicePartitionerTest, hiveBucketMatchesCpu) {
  const auto type = keyTypes();
  const auto input = makeInput(type, 1'000);
  constexpr int32_t kNumBuckets = 32;
  for (column_index_t channel = 0; channel < type->size(); ++channel) {
    SCOPED_TRACE(type->nameOf(channel));
    connector::hive::HivePartitionFunctionSpec spec(kNumBuckets, {channel}, {});
    EXPECT_EQ(
        devicePartitions(spec, input, kNumBuckets),
        cpuPartitions(spec, input, kNumBuckets));
  }
  std::vector<column_index_t> allChannels(type->size());
  std::iota(allChannels.begin(), allChannels.end(), 0);
  {
    // Buckets mapped round robin to fewer partitions.
    connector::hive::HivePartitionFunctionSpec spec(
        kNumBuckets, allChannels, {});
    EXPECT_EQ(devicePartitions(spec, input, 5), cpuPartitions(spec, input, 5));
  }
  {
    std::vector<int> bucketToPartition(kNumBuckets);
    for (auto i = 0; i < kNumBuckets; ++i) {
      bucketToPartition[i] = (i * 7) % 3;
    }
    connector::hive::HivePartitionFunctionSpec spec(
        kNumBuckets, bucketToPartition, allChannels, {});
    EXPECT_EQ(devicePartitions(spec, input, 3), cpuPartitions(spec, input, 3));
  }
}

TEST_F(DevicePartitionerTest, constantKeys) {
  const auto type = ROW({{"a", BIGINT()}, {"b", VARCHAR()}});
  const auto input = makeInput(type, 500);
  const std::vector<column_index_t> channels{
      0, kConstantChannel, 1, kConstantChannel};
  const std::vector<VectorPtr> constants{
      makeConstant<StringView>("a constant longer than inline", 1),
      makeNullConstant(TypeKind::INTEGER, 1)};
  {
    exec::HashPartitionFunctionSpec spec(type, channels, constants);
    EXPECT_EQ(devicePartitions(spec, input, 9), cpuPartitions(spec, input, 9));
  }
  {
    connector::hive::HivePartitionFunctionSpec spec(16, channels, constants);
    EXPECT_EQ(
        devicePartitions(spec, input, 16), cpuPartitions(spec, input, 16));
  }
}

// Rows past the active rows of their block get -1.
TEST_F(DevicePartitionerTest, inactiveRows) {
  const auto type = ROW({{"a", BIGINT()}});
  const auto input = makeInput(type, 3 * kBlockSize);
  exec::HashPartitionFunctionSpec spec(type, {0});
  const std::vector<int32_t> numActive{kBlockSize, 10, 0};
  auto expected = cpuPartitions(spec, input, 11);
  for (auto row = kBlockSize + 10; row < expected.size(); ++row) {
    expected[row] = -1;
  }
  EXPECT_EQ(devicePartitions(spec, input, 11, numActive), expected);
}

// With replicateNullsAndAny, rows with a null key column and the first active
// row go to every partition. Constant keys are not checked, as on the CPU.
TEST_F(DevicePartitionerTest, replicatedRows) {
  const auto type = ROW({{"a", BIGINT()}, {"b", VARCHAR()}});
  const auto input = makeInput(type, 3 * kBlockSize);
  exec::HashPartitionFunctionSpec spec(
      type, {0, kConstantChannel}, {makeNullConstant(TypeKind::INTEGER, 1)});
  const auto& keys = input->childAt(0);
  const auto expectedPartitions = [&](const std::vector<int32_t>& numActive) {
    auto expected = cpuPartitions(spec, input, 5);
    for (auto row = 0; row < expected.size(); ++row) {
      if (keys->isNullAt(row)) {
        expected[row] = kReplicatedRow;
      }
    }
    if (numActive.empty()) {
      expected[0] = kReplicatedRow;
      return expected;
    }
    bool sawActive = false;
    for (auto row = 0; row < expected.size(); ++row) {
      if (row % kBlockSize >= numActive[row / kBlockSize]) {
        expected[row] = -1;
      } else if (!sawActive) {
        expected[row] = kReplicatedRow;
        sawActive = true;
      }
    }
    return expected;
  };
  const ReplicatedRows replicated{.nullKeys = true, .firstRow = true};
  for (const auto& numActive :
       {std::vector<int32_t>{}, std::vector<int32_t>{0, 10, kBlockSize}}) {
    SCOPED_TRACE(numActive.size());
    const auto expected = expectedPartitions(numActive);
    EXPECT_EQ(
        devicePartitions(spec, input, 5, numActive, replicated), expected);
    EXPECT_EQ(
        numReplicated_,
        std::count(expected.begin(), expected.end(), kReplicatedRow));
  }

  // Without replication, null keys hash as on the CPU.
  EXPECT_EQ(devicePartitions(spec, input, 5), cpuPartitions(spec, input, 5));
  EXPECT_EQ(numReplicated_, 0);
}

TEST_F(DevicePartitionerTest, unsupported) {
  const auto type = ROW({{"a", ARRAY(BIGINT())}, {"b", DECIMAL(30, 2)}});
  EXPECT_FALSE(
      DevicePartitioner::isSupported(
          exec::HashPartitionFunctionSpec(type, {0}), type, 4));
  EXPECT_TRUE(
      DevicePartitioner::isSupported(
          exec::HashPartitionFunctionSpec(type, {1}), type, 4));
  // Hive bucketing has no hash for HUGEINT.
  EXPECT_FALSE(
      DevicePartitioner::isSupported(
          connector::hive::HivePartitionFunctionSpec(4, {1}, {}), type, 4));
  // Constant keys have the same types as the others.
  const auto isConstantSupported = [&](const VectorPtr& constant, bool isHive) {
    const std::vector<column_index_t> channels{kConstantChannel};
    const std::vector<VectorPtr> constants{constant};
    return isHive
        ? DevicePartitioner::isSupported(
              connector::hive::HivePartitionFunctionSpec(
                  4, channels, constants),
              type,
              4)
        : DevicePartitioner::isSupported(
              exec::HashPartitionFunctionSpec(type, channels, constants),
              type,
              4);
  };
  const auto array =
      BaseVector::wrapInConstant(1, 0, makeArrayVector<int64_t>({{1, 2}}));
  const auto decimal = makeConstant<int128_t>(1, 1, DECIMAL(30, 2));
  for (const bool isHive : {false, true}) {
    SCOPED_TRACE(isHive ? "hive" : "hash");
    EXPECT_FALSE(isConstantSupported(array, isHive));
    EXPECT_EQ(isConstantSupported(decimal, isHive), !isHive);
    EXPECT_TRUE(
        isConstantSupported(makeNullConstant(TypeKind::INTEGER, 1), isHive));
  }
  // One partition needs no keys.
  EXPECT_TRUE(
      DevicePartitioner::isSupported(
          exec::HashPartitionFunctionSpec(type, {0}), type, 1));
}

} // namespace
} // namespace facebook::velox::wave
