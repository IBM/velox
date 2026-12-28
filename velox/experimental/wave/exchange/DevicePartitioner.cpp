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

#include "velox/experimental/wave/exchange/DevicePartitioner.h"

#include <algorithm>
#include <cstring>

#include "velox/core/Expressions.h"
#include "velox/vector/ConstantVector.h"

namespace facebook::velox::wave {

namespace {

constexpr std::string_view kHashSpec{"HashPartitionFunctionSpec"};
constexpr std::string_view kHiveSpec{"HivePartitionFunctionSpec"};
constexpr std::string_view kGatherSpec{"GatherPartitionFunctionSpec"};

std::optional<PartitionKeyKind> keyKind(const TypePtr& type) {
  switch (type->kind()) { // NOLINT(clang-diagnostic-switch-enum)
    case TypeKind::BOOLEAN:
      return PartitionKeyKind::kBoolean;
    case TypeKind::TINYINT:
      return PartitionKeyKind::kTinyint;
    case TypeKind::SMALLINT:
      return PartitionKeyKind::kSmallint;
    case TypeKind::INTEGER:
      return PartitionKeyKind::kInteger;
    case TypeKind::BIGINT:
      return PartitionKeyKind::kBigint;
    case TypeKind::HUGEINT:
      return PartitionKeyKind::kHugeint;
    case TypeKind::REAL:
      return PartitionKeyKind::kReal;
    case TypeKind::DOUBLE:
      return PartitionKeyKind::kDouble;
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY:
      return PartitionKeyKind::kVarchar;
    case TypeKind::TIMESTAMP:
      return PartitionKeyKind::kTimestamp;
    default:
      return std::nullopt;
  }
}

// The name, key channels and constants of a partition function spec, read
// from its serialized form, which has every field of the supported specs.
struct SpecFields {
  std::string name;
  std::vector<column_index_t> channels;
  // The types of the constants and, if read with a memory pool, their values.
  std::vector<TypePtr> constantTypes;
  std::vector<VectorPtr> constants;
  int32_t numBuckets{0};
  std::vector<int32_t> bucketToPartition;
};

SpecFields specFields(
    const core::PartitionFunctionSpec& spec,
    memory::MemoryPool* pool) {
  const auto serialized = spec.serialize();
  SpecFields fields;
  fields.name = serialized["name"].asString();
  if (fields.name == kGatherSpec) {
    return fields;
  }
  const char* channelsKey = fields.name == kHiveSpec ? "keys" : "keyChannels";
  if (fields.name != kHashSpec && fields.name != kHiveSpec) {
    return fields;
  }
  fields.channels = ISerializable::deserialize<std::vector<column_index_t>>(
      serialized[channelsKey], pool);
  if (!serialized["constants"].empty()) {
    // A spec made in this process has not needed the deserializers.
    [[maybe_unused]] static const bool registered = [] {
      Type::registerSerDe();
      core::ITypedExpr::registerSerDe();
      return true;
    }();
    for (const auto& constant : serialized["constants"]) {
      fields.constantTypes.push_back(
          ISerializable::deserialize<Type>(constant["type"]));
    }
    if (pool != nullptr) {
      const auto constants =
          ISerializable::deserialize<std::vector<core::ConstantTypedExpr>>(
              serialized["constants"], pool);
      for (const auto& constant : constants) {
        fields.constants.push_back(constant->toConstantVector(pool));
      }
    }
  }
  if (fields.name == kHiveSpec) {
    fields.numBuckets = static_cast<int32_t>(serialized["numBuckets"].asInt());
    fields.bucketToPartition = ISerializable::deserialize<std::vector<int32_t>>(
        serialized["bucketToPartition"], pool);
  }
  return fields;
}

} // namespace

bool DevicePartitioner::isSupported(
    const core::PartitionFunctionSpec& spec,
    const RowTypePtr& inputType,
    int32_t numPartitions) {
  if (numPartitions == 1) {
    return true;
  }
  const auto fields = specFields(spec, nullptr);
  if (fields.name != kHashSpec && fields.name != kHiveSpec) {
    return fields.name == kGatherSpec;
  }
  const auto isKeySupported = [&](const TypePtr& type) {
    const auto kind = keyKind(type);
    return kind.has_value() &&
        (fields.name != kHiveSpec || *kind != PartitionKeyKind::kHugeint);
  };
  for (const auto channel : fields.channels) {
    if (channel != kConstantChannel &&
        !isKeySupported(inputType->childAt(channel))) {
      return false;
    }
  }
  return std::all_of(
      fields.constantTypes.begin(), fields.constantTypes.end(), isKeySupported);
}

DevicePartitioner::DevicePartitioner(
    const core::PartitionFunctionSpec& spec,
    const RowTypePtr& inputType,
    int32_t numPartitions,
    GpuArena& arena,
    memory::MemoryPool* pool)
    : numPartitions_(numPartitions), arena_(arena) {
  VELOX_CHECK(
      isSupported(spec, inputType, numPartitions),
      "Partition function not supported on the device: {}",
      spec.toString());
  if (numPartitions == 1) {
    return;
  }
  auto fields = specFields(spec, pool);
  if (fields.name == kGatherSpec) {
    return;
  }
  kind_ = fields.name == kHashSpec ? PartitionKind::kHash
                                   : PartitionKind::kHiveBucket;
  size_t constantIndex = 0;
  for (const auto channel : fields.channels) {
    if (channel == kConstantChannel) {
      VELOX_CHECK_LT(constantIndex, fields.constants.size());
      addConstantKey(fields.constants[constantIndex++]);
      continue;
    }
    keys_.push_back(
        Key{*keyKind(inputType->childAt(channel)), channel, nullptr, nullptr});
  }
  if (kind_ == PartitionKind::kHiveBucket) {
    numBuckets_ = fields.numBuckets;
    VELOX_CHECK_GT(numBuckets_, 0);
    auto& map = fields.bucketToPartition;
    if (map.empty()) {
      // HivePartitionFunctionSpec::create() without a map and outside of a
      // local exchange.
      for (int32_t bucket = 0; bucket < numBuckets_; ++bucket) {
        map.push_back(bucket % numPartitions);
      }
    }
    VELOX_CHECK_EQ(map.size(), numBuckets_);
    bucketToPartition_ = arena_.allocate<int32_t>(numBuckets_);
    std::memcpy(
        bucketToPartition_->as<int32_t>(),
        map.data(),
        sizeof(int32_t) * numBuckets_);
  }
}

void DevicePartitioner::addConstantKey(const VectorPtr& value) {
  const auto kind = keyKind(value->type());
  VELOX_CHECK(
      kind.has_value(),
      "Constant partition key type not supported on the device: {}",
      value->type()->toString());
  auto vector = WaveVector::createFromValue(*value, 0, arena_);
  auto operand = arena_.allocate<Operand>(1);
  vector->toOperand(operand->as<Operand>());
  keys_.push_back(
      Key{*kind, kConstantChannel, std::move(vector), std::move(operand)});
}

void DevicePartitioner::partition(
    const Operand* columns,
    int32_t numRows,
    const BlockStatus* status,
    const ReplicatedRows& replicated,
    int32_t* partitions,
    uint64_t* hashes,
    Stream& stream) {
  if (replicated.nullKeys || replicated.firstRow) {
    VELOX_CHECK_NOT_NULL(replicated.numRows);
  }
  // Per call: the column operands change with the batch.
  auto keys = arena_.allocate<PartitionKey>(std::max<size_t>(keys_.size(), 1));
  auto* deviceKeys = keys->as<PartitionKey>();
  for (size_t i = 0; i < keys_.size(); ++i) {
    const auto& key = keys_[i];
    deviceKeys[i].kind = key.kind;
    deviceKeys[i].isConstant = key.constant != nullptr;
    deviceKeys[i].column = key.constant != nullptr
        ? key.constantOperand->as<Operand>()
        : &columns[key.channel];
  }
  PartitionHashParams params{};
  params.kind = kind_;
  params.numKeys = static_cast<int32_t>(keys_.size());
  params.keys = deviceKeys;
  params.numRows = numRows;
  params.numPartitions = numPartitions_;
  params.status = status;
  params.numBuckets = numBuckets_;
  params.bucketToPartition = bucketToPartition_ != nullptr
      ? bucketToPartition_->as<int32_t>()
      : nullptr;
  params.destinations = partitions;
  params.hashes = hashes;
  params.replicateNullKeys = replicated.nullKeys;
  params.replicateFirstRow = replicated.firstRow;
  params.numReplicated = replicated.numRows;
  if (replicated.numRows != nullptr) {
    stream.memset(replicated.numRows, 0, sizeof(int32_t));
  }
  launchPartitionHash(params, stream);
  // The keys must live until the kernel ran.
  stream.addCallback([keys = std::move(keys)]() {});
}

} // namespace facebook::velox::wave
