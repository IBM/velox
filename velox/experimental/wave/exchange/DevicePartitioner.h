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

#pragma once

#include "velox/core/PlanNode.h"
#include "velox/experimental/wave/common/GpuArena.h"
#include "velox/experimental/wave/exchange/PartitionHash.h"
#include "velox/experimental/wave/vector/WaveVector.h"

namespace facebook::velox::wave {

/// Rows of a batch that go to every partition, for a PartitionedOutputNode
/// with replicateNullsAndAny.
struct ReplicatedRows {
  /// Rows with a null in a key column that is not a constant.
  bool nullKeys{false};
  /// The first active row.
  bool firstRow{false};
  /// Device accessible. Receives the number of replicated rows. Required if
  /// 'nullKeys' or 'firstRow' is set.
  int32_t* numRows{nullptr};
};

/// Computes on the device the partition of each row of Wave batches for the
/// partition function of a PartitionedOutputNode, with the results of the
/// CPU function: HashPartitionFunctionSpec, HivePartitionFunctionSpec and
/// GatherPartitionFunctionSpec, or any function with a single partition.
class DevicePartitioner {
 public:
  /// Throws if 'spec' or the type of a key is not supported, see
  /// isSupported(). 'pool' is for the constant keys of 'spec'.
  DevicePartitioner(
      const core::PartitionFunctionSpec& spec,
      const RowTypePtr& inputType,
      int32_t numPartitions,
      GpuArena& arena,
      memory::MemoryPool* pool);

  /// Returns true if the partitions of 'spec' for rows of 'inputType' can be
  /// computed on the device.
  static bool isSupported(
      const core::PartitionFunctionSpec& spec,
      const RowTypePtr& inputType,
      int32_t numPartitions);

  /// Enqueues on 'stream' the computation of the partition of each row of a
  /// batch of 'numRows' rows. 'columns' has one operand per column of the
  /// input type, in device accessible memory. 'status', if not nullptr, gives
  /// the active rows of each block, see PartitionHashParams. Sets the
  /// partition of inactive rows to -1 and of rows that 'replicated' selects
  /// to kReplicatedRow. 'hashes', if not nullptr, receives the hash of each
  /// active row.
  void partition(
      const Operand* columns,
      int32_t numRows,
      const BlockStatus* status,
      const ReplicatedRows& replicated,
      int32_t* partitions,
      uint64_t* hashes,
      Stream& stream);

  int32_t numPartitions() const {
    return numPartitions_;
  }

 private:
  // A key of the spec: a channel of the input or a constant.
  struct Key {
    PartitionKeyKind kind;
    // Input channel, if not a constant.
    column_index_t channel;
    // One row with the value of a constant key, nullptr for a channel.
    std::unique_ptr<WaveVector> constant;
    // Operand of 'constant'.
    WaveBufferPtr constantOperand;
  };

  void addConstantKey(const VectorPtr& value);

  const int32_t numPartitions_;
  GpuArena& arena_;
  PartitionKind kind_{PartitionKind::kSingle};
  std::vector<Key> keys_;
  int32_t numBuckets_{0};
  // Device copy of the bucket to partition map for kHiveBucket.
  WaveBufferPtr bucketToPartition_;
};

} // namespace facebook::velox::wave
