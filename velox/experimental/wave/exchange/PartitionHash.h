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

#include <stdint.h>

#include "velox/experimental/wave/vector/Operand.h"

/// Destinations of rows of a shuffle, computed on the device with the same
/// functions as Velox on the CPU, so that a GPU producer sends each row where
/// a CPU producer would and writes buckets that match existing bucketed
/// tables.
namespace facebook::velox::wave {

class Stream;

/// How the destination of a row is computed.
enum class PartitionKind : int32_t {
  /// Velox's HashPartitionFunction: VectorHasher hash of each key, combined
  /// with bits::hashMix, modulo the number of partitions.
  kHash = 0,
  /// Velox's HivePartitionFunction: Hive hash of each key, combined as
  /// 31 * hash + key hash, (hash & INT32_MAX) modulo the number of buckets,
  /// then mapped to a partition.
  kHiveBucket = 1,
  /// Every row goes to partition 0.
  kSingle = 2,
};

/// Type of a partitioning key as the hash kernel reads it.
enum class PartitionKeyKind : int32_t {
  kBoolean = 0,
  kTinyint,
  kSmallint,
  kInteger,
  kBigint,
  kHugeint,
  kReal,
  kDouble,
  kVarchar,
  kTimestamp,
};

/// Destination of a row that goes to every partition, for a
/// PartitionedOutputNode with replicateNullsAndAny.
inline constexpr int32_t kReplicatedRow = -2;

/// A partitioning key: a column of the batch or a constant.
struct PartitionKey {
  PartitionKeyKind kind;
  /// True if the key is a constant, the value of row 0 of 'column' for every
  /// row.
  int32_t isConstant;
  /// The column. Top-level 'indices' are honored.
  const Operand* column;
};

/// Parameters of a launch that computes the destination of each row of a
/// batch.
struct PartitionHashParams {
  PartitionKind kind;
  int32_t numKeys;
  const PartitionKey* keys;
  /// Rows of the batch, in blocks of kBlockSize. Row r is in block r /
  /// kBlockSize.
  int32_t numRows;
  int32_t numPartitions;
  /// Active rows per block. If not nullptr, block b has status[b].numRows
  /// active rows, the first rows of the block, and the other rows get
  /// destination -1. If nullptr, all 'numRows' rows are active.
  const BlockStatus* status;
  /// For kHiveBucket.
  int32_t numBuckets;
  /// For kHiveBucket, nullptr if the bucket is the partition.
  const int32_t* bucketToPartition;
  /// Destination of each row, -1 for inactive rows.
  int32_t* destinations;
  /// If not nullptr, receives the combined hash of each active row. For
  /// tests.
  uint64_t* hashes;
  /// If true, active rows with a null in a key column that is not a constant
  /// get kReplicatedRow.
  bool replicateNullKeys;
  /// If true, the first active row of the batch gets kReplicatedRow.
  bool replicateFirstRow;
  /// If not nullptr, receives the number of rows that get kReplicatedRow.
  /// Must be 0 before the launch.
  int32_t* numReplicated;
};

/// Enqueues the computation of 'params.destinations' on 'stream'. The
/// parameters and keys must be device accessible until the stream reaches
/// the launch.
void launchPartitionHash(const PartitionHashParams& params, Stream& stream);

/// Enqueues on 'stream' writing to 'replicatedRows' the numbers of the rows
/// whose entry in 'destinations' is kReplicatedRow, in no particular order.
/// 'counter' must be 0 before the launch and has their number after it. The
/// arrays are device accessible. 'destinations' has 'numRows' entries.
void launchReplicatedRows(
    const int32_t* destinations,
    int32_t numRows,
    int32_t* replicatedRows,
    int32_t* counter,
    Stream& stream);

/// Parameters of a launch that makes a batch with a copy of each replicated
/// row for each partition. Row i of all copies is row i % numReplicated of
/// 'replicatedRows' for partition i / numReplicated.
struct ReplicaParams {
  /// The rows to copy, from launchReplicatedRows().
  const int32_t* replicatedRows;
  int32_t numReplicated;
  /// The batch has rows [firstReplica, firstReplica + numRows) of all copies.
  int32_t firstReplica;
  int32_t numRows;
  /// Receives the partition of each row of the batch.
  int32_t* destinations;
  /// Distinct Operand::indices of the columns, nullptr for a column without.
  int32_t numIndices;
  int32_t*** indices;
  /// For each of 'indices', receives the index of the value of each row of
  /// the batch. Has 'numRows' entries per element of 'indices'.
  int32_t* replicaIndices;
};

/// Enqueues making the batch of 'params' on 'stream'. The arrays must be
/// device accessible until the stream reaches the launch.
void launchReplicas(const ReplicaParams& params, Stream& stream);

} // namespace facebook::velox::wave
