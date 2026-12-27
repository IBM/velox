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
#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <fmt/format.h>

#include "velox/connectors/paimon/PaimonBinaryRow.h"
#include "velox/core/PlanNode.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::connector::paimon {

/// Function that maps the bucket key of a row to a bucket of a table with a
/// fixed number of buckets. Set by the 'bucket-function.type' table option.
enum class PaimonBucketFunctionType {
  /// Math.abs(hash % numBuckets), where 'hash' is the Murmur3 hash of the
  /// bucket key as a BinaryRow.
  kDefault,
  /// Math.floorMod(key, numBuckets) of a bucket key of one INTEGER or BIGINT
  /// column.
  kMod,
  /// Hive's bucket function: (hash & Integer.MAX_VALUE) % numBuckets, where
  /// 'hash' folds the Hive hashes of the bucket key columns.
  kHive,
};

/// Returns the 'bucket-function.type' option value of the function, e.g.
/// "default".
std::string paimonBucketFunctionTypeString(PaimonBucketFunctionType type);

/// Parses a 'bucket-function.type' option value, ignoring capitalization as
/// Paimon Java does.
PaimonBucketFunctionType paimonBucketFunctionTypeFromString(
    std::string_view value);

/// Returns the bucket key of a table with a fixed number of buckets, as Paimon
/// Java's TableSchema resolves it: the columns that the 'bucket-key' option
/// lists, separated by commas, or else the primary keys that are not partition
/// columns. 'rowType' holds the columns of the table. Throws a user error if
/// the option lists a column that the table does not have, a partition column,
/// a column that is not a primary key of a primary-key table, or a column
/// twice, if a column of the bucket key is an ARRAY, MAP or ROW, and if the
/// bucket key is empty.
std::vector<std::string> paimonBucketKeys(
    const RowType& rowType,
    const std::vector<std::string>& partitionKeys,
    const std::vector<std::string>& primaryKeys,
    const std::unordered_map<std::string, std::string>& options);

/// Computes the buckets of the rows of a table with a fixed number of buckets,
/// as Paimon Java's BucketFunction does, and maps each bucket to a partition.
/// All rows of a bucket go to one partition, so that one writer writes each
/// bucket.
class PaimonBucketFunction : public core::PartitionFunction {
 public:
  /// A column of the bucket key.
  struct Key {
    /// Index of the column among the children of the RowVector that
    /// partition() takes, which is the input of the exchange or the sink, not
    /// the index of the column in the table. A sink takes the columns of the
    /// table in order, so there it is the table index; an exchange takes the
    /// columns of the plan node before it, which the engine that builds the
    /// PaimonPartitionFunctionSpec must map. partition() checks that the
    /// column has 'type', which catches most wrong channels but not a swap of
    /// two columns of one type.
    column_index_t channel;
    /// Type of the column: BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, REAL,
    /// DOUBLE, VARCHAR, VARBINARY, DATE, DECIMAL or TIMESTAMP.
    TypePtr type;
    /// Precision 'p' of a TIMESTAMP(p) column in the Paimon schema: the number
    /// of fractional digits of its seconds, from 0 to 9. Velox's TIMESTAMP
    /// type has no precision, so the caller passes it. The default function
    /// hashes the bucket key as a BinaryRow, whose layout of a timestamp
    /// depends on 'p'. Up to 3, the 8-byte slot of the field holds the epoch
    /// milliseconds. Above 3, the variable-length part holds the epoch
    /// milliseconds, and the slot holds their offset and the nanoseconds of
    /// the millisecond. For example, 2023-11-14 22:13:20.123456 writes
    /// 1700000000123 to the slot of a TIMESTAMP(3) field, dropping the
    /// microseconds, but 1700000000123 to the variable-length part and 456000
    /// to the slot of a TIMESTAMP(6) field. The rows hash differently, so a
    /// wrong 'p' puts rows in other buckets than Paimon Java does. Ignored for
    /// other types. The mod function takes no TIMESTAMP, and the Hive function
    /// rejects one, as in Paimon Java.
    int32_t timestampPrecision{0};
    /// Length 'n' of a CHAR(n) column in the Paimon schema, or 0 for any other
    /// column. Velox reads CHAR as VARCHAR without the padding that Paimon
    /// Java stores, so partition() pads the values of the column with
    /// padPaimonChars() before it hashes them. Only a VARCHAR key may have
    /// one.
    int32_t charLength{0};
  };

  /// Creates the function 'type' that maps rows to 'numBuckets' buckets by
  /// the bucket key 'keys', in bucket key order. partition() first computes
  /// the bucket 'b' of a row, from 0 to 'numBuckets' - 1, and then returns
  /// 'bucketToPartition[b]', the partition of the exchange that the bucket
  /// goes to. An exchange has fewer partitions than the table has buckets, so
  /// several buckets share a partition, but all rows of a bucket go to one
  /// partition and so to one writer. For example, with 8 buckets and 3
  /// partitions, PaimonPartitionFunctionSpec maps buckets 0, 3 and 6 to
  /// partition 0. With 'bucketToPartition' empty, partition() returns the
  /// bucket itself, as the sink needs to pick the writer and the directory
  /// of the bucket. 'bucketToPartition' must be empty or have 'numBuckets'
  /// entries. Throws a user error for a bucket key that the function does not
  /// take: the mod function takes one INTEGER or BIGINT column, and the Hive
  /// function no TIMESTAMP column, as in Paimon Java.
  PaimonBucketFunction(
      PaimonBucketFunctionType type,
      int32_t numBuckets,
      std::vector<Key> keys,
      std::vector<int32_t> bucketToPartition);

  std::optional<uint32_t> partition(
      const RowVector& input,
      std::vector<uint32_t>& partitions) override;

 private:
  const PaimonBucketFunctionType type_;
  const int32_t numBuckets_;
  const std::vector<Key> keys_;
  const std::vector<int32_t> bucketToPartition_;

  // Bucket key columns of the rows that partition() takes.
  std::vector<DecodedVector> decodedKeys_;
  // Rows that partition() takes.
  SelectivityVector rows_;
  // Writes the bucket key of a row as a BinaryRow for the default function.
  PaimonBinaryWriter keyWriter_;
  // Hive hashes of the rows for the Hive function.
  std::vector<uint32_t> hashes_;
};

/// Creates PaimonBucketFunctions for exchanges that send all rows of a bucket
/// of a table with a fixed number of buckets to one partition, so that one
/// writer writes each bucket.
class PaimonPartitionFunctionSpec : public core::PartitionFunctionSpec {
 public:
  /// Creates functions 'type' that map rows to 'numBuckets' buckets by the
  /// bucket key 'keys'. Throws the user errors that PaimonBucketFunction
  /// throws.
  PaimonPartitionFunctionSpec(
      PaimonBucketFunctionType type,
      int32_t numBuckets,
      std::vector<PaimonBucketFunction::Key> keys);

  /// Returns a function that maps bucket 'b' to partition 'b %
  /// numPartitions'. For a local exchange, shuffles that mapping within each
  /// run of 'numPartitions' buckets, as HivePartitionFunctionSpec does. A
  /// remote exchange by bucket sends a task only the buckets of one remainder,
  /// which the unshuffled mapping could send all to one driver of the task.
  /// The local exchange does not know the number of remote partitions, so a
  /// pseudo-random shuffle spreads the buckets of a task for any number,
  /// while each run still gives every partition one bucket.
  std::unique_ptr<core::PartitionFunction> create(
      int numPartitions,
      bool localExchange) const override;

  std::string toString() const override;

  folly::dynamic serialize() const override;

  static core::PartitionFunctionSpecPtr deserialize(
      const folly::dynamic& obj,
      void* context);

  static void registerSerDe();

 private:
  const PaimonBucketFunctionType type_;
  const int32_t numBuckets_;
  const std::vector<PaimonBucketFunction::Key> keys_;
};

} // namespace facebook::velox::connector::paimon

template <>
struct fmt::formatter<
    facebook::velox::connector::paimon::PaimonBucketFunctionType>
    : formatter<std::string> {
  auto format(
      facebook::velox::connector::paimon::PaimonBucketFunctionType type,
      format_context& ctx) const {
    return formatter<std::string>::format(
        facebook::velox::connector::paimon::paimonBucketFunctionTypeString(
            type),
        ctx);
  }
};
