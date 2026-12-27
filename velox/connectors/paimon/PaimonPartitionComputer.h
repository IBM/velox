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

#include <cstdint>
#include <string>
#include <vector>

#include "velox/connectors/paimon/PaimonBinaryRow.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::connector::paimon {

/// Computes the paths and BinaryRows of the partitions of a Paimon table, as
/// Paimon Java's InternalRowPartitionComputer and PartitionPathUtils do.
/// Paimon writers put the data files of a partition under its path, and commit
/// messages identify the partition by its BinaryRow.
class PaimonPartitionComputer {
 public:
  /// A partition column.
  struct Key {
    /// Name of the column.
    std::string name;

    /// Type of the column: BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, DATE,
    /// DECIMAL, VARCHAR or TIMESTAMP.
    TypePtr type;

    /// Paimon precision of a TIMESTAMP column, from 0 to 9, which Velox's
    /// TIMESTAMP type does not have.
    int32_t timestampPrecision{0};
  };

  /// @param keys The partition columns, in the order of the partition keys of
  /// the table.
  /// @param defaultPartitionName The 'partition.default-name' table option,
  /// which paths hold for a null or blank value.
  /// @param legacyPartitionName The 'partition.legacy-name' table option:
  /// whether paths hold Java's toString() of Paimon's values, which is the
  /// epoch day of a DATE, rather than the values cast to STRING.
  PaimonPartitionComputer(
      std::vector<Key> keys,
      std::string defaultPartitionName,
      bool legacyPartitionName);

  /// Returns the path of the partition of row 'row' of 'values', relative to
  /// the table, for example 'dt=2024-01-01/hr=10/'. 'values' has a column per
  /// key, in order.
  std::string partitionPath(const RowVector& values, vector_size_t row) const;

  /// Returns the values of the partition of row 'row' of 'values' as strings,
  /// a value per key, in order, as Paimon Java's
  /// InternalRowPartitionComputer.generatePartValues() returns them. These are
  /// the values of partitionPath() before it escapes them.
  std::vector<std::string> partitionValues(
      const RowVector& values,
      vector_size_t row) const;

  /// Returns the BinaryRow of the partition of row 'row' of 'values'.
  std::string partitionRow(const RowVector& values, vector_size_t row);

 private:
  // Partition columns, in the order of the partition keys of the table.
  const std::vector<Key> keys_;
  // Name of the partition of a null or blank value in paths.
  const std::string defaultPartitionName_;
  // Whether paths hold Java's toString() of the values rather than the values
  // cast to STRING.
  const bool legacyPartitionName_;
  // Writes the BinaryRows of partitionRow(), reset for each row.
  PaimonBinaryWriter rowWriter_;
};

} // namespace facebook::velox::connector::paimon
