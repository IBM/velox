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

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "velox/common/memory/MemoryPool.h"
#include "velox/connectors/paimon/PaimonColumnIndex.h"
#include "velox/connectors/paimon/PaimonInsertTableHandle.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::connector::paimon {

/// Writes the file indexes of a data file of a Paimon table as Paimon Java's
/// DataFileIndexWriter does: the bloom filter, bitmap, bsi and range-bitmap
/// indexes that PaimonInsertTableHandle::WriteOptions::fileIndexes asks for,
/// of the values of columns and of the values of keys of map columns, in
/// Paimon Java's FileIndexFormat.
///
/// Each index has the bytes that Paimon Java writes for it. The format lists
/// the indexes in the order of WriteOptions::fileIndexes, where Paimon Java
/// lists them in the order of its hash maps of the table options. Readers look
/// the indexes up by column.
class PaimonFileIndexWriter {
 public:
  /// @param handle The table of the data file, which must have file indexes.
  /// @param pool Memory pool of the indexes.
  PaimonFileIndexWriter(
      const PaimonInsertTableHandle& handle,
      memory::MemoryPool* pool);

  ~PaimonFileIndexWriter();

  /// Adds 'rows', which have the columns of the table, after the rows it added
  /// before.
  void add(const RowVector& rows);

  /// Returns the indexes of the rows added, in Paimon Java's FileIndexFormat.
  std::string serialize();

 private:
  // An index and what it is of.
  struct IndexColumn {
    // Channel of the column of the values.
    column_index_t channel{0};

    // Key of the map entries whose values the index is of. Unset for an index
    // of the values of the column.
    std::optional<std::string> mapKey{};

    // Name of the column of the index in the format: the column, or
    // 'column[key]'.
    std::string name{};

    // Type of the index in the format: 'bloom-filter', 'bitmap', 'bsi' or
    // 'range-bitmap'.
    std::string type{};

    // The index of the values.
    std::unique_ptr<PaimonColumnIndex> index{};
  };

  // The indexes, in the order of WriteOptions::fileIndexes: those of a column,
  // or of a key of a map column, are next to each other, one of each type.
  std::vector<IndexColumn> indexColumns_;

  // Numbers 0 to n - 1 of the rows that add() takes, for indexes of columns.
  std::vector<vector_size_t> rowNumbers_;

  // Rows of the values of a map key of the rows that add() takes.
  std::vector<vector_size_t> valueRows_;

  // Column of the index that add() adds the rows to.
  DecodedVector decoded_;

  // Keys of the maps of 'decoded_', for an index of a map key.
  DecodedVector decodedKeys_;

  // Values of the maps of 'decoded_', for an index of a map key.
  DecodedVector decodedValues_;
};

} // namespace facebook::velox::connector::paimon
