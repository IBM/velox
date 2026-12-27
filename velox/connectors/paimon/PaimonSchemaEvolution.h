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
#include <unordered_map>
#include <vector>

#include "velox/connectors/paimon/PaimonDataFileMeta.h"
#include "velox/connectors/paimon/PaimonTableHandle.h"
#include "velox/dwio/common/ScanSpec.h"

namespace facebook::velox::connector::paimon {

/// Checks the types of the columns of a Paimon data file against the types of
/// the table columns that read them, and plans the casts of the columns whose
/// types readers do not convert. A data file records the schema it was written
/// with, and schema changes after it can change the types of its columns.
/// Readers bind the columns of the file to the table columns by field ID and
/// read them in the types of the file. They convert integers to wider integer
/// types and REAL to DOUBLE as Paimon Java casts them, but no other type
/// change, so the other changes read in the types of the file and cast after
/// the read.
///
/// The methods that take the ScanSpec of a scan of table columns consider its
/// regular children that name table columns, and the fields nested in them
/// that it reads: those whose ScanSpec is not constant.
class PaimonSchemaEvolution {
 public:
  /// Matches the columns of 'tableHandle', which must outlive this object, to
  /// those of 'dataFile' by field ID. Throws a user error if 'dataFile' has a
  /// schema that 'tableHandle' does not hold.
  PaimonSchemaEvolution(
      const PaimonTableHandle& tableHandle,
      const PaimonDataFile& dataFile);

  /// Returns whether the columns of the file differ from the columns of the
  /// table in name, type, position or field ID.
  bool columnsChanged() const {
    return fileSchema_ != nullptr;
  }

  /// Checks that readers can read the columns of 'scanSpec' from the file. A
  /// column or nested field that the file stores in another type must widen an
  /// integer type or REAL to DOUBLE, which readers convert, or change in a way
  /// that PaimonCast casts, and the keys of a map must keep their type. Throws
  /// a not-implemented error for other type changes, and a user error for a
  /// changed type of map keys, which Paimon Java does not cast.
  /// Does nothing unless columnsChanged().
  void checkColumns(const common::ScanSpec& scanSpec) const;

  /// A column that readers read in a type other than its own, as the file
  /// stores fields of it in types that readers do not convert. The column
  /// casts to its type after the read.
  struct CastColumn {
    /// Name of the table column.
    std::string name;

    /// Type of the table column.
    TypePtr tableType;

    /// Type in which readers read the column: 'tableType' with each field
    /// that readers do not convert from the type of the file in that type.
    TypePtr readType;
  };

  /// Returns the top-level columns of 'scanSpec' that readers read in a type
  /// other than their own. Call it after checkColumns(). A column is listed
  /// if any field in it, nested or not, reads in the type of the file.
  /// PaimonCast then casts the whole column after the read. Columns that the
  /// file lacks, and rows that read as null, read in their own types and are
  /// not listed.
  std::vector<CastColumn> castColumns(const common::ScanSpec& scanSpec) const;

  /// Returns 'columns' with the type of the file for each field that the file
  /// stores in a type that readers do not convert to the table type, for the
  /// readers to use as their file schema. For example, table column
  /// 'c ROW(x INTEGER, y DOUBLE)', which the file stores as
  /// 'ROW(x BIGINT, y REAL)', becomes 'c ROW(x BIGINT, y DOUBLE)': readers
  /// widen REAL to DOUBLE but do not narrow BIGINT to INTEGER, so 'x' reads as
  /// BIGINT and casts to INTEGER after the read.
  ///
  /// 'columns' have the names and types of the table: the data columns of the
  /// table for a scan, or the layout of a merge read, which adds the
  /// _SEQUENCE_NUMBER and _VALUE_KIND columns. Those two, which are not table
  /// columns, and the columns that the file lacks keep their types. Fields
  /// that no scan reads take the types of the file too, as readers of some
  /// formats check every field of the file schema against the file.
  RowTypePtr readerSchema(const RowType& columns) const;

 private:
  // Returns the index of the file column that table column 'tableColumn'
  // reads, or nullopt if the file has none.
  std::optional<column_index_t> fileColumn(column_index_t tableColumn) const;

  const std::string filePath_;

  // Current schema of the table, set if columnsChanged().
  const PaimonTableHandle::Schema* tableSchema_{nullptr};

  // Schema of the file, set if columnsChanged().
  const PaimonTableHandle::Schema* fileSchema_{nullptr};

  // Indexes of the columns of the file by field ID, set if columnsChanged().
  std::unordered_map<int32_t, column_index_t> fileColumns_;
};

} // namespace facebook::velox::connector::paimon
