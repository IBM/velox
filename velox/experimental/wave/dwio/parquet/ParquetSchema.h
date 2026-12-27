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

#include <folly/CppAttributes.h>
#include <folly/container/F14Map.h>
#include <string>
#include <vector>

#include "velox/dwio/common/ScanSpec.h"
#include "velox/dwio/common/TypeWithId.h"
#include "velox/dwio/parquet/reader/ParquetTypeWithId.h"

namespace facebook::velox::wave {

/// A column of a Parquet file schema with the levels that place its rows in
/// the entries of the column chunks of the leaves below it. A row of a column
/// is an entry where the parent of the column has a non-null row, or for the
/// elements of an array or map, where the array or map has an element.
struct ParquetColumn {
  const parquet::ParquetTypeWithId* type{nullptr};
  /// Index of the parent in ParquetSchema::columns(), -1 for the root.
  int32_t parent{-1};
  /// Indices of the children in ParquetSchema::columns().
  std::vector<int32_t> children;
  /// Smallest definition level of an entry where the column has a row.
  int32_t rowDefine{0};
  /// Smallest definition level of an entry where the row is not null.
  int32_t nonNullDefine{0};
  /// An entry where the column has a row starts a row if its repetition level
  /// is at most this.
  int32_t rowRepeat{0};
  /// Arrays and maps: An entry is an element if its definition level is at
  /// least 'elementDefine'. It starts an element if its repetition level is at
  /// most 'elementRepeat'.
  int32_t elementDefine{0};
  int32_t elementRepeat{0};

  bool isLeaf() const {
    return children.empty();
  }
};

/// The leaf column chunks that a scan reads in each row group and the streams
/// that it makes from them. The same for all row groups of a file.
struct ParquetStreamPlan {
  /// A leaf column to read.
  struct Leaf {
    /// Index of the leaf in ParquetSchema::columns().
    int32_t column;
    /// True if the scan reads the values. Otherwise only the levels are read,
    /// for the nulls of a struct or the lengths of an array or map above.
    bool values;
  };

  std::vector<Leaf> leaves;
  /// The streams to make. The id of a stream is the index of its column in
  /// ParquetSchema::columns().
  std::vector<uint32_t> streamIds;
  /// The leaf column whose levels make the stream of each struct, array or
  /// map in 'streamIds': its nulls or lengths. See makeDeviceStructNulls() and
  /// makeDeviceLengths().
  folly::F14FastMap<uint32_t, int32_t> levelSources;
};

/// The columns of the schema of a Parquet file and their streams. The columns
/// of the ParquetTypeWithId tree are numbered depth first, and
/// column i has stream i: the nulls of a struct, the lengths of an array or
/// map or the values of a scalar. The reader reads a row group laid out as
/// these streams. See ParquetDeviceChunk.
class ParquetSchema {
 public:
  /// 'fileType' is the ParquetTypeWithId tree of the file.
  explicit ParquetSchema(
      const std::shared_ptr<const dwio::common::TypeWithId>& fileType);

  const std::vector<ParquetColumn>& columns() const {
    return columns_;
  }

  /// Returns the index of the child 'name' of struct column 'column', -1 if
  /// it has no such child.
  int32_t child(int32_t column, const std::string& name) const;

  /// Appends the ids of the streams of column 'column' that the scan reads to
  /// 'streamIds'. 'scanSpec' selects the struct fields to read. nullptr
  /// selects all.
  void addStreamIds(
      int32_t column,
      const common::ScanSpec* FOLLY_NULLABLE scanSpec,
      std::vector<uint32_t>& streamIds) const;

  /// Returns the leaves and streams that make the streams 'streamIds'. The
  /// levels of a struct, array or map come from the first leaf below it that
  /// the scan reads, or from the first leaf if it reads none. Throws if a
  /// selected stream's levels do not follow from those of its parent.
  ParquetStreamPlan plan(const std::vector<uint32_t>& streamIds) const;

 private:
  // Adds 'type' and the columns below it with parent 'parent'. Returns the
  // index of the column.
  int32_t addColumn(const parquet::ParquetTypeWithId& type, int32_t parent);

  // Returns the first leaf below column 'column' that satisfies 'predicate',
  // -1 if none.
  template <typename Predicate>
  int32_t firstLeaf(int32_t column, Predicate predicate) const;

  std::vector<ParquetColumn> columns_;
};

} // namespace facebook::velox::wave
