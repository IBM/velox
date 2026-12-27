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
#include <limits>
#include <string_view>
#include <vector>

#include <folly/dynamic.h>

#include "velox/dwio/common/FieldId.h"
#include "velox/type/Type.h"

namespace facebook::velox::connector::paimon {

/// Field IDs of a column of a Paimon schema and of the fields nested in it.
/// Paimon gives each field of a row, nested rows included, an ID that stays
/// with the field when it is renamed or moved.
struct PaimonFieldId {
  /// ID of the field, or -1 for the element of an array and the key and value
  /// of a map, whose IDs Paimon derives from the ID of the closest field.
  int32_t id{-1};

  /// Field IDs of the fields of a ROW, of the element of an ARRAY, or of the
  /// key and value of a MAP, in order. Empty for other types.
  std::vector<PaimonFieldId> children;

  bool operator==(const PaimonFieldId& other) const = default;

  /// Returns the field IDs as {"id": <id>, "children": [...]}, without
  /// "children" when there are none.
  folly::dynamic serialize() const;

  /// Returns the field IDs that serialize() returned as 'obj'. Throws a user
  /// error for an ID below -1 or above the largest int.
  static PaimonFieldId create(const folly::dynamic& obj);
};

/// Names and field IDs of the columns that Paimon adds to the columns of a
/// table, as Paimon Java's SpecialFields has them, and the field IDs of the
/// nodes of data file schemas, as Paimon Java's writers stamp them.
///
/// Paimon primary-key data and changelog files lay out each row as
///
///   [_KEY_<key>..., _SEQUENCE_NUMBER, _VALUE_KIND, <table columns>...]
///
/// where the key columns are the primary key without the partition columns.
/// Files written with data-file.thin-mode=true omit the _KEY_ columns, since
/// the table columns already hold the keys. Append-only files hold only the
/// table columns. At the file format level (Parquet, ORC, Nimble) these are
/// regular columns — the file format has no special knowledge of them.
///
/// Every node of a file schema but the root has an ID: the fields of rows
/// their own, and the element of an array and the key and value of a map one
/// that Paimon Java's SpecialFields derives from the ID of the closest field
/// and from how many collections deep in that field the child is. Derived IDs
/// that overflow wrap around as Java's int does.
class PaimonSpecialFields {
 public:
  /// Key of the schema attribute that holds the field ID of a node in ORC and
  /// Nimble files.
  static constexpr std::string_view kFieldIdAttribute{"paimon.id"};

  /// BIGINT column holding the sequence number that orders the versions of a
  /// key.
  static constexpr std::string_view kSequenceNumberColumn{"_SEQUENCE_NUMBER"};

  /// Field ID of the _SEQUENCE_NUMBER column of primary-key data files, as
  /// Paimon Java's SpecialFields.SEQUENCE_NUMBER has it.
  static constexpr int32_t kSequenceNumberFieldId{
      std::numeric_limits<int32_t>::max() - 1};

  /// TINYINT column holding the PaimonRowKind of each row.
  static constexpr std::string_view kValueKindColumn{"_VALUE_KIND"};

  /// Field ID of the _VALUE_KIND column of primary-key data files, as Paimon
  /// Java's SpecialFields.VALUE_KIND has it.
  static constexpr int32_t kValueKindFieldId{
      std::numeric_limits<int32_t>::max() - 2};

  /// Column of the row ID of each row of an append-only table with row
  /// tracking, as Paimon Java's SpecialFields.ROW_ID names it.
  static constexpr std::string_view kRowIdColumn{"_ROW_ID"};

  /// VARCHAR column of Paimon Java's audit_log and binlog system tables that
  /// holds the kind of each row as paimonRowKindString() returns it. Readers
  /// take it from _VALUE_KIND, and append-only tables have only INSERT rows.
  static constexpr std::string_view kRowKindColumn{"rowkind"};

  /// Field ID of the rowkind column of Paimon Java's audit_log and binlog
  /// system tables, as Paimon Java's SpecialFields.ROW_KIND has it. Data files
  /// have no such column.
  static constexpr int32_t kRowKindFieldId{
      std::numeric_limits<int32_t>::max() - 4};

  /// INT column of the level of the data file of each row, which Paimon Java's
  /// readers of primary-key tables add, as Paimon Java's SpecialFields.LEVEL
  /// names it.
  static constexpr std::string_view kLevelColumn{"_LEVEL"};

  /// Name prefix of the key columns.
  static constexpr std::string_view kKeyColumnPrefix{"_KEY_"};

  /// Returns the field ID of the _KEY_<name> column of primary-key data files
  /// that copies the key column with field ID 'fieldId', as Paimon Java's
  /// SpecialFields.KEY_FIELD_ID_START + 'fieldId' gives it.
  static constexpr int32_t keyFieldId(int32_t fieldId) {
    return std::numeric_limits<int32_t>::max() / 2 + fieldId;
  }

  /// Returns the field ID of each node of 'rowType' in pre-order, as
  /// dwio::common::TypeWithId numbers the nodes. Entry 0, the row itself, has
  /// no ID and is -1. Paimon Java's ORC writer stamps the IDs of the other
  /// nodes as their kFieldIdAttribute attributes, and DWRF and Nimble writers
  /// take them so. 'fieldIds' are the field IDs of the columns of 'rowType'.
  static std::vector<int32_t> preorderFieldIds(
      const RowType& rowType,
      const std::vector<PaimonFieldId>& fieldIds);

  /// Returns the field IDs of the columns of 'rowType' as a tree that mirrors
  /// the type, with the IDs that Paimon Java derives for the elements of arrays
  /// and the keys and values of maps. Readers of every format and Parquet
  /// writers take this form; preorderFieldIds() returns the same IDs
  /// flattened. 'fieldIds' are the field IDs of the columns of 'rowType'.
  static std::vector<dwio::common::FieldId> fieldIdTree(
      const RowType& rowType,
      const std::vector<PaimonFieldId>& fieldIds);
};

} // namespace facebook::velox::connector::paimon
