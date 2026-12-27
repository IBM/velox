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
#include "velox/connectors/paimon/PaimonSchemaEvolution.h"

#include <folly/container/F14Map.h>
#include <algorithm>

#include "velox/connectors/paimon/PaimonCast.h"

namespace facebook::velox::connector::paimon {
namespace {

// Returns the rank of 'type' among the integer types from the narrowest, or
// nullopt for other types.
std::optional<int32_t> integerRank(const Type& type) {
  if (type == *TINYINT()) {
    return 0;
  }
  if (type == *SMALLINT()) {
    return 1;
  }
  if (type == *INTEGER()) {
    return 2;
  }
  if (type == *BIGINT()) {
    return 3;
  }
  return std::nullopt;
}

// Returns whether the readers of every file format read values of type 'from'
// as values of type 'to', which Paimon Java casts the same way: integer
// widening and REAL to DOUBLE.
bool widens(const Type& from, const Type& to) {
  const auto fromRank = integerRank(from);
  const auto toRank = integerRank(to);
  if (fromRank.has_value() && toRank.has_value()) {
    return *fromRank < *toRank;
  }
  return from == *REAL() && to == *DOUBLE();
}

// Returns the type in which readers read a primitive field. 'tableType' is the
// type of the field in the table and 'fileType' its type in the file. The
// result is 'tableType' if the types are equal or readers convert the file
// type to it. Otherwise it is 'fileType', and the field casts to the table
// type after the read.
const TypePtr& primitiveReadType(
    const TypePtr& tableType,
    const TypePtr& fileType) {
  return *tableType == *fileType || widens(*fileType, *tableType) ? tableType
                                                                  : fileType;
}

// Returns the indexes of the fields of a row by field ID, given the field IDs
// 'fieldId' of the row.
folly::F14FastMap<int32_t, column_index_t> fieldIndexes(
    const PaimonFieldId& fieldId) {
  folly::F14FastMap<int32_t, column_index_t> indexes;
  indexes.reserve(fieldId.children.size());
  for (column_index_t i = 0; i < fieldId.children.size(); ++i) {
    indexes.emplace(fieldId.children[i].id, i);
  }
  return indexes;
}

// Returns whether the scan of a row that 'spec' describes reads field 'name'.
// A scan gives the fields of a row that it does not read constant ScanSpecs. A
// null 'spec', or one without children, reads every field.
bool readsField(const common::ScanSpec* spec, const std::string& name) {
  if (spec == nullptr || spec->children().empty()) {
    return true;
  }
  const auto* child = spec->childByName(name);
  return child != nullptr && !child->isConstant();
}

// Returns whether the scan of a row of type 'type' that 'spec' describes reads
// any field of it.
bool readsAnyField(const common::ScanSpec* spec, const RowType& type) {
  return std::any_of(
      type.names().begin(), type.names().end(), [&](const auto& name) {
        return readsField(spec, name);
      });
}

// Returns the ScanSpec of child 'name' of 'spec': a field of a row, the
// elements of an array, or the keys or values of a map. Returns nullptr, which
// reads all of the child, if 'spec' is null or lacks the child.
const common::ScanSpec* childSpec(
    const common::ScanSpec* spec,
    const std::string& name) {
  return spec == nullptr ? nullptr : spec->childByName(name);
}

// Checks that readers can read the fields of 'tableType', with field IDs
// 'tableId', that 'spec' reads from a field of 'fileType', with field IDs
// 'fileId', of file 'filePath'. Fields of rows match by field ID, as in Paimon
// Java's SchemaEvolutionUtil. 'path' names the table field in errors.
void checkField(
    const std::string& path,
    const Type& tableType,
    const PaimonFieldId& tableId,
    const Type& fileType,
    const PaimonFieldId& fileId,
    const common::ScanSpec* spec,
    const std::string& filePath) {
  if (tableType.isRow() && fileType.isRow()) {
    const auto& tableRow = tableType.asRow();
    const auto fileFields = fieldIndexes(fileId);
    for (column_index_t i = 0; i < tableRow.size(); ++i) {
      const auto& name = tableRow.nameOf(i);
      if (!readsField(spec, name)) {
        continue;
      }
      const auto it = fileFields.find(tableId.children[i].id);
      if (it == fileFields.end()) {
        continue;
      }
      checkField(
          fmt::format("{}.{}", path, name),
          *tableRow.childAt(i),
          tableId.children[i],
          *fileType.childAt(it->second),
          fileId.children[it->second],
          childSpec(spec, name),
          filePath);
    }
    return;
  }
  if (tableType.isArray() && fileType.isArray()) {
    checkField(
        path + ".element",
        *tableType.childAt(0),
        tableId.children[0],
        *fileType.childAt(0),
        fileId.children[0],
        childSpec(spec, common::ScanSpec::kArrayElementsFieldName),
        filePath);
    return;
  }
  if (tableType.isMap() && fileType.isMap()) {
    // Paimon Java casts no map keys.
    const auto& tableKey = *tableType.childAt(0);
    const auto& fileKey = *fileType.childAt(0);
    if (tableKey != fileKey || tableId.children[0] != fileId.children[0]) {
      VELOX_USER_FAIL(
          "Cannot read a Paimon map whose key type changed: column {}, {} to "
          "{}, file {}",
          path,
          fileKey.toString(),
          tableKey.toString(),
          filePath);
    }
    checkField(
        path + ".value",
        *tableType.childAt(1),
        tableId.children[1],
        *fileType.childAt(1),
        fileId.children[1],
        childSpec(spec, common::ScanSpec::kMapValuesFieldName),
        filePath);
    return;
  }
  // Paimon Java also allows type changes that narrow, such as BIGINT to INT,
  // unless the table sets 'disable-explicit-type-casting', and reads the files
  // written before them by casting their values, as PaimonCast does.
  if (tableType == fileType || widens(fileType, tableType) ||
      PaimonCast::canCast(fileType, tableType)) {
    return;
  }
  VELOX_NYI(
      "Paimon reader does not support this column type change yet: column "
      "{}, {} to {}, file {}",
      path,
      fileType.toString(),
      tableType.toString(),
      filePath);
}

// Returns the type in which readers read a field. 'tableType' is the type of
// the field in the table and 'fileType' its type in the file. The result is
// 'tableType', but each field in it that readers cannot convert from the file
// type takes the file type. Such a field casts to the table type after the
// read. Fields that 'spec' does not read keep the table type. A null 'spec'
// reads all fields. Fields of rows match by the field IDs in 'tableId' and
// 'fileId'. Returns nullptr for a row that reads as null.
TypePtr readType(
    const TypePtr& tableType,
    const PaimonFieldId& tableId,
    const TypePtr& fileType,
    const PaimonFieldId& fileId,
    const common::ScanSpec* spec) {
  if (tableType->isRow() && fileType->isRow()) {
    const auto& tableRow = tableType->asRow();
    const auto fileFields = fieldIndexes(fileId);
    std::vector<TypePtr> types;
    types.reserve(tableRow.size());
    bool found{false};
    for (column_index_t i = 0; i < tableRow.size(); ++i) {
      const auto& name = tableRow.nameOf(i);
      // NOLINTNEXTLINE(facebook-hte-ParameterUncheckedArrayBounds)
      const auto it = fileFields.find(tableId.children[i].id);
      auto type = it == fileFields.end() || !readsField(spec, name)
          ? nullptr
          : readType(
                tableRow.childAt(i),
                tableId.children[i],
                fileType->childAt(it->second),
                // NOLINTNEXTLINE(facebook-hte-ParameterUncheckedArrayBounds)
                fileId.children[it->second],
                childSpec(spec, name));
      if (type == nullptr) {
        type = tableRow.childAt(i);
      } else {
        found = true;
      }
      types.push_back(std::move(type));
    }
    // Paimon Java reads the row as null if 'spec' reads fields of it but the
    // file has none of them, or only rows that read as null.
    if (!found && readsAnyField(spec, tableRow)) {
      return nullptr;
    }
    return ROW(std::vector<std::string>(tableRow.names()), std::move(types));
  }
  if (tableType->isArray() && fileType->isArray()) {
    auto elementType = readType(
        tableType->childAt(0),
        tableId.children[0],
        fileType->childAt(0),
        fileId.children[0],
        childSpec(spec, common::ScanSpec::kArrayElementsFieldName));
    if (elementType == nullptr) {
      elementType = tableType->childAt(0);
    }
    return ARRAY(std::move(elementType));
  }
  if (tableType->isMap() && fileType->isMap()) {
    // checkField() requires a map that a scan reads to keep the type of its
    // keys. Keys of a map that no scan reads keep the type of the file, which
    // readers check against the file.
    const auto& tableKey = tableType->childAt(0);
    const auto& fileKey = fileType->childAt(0);
    auto valueType = readType(
        tableType->childAt(1),
        tableId.children[1],
        fileType->childAt(1),
        fileId.children[1],
        childSpec(spec, common::ScanSpec::kMapValuesFieldName));
    if (valueType == nullptr) {
      valueType = tableType->childAt(1);
    }
    return MAP(
        tableKey->isPrimitiveType() && fileKey->isPrimitiveType()
            ? primitiveReadType(tableKey, fileKey)
            : tableKey,
        std::move(valueType));
  }
  // readType() does not check the type change. checkColumns() checks it for
  // the fields that a scan reads. readerSchema() also calls readType() for the
  // fields that no scan reads, and their changes must not fail the scan. Such
  // a change can turn a row, array or map into another kind, as Paimon Java
  // allows casts of them to strings. The field then reads in the type of the
  // file.
  if (!tableType->isPrimitiveType() || !fileType->isPrimitiveType()) {
    return fileType;
  }
  return primitiveReadType(tableType, fileType);
}

} // namespace

PaimonSchemaEvolution::PaimonSchemaEvolution(
    const PaimonTableHandle& tableHandle,
    const PaimonDataFile& dataFile)
    : filePath_(dataFile.path) {
  if (!dataFile.schemaId.has_value() ||
      *dataFile.schemaId == tableHandle.schemaId()) {
    return;
  }
  const auto& schemas = tableHandle.schemas();
  const auto it = schemas.find(*dataFile.schemaId);
  VELOX_USER_CHECK(
      it != schemas.end(),
      "Paimon table handle lacks the schema of a data file: schema {}, "
      "file {}",
      *dataFile.schemaId,
      dataFile.path);
  // The table handle holds the current schema with the others.
  const auto& tableSchema = schemas.at(tableHandle.schemaId());
  const auto& [_, fileSchema] = *it;
  // Every ALTER TABLE makes a new schema, including those that change only
  // table options or comments. Such a schema has the columns of the table.
  if (*fileSchema.rowType == *tableSchema.rowType &&
      fileSchema.fieldIds == tableSchema.fieldIds) {
    return;
  }
  tableSchema_ = &tableSchema;
  fileSchema_ = &fileSchema;
  for (column_index_t i = 0; i < fileSchema.fieldIds.size(); ++i) {
    fileColumns_.emplace(fileSchema.fieldIds[i].id, i);
  }
}

void PaimonSchemaEvolution::checkColumns(
    const common::ScanSpec& scanSpec) const {
  if (!columnsChanged()) {
    return;
  }
  for (const auto& child : scanSpec.children()) {
    if (child->columnType() != common::ScanSpec::ColumnType::kRegular) {
      continue;
    }
    const auto& name = child->fieldName();
    const auto tableIndex = tableSchema_->rowType->getChildIdxIfExists(name);
    // Merge reads also read _SEQUENCE_NUMBER and _VALUE_KIND. They are not
    // table columns, and their types are the same in every file.
    if (!tableIndex.has_value()) {
      continue;
    }
    const auto fileIndex = fileColumn(*tableIndex);
    // The file lacks the columns added after it was written. They read as
    // null.
    if (!fileIndex.has_value()) {
      continue;
    }
    checkField(
        name,
        *tableSchema_->rowType->childAt(*tableIndex),
        tableSchema_->fieldIds[*tableIndex],
        *fileSchema_->rowType->childAt(*fileIndex),
        fileSchema_->fieldIds[*fileIndex],
        child.get(),
        filePath_);
  }
}

std::vector<PaimonSchemaEvolution::CastColumn>
PaimonSchemaEvolution::castColumns(const common::ScanSpec& scanSpec) const {
  VELOX_CHECK(columnsChanged());
  const auto& tableType = *tableSchema_->rowType;
  std::vector<CastColumn> columns;
  for (const auto& child : scanSpec.children()) {
    if (child->columnType() != common::ScanSpec::ColumnType::kRegular) {
      continue;
    }
    const auto& name = child->fieldName();
    const auto tableIndex = tableType.getChildIdxIfExists(name);
    // Columns that are not table columns, such as _SEQUENCE_NUMBER and
    // _VALUE_KIND, have the same types in every file.
    if (!tableIndex.has_value()) {
      continue;
    }
    const auto fileIndex = fileColumn(*tableIndex);
    // The file lacks the columns added after it was written. They read as
    // null in their own types.
    if (!fileIndex.has_value()) {
      continue;
    }
    const auto& columnType = tableType.childAt(*tableIndex);
    // readType() goes through the fields nested in the column.
    auto type = readType(
        columnType,
        tableSchema_->fieldIds[*tableIndex],
        fileSchema_->rowType->childAt(*fileIndex),
        fileSchema_->fieldIds[*fileIndex],
        child.get());
    // A column that reads as null reads in its own type.
    if (type != nullptr && *type != *columnType) {
      columns.push_back(
          {.name = name, .tableType = columnType, .readType = std::move(type)});
    }
  }
  return columns;
}

RowTypePtr PaimonSchemaEvolution::readerSchema(const RowType& columns) const {
  VELOX_CHECK(columnsChanged());
  const auto& tableType = *tableSchema_->rowType;
  std::vector<TypePtr> types;
  types.reserve(columns.size());
  for (column_index_t i = 0; i < columns.size(); ++i) {
    // Columns that are not table columns, the _SEQUENCE_NUMBER and _VALUE_KIND
    // columns of merge reads, and columns that the file lacks keep their types.
    const auto tableIndex = tableType.getChildIdxIfExists(columns.nameOf(i));
    const auto fileIndex =
        tableIndex.has_value() ? fileColumn(*tableIndex) : std::nullopt;
    if (!fileIndex.has_value()) {
      types.push_back(columns.childAt(i));
      continue;
    }
    const auto& columnType = tableType.childAt(*tableIndex);
    auto type = readType(
        columnType,
        tableSchema_->fieldIds[*tableIndex],
        fileSchema_->rowType->childAt(*fileIndex),
        fileSchema_->fieldIds[*fileIndex],
        /*spec=*/nullptr);
    if (type == nullptr) {
      type = columnType;
    }
    types.push_back(std::move(type));
  }
  return ROW(std::vector<std::string>(columns.names()), std::move(types));
}

std::optional<column_index_t> PaimonSchemaEvolution::fileColumn(
    column_index_t tableColumn) const {
  const auto it = fileColumns_.find(tableSchema_->fieldIds[tableColumn].id);
  if (it == fileColumns_.end()) {
    return std::nullopt;
  }
  return it->second;
}

} // namespace facebook::velox::connector::paimon
