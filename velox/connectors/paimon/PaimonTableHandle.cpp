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
#include "velox/connectors/paimon/PaimonTableHandle.h"

#include <fmt/ranges.h>
#include <folly/String.h>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <algorithm>
#include <cmath>
#include <optional>
#include <unordered_set>

#include "velox/connectors/paimon/PaimonTableOptions.h"

namespace facebook::velox::connector::paimon {
namespace {

// Returns every table column, then the rowkind and _SEQUENCE_NUMBER columns of
// 'filterColumnHandles'. Paimon writes partition columns into data files at
// their table positions. Readers that bind file columns by position need the
// partition columns in place; partition values still come from the split.
RowTypePtr storedDataColumns(
    const RowTypePtr& rowType,
    const std::vector<std::string>& partitionKeys,
    const std::vector<connector::FileColumnHandlePtr>& filterColumnHandles) {
  VELOX_USER_CHECK_NOT_NULL(rowType, "Missing Paimon table row type");
  std::unordered_set<column_index_t> partitions;
  for (const auto& name : partitionKeys) {
    const auto index = rowType->getChildIdxIfExists(name);
    VELOX_USER_CHECK(
        index.has_value(), "Unknown Paimon partition column '{}'", name);
    VELOX_USER_CHECK(
        partitions.insert(*index).second,
        "Duplicate Paimon partition column '{}'",
        name);
  }
  auto names = rowType->names();
  auto types = rowType->children();
  // Users do not see rowkind and _SEQUENCE_NUMBER in the table itself, so
  // 'rowType' does not have them. Only Paimon Java's system tables, such as
  // audit_log, expose them. A scan that filters on one of them without
  // returning it gets it in 'filterColumnHandles'. FileDataSource looks up such
  // a column in the data columns and fails if it is missing, so add it here.
  for (size_t index = 0; index < filterColumnHandles.size(); ++index) {
    const auto& handle = filterColumnHandles[index];
    // The constructor passes the handles here in its base-class initializer,
    // before its body could check them.
    VELOX_USER_CHECK_NOT_NULL(
        handle, "Null filter column handle at index {}", index);
    const auto& name = handle->name();
    if (name == PaimonSpecialFields::kRowKindColumn ||
        name == PaimonSpecialFields::kSequenceNumberColumn) {
      // The column is there already only if a caller lists its handle twice,
      // or 'rowType' has a column of its reserved name, which Paimon Java
      // rejects.
      VELOX_USER_CHECK(
          std::find(names.begin(), names.end(), name) == names.end(),
          "Duplicate Paimon system column: {}",
          name);
      names.push_back(name);
      types.push_back(handle->dataType());
    }
  }
  if (names.size() == rowType->size()) {
    return rowType;
  }
  return ROW(std::move(names), std::move(types));
}

// Checks the primary keys and returns those that are not partition columns, as
// Paimon Java's TableSchema.trimmedPrimaryKeys does.
std::vector<std::string> checkPrimaryKeys(
    PaimonTableType tableType,
    const RowTypePtr& rowType,
    const std::vector<std::string>& primaryKeys,
    const std::vector<std::string>& partitionKeys) {
  if (primaryKeys.empty()) {
    return {};
  }
  VELOX_USER_CHECK_EQ(
      tableType,
      PaimonTableType::kPrimaryKey,
      "Paimon append-only table cannot have primary keys");
  std::unordered_set<std::string> keys;
  std::vector<std::string> nonPartitionKeys;
  for (const auto& key : primaryKeys) {
    VELOX_USER_CHECK(
        rowType->containsChild(key), "Unknown Paimon primary key: {}", key);
    VELOX_USER_CHECK(
        keys.insert(key).second, "Duplicate Paimon primary key: {}", key);
    if (std::find(partitionKeys.begin(), partitionKeys.end(), key) ==
        partitionKeys.end()) {
      nonPartitionKeys.push_back(key);
    }
  }
  VELOX_USER_CHECK(
      !nonPartitionKeys.empty(),
      "Paimon primary keys must not all be partition columns: [{}]",
      fmt::join(primaryKeys, ", "));
  return nonPartitionKeys;
}

// Returns 'value' of the 'changelog-producer' table option in lower case, after
// checking that it is a PaimonChangelogProducer value in any capitalization.
std::string parseChangelogProducer(std::string_view value) {
  std::string lower{value};
  folly::toLowerAscii(lower);
  VELOX_USER_CHECK(
      lower == PaimonChangelogProducer::kNone ||
          lower == PaimonChangelogProducer::kInput ||
          lower == PaimonChangelogProducer::kFullCompaction ||
          lower == PaimonChangelogProducer::kLookup,
      "Unknown Paimon changelog-producer: {}",
      value);
  return lower;
}

bool contains(const std::vector<std::string>& names, const std::string& name) {
  return std::find(names.begin(), names.end(), name) != names.end();
}

using FieldAggregation = PaimonTableHandle::MergeOptions::FieldAggregation;
using SequenceGroup = PaimonTableHandle::MergeOptions::SequenceGroup;

// Returns the 'fields.<column>.aggregate-function' option, or else the
// 'fields.default-aggregate-function' option, if either is set.
std::optional<std::string> aggregateFunctionOption(
    const std::string& column,
    const std::unordered_map<std::string, std::string>& options) {
  if (auto it =
          options.find(PaimonTableOptions::fieldAggregateFunction(column));
      it != options.end()) {
    return it->second;
  }
  if (auto it =
          options.find(PaimonTableOptions::kFieldsDefaultAggregateFunction);
      it != options.end()) {
    return it->second;
  }
  return std::nullopt;
}

// Returns the aggregation of 'column' by 'function' with the
// 'fields.<column>.*' options, which Paimon Java reads only for the functions
// that take them.
FieldAggregation makeFieldAggregation(
    std::string function,
    const std::string& column,
    const std::unordered_map<std::string, std::string>& options) {
  FieldAggregation aggregation;
  aggregation.function = std::move(function);
  if (auto it = options.find(PaimonTableOptions::fieldIgnoreRetract(column));
      it != options.end()) {
    aggregation.ignoreRetract =
        PaimonTableOptions::parseBoolean(it->first, it->second);
  }
  const auto& name = aggregation.function;
  if (name == PaimonAggregateFunction::kCollect ||
      name == PaimonAggregateFunction::kListAgg) {
    if (auto it = options.find(PaimonTableOptions::fieldDistinct(column));
        it != options.end()) {
      aggregation.distinct =
          PaimonTableOptions::parseBoolean(it->first, it->second);
    }
  }
  if (name == PaimonAggregateFunction::kListAgg) {
    if (auto it =
            options.find(PaimonTableOptions::fieldListAggDelimiter(column));
        it != options.end()) {
      aggregation.listAggDelimiter = it->second;
    }
  }
  if (name == PaimonAggregateFunction::kNestedUpdate ||
      name == PaimonAggregateFunction::kNestedPartialUpdate) {
    if (auto it = options.find(PaimonTableOptions::fieldNestedKey(column));
        it != options.end()) {
      for (const auto& field : PaimonTableOptions::splitList(it->second)) {
        aggregation.nestedKey.emplace_back(PaimonTableOptions::trim(field));
      }
    }
  }
  if (name == PaimonAggregateFunction::kNestedUpdate) {
    if (auto it = options.find(PaimonTableOptions::fieldCountLimit(column));
        it != options.end()) {
      aggregation.countLimit =
          PaimonTableOptions::parseInteger(it->first, it->second);
    }
  }
  if (name == PaimonAggregateFunction::kMergeMapWithKeyTime) {
    if (auto it = options.find(PaimonTableOptions::fieldTsField(column));
        it != options.end()) {
      aggregation.tsField = it->second;
    }
  }
  return aggregation;
}

// Resolves the aggregate function of every column of an aggregation table as
// Paimon Java's AggregateMergeFunction.getAggFuncName does.
std::unordered_map<std::string, FieldAggregation> parseFieldAggregations(
    const RowTypePtr& rowType,
    const std::vector<std::string>& primaryKeys,
    const std::vector<std::string>& sequenceFields,
    const std::unordered_map<std::string, std::string>& options) {
  std::unordered_map<std::string, FieldAggregation> fieldAggregations;
  for (const auto& name : rowType->names()) {
    std::string function;
    if (contains(sequenceFields, name)) {
      function = PaimonAggregateFunction::kLastValue;
    } else if (contains(primaryKeys, name)) {
      function = PaimonAggregateFunction::kPrimaryKey;
    } else {
      function = aggregateFunctionOption(name, options)
                     .value_or(PaimonAggregateFunction::kLastNonNullValue);
    }
    fieldAggregations.emplace(
        name, makeFieldAggregation(std::move(function), name, options));
  }
  return fieldAggregations;
}

// Parses the 'fields.<sequence fields>.sequence-group' options of a
// partial-update table as Paimon Java's PartialUpdateMergeFunction.Factory
// does. Java takes the options in hash order, which decides the group of a
// column in more than one group, so such a column fails here.
std::vector<SequenceGroup> parseSequenceGroups(
    const RowTypePtr& rowType,
    const std::unordered_map<std::string, std::string>& options) {
  constexpr std::string_view kPrefix{"fields."};
  constexpr std::string_view kSuffix{".sequence-group"};
  std::vector<std::string> keys;
  for (const auto& [key, _] : options) {
    if (key.size() > kPrefix.size() + kSuffix.size() &&
        key.starts_with(kPrefix) && key.ends_with(kSuffix)) {
      keys.push_back(key);
    }
  }
  std::sort(keys.begin(), keys.end());
  const auto checkColumn = [&](const std::string& name) {
    VELOX_USER_CHECK(
        rowType->containsChild(name),
        "Unknown Paimon sequence group column: {}",
        name);
  };
  std::vector<SequenceGroup> groups;
  // Index in 'groups' of the group of each column.
  folly::F14FastMap<std::string, size_t> columnGroups;
  for (const auto& key : keys) {
    const auto index = groups.size();
    SequenceGroup group;
    group.sequenceFields = PaimonTableOptions::splitList(
        std::string_view(key).substr(
            kPrefix.size(), key.size() - kPrefix.size() - kSuffix.size()));
    // Only a key of commas, such as 'fields.,.sequence-group', has none. Such a
    // group would compare no rows and never update its columns.
    VELOX_USER_CHECK(
        !group.sequenceFields.empty(),
        "Paimon sequence group must have a sequence field: {}",
        key);
    for (const auto& name : group.sequenceFields) {
      checkColumn(name);
    }
    for (auto& name : PaimonTableOptions::splitList(options.at(key))) {
      checkColumn(name);
      // A sequence field that its own group lists stays a sequence field, as
      // in Paimon Java.
      if (contains(group.sequenceFields, name)) {
        continue;
      }
      VELOX_USER_CHECK(
          columnGroups.emplace(name, index).second,
          "Paimon sequence groups define a column more than once: {}",
          name);
      group.fields.push_back(std::move(name));
    }
    for (const auto& name : group.sequenceFields) {
      const auto [it, inserted] = columnGroups.emplace(name, index);
      if (!inserted) {
        VELOX_USER_CHECK_EQ(
            it->second,
            index,
            "Paimon sequence groups define a column more than once: {}",
            name);
      }
    }
    groups.push_back(std::move(group));
  }
  return groups;
}

// Resolves the aggregate functions of a partial-update table as Paimon Java's
// PartialUpdateMergeFunction.getAggFuncName does.
std::unordered_map<std::string, FieldAggregation>
parsePartialUpdateAggregations(
    const RowTypePtr& rowType,
    const std::vector<std::string>& primaryKeys,
    const std::vector<SequenceGroup>& sequenceGroups,
    const std::unordered_map<std::string, std::string>& options) {
  folly::F14FastSet<std::string> sequenceFields;
  folly::F14FastSet<std::string> groupColumns;
  for (const auto& group : sequenceGroups) {
    sequenceFields.insert(
        group.sequenceFields.begin(), group.sequenceFields.end());
    groupColumns.insert(group.fields.begin(), group.fields.end());
  }
  std::unordered_map<std::string, FieldAggregation> fieldAggregations;
  for (const auto& name : rowType->names()) {
    if (sequenceFields.count(name) > 0) {
      continue;
    }
    std::string function;
    if (contains(primaryKeys, name)) {
      function = PaimonAggregateFunction::kPrimaryKey;
    } else {
      auto option = aggregateFunctionOption(name, options);
      if (!option.has_value()) {
        continue;
      }
      if (groupColumns.count(name) == 0) {
        VELOX_USER_CHECK_EQ(
            *option,
            PaimonAggregateFunction::kLastNonNullValue,
            "Paimon partial-update column takes an aggregate function "
            "outside of a sequence group: {}",
            name);
      }
      function = std::move(*option);
    }
    fieldAggregations.emplace(
        name, makeFieldAggregation(std::move(function), name, options));
  }
  return fieldAggregations;
}

// Parses the options of a partial-update table into 'mergeOptions' and checks
// them as Paimon Java's PartialUpdateMergeFunction.Factory does.
void parsePartialUpdateOptions(
    const RowTypePtr& rowType,
    const std::vector<std::string>& primaryKeys,
    const std::unordered_map<std::string, std::string>& options,
    PaimonTableHandle::MergeOptions& mergeOptions) {
  if (auto it =
          options.find(PaimonTableOptions::kPartialUpdateRemoveRecordOnDelete);
      it != options.end()) {
    mergeOptions.partialUpdateRemoveRecordOnDelete =
        PaimonTableOptions::parseBoolean(it->first, it->second);
  }
  mergeOptions.sequenceGroups = parseSequenceGroups(rowType, options);
  mergeOptions.fieldAggregations = parsePartialUpdateAggregations(
      rowType, primaryKeys, mergeOptions.sequenceGroups, options);

  const auto removeRecordIt = options.find(
      PaimonTableOptions::kPartialUpdateRemoveRecordOnSequenceGroup);
  if (mergeOptions.partialUpdateRemoveRecordOnDelete) {
    VELOX_USER_CHECK(
        !mergeOptions.ignoreDelete,
        "Paimon table options '{}' and '{}' cannot both be true",
        PaimonTableOptions::kIgnoreDelete,
        PaimonTableOptions::kPartialUpdateRemoveRecordOnDelete);
  }
  if (removeRecordIt != options.end()) {
    VELOX_USER_CHECK(
        !mergeOptions.ignoreDelete,
        "Paimon table option '{}' cannot be set when '{}' is true",
        PaimonTableOptions::kPartialUpdateRemoveRecordOnSequenceGroup,
        PaimonTableOptions::kIgnoreDelete);
  }
  if (mergeOptions.partialUpdateRemoveRecordOnDelete) {
    VELOX_USER_CHECK(
        mergeOptions.sequenceGroups.empty(),
        "Paimon table option '{}' cannot be true for a table with sequence "
        "groups",
        PaimonTableOptions::kPartialUpdateRemoveRecordOnDelete);
  }
  if (removeRecordIt == options.end()) {
    return;
  }
  for (auto& name : PaimonTableOptions::splitList(removeRecordIt->second)) {
    const bool sequenceField = std::any_of(
        mergeOptions.sequenceGroups.begin(),
        mergeOptions.sequenceGroups.end(),
        [&](const auto& group) {
          return contains(group.sequenceFields, name);
        });
    VELOX_USER_CHECK(
        sequenceField,
        "Paimon table option '{}' names a column that is not a sequence "
        "field: {}",
        PaimonTableOptions::kPartialUpdateRemoveRecordOnSequenceGroup,
        name);
    mergeOptions.partialUpdateRemoveRecordOnSequenceGroup.push_back(
        std::move(name));
  }
}

// Parses the merge-on-read options of a primary-key table as Paimon Java's
// CoreOptions does, and checks them as its SchemaValidation does. Merges keep
// DELETE and UPDATE_BEFORE rows if 'auditLog'.
PaimonTableHandle::MergeOptions parseMergeOptions(
    PaimonTableType tableType,
    const RowTypePtr& rowType,
    const std::vector<std::string>& primaryKeys,
    const std::unordered_map<std::string, std::string>& options,
    bool auditLog) {
  PaimonTableHandle::MergeOptions mergeOptions;
  if (tableType != PaimonTableType::kPrimaryKey) {
    return mergeOptions;
  }
  mergeOptions.keepDeletes = auditLog;
  if (auto it = options.find(PaimonTableOptions::kMergeEngine);
      it != options.end()) {
    mergeOptions.mergeEngine = paimonMergeEngineFromString(it->second);
  }
  for (const auto* key :
       {PaimonTableOptions::kIgnoreDelete,
        PaimonTableOptions::kFirstRowIgnoreDelete,
        PaimonTableOptions::kDeduplicateIgnoreDelete,
        PaimonTableOptions::kPartialUpdateIgnoreDelete}) {
    if (auto it = options.find(key); it != options.end()) {
      mergeOptions.ignoreDelete =
          PaimonTableOptions::parseBoolean(key, it->second);
      break;
    }
  }
  if (auto it = options.find(PaimonTableOptions::kSequenceField);
      it != options.end()) {
    // Java's String.split drops trailing empty fields before each field is
    // trimmed.
    std::unordered_set<std::string> names;
    for (const auto& field : PaimonTableOptions::splitList(it->second)) {
      std::string name{PaimonTableOptions::trim(field)};
      VELOX_USER_CHECK(
          rowType->containsChild(name),
          "Unknown Paimon sequence field: {}",
          name);
      VELOX_USER_CHECK(
          names.insert(name).second,
          "Duplicate Paimon sequence field: {}",
          name);
      mergeOptions.sequenceFields.push_back(std::move(name));
    }
  }
  if (auto it = options.find(PaimonTableOptions::kSequenceFieldSortOrder);
      it != options.end()) {
    std::string order{it->second};
    folly::toLowerAscii(order);
    VELOX_USER_CHECK(
        order == "ascending" || order == "descending",
        "Unknown Paimon sequence.field.sort-order: {}",
        it->second);
    mergeOptions.sequenceFieldsAscending = order == "ascending";
  }
  if (auto it = options.find(PaimonTableOptions::kSequenceSnapshotOrdering);
      it != options.end()) {
    mergeOptions.sequenceSnapshotOrdering =
        PaimonTableOptions::parseBoolean(it->first, it->second);
  }
  VELOX_USER_CHECK(
      mergeOptions.sequenceFields.empty() ||
          mergeOptions.mergeEngine != PaimonMergeEngine::kFirstRow,
      "Paimon first-row merge engine does not support sequence.field");

  // Paimon Java's CoreOptions.lookupStrategy().
  mergeOptions.needLookup =
      mergeOptions.mergeEngine == PaimonMergeEngine::kFirstRow;
  if (auto it = options.find(PaimonTableOptions::kChangelogProducer);
      it != options.end()) {
    mergeOptions.needLookup |=
        parseChangelogProducer(it->second) == PaimonChangelogProducer::kLookup;
  }
  for (const auto* key :
       {PaimonTableOptions::kDeletionVectorsEnabled,
        PaimonTableOptions::kForceLookup}) {
    if (auto it = options.find(key); it != options.end()) {
      mergeOptions.needLookup |=
          PaimonTableOptions::parseBoolean(key, it->second);
    }
  }

  if (mergeOptions.mergeEngine == PaimonMergeEngine::kAggregation ||
      mergeOptions.mergeEngine == PaimonMergeEngine::kPartialUpdate) {
    if (auto it =
            options.find(PaimonTableOptions::kAggregationRemoveRecordOnDelete);
        it != options.end()) {
      mergeOptions.aggregationRemoveRecordOnDelete =
          PaimonTableOptions::parseBoolean(it->first, it->second);
    }
  }
  if (mergeOptions.mergeEngine == PaimonMergeEngine::kAggregation) {
    mergeOptions.fieldAggregations = parseFieldAggregations(
        rowType, primaryKeys, mergeOptions.sequenceFields, options);
  }
  if (mergeOptions.mergeEngine == PaimonMergeEngine::kPartialUpdate) {
    parsePartialUpdateOptions(rowType, primaryKeys, options, mergeOptions);
  }
  return mergeOptions;
}

// Checks that 'id' is a field ID that no other field of the table has, and adds
// it to 'ids'.
void checkFieldId(int32_t id, std::unordered_set<int32_t>& ids) {
  VELOX_USER_CHECK_GE(id, 0, "Paimon field ID must be nonnegative");
  VELOX_USER_CHECK(ids.insert(id).second, "Duplicate Paimon field ID {}", id);
}

// Checks that 'fieldId' holds the field IDs of the fields nested in a column of
// 'type', and adds them to 'ids'.
void checkNestedFieldIds(
    const Type& type,
    const PaimonFieldId& fieldId,
    std::unordered_set<int32_t>& ids) {
  VELOX_USER_CHECK_EQ(
      fieldId.children.size(),
      type.size(),
      "Paimon field IDs must be aligned to nested fields: field {}",
      fieldId.id);
  for (uint32_t i = 0; i < type.size(); ++i) {
    const auto& child = fieldId.children[i];
    if (type.isRow()) {
      checkFieldId(child.id, ids);
    } else {
      VELOX_USER_CHECK_EQ(
          child.id,
          -1,
          "Paimon array elements and map keys and values must have no field "
          "ID: field {}",
          fieldId.id);
    }
    checkNestedFieldIds(*type.childAt(i), child, ids);
  }
}

} // namespace

// static
void PaimonTableHandle::Schema::check(
    const std::unordered_map<int64_t, Schema>& schemas,
    int64_t schemaId,
    const RowType& rowType,
    const std::vector<PaimonFieldId>& fieldIds) {
  if (schemas.empty()) {
    return;
  }
  for (const auto& [id, schema] : schemas) {
    VELOX_USER_CHECK_GE(id, 0, "Paimon schema ID must be nonnegative");
    VELOX_USER_CHECK_NOT_NULL(
        schema.rowType, "Paimon schema must have columns: {}", id);
    VELOX_USER_CHECK_EQ(
        schema.fieldIds.size(),
        schema.rowType->size(),
        "Paimon field IDs must be aligned to the columns of schema {}",
        id);
    std::unordered_set<int32_t> ids;
    for (column_index_t i = 0; i < schema.rowType->size(); ++i) {
      checkFieldId(schema.fieldIds[i].id, ids);
      checkNestedFieldIds(*schema.rowType->childAt(i), schema.fieldIds[i], ids);
    }
  }
  const auto it = schemas.find(schemaId);
  VELOX_USER_CHECK(
      it != schemas.end(),
      "Paimon table schemas must include the current schema: {}",
      schemaId);
  const auto& [_, current] = *it;
  VELOX_USER_CHECK(
      *current.rowType == rowType,
      "Paimon schema must have the columns of the table: {}",
      schemaId);
  VELOX_USER_CHECK(
      current.fieldIds == fieldIds,
      "Paimon schema must have the field IDs of the table: {}",
      schemaId);
}

// static
folly::dynamic PaimonTableHandle::Schema::serialize(
    const std::unordered_map<int64_t, Schema>& schemas) {
  std::vector<int64_t> ids;
  ids.reserve(schemas.size());
  for (const auto& [id, _] : schemas) {
    ids.push_back(id);
  }
  std::sort(ids.begin(), ids.end());
  auto schemaObjects = folly::dynamic::array();
  for (const auto id : ids) {
    const auto& schema = schemas.at(id);
    auto schemaFieldIds = folly::dynamic::array();
    for (const auto& fieldId : schema.fieldIds) {
      schemaFieldIds.push_back(fieldId.serialize());
    }
    folly::dynamic schemaObject = folly::dynamic::object;
    schemaObject["id"] = id;
    schemaObject["rowType"] = schema.rowType->serialize();
    schemaObject["fieldIds"] = std::move(schemaFieldIds);
    schemaObjects.push_back(std::move(schemaObject));
  }
  return schemaObjects;
}

// static
std::unordered_map<int64_t, PaimonTableHandle::Schema>
PaimonTableHandle::Schema::deserialize(
    const folly::dynamic& array,
    void* context) {
  VELOX_USER_CHECK(array.isArray(), "Expected Paimon schema array");
  std::unordered_map<int64_t, Schema> schemas;
  for (const auto& schemaObject : array) {
    Schema schema{
        .rowType = ISerializable::deserialize<RowType>(
            schemaObject.at("rowType"), context),
        .fieldIds = {}};
    for (const auto& fieldId : schemaObject.at("fieldIds")) {
      schema.fieldIds.push_back(PaimonFieldId::create(fieldId));
    }
    const auto id = schemaObject.at("id").asInt();
    const bool inserted = schemas.emplace(id, std::move(schema)).second;
    VELOX_USER_CHECK(inserted, "Duplicate Paimon schema: {}", id);
  }
  return schemas;
}

// static
PaimonFieldId PaimonTableHandle::fieldIdFromColumnId(
    const std::string& name,
    int32_t id,
    const Type& type) {
  VELOX_USER_CHECK(
      !type.isRow(),
      "Paimon table handle must have the field IDs of nested row fields: {}",
      name);
  PaimonFieldId fieldId{.id = id, .children = {}};
  fieldId.children.reserve(type.size());
  for (uint32_t i = 0; i < type.size(); ++i) {
    fieldId.children.push_back(fieldIdFromColumnId(name, -1, *type.childAt(i)));
  }
  return fieldId;
}

// static
PaimonTableHandle::MergeOptions PaimonTableHandle::MergeOptions::parse(
    const RowTypePtr& rowType,
    const std::vector<std::string>& primaryKeys,
    const std::unordered_map<std::string, std::string>& options) {
  return parseMergeOptions(
      PaimonTableType::kPrimaryKey,
      rowType,
      primaryKeys,
      options,
      /*auditLog=*/false);
}

PaimonTableHandle::PaimonTableHandle(
    std::string connectorId,
    std::string tableName,
    int64_t schemaId,
    RowTypePtr rowType,
    std::vector<PaimonFieldId> fieldIds,
    PaimonTableType tableType,
    std::vector<std::string> partitionKeys,
    std::unordered_map<std::string, std::string> options,
    common::SubfieldFilters subfieldFilters,
    core::TypedExprPtr remainingFilter,
    std::vector<connector::FileColumnHandlePtr> filterColumnHandles,
    double sampleRate,
    std::string dbName,
    std::vector<std::string> primaryKeys,
    std::unordered_map<int64_t, Schema> schemas,
    bool auditLog)
    : connector::FileTableHandle(
          std::move(connectorId),
          std::move(tableName),
          std::move(dbName),
          std::move(subfieldFilters),
          std::move(remainingFilter),
          storedDataColumns(rowType, partitionKeys, filterColumnHandles),
          /*tableParameters=*/{},
          sampleRate,
          /*requiredSubfieldsComplete=*/false),
      schemaId_(schemaId),
      rowType_(std::move(rowType)),
      fieldIds_(std::move(fieldIds)),
      tableType_(tableType),
      partitionKeys_(std::move(partitionKeys)),
      options_(std::move(options)),
      filterColumnHandles_(std::move(filterColumnHandles)),
      primaryKeys_(std::move(primaryKeys)),
      nonPartitionPrimaryKeys_(
          checkPrimaryKeys(tableType_, rowType_, primaryKeys_, partitionKeys_)),
      mergeOptions_(parseMergeOptions(
          tableType_,
          rowType_,
          primaryKeys_,
          options_,
          auditLog)),
      schemas_(std::move(schemas)),
      auditLog_(auditLog) {
  VELOX_USER_CHECK_GE(schemaId_, 0, "Paimon schema ID must be nonnegative");
  VELOX_USER_CHECK_EQ(
      fieldIds_.size(),
      rowType_->size(),
      "Paimon field IDs must be aligned to table columns");
  std::unordered_set<int32_t> ids;
  for (column_index_t i = 0; i < rowType_->size(); ++i) {
    checkFieldId(fieldIds_[i].id, ids);
    checkNestedFieldIds(*rowType_->childAt(i), fieldIds_[i], ids);
  }
  Schema::check(schemas_, schemaId_, *rowType_, fieldIds_);
  VELOX_USER_CHECK(
      std::isfinite(sampleRate) && sampleRate > 0 && sampleRate <= 1,
      "Paimon sample rate must be finite and in (0, 1]");
}

std::string PaimonTableHandle::toString() const {
  return fmt::format(
      "PaimonTableHandle[table {}{}, schemaId {}, tableType {}, dataColumns "
      "{}, sampleRate {}]",
      name(),
      auditLog_ ? " audit_log" : "",
      schemaId_,
      tableType_,
      dataColumns()->toString(),
      sampleRate());
}

folly::dynamic PaimonTableHandle::serialize() const {
  for (const auto& [subfield, filter] : subfieldFilters()) {
    VELOX_USER_CHECK_NOT_NULL(
        filter,
        "Null filter for subfield '{}' in table '{}'",
        subfield.toString(),
        name());
  }

  folly::dynamic obj = serializeFileFields("PaimonTableHandle");
  obj["version"] = kSerdeVersion;
  obj["schemaId"] = schemaId_;
  obj["rowType"] = rowType_->serialize();
  auto fieldIds = folly::dynamic::array();
  for (const auto& fieldId : fieldIds_) {
    fieldIds.push_back(fieldId.serialize());
  }
  obj["fieldIds"] = std::move(fieldIds);
  obj["tableType"] = paimonTableTypeString(tableType_);
  obj["partitionKeys"] = ISerializable::serialize(partitionKeys_);
  obj["options"] = folly::dynamic::object;
  for (const auto& [key, value] : options_) {
    obj["options"][key] = value;
  }
  if (!primaryKeys_.empty()) {
    obj["primaryKeys"] = ISerializable::serialize(primaryKeys_);
  }
  if (!schemas_.empty()) {
    obj["schemas"] = Schema::serialize(schemas_);
  }
  if (auditLog_) {
    obj["auditLog"] = true;
  }
  return obj;
}

ConnectorTableHandlePtr PaimonTableHandle::create(
    const folly::dynamic& obj,
    void* context) {
  VELOX_USER_CHECK(
      obj.at("version").isInt() && obj.at("version").asInt() == kSerdeVersion,
      "Unsupported Paimon table handle wire version");

  std::string connectorId;
  std::string tableName;
  std::string dbName;
  double sampleRate{1.0};
  core::TypedExprPtr remainingFilter;
  common::SubfieldFilters filters;
  std::vector<connector::FileColumnHandlePtr> filterColumns;
  VELOX_USER_CHECK(
      obj["subfieldFilters"].isArray(), "Expected Paimon filter array");
  if (auto it = obj.find("filterColumnHandles"); it != obj.items().end()) {
    VELOX_USER_CHECK(
        it->second.isArray(), "Expected Paimon filter column handle array");
  }
  deserializeFileFields(
      obj,
      context,
      connectorId,
      tableName,
      filters,
      remainingFilter,
      filterColumns,
      sampleRate,
      dbName);
  VELOX_USER_CHECK_EQ(
      filters.size(),
      obj["subfieldFilters"].size(),
      "Duplicate Paimon subfield filter");
  if (auto it = obj.find("remainingFilter");
      it != obj.items().end() && !it->second.isNull()) {
    VELOX_USER_CHECK_NOT_NULL(
        remainingFilter, "Invalid Paimon remaining filter");
  }

  std::unordered_map<std::string, std::string> options;
  for (const auto& [key, value] : obj.at("options").items()) {
    options.emplace(key.asString(), value.asString());
  }
  std::vector<std::string> primaryKeys;
  if (auto it = obj.find("primaryKeys"); it != obj.items().end()) {
    primaryKeys =
        ISerializable::deserialize<std::vector<std::string>>(it->second);
  }
  auto rowType =
      ISerializable::deserialize<RowType>(obj.at("rowType"), context);
  const auto& fieldIdObjects = obj.at("fieldIds");
  VELOX_USER_CHECK(fieldIdObjects.isArray(), "Expected Paimon field ID array");
  VELOX_USER_CHECK_EQ(
      fieldIdObjects.size(),
      rowType->size(),
      "Paimon field IDs must be aligned to table columns");
  std::vector<PaimonFieldId> fieldIds;
  fieldIds.reserve(fieldIdObjects.size());
  for (column_index_t i = 0; i < rowType->size(); ++i) {
    const auto& fieldIdObject = fieldIdObjects[i];
    if (!fieldIdObject.isInt()) {
      fieldIds.emplace_back(PaimonFieldId::create(fieldIdObject));
      continue;
    }
    // Handles serialized before nested field IDs held one ID per column.
    const auto fieldId =
        PaimonFieldId::create(folly::dynamic::object("id", fieldIdObject));
    fieldIds.emplace_back(fieldIdFromColumnId(
        rowType->nameOf(i), fieldId.id, *rowType->childAt(i)));
  }
  std::unordered_map<int64_t, Schema> schemas;
  if (auto it = obj.find("schemas"); it != obj.items().end()) {
    schemas = Schema::deserialize(it->second, context);
  }

  return std::make_shared<PaimonTableHandle>(
      std::move(connectorId),
      std::move(tableName),
      ISerializable::deserialize<int64_t>(obj.at("schemaId")),
      std::move(rowType),
      std::move(fieldIds),
      paimonTableTypeFromString(obj.at("tableType").asString()),
      ISerializable::deserialize<std::vector<std::string>>(
          obj.at("partitionKeys")),
      std::move(options),
      std::move(filters),
      std::move(remainingFilter),
      std::move(filterColumns),
      sampleRate,
      std::move(dbName),
      std::move(primaryKeys),
      std::move(schemas),
      obj.getDefault("auditLog", false).asBool());
}

void PaimonTableHandle::registerSerDe() {
  DeserializationWithContextRegistryForSharedPtr().Register(
      "PaimonTableHandle", create);
}

} // namespace facebook::velox::connector::paimon
