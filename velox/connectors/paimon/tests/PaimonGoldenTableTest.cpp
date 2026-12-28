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

// Reads tables that Paimon Java wrote, with the splits Paimon Java planned for
// them, and checks the rows against what Paimon Java read from the same
// splits. The cases live in examples/golden; see the README there.

#include <fstream>
#include <sstream>

#include <folly/init/Init.h>
#include <folly/json.h>
#include <gtest/gtest.h>

#include "velox/common/caching/FileHandle.h"
#include "velox/common/encode/Base64.h"
#include "velox/connectors/ConnectorRegistry.h"
#include "velox/connectors/paimon/PaimonColumnHandle.h"
#include "velox/connectors/paimon/PaimonConfig.h"
#include "velox/connectors/paimon/PaimonConnector.h"
#include "velox/connectors/paimon/PaimonConnectorSplit.h"
#include "velox/connectors/paimon/PaimonRowKind.h"
#include "velox/connectors/paimon/PaimonSpecialFields.h"
#include "velox/connectors/paimon/PaimonTableHandle.h"
#include "velox/connectors/paimon/compact/MergeTreeReader.h"
#include "velox/dwio/common/tests/utils/DataFiles.h"
#include "velox/dwio/nimble/selective/SelectiveNimbleReader.h"
#include "velox/dwio/orc/reader/OrcReader.h"
#include "velox/exec/tests/utils/AssertQueryBuilder.h"
#include "velox/exec/tests/utils/HiveConnectorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/exec/tests/utils/QueryAssertions.h"
#include "velox/type/HugeInt.h"
#include "velox/type/fbhive/HiveTypeParser.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::connector::paimon {
namespace {

const std::string kPaimonConnectorId{"test-paimon"};

folly::dynamic readJson(const std::string& path) {
  std::ifstream file(path);
  VELOX_CHECK(file.good(), "Cannot open golden file: {}", path);
  std::stringstream contents;
  contents << file.rdbuf();
  return folly::parseJson(contents.str());
}

// Returns 'type' with each map replaced by an array of its (key, value)
// entries, whose order comparisons of maps ignore.
TypePtr entryArrays(const TypePtr& type) {
  switch (type->kind()) {
    case TypeKind::MAP:
      return ARRAY(ROW(
          {{"key", entryArrays(type->childAt(0))},
           {"value", entryArrays(type->childAt(1))}}));
    case TypeKind::ARRAY:
      return ARRAY(entryArrays(type->childAt(0)));
    case TypeKind::ROW: {
      const auto& rowType = type->asRow();
      std::vector<TypePtr> children;
      children.reserve(rowType.size());
      for (const auto& child : rowType.children()) {
        children.emplace_back(entryArrays(child));
      }
      return ROW(
          std::vector<std::string>(rowType.names()), std::move(children));
    }
    case TypeKind::BOOLEAN:
    case TypeKind::TINYINT:
    case TypeKind::SMALLINT:
    case TypeKind::INTEGER:
    case TypeKind::BIGINT:
    case TypeKind::HUGEINT:
    case TypeKind::REAL:
    case TypeKind::DOUBLE:
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY:
    case TypeKind::TIMESTAMP:
    case TypeKind::UNKNOWN:
    case TypeKind::FUNCTION:
    case TypeKind::OPAQUE:
    case TypeKind::INVALID:
      return type;
    default:
      VELOX_FAIL("Unknown TypeKind: {}", static_cast<int>(type->kind()));
  }
}

// Returns 'vector', a vector whose maps, arrays and rows are flat, with each
// map replaced by an array of its (key, value) entries.
VectorPtr entryArrays(const VectorPtr& vector) {
  auto* pool = vector->pool();
  switch (vector->typeKind()) {
    case TypeKind::MAP: {
      const auto* map = vector->asChecked<MapVector>();
      std::vector<VectorPtr> fields{
          entryArrays(map->mapKeys()), entryArrays(map->mapValues())};
      const auto size = fields[0]->size();
      const auto entryType =
          ROW({{"key", fields[0]->type()}, {"value", fields[1]->type()}});
      auto entries = std::make_shared<RowVector>(
          pool, entryType, /*nulls=*/nullptr, size, std::move(fields));
      return std::make_shared<ArrayVector>(
          pool,
          entryArrays(vector->type()),
          map->nulls(),
          map->size(),
          map->offsets(),
          map->sizes(),
          std::move(entries));
    }
    case TypeKind::ARRAY: {
      const auto* array = vector->asChecked<ArrayVector>();
      return std::make_shared<ArrayVector>(
          pool,
          entryArrays(vector->type()),
          array->nulls(),
          array->size(),
          array->offsets(),
          array->sizes(),
          entryArrays(array->elements()));
    }
    case TypeKind::ROW: {
      const auto* row = vector->asChecked<RowVector>();
      std::vector<VectorPtr> children;
      children.reserve(row->childrenSize());
      for (const auto& child : row->children()) {
        children.emplace_back(entryArrays(child));
      }
      return std::make_shared<RowVector>(
          pool,
          entryArrays(vector->type()),
          row->nulls(),
          row->size(),
          std::move(children));
    }
    case TypeKind::BOOLEAN:
    case TypeKind::TINYINT:
    case TypeKind::SMALLINT:
    case TypeKind::INTEGER:
    case TypeKind::BIGINT:
    case TypeKind::HUGEINT:
    case TypeKind::REAL:
    case TypeKind::DOUBLE:
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY:
    case TypeKind::TIMESTAMP:
    case TypeKind::UNKNOWN:
    case TypeKind::FUNCTION:
    case TypeKind::OPAQUE:
    case TypeKind::INVALID:
      return vector;
    default:
      VELOX_FAIL("Unknown TypeKind: {}", static_cast<int>(vector->typeKind()));
  }
}

// Returns the unscaled value of 'json', a decimal of type 'type' as Java's
// BigDecimal.toPlainString() writes it, with as many fractional digits as the
// scale of 'type'.
int128_t unscaledValue(const folly::dynamic& json, const Type& type) {
  auto digits = json.asString();
  const auto [_, scale] = getDecimalPrecisionScale(type);
  const auto point = digits.find('.');
  const auto numFractionalDigits =
      point == std::string::npos ? 0 : digits.size() - point - 1;
  VELOX_CHECK_EQ(
      numFractionalDigits,
      scale,
      "Decimal in a golden table must have the digits of its scale: {}",
      digits);
  if (point != std::string::npos) {
    digits.erase(point, 1);
  }
  return HugeInt::parse(digits);
}

// Returns the value of 'json', a value of expected.json, as a Variant of
// 'type', with maps as entryArrays() returns them.
Variant toVariant(const folly::dynamic& json, const TypePtr& type) {
  if (json.isNull()) {
    return Variant::null(entryArrays(type)->kind());
  }
  switch (type->kind()) {
    case TypeKind::BOOLEAN:
      return Variant(json.asBool());
    case TypeKind::TINYINT:
      return Variant(static_cast<int8_t>(json.asInt()));
    case TypeKind::SMALLINT:
      return Variant(static_cast<int16_t>(json.asInt()));
    case TypeKind::INTEGER:
      return Variant(static_cast<int32_t>(json.asInt()));
    case TypeKind::BIGINT:
      if (type->isDecimal()) {
        return Variant(static_cast<int64_t>(unscaledValue(json, *type)));
      }
      return Variant(static_cast<int64_t>(json.asInt()));
    case TypeKind::HUGEINT:
      VELOX_CHECK(type->isDecimal());
      return Variant(unscaledValue(json, *type));
    case TypeKind::REAL:
      return Variant(static_cast<float>(json.asDouble()));
    case TypeKind::DOUBLE:
      return Variant(json.asDouble());
    case TypeKind::VARCHAR:
      return Variant(json.asString());
    case TypeKind::VARBINARY:
      return Variant::binary(encoding::Base64::decode(json.asString()));
    case TypeKind::ARRAY: {
      std::vector<Variant> elements;
      for (const auto& element : json) {
        elements.emplace_back(toVariant(element, type->childAt(0)));
      }
      return Variant::array(std::move(elements));
    }
    case TypeKind::MAP: {
      std::vector<Variant> entries;
      for (const auto& entry : json) {
        entries.emplace_back(
            Variant::row(
                {toVariant(entry[0], type->childAt(0)),
                 toVariant(entry[1], type->childAt(1))}));
      }
      return Variant::array(std::move(entries));
    }
    case TypeKind::ROW: {
      std::vector<Variant> children;
      for (size_t i = 0; i < type->size(); ++i) {
        children.emplace_back(toVariant(json[i], type->childAt(i)));
      }
      return Variant::row(std::move(children));
    }
    default:
      VELOX_NYI("Unsupported type in a golden table: {}", type->toString());
  }
}

// One table that Paimon Java wrote, the splits it planned and the rows it read.
struct GoldenTable {
  RowTypePtr rowType;
  std::shared_ptr<PaimonTableHandle> tableHandle;
  std::vector<std::shared_ptr<ConnectorSplit>> splits;
  exec::test::MaterializedRowMultiset expectedRows;
  // Handle of the audit_log table of the table, which the reads of rowkind and
  // _SEQUENCE_NUMBER scan.
  std::shared_ptr<PaimonTableHandle> auditLogTableHandle;
  // Columns of the rows that the audit_log table of Paimon Java read: rowkind,
  // _SEQUENCE_NUMBER for a primary-key table, and then the columns of the
  // table.
  RowTypePtr auditLogType;
  exec::test::MaterializedRowMultiset auditLogRows;
};

GoldenTable readGoldenTable(const std::string& name) {
  const auto directory = test::getDataFilePath(
      "velox/connectors/paimon/tests", "examples/golden/" + name);

  GoldenTable golden;
  const auto table = readJson(directory + "/table.json");
  std::vector<std::string> names;
  std::vector<TypePtr> types;
  std::vector<PaimonFieldId> fieldIds;
  type::fbhive::HiveTypeParser typeParser;
  for (const auto& column : table["columns"]) {
    names.emplace_back(column["name"].asString());
    types.emplace_back(typeParser.parse(column["type"].asString()));
    fieldIds.emplace_back(PaimonFieldId::create(column["fieldId"]));
  }
  golden.rowType = ROW(std::move(names), std::move(types));
  std::vector<std::string> primaryKeys;
  for (const auto& key : table["primaryKeys"]) {
    primaryKeys.emplace_back(key.asString());
  }
  std::vector<std::string> partitionKeys;
  for (const auto& key : table["partitionKeys"]) {
    partitionKeys.emplace_back(key.asString());
  }
  std::unordered_map<std::string, std::string> options;
  for (const auto& [key, value] : table["options"].items()) {
    options.emplace(key.asString(), value.asString());
  }
  const auto tableType = primaryKeys.empty() ? PaimonTableType::kAppendOnly
                                             : PaimonTableType::kPrimaryKey;
  // Tables whose data files have older schemas list them with the current one.
  std::unordered_map<int64_t, PaimonTableHandle::Schema> schemas;
  if (const auto* schemaObjects = table.get_ptr("schemas");
      schemaObjects != nullptr) {
    for (const auto& schemaObject : *schemaObjects) {
      std::vector<std::string> schemaNames;
      std::vector<TypePtr> schemaTypes;
      std::vector<PaimonFieldId> schemaFieldIds;
      for (const auto& column : schemaObject["columns"]) {
        schemaNames.emplace_back(column["name"].asString());
        schemaTypes.emplace_back(typeParser.parse(column["type"].asString()));
        schemaFieldIds.emplace_back(PaimonFieldId::create(column["fieldId"]));
      }
      schemas.emplace(
          schemaObject["id"].asInt(),
          PaimonTableHandle::Schema{
              .rowType = ROW(std::move(schemaNames), std::move(schemaTypes)),
              .fieldIds = std::move(schemaFieldIds)});
    }
  }
  const auto makeTableHandle =
      [&](std::unordered_map<std::string, std::string> tableOptions,
          bool auditLog) {
        return std::make_shared<PaimonTableHandle>(
            kPaimonConnectorId,
            name,
            table["schemaId"].asInt(),
            golden.rowType,
            fieldIds,
            tableType,
            partitionKeys,
            std::move(tableOptions),
            common::SubfieldFilters{},
            /*remainingFilter=*/nullptr,
            std::vector<connector::FileColumnHandlePtr>{},
            /*sampleRate=*/1.0,
            /*dbName=*/"",
            primaryKeys,
            schemas,
            auditLog);
      };
  golden.tableHandle = makeTableHandle(options, /*auditLog=*/false);
  // Like the generator, reads the audit_log table of a primary-key table with
  // _SEQUENCE_NUMBER.
  auto auditLogOptions = options;
  if (tableType == PaimonTableType::kPrimaryKey) {
    auditLogOptions.emplace(
        PaimonTableOptions::kTableReadSequenceNumberEnabled, "true");
  }
  golden.auditLogTableHandle =
      makeTableHandle(std::move(auditLogOptions), /*auditLog=*/true);

  for (auto split : readJson(directory + "/splits.json")) {
    split["connectorId"] = kPaimonConnectorId;
    for (auto& file : split["dataFiles"]) {
      file["filePath"] = directory + "/" + file["filePath"].asString();
      if (auto* deletionFile = file.get_ptr("deletionFile");
          deletionFile != nullptr) {
        (*deletionFile)["path"] =
            directory + "/" + (*deletionFile)["path"].asString();
      }
    }
    golden.splits.emplace_back(PaimonConnectorSplit::create(split));
  }

  for (const auto& row : readJson(directory + "/expected.json")) {
    golden.expectedRows.emplace(toVariant(row, golden.rowType).row());
  }

  std::vector<std::string> auditLogNames{
      std::string(PaimonSpecialFields::kRowKindColumn)};
  std::vector<TypePtr> auditLogTypes{VARCHAR()};
  if (tableType == PaimonTableType::kPrimaryKey) {
    auditLogNames.emplace_back(PaimonSpecialFields::kSequenceNumberColumn);
    auditLogTypes.emplace_back(BIGINT());
  }
  auditLogNames.insert(
      auditLogNames.end(),
      golden.rowType->names().begin(),
      golden.rowType->names().end());
  auditLogTypes.insert(
      auditLogTypes.end(),
      golden.rowType->children().begin(),
      golden.rowType->children().end());
  golden.auditLogType = ROW(std::move(auditLogNames), std::move(auditLogTypes));
  for (const auto& row : readJson(directory + "/audit_log.json")) {
    golden.auditLogRows.emplace(toVariant(row, golden.auditLogType).row());
  }
  return golden;
}

class PaimonGoldenTableTest : public exec::test::HiveConnectorTestBase {
 protected:
  void SetUp() override {
    HiveConnectorTestBase::SetUp();
    nimble::registerSelectiveNimbleReaderFactory();
    orc::registerOrcReaderFactory();
    auto connector = PaimonConnectorFactory().newConnector(
        kPaimonConnectorId,
        std::make_shared<config::ConfigBase>(
            std::unordered_map<std::string, std::string>{}));
    ConnectorRegistry::global().insert(connector->connectorId(), connector);
  }

  void TearDown() override {
    ConnectorRegistry::global().erase(kPaimonConnectorId);
    orc::unregisterOrcReaderFactory();
    nimble::unregisterSelectiveNimbleReaderFactory();
    HiveConnectorTestBase::TearDown();
  }

  // Reads the columns 'outputType' of 'golden' with Velox and compares the
  // rows, and the order of the entries of their maps, with 'expectedRows',
  // which Paimon Java read. The columns are columns of the table, rowkind or
  // _SEQUENCE_NUMBER.
  void assertGoldenRows(
      const GoldenTable& golden,
      const RowTypePtr& outputType,
      const exec::test::MaterializedRowMultiset& expectedRows) {
    connector::ColumnHandleMap assignments;
    for (column_index_t i = 0; i < outputType->size(); ++i) {
      const auto& name = outputType->nameOf(i);
      int32_t fieldId{0};
      if (name == PaimonSpecialFields::kRowKindColumn) {
        fieldId = PaimonSpecialFields::kRowKindFieldId;
      } else if (name == PaimonSpecialFields::kSequenceNumberColumn) {
        fieldId = PaimonSpecialFields::kSequenceNumberFieldId;
      } else {
        fieldId =
            golden.tableHandle->fieldIds()[golden.rowType->getChildIdx(name)]
                .id;
      }
      assignments[name] = std::make_shared<PaimonColumnHandle>(
          name,
          fieldId,
          connector::FileColumnHandle::ColumnType::kRegular,
          outputType->childAt(i));
    }
    // The columns of the audit_log table are those of the table after rowkind
    // and _SEQUENCE_NUMBER.
    const auto plan =
        exec::test::PlanBuilder()
            .startTableScan()
            .connectorId(kPaimonConnectorId)
            .outputType(outputType)
            .tableHandle(
                outputType->containsChild(PaimonSpecialFields::kRowKindColumn)
                    ? golden.auditLogTableHandle
                    : golden.tableHandle)
            .assignments(assignments)
            .endTableScan()
            .planNode();
    const auto result = exec::test::AssertQueryBuilder(plan)
                            .splits(golden.splits)
                            .copyResults(pool());
    EXPECT_TRUE(
        exec::test::assertEqualResults(
            expectedRows,
            entryArrays(outputType),
            {std::static_pointer_cast<RowVector>(entryArrays(result))}));
  }

  // Reads the data files of each split of 'golden', which are files of one
  // bucket, as a compaction of one section, 3 rows at a time, so that keys end
  // across batches. Drops DELETE and UPDATE_BEFORE rows if 'dropDelete'.
  std::vector<RowVectorPtr> readCompaction(
      const GoldenTable& golden,
      bool dropDelete) {
    const auto sessionProperties = std::make_shared<config::ConfigBase>(
        std::unordered_map<std::string, std::string>{});
    const auto connectorQueryCtx =
        ConnectorQueryCtx::Builder()
            .operatorPool(pool())
            .connectorPool(rootPool_.get())
            .sessionProperties(sessionProperties.get())
            .queryId("PaimonGoldenTableTest")
            .taskId("PaimonGoldenTableTest")
            .planNodeId("compaction")
            .build();
    FileHandleFactory fileHandleFactory(
        std::make_unique<SimpleLRUCache<FileHandleKey, FileHandle>>(0),
        std::make_unique<FileHandleGenerator>());
    // The config of the connector of the scans keeps the nanoseconds of
    // timestamps.
    const auto config = std::make_shared<PaimonConfig>(
        ConnectorRegistry::tryGet(kPaimonConnectorId)->connectorConfig());
    const auto& keys = golden.tableHandle->nonPartitionPrimaryKeys();
    std::vector<TypePtr> keyTypes;
    keyTypes.reserve(keys.size());
    for (const auto& key : keys) {
      keyTypes.emplace_back(golden.rowType->findChild(key));
    }
    // A compaction of one section compares no keys, so the precisions of
    // TIMESTAMP keys do not matter.
    const compact::KeyComparator keyComparator(
        ROW(std::vector<std::string>(keys), std::move(keyTypes)),
        std::vector<int32_t>(keys.size(), 0));
    std::vector<RowVectorPtr> batches;
    for (const auto& split : golden.splits) {
      compact::MergeTreeReader reader(
          *golden.tableHandle,
          keyComparator,
          {std::static_pointer_cast<PaimonConnectorSplit>(split)->dataFiles()},
          dropDelete,
          connectorQueryCtx.get(),
          config,
          &fileHandleFactory,
          /*executor=*/nullptr);
      while (auto batch = reader.next(3)) {
        batches.push_back(std::move(batch));
      }
    }
    return batches;
  }
};

TEST_F(PaimonGoldenTableTest, javaTables) {
  // Each case names the layout of the splits Paimon Java planned.
  const std::vector<std::string> cases{
      // A raw split of two append files.
      "append_only",
      // A merge split of three overlapping level-0 files with updates and
      // deletes.
      "deduplicate",
      // A merge split of a level-0 file over a fully compacted file.
      "deduplicate_compacted",
      // A raw split of a compacted first-row table.
      "first_row",
      // A merge split ordered by a sequence field, with a null and a tie.
      "sequence_field",
      // A raw split whose compacted file has a deletion vector.
      "deletion_vectors",
      // A merge split of an aggregation table with retracts and a key that
      // has only an UPDATE_BEFORE row.
      "aggregation",
      // A merge split of an aggregation table whose DELETE rows replace the
      // merged row.
      "aggregation_remove_record_on_delete",
      // A merge split of an aggregation table whose compaction looks up keys.
      "aggregation_lookup",
      // A merge split of an aggregation table whose collection functions order
      // their results as Java's HashSet and HashMap do, with retracts.
      "aggregation_collections",
      // A merge split of an aggregation table whose Roaring bitmaps merge into
      // arrays, runs and a tree of 64-bit keys, with a single-row key and nulls
      // that keep a bitmap stored without runOptimize.
      "aggregation_bitmaps",
      // A merge split of an aggregation table whose theta and HLL sketches
      // merge in list, set and HLL modes, of HLL sketches of other lgK and
      // types, with a single-row key and nulls.
      "aggregation_sketches",
      // A merge split of a partial-update table.
      "partial_update",
      // A merge split of a partial-update table that skips DELETE and
      // UPDATE_BEFORE rows, of which the first of a key sets the merged row.
      "partial_update_ignore_delete",
      // A merge split of a partial-update table whose DELETE rows replace the
      // merged row.
      "partial_update_remove_record_on_delete",
      // A merge split of a partial-update table with sequence groups, aggregate
      // functions in them, retracts and a DELETE that removes a key.
      "partial_update_sequence_group",
      // A merge split of a partial-update table whose sequence group collects
      // arrays and merges maps of older rows.
      "partial_update_collections",
      // A raw split of append files of two schemas, between which a column
      // was renamed, two were widened, one was dropped and another added
      // under its name, and one was added first.
      "append_only_evolved",
      // A merge split of level-0 files of two schemas, between which the key
      // and a column were renamed, a column widened, and a column dropped and
      // another added under its name.
      "deduplicate_evolved",
      // A raw split of a compacted primary-key file of an older schema, since
      // which a column was renamed, one widened, and one dropped and another
      // added under its name.
      "deduplicate_raw_evolved",
      // A merge split of an aggregation table whose summed column was renamed
      // and widened between its two files.
      "aggregation_evolved",
      // The four cases above, written in Nimble rather than ORC.
      "append_only_evolved_nimble",
      "deduplicate_evolved_nimble",
      "deduplicate_raw_evolved_nimble",
      "aggregation_evolved_nimble",
      // A raw split of append files of two schemas, between which a nested
      // row gained a field in the middle and had fields renamed and widened,
      // the rows of an array and a map gained fields first, one replacing a
      // dropped field of its name, and a row had its only field replaced, so
      // that it reads as null from the older file.
      "append_only_nested_evolved",
      // A merge split of level-0 files of two schemas, between which a nested
      // row gained a field in the middle and had one renamed, and a row had
      // its only field replaced.
      "deduplicate_nested_evolved",
      // A merge split of an aggregation table whose nested row gained a field
      // in the middle and whose array rows had a field renamed between its two
      // files.
      "aggregation_nested_evolved",
      // A raw split of append files of two schemas, between which columns and
      // fields of a row, an array and a map changed among integer, floating
      // point, boolean and decimal types, with overflows to null.
      "append_only_cast_evolved",
      // A merge split of level-0 files of two schemas, between which integer,
      // floating point and decimal columns changed types, with an overflow to
      // null.
      "deduplicate_cast_evolved",
      // A raw split of a compacted primary-key file of an older schema, since
      // which an integer column narrowed and a decimal column lost precision.
      "deduplicate_raw_cast_evolved",
      // A merge split of an aggregation table whose summed integer and decimal
      // columns changed types between its two files.
      "aggregation_cast_evolved",
  };
  for (const auto& name : cases) {
    SCOPED_TRACE(name);
    const auto golden = readGoldenTable(name);
    assertGoldenRows(golden, golden.rowType, golden.expectedRows);
    // Reading rowkind or _SEQUENCE_NUMBER reads the rows of Paimon Java's
    // audit_log table, which keeps DELETE and UPDATE_BEFORE rows.
    assertGoldenRows(golden, golden.auditLogType, golden.auditLogRows);
  }
}

// Reads the data files of the splits of each primary-key table as the sections
// of a compaction, and compares the rows with the rows that Paimon Java read
// from the splits. The merged rows keep their kinds and sequence numbers, as
// the rows of Paimon Java's audit_log table do, unless the compaction drops
// DELETE and UPDATE_BEFORE rows, as the reads of the table do.
TEST_F(PaimonGoldenTableTest, compactionReads) {
  const std::vector<std::string> cases{
      "deduplicate",
      "deduplicate_compacted",
      "first_row",
      "sequence_field",
      "deletion_vectors",
      "aggregation",
      "aggregation_remove_record_on_delete",
      "aggregation_lookup",
      "aggregation_collections",
      "aggregation_bitmaps",
      "aggregation_sketches",
      "partial_update",
      "partial_update_ignore_delete",
      "partial_update_remove_record_on_delete",
      "partial_update_sequence_group",
      "partial_update_collections",
      "deduplicate_evolved",
      "deduplicate_raw_evolved",
      "aggregation_evolved",
      "deduplicate_nested_evolved",
      "aggregation_nested_evolved",
      "deduplicate_cast_evolved",
      "deduplicate_raw_cast_evolved",
      "aggregation_cast_evolved",
  };
  for (const auto& name : cases) {
    SCOPED_TRACE(name);
    const auto golden = readGoldenTable(name);
    const auto numColumns = golden.rowType->size();

    std::vector<RowVectorPtr> auditLogBatches;
    for (const auto& batch : readCompaction(golden, /*dropDelete=*/false)) {
      const auto* valueKinds =
          batch->childAt(numColumns + 1)->asChecked<FlatVector<int8_t>>();
      std::vector<VectorPtr> columns{
          makeFlatVector<std::string>(
              batch->size(),
              [&](vector_size_t row) {
                return paimonRowKindString(
                    static_cast<PaimonRowKind>(valueKinds->valueAt(row)));
              }),
          batch->childAt(numColumns)};
      for (column_index_t i = 0; i < numColumns; ++i) {
        columns.emplace_back(batch->childAt(i));
      }
      // The columns of a batch can be longer than the batch.
      auditLogBatches.emplace_back(
          std::static_pointer_cast<RowVector>(entryArrays(
              std::make_shared<RowVector>(
                  pool(),
                  golden.auditLogType,
                  /*nulls=*/nullptr,
                  batch->size(),
                  std::move(columns)))));
    }
    EXPECT_TRUE(
        exec::test::assertEqualResults(
            golden.auditLogRows,
            entryArrays(golden.auditLogType),
            auditLogBatches));

    std::vector<RowVectorPtr> tableBatches;
    for (const auto& batch : readCompaction(golden, /*dropDelete=*/true)) {
      std::vector<VectorPtr> columns(
          batch->children().begin(), batch->children().begin() + numColumns);
      tableBatches.emplace_back(
          std::static_pointer_cast<RowVector>(entryArrays(
              std::make_shared<RowVector>(
                  pool(),
                  golden.rowType,
                  /*nulls=*/nullptr,
                  batch->size(),
                  std::move(columns)))));
    }
    EXPECT_TRUE(
        exec::test::assertEqualResults(
            golden.expectedRows, entryArrays(golden.rowType), tableBatches));
  }
}

} // namespace
} // namespace facebook::velox::connector::paimon

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init(&argc, &argv, false);
  return RUN_ALL_TESTS();
}
