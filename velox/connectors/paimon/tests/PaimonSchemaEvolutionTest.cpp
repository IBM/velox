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

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/memory/Memory.h"

namespace facebook::velox::connector::paimon {
namespace {

PaimonFieldId field(int32_t id, std::vector<PaimonFieldId> children = {}) {
  return PaimonFieldId{.id = id, .children = std::move(children)};
}

// Returns a table whose current schema is schemas[currentId].
std::shared_ptr<PaimonTableHandle> makeTable(
    std::unordered_map<int64_t, PaimonTableHandle::Schema> schemas,
    int64_t currentId) {
  const auto current = schemas.at(currentId);
  return std::make_shared<PaimonTableHandle>(
      "test-paimon",
      "t",
      currentId,
      current.rowType,
      current.fieldIds,
      PaimonTableType::kAppendOnly,
      /*partitionKeys=*/std::vector<std::string>{},
      /*options=*/std::unordered_map<std::string, std::string>{},
      /*subfieldFilters=*/common::SubfieldFilters{},
      /*remainingFilter=*/nullptr,
      /*filterColumnHandles=*/std::vector<connector::FileColumnHandlePtr>{},
      /*sampleRate=*/1.0,
      /*dbName=*/"",
      /*primaryKeys=*/std::vector<std::string>{},
      std::move(schemas));
}

PaimonDataFile makeFile(std::optional<int64_t> schemaId) {
  PaimonDataFile file;
  file.path = "data.orc";
  file.fileFormat = dwio::common::FileFormat::ORC;
  file.schemaId = schemaId;
  return file;
}

// Returns the ScanSpec of a scan that reads all of 'columns'.
std::shared_ptr<common::ScanSpec> readAll(const RowTypePtr& columns) {
  auto scanSpec = std::make_shared<common::ScanSpec>("<root>");
  scanSpec->addAllChildFields(*columns);
  return scanSpec;
}

// Returns the ScanSpec of a scan that reads all of the columns 'names' of
// 'table', and BIGINT columns for names of no column of 'table'.
std::shared_ptr<common::ScanSpec> readColumns(
    const PaimonTableHandle& table,
    const std::vector<std::string>& names) {
  std::vector<TypePtr> types;
  types.reserve(names.size());
  for (const auto& name : names) {
    types.push_back(
        table.rowType()->containsChild(name) ? table.rowType()->findChild(name)
                                             : BIGINT());
  }
  return readAll(ROW(std::vector<std::string>(names), std::move(types)));
}

class PaimonSchemaEvolutionTest : public testing::Test {
 protected:
  static void SetUpTestSuite() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  // Schema 0 wrote the files. Schema 2, the current one, renamed 'B' to 'b2',
  // widened 'a', dropped 'c' and 'D', and added a new 'c' first and new 'd'
  // and 'e'. Schema 1 has the columns of schema 2 and other table options.
  static std::shared_ptr<PaimonTableHandle> evolvedTable() {
    const PaimonTableHandle::Schema old{
        .rowType = ROW(
            {{"a", INTEGER()},
             {"B", VARCHAR()},
             {"c", VARCHAR()},
             {"r", ROW({{"x", BIGINT()}})},
             {"D", DOUBLE()}}),
        .fieldIds = {
            field(1), field(2), field(3), field(4, {field(5)}), field(8)}};
    const PaimonTableHandle::Schema current{
        .rowType = ROW(
            {{"c", BIGINT()},
             {"a", BIGINT()},
             {"b2", VARCHAR()},
             {"r", ROW({{"x", BIGINT()}})},
             {"d", DOUBLE()},
             {"e", VARCHAR()}}),
        .fieldIds = {
            field(6),
            field(1),
            field(2),
            field(4, {field(5)}),
            field(7),
            field(9)}};
    return makeTable({{0, old}, {1, current}, {2, current}}, 2);
  }

  // Returns a table whose column 'v' of field ID 1 schema 0 wrote as 'from'
  // and schema 1 reads as 'to'.
  static std::shared_ptr<PaimonTableHandle> retypedTable(
      const TypePtr& from,
      const PaimonFieldId& fromId,
      const TypePtr& to,
      const PaimonFieldId& toId) {
    return makeTable(
        {{0, {.rowType = ROW("v", from), .fieldIds = {fromId}}},
         {1, {.rowType = ROW("v", to), .fieldIds = {toId}}}},
        1);
  }

  const std::shared_ptr<memory::MemoryPool> pool_{
      memory::memoryManager()->addLeafPool()};
};

TEST_F(PaimonSchemaEvolutionTest, unchangedColumns) {
  const auto table = evolvedTable();
  EXPECT_FALSE(
      PaimonSchemaEvolution(*table, makeFile(std::nullopt)).columnsChanged());
  EXPECT_FALSE(PaimonSchemaEvolution(*table, makeFile(2)).columnsChanged());
  // Changes of table options make schemas with the same columns.
  EXPECT_FALSE(PaimonSchemaEvolution(*table, makeFile(1)).columnsChanged());
  EXPECT_TRUE(PaimonSchemaEvolution(*table, makeFile(0)).columnsChanged());
  // Checks of unchanged columns pass without matching them.
  PaimonSchemaEvolution(*table, makeFile(1))
      .checkColumns(*readAll(table->rowType()));
}

TEST_F(PaimonSchemaEvolutionTest, missingSchema) {
  VELOX_ASSERT_USER_THROW(
      PaimonSchemaEvolution(*evolvedTable(), makeFile(5)),
      "Paimon table handle lacks the schema of a data file: schema 5, "
      "file data.orc");
  const PaimonTableHandle noSchemas(
      "test-paimon",
      "t",
      2,
      ROW("a", BIGINT()),
      {field(1)},
      PaimonTableType::kAppendOnly);
  VELOX_ASSERT_USER_THROW(
      PaimonSchemaEvolution(noSchemas, makeFile(0)),
      "Paimon table handle lacks the schema of a data file: schema 0, "
      "file data.orc");
}

TEST_F(PaimonSchemaEvolutionTest, checkColumns) {
  const auto table = evolvedTable();
  const PaimonSchemaEvolution evolution(*table, makeFile(0));
  // 'a' widens, the file lacks 'c', 'd' and 'e', and 'x' is no table column.
  evolution.checkColumns(
      *readColumns(*table, {"c", "a", "b2", "r", "d", "e", "x"}));
}

TEST_F(PaimonSchemaEvolutionTest, typeChanges) {
  struct TestParam {
    TypePtr from;
    TypePtr to;
    bool supported;

    std::string debugString() const {
      return fmt::format("{} to {}", from->toString(), to->toString());
    }
  };
  const std::vector<TestParam> testSettings{
      {TINYINT(), SMALLINT(), true},
      {TINYINT(), BIGINT(), true},
      {SMALLINT(), INTEGER(), true},
      {INTEGER(), BIGINT(), true},
      {REAL(), DOUBLE(), true},
      // PaimonCast casts these after the read.
      {BIGINT(), INTEGER(), true},
      {INTEGER(), DOUBLE(), true},
      {DOUBLE(), REAL(), true},
      {BOOLEAN(), INTEGER(), true},
      {INTEGER(), BOOLEAN(), true},
      {DOUBLE(), DECIMAL(10, 2), true},
      {DECIMAL(10, 2), DECIMAL(12, 2), true},
      {DECIMAL(10, 2), DECIMAL(10, 3), true},
      {DECIMAL(38, 4), BIGINT(), true},
      {DOUBLE(), BOOLEAN(), false},
      {INTEGER(), VARCHAR(), false},
      {VARCHAR(), INTEGER(), false},
      {INTEGER(), DATE(), false},
      {DATE(), BIGINT(), false},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    const auto table =
        retypedTable(testData.from, field(1), testData.to, field(1));
    const PaimonSchemaEvolution evolution(*table, makeFile(0));
    ASSERT_TRUE(evolution.columnsChanged());
    const auto scanSpec = readColumns(*table, {"v"});
    if (testData.supported) {
      evolution.checkColumns(*scanSpec);
    } else {
      VELOX_ASSERT_THROW_CODE(
          evolution.checkColumns(*scanSpec),
          error_code::kNotImplemented,
          fmt::format(
              "Paimon reader does not support this column type change yet: "
              "column v, {} to {}, file data.orc",
              testData.from->toString(),
              testData.to->toString()));
    }
  }
}

TEST_F(PaimonSchemaEvolutionTest, castColumns) {
  // Schema 0 wrote the file. Schema 1 widened 'a', which readers convert,
  // narrowed 'b', changed the types of 's.x', of the elements of 'l' and of the
  // values of 'm', renamed 'r.x' and narrowed it, replaced the only field of
  // 't', which then reads as null, and added 'z'.
  const PaimonTableHandle::Schema old{
      .rowType = ROW(
          {{"a", INTEGER()},
           {"b", BIGINT()},
           {"s", ROW({{"x", DOUBLE()}, {"y", VARCHAR()}})},
           {"l", ARRAY(DOUBLE())},
           {"m", MAP(VARCHAR(), BIGINT())},
           {"r", ROW("x", BIGINT())},
           {"t", ROW("k", INTEGER())},
           {"c", VARCHAR()}}),
      .fieldIds = {
          field(1),
          field(2),
          field(3, {field(4), field(5)}),
          field(6, {field(-1)}),
          field(7, {field(-1), field(-1)}),
          field(8, {field(9)}),
          field(10, {field(11)}),
          field(12)}};
  const PaimonTableHandle::Schema current{
      .rowType = ROW(
          {{"a", BIGINT()},
           {"b", INTEGER()},
           {"s", ROW({{"x", INTEGER()}, {"y", VARCHAR()}})},
           {"l", ARRAY(DECIMAL(10, 2))},
           {"m", MAP(VARCHAR(), INTEGER())},
           {"r", ROW("y", TINYINT())},
           {"t", ROW("k2", BIGINT())},
           {"c", VARCHAR()},
           {"z", BIGINT()}}),
      .fieldIds = {
          field(1),
          field(2),
          field(3, {field(4), field(5)}),
          field(6, {field(-1)}),
          field(7, {field(-1), field(-1)}),
          field(8, {field(9)}),
          field(10, {field(13)}),
          field(12),
          field(14)}};
  const auto table = makeTable({{0, old}, {1, current}}, 1);
  const PaimonSchemaEvolution evolution(*table, makeFile(0));
  const auto scanSpec = readAll(current.rowType);
  evolution.checkColumns(*scanSpec);

  std::vector<std::string> names;
  std::vector<TypePtr> tableTypes;
  std::vector<TypePtr> readTypes;
  for (const auto& column : evolution.castColumns(*scanSpec)) {
    names.push_back(column.name);
    tableTypes.push_back(column.tableType);
    readTypes.push_back(column.readType);
  }
  EXPECT_THAT(names, testing::ElementsAre("b", "s", "l", "m", "r"));
  EXPECT_EQ(
      *ROW(names, tableTypes),
      *ROW(
          {{"b", INTEGER()},
           {"s", ROW({{"x", INTEGER()}, {"y", VARCHAR()}})},
           {"l", ARRAY(DECIMAL(10, 2))},
           {"m", MAP(VARCHAR(), INTEGER())},
           {"r", ROW("y", TINYINT())}}));
  // Fields keep the names of the table.
  EXPECT_EQ(
      *ROW(names, readTypes),
      *ROW(
          {{"b", BIGINT()},
           {"s", ROW({{"x", DOUBLE()}, {"y", VARCHAR()}})},
           {"l", ARRAY(DOUBLE())},
           {"m", MAP(VARCHAR(), BIGINT())},
           {"r", ROW("y", BIGINT())}}));

  // The file schema of the readers has the same types, and the types of the
  // table for the columns that the file lacks, read as null or widen.
  const auto readerSchema = ROW(
      {{"a", BIGINT()},
       {"b", BIGINT()},
       {"s", ROW({{"x", DOUBLE()}, {"y", VARCHAR()}})},
       {"l", ARRAY(DOUBLE())},
       {"m", MAP(VARCHAR(), BIGINT())},
       {"r", ROW("y", BIGINT())},
       {"t", ROW("k2", BIGINT())},
       {"c", VARCHAR()},
       {"z", BIGINT()}});
  EXPECT_EQ(*evolution.readerSchema(*current.rowType), *readerSchema);

  // A scan that does not read 's.x' or 'r' reads 's' in its own type. The
  // file schema of the readers does not depend on the scan.
  {
    const auto pruned = readColumns(*table, {"s", "b"});
    pruned->childByName("s")->childByName("x")->setConstantValue(
        BaseVector::createNullConstant(INTEGER(), 1, pool_.get()));
    const auto columns = evolution.castColumns(*pruned);
    ASSERT_EQ(columns.size(), 1);
    EXPECT_EQ(columns[0].name, "b");
    EXPECT_EQ(*evolution.readerSchema(*current.rowType), *readerSchema);
  }
}

// Readers of some formats check every field of the file schema against the
// file, so the fields that no scan can read take the types of the file too.
TEST_F(PaimonSchemaEvolutionTest, readerSchema) {
  // Schema 1 changed 'v' from VARCHAR to BIGINT, 'a' from an array to a
  // string, as Paimon Java allows, and the keys of 'm' from VARCHAR to INTEGER,
  // which no scan can read, and widened the values of 'm'.
  const auto table = makeTable(
      {{0,
        {.rowType = ROW(
             {{"v", VARCHAR()},
              {"a", ARRAY(INTEGER())},
              {"m", MAP(VARCHAR(), INTEGER())}}),
         .fieldIds =
             {field(1),
              field(3, {field(-1)}),
              field(2, {field(-1), field(-1)})}}},
       {1,
        {.rowType = ROW(
             {{"v", BIGINT()},
              {"a", VARCHAR()},
              {"m", MAP(INTEGER(), BIGINT())}}),
         .fieldIds = {field(1), field(3), field(2, {field(-1), field(-1)})}}}},
      1);
  const PaimonSchemaEvolution evolution(*table, makeFile(0));
  // Columns that are not table columns keep their types.
  EXPECT_EQ(
      *evolution.readerSchema(*ROW(
          {{"v", BIGINT()},
           {"_SEQUENCE_NUMBER", BIGINT()},
           {"a", VARCHAR()},
           {"m", MAP(INTEGER(), BIGINT())}})),
      *ROW(
          {{"v", VARCHAR()},
           {"_SEQUENCE_NUMBER", BIGINT()},
           {"a", ARRAY(INTEGER())},
           {"m", MAP(VARCHAR(), BIGINT())}}));
}

// Fields nested in rows, arrays and maps match by field ID, so renamed, moved,
// added and dropped fields need no casts, and nor do widened ones.
TEST_F(PaimonSchemaEvolutionTest, nestedFieldChanges) {
  struct TestParam {
    std::string name;
    TypePtr from;
    PaimonFieldId fromId;
    TypePtr to;
    PaimonFieldId toId;

    std::string debugString() const {
      return name;
    }
  };
  const std::vector<TestParam> testSettings{
      {"renamed",
       ROW("x", BIGINT()),
       field(1, {field(2)}),
       ROW("y", BIGINT()),
       field(1, {field(2)})},
      // The new 'x' of another type is another field.
      {"dropped and added under the same name",
       ROW("x", BIGINT()),
       field(1, {field(2)}),
       ROW("x", VARCHAR()),
       field(1, {field(3)})},
      {"added",
       ROW("x", BIGINT()),
       field(1, {field(2)}),
       ROW({{"x", BIGINT()}, {"y", BIGINT()}}),
       field(1, {field(2), field(3)})},
      {"moved",
       ROW({{"x", BIGINT()}, {"y", VARCHAR()}}),
       field(1, {field(2), field(3)}),
       ROW({{"y", VARCHAR()}, {"x", BIGINT()}}),
       field(1, {field(3), field(2)})},
      {"widened",
       ARRAY(ROW("x", INTEGER())),
       field(1, {field(-1, {field(2)})}),
       ARRAY(ROW("x", BIGINT())),
       field(1, {field(-1, {field(2)})})},
      {"array element widened",
       ARRAY(INTEGER()),
       field(1, {field(-1)}),
       ARRAY(BIGINT()),
       field(1, {field(-1)})},
      {"map value widened",
       MAP(VARCHAR(), INTEGER()),
       field(1, {field(-1), field(-1)}),
       MAP(VARCHAR(), BIGINT()),
       field(1, {field(-1), field(-1)})},
      {"field of a map value renamed",
       MAP(VARCHAR(), ROW({{"u", BIGINT()}, {"w", BIGINT()}})),
       field(1, {field(-1), field(-1, {field(2), field(3)})}),
       MAP(VARCHAR(), ROW({{"u2", BIGINT()}, {"w", BIGINT()}})),
       field(1, {field(-1), field(-1, {field(2), field(3)})})},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    const auto table = retypedTable(
        testData.from, testData.fromId, testData.to, testData.toId);
    const PaimonSchemaEvolution evolution(*table, makeFile(0));
    ASSERT_TRUE(evolution.columnsChanged());
    evolution.checkColumns(*readAll(table->rowType()));
  }
}

TEST_F(PaimonSchemaEvolutionTest, nestedFieldErrors) {
  struct TestParam {
    std::string name;
    TypePtr from;
    PaimonFieldId fromId;
    TypePtr to;
    PaimonFieldId toId;
    std::string error;
    bool notImplemented;

    std::string debugString() const {
      return name;
    }
  };
  const std::vector<TestParam> testSettings{
      {"type of a nested field changed",
       ROW("x", VARCHAR()),
       field(1, {field(2)}),
       ROW("x", BIGINT()),
       field(1, {field(2)}),
       "Paimon reader does not support this column type change yet: column "
       "v.x, VARCHAR to BIGINT, file data.orc",
       true},
      {"type of an array element changed",
       ARRAY(VARCHAR()),
       field(1, {field(-1)}),
       ARRAY(BIGINT()),
       field(1, {field(-1)}),
       "Paimon reader does not support this column type change yet: column "
       "v.element, VARCHAR to BIGINT, file data.orc",
       true},
      {"type of a field of a map value changed",
       MAP(VARCHAR(), ROW("u", VARCHAR())),
       field(1, {field(-1), field(-1, {field(2)})}),
       MAP(VARCHAR(), ROW("u", BIGINT())),
       field(1, {field(-1), field(-1, {field(2)})}),
       "Paimon reader does not support this column type change yet: column "
       "v.value.u, VARCHAR to BIGINT, file data.orc",
       true},
      {"row changed to another type",
       ROW("x", BIGINT()),
       field(1, {field(2)}),
       VARCHAR(),
       field(1),
       "Paimon reader does not support this column type change yet: column "
       "v, ROW<x:BIGINT> to VARCHAR, file data.orc",
       true},
      // Paimon Java casts no map keys.
      {"map key widened",
       MAP(INTEGER(), VARCHAR()),
       field(1, {field(-1), field(-1)}),
       MAP(BIGINT(), VARCHAR()),
       field(1, {field(-1), field(-1)}),
       "Cannot read a Paimon map whose key type changed: column v, INTEGER "
       "to BIGINT, file data.orc",
       false},
      {"field of a map key renamed",
       MAP(ROW("k", BIGINT()), VARCHAR()),
       field(1, {field(-1, {field(2)}), field(-1)}),
       MAP(ROW("k2", BIGINT()), VARCHAR()),
       field(1, {field(-1, {field(2)}), field(-1)}),
       "Cannot read a Paimon map whose key type changed: column v, "
       "ROW<k:BIGINT> to ROW<k2:BIGINT>, file data.orc",
       false},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    const auto table = retypedTable(
        testData.from, testData.fromId, testData.to, testData.toId);
    const PaimonSchemaEvolution evolution(*table, makeFile(0));
    ASSERT_TRUE(evolution.columnsChanged());
    const auto scanSpec = readAll(table->rowType());
    if (testData.notImplemented) {
      VELOX_ASSERT_THROW_CODE(
          evolution.checkColumns(*scanSpec),
          error_code::kNotImplemented,
          testData.error);
    } else {
      VELOX_ASSERT_USER_THROW(
          evolution.checkColumns(*scanSpec), testData.error);
    }
  }
}

// A scan that reads no field whose type changed needs no cast: the fields of
// a row that it does not read have constant ScanSpecs.
TEST_F(PaimonSchemaEvolutionTest, unreadFieldsSkipChecks) {
  const auto table = retypedTable(
      ROW({{"x", VARCHAR()}, {"y", BIGINT()}}),
      field(1, {field(2), field(3)}),
      ROW({{"x", BIGINT()}, {"y", BIGINT()}}),
      field(1, {field(2), field(3)}));
  const PaimonSchemaEvolution evolution(*table, makeFile(0));
  ASSERT_TRUE(evolution.columnsChanged());
  const auto scanSpec = readAll(table->rowType());
  VELOX_ASSERT_THROW_CODE(
      evolution.checkColumns(*scanSpec),
      error_code::kNotImplemented,
      "Paimon reader does not support this column type change yet: column "
      "v.x, VARCHAR to BIGINT, file data.orc");
  scanSpec->childByName("v")->childByName("x")->setConstantValue(
      BaseVector::createNullConstant(BIGINT(), 1, pool_.get()));
  evolution.checkColumns(*scanSpec);
}

} // namespace
} // namespace facebook::velox::connector::paimon
