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

#include "velox/connectors/paimon/PaimonSpecialFields.h"

#include <fstream>
#include <limits>
#include <sstream>

#include <folly/json.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/dwio/common/tests/utils/DataFiles.h"

namespace facebook::velox::connector::paimon {
namespace {

// Returns the field IDs that Paimon Java gave the schema of case 'name', which
// examples/field_ids.json holds as the IDs of the ORC schema nodes in
// pre-order, without the root, under "orc", and as the field ID trees of the
// Parquet columns under "parquet".
const folly::dynamic& fixture(const std::string& name) {
  static const folly::dynamic fixtures = [] {
    std::ifstream file(
        test::getDataFilePath(
            "velox/connectors/paimon/tests", "examples/field_ids.json"));
    std::stringstream contents;
    contents << file.rdbuf();
    return folly::parseJson(contents.str());
  }();
  return fixtures.at(name);
}

// Returns 'fieldId' in the form of the Parquet trees of
// examples/field_ids.json.
folly::dynamic toDynamic(const dwio::common::FieldId& fieldId) {
  folly::dynamic result = folly::dynamic::object("id", fieldId.fieldId);
  if (!fieldId.children.empty()) {
    auto children = folly::dynamic::array();
    for (const auto& child : fieldId.children) {
      children.push_back(toDynamic(child));
    }
    result["children"] = std::move(children);
  }
  return result;
}

// Returns the field IDs of a field without nested fields, or of a row whose
// fields have 'children' IDs.
PaimonFieldId field(int32_t id, std::vector<PaimonFieldId> children = {}) {
  return {id, std::move(children)};
}

// Returns the field IDs of the element of an array or the key or value of a
// map, which has no ID of its own.
PaimonFieldId collectionChild(std::vector<PaimonFieldId> children = {}) {
  return {-1, std::move(children)};
}

// Computes the field IDs of 'rowType' with Velox and compares them with those
// of case 'name'.
void assertFieldIds(
    const std::string& name,
    const RowTypePtr& rowType,
    const std::vector<PaimonFieldId>& fieldIds) {
  SCOPED_TRACE(name);
  std::vector<int32_t> expectedIds{-1};
  for (const auto& id : fixture(name).at("orc")) {
    expectedIds.push_back(static_cast<int32_t>(id.asInt()));
  }
  EXPECT_THAT(
      PaimonSpecialFields::preorderFieldIds(*rowType, fieldIds),
      testing::ElementsAreArray(expectedIds));

  auto parquetIds = folly::dynamic::array();
  for (const auto& id : PaimonSpecialFields::fieldIdTree(*rowType, fieldIds)) {
    parquetIds.push_back(toDynamic(id));
  }
  EXPECT_EQ(parquetIds, fixture(name).at("parquet"));
}

TEST(PaimonSpecialFieldsTest, columnNames) {
  EXPECT_EQ(PaimonSpecialFields::kKeyColumnPrefix, "_KEY_");
  EXPECT_EQ(PaimonSpecialFields::kSequenceNumberColumn, "_SEQUENCE_NUMBER");
  EXPECT_EQ(PaimonSpecialFields::kValueKindColumn, "_VALUE_KIND");
  EXPECT_EQ(PaimonSpecialFields::kRowIdColumn, "_ROW_ID");
  EXPECT_EQ(PaimonSpecialFields::kLevelColumn, "_LEVEL");
  EXPECT_EQ(PaimonSpecialFields::kRowKindColumn, "rowkind");
}

TEST(PaimonSpecialFieldsTest, primitives) {
  // The IDs of the columns are not their positions.
  assertFieldIds(
      "primitives",
      ROW({
          {"id", BIGINT()},
          {"flag", BOOLEAN()},
          {"tiny", TINYINT()},
          {"small", SMALLINT()},
          {"count", INTEGER()},
          {"ratio", REAL()},
          {"score", DOUBLE()},
          {"price", DECIMAL(10, 2)},
          {"amount", DECIMAL(38, 10)},
          {"name", VARCHAR()},
          {"payload", VARBINARY()},
          {"day", DATE()},
          {"ts", TIMESTAMP()},
          {"ts_nanos", TIMESTAMP()},
      }),
      {
          field(5),
          field(0),
          field(9),
          field(2),
          field(4),
          field(1),
          field(3),
          field(7),
          field(8),
          field(6),
          field(10),
          field(11),
          field(12),
          field(13),
      });
}

TEST(PaimonSpecialFieldsTest, nested) {
  // Fields of rows have IDs of their own, nested in collections or not, and the
  // depth of a collection counts from the closest field.
  assertFieldIds(
      "nested",
      ROW({
          {"tags", ARRAY(VARCHAR())},
          {"scores", MAP(VARCHAR(), ARRAY(BIGINT()))},
          {"info", ROW({{"x", INTEGER()}, {"y", ARRAY(ROW("z", VARCHAR()))}})},
          {"matrix", ARRAY(ARRAY(INTEGER()))},
          {"lookup", MAP(INTEGER(), MAP(INTEGER(), VARCHAR()))},
          {"events",
           ARRAY(ROW({{"p", INTEGER()}, {"q", MAP(INTEGER(), INTEGER())}}))},
          {"kv", MAP(ROW("a", INTEGER()), ROW("b", ARRAY(INTEGER())))},
      }),
      {
          field(3, {collectionChild()}),
          field(5, {collectionChild(), collectionChild({collectionChild()})}),
          field(6, {field(7), field(8, {collectionChild({field(9)})})}),
          field(11, {collectionChild({collectionChild()})}),
          field(
              10,
              {collectionChild(),
               collectionChild({collectionChild(), collectionChild()})}),
          field(
              12,
              {collectionChild(
                  {field(13),
                   field(14, {collectionChild(), collectionChild()})})}),
          field(
              15,
              {collectionChild({field(16)}),
               collectionChild({field(18, {collectionChild()})})}),
      });
}

TEST(PaimonSpecialFieldsTest, largeIds) {
  // The IDs of collection children overflow and wrap around as Java's int
  // does.
  assertFieldIds(
      "large_ids",
      ROW({
          {"big", ARRAY(ARRAY(INTEGER()))},
          {"system", MAP(INTEGER(), INTEGER())},
      }),
      {
          field(2'000'000, {collectionChild({collectionChild()})}),
          field(
              std::numeric_limits<int32_t>::max() / 2 + 3,
              {collectionChild(), collectionChild()}),
      });
}

TEST(PaimonSpecialFieldsTest, invalidFieldIds) {
  const auto rowType = ROW({
      {"id", BIGINT()},
      {"tags", ARRAY(VARCHAR())},
      {"scores", MAP(VARCHAR(), DOUBLE())},
      {"info", ROW("x", INTEGER())},
  });
  const auto assertInvalid = [&](const std::vector<PaimonFieldId>& fieldIds,
                                 const std::string& message) {
    VELOX_ASSERT_THROW(
        PaimonSpecialFields::preorderFieldIds(*rowType, fieldIds), message);
    VELOX_ASSERT_THROW(
        PaimonSpecialFields::fieldIdTree(*rowType, fieldIds), message);
  };

  assertInvalid(
      {field(0), field(1, {collectionChild()}), field(2)},
      "(3 vs. 4) Paimon field IDs must have one tree per field of a row");
  assertInvalid(
      {field(-1),
       field(1, {collectionChild()}),
       field(2, {collectionChild(), collectionChild()}),
       field(3, {field(4)})},
      "(-1 vs. 0) Paimon field ID of a row field must not be negative: id");
  assertInvalid(
      {field(0, {field(5)}),
       field(1, {collectionChild()}),
       field(2, {collectionChild(), collectionChild()}),
       field(3, {field(4)})},
      "(1 vs. 0) Paimon field IDs of a primitive type must have no children");
  assertInvalid(
      {field(0),
       field(1),
       field(2, {collectionChild(), collectionChild()}),
       field(3, {field(4)})},
      "(0 vs. 1) Paimon field IDs of an array must have one child");
  assertInvalid(
      {field(0),
       field(1, {collectionChild()}),
       field(2, {collectionChild()}),
       field(3, {field(4)})},
      "(1 vs. 2) Paimon field IDs of a map must have two children");
  assertInvalid(
      {field(0),
       field(1, {field(5)}),
       field(2, {collectionChild(), collectionChild()}),
       field(3, {field(4)})},
      "(5 vs. -1) Paimon field ID of an array element or a map key or value "
      "must be -1");
  assertInvalid(
      {field(0),
       field(1, {collectionChild()}),
       field(2, {collectionChild(), collectionChild()}),
       field(3)},
      "(0 vs. 1) Paimon field IDs must have one tree per field of a row");
}

TEST(PaimonSpecialFieldsTest, serde) {
  const auto fieldId = field(
      3,
      {field(4),
       field(
           5,
           {collectionChild({collectionChild(), collectionChild({field(6)})})}),
       field(std::numeric_limits<int32_t>::max())});
  const auto serialized = fieldId.serialize();
  EXPECT_EQ(serialized, folly::parseJson(R"({"id": 3, "children": [
          {"id": 4},
          {"id": 5, "children": [{"id": -1, "children": [
              {"id": -1},
              {"id": -1, "children": [{"id": 6}]}]}]},
          {"id": 2147483647}]})"));
  EXPECT_EQ(PaimonFieldId::create(serialized), fieldId);

  VELOX_ASSERT_THROW(
      PaimonFieldId::create(folly::parseJson(R"({"id": -2})")),
      "(-2 vs. -1) Paimon field ID must not be less than -1");
  VELOX_ASSERT_THROW(
      PaimonFieldId::create(folly::parseJson(R"({"id": 2147483648})")),
      "(2147483648 vs. 2147483647) Paimon field ID must not be larger than the "
      "largest int");
  VELOX_ASSERT_THROW(
      PaimonFieldId::create(
          folly::parseJson(R"({"id": 1, "children": [{"id": -3}]})")),
      "(-3 vs. -1) Paimon field ID must not be less than -1");
}

} // namespace
} // namespace facebook::velox::connector::paimon
