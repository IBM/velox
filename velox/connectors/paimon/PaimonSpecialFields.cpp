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

#include <limits>

#include "velox/common/base/Exceptions.h"

namespace facebook::velox::connector::paimon {
namespace {

using FieldId = dwio::common::FieldId;

// Paimon Java's SpecialFields.STRUCTURED_TYPE_FIELD_ID_BASE and
// STRUCTURED_TYPE_FIELD_DEPTH_LIMIT. Derived IDs are computed on uint32_t so
// that they wrap around as Java's int does.
constexpr uint32_t kStructuredTypeFieldIdBase{
    std::numeric_limits<int32_t>::max() / 4};
constexpr uint32_t kStructuredTypeFieldDepthLimit{1 << 10};

// Returns the ID of the element of an array that is 'depth' collections deep
// in the field 'fieldId', the outermost being 1, as Paimon Java's
// SpecialFields.getArrayElementFieldId does. The value of a map takes the same
// ID.
int32_t arrayElementFieldId(int32_t fieldId, int32_t depth) {
  return static_cast<int32_t>(
      kStructuredTypeFieldIdBase +
      static_cast<uint32_t>(fieldId) * kStructuredTypeFieldDepthLimit +
      static_cast<uint32_t>(depth));
}

// Returns the ID of the key of a map that is 'depth' collections deep in the
// field 'fieldId', as Paimon Java's SpecialFields.getMapKeyFieldId does.
int32_t mapKeyFieldId(int32_t fieldId, int32_t depth) {
  return static_cast<int32_t>(
      kStructuredTypeFieldIdBase -
      static_cast<uint32_t>(fieldId) * kStructuredTypeFieldDepthLimit -
      static_cast<uint32_t>(depth));
}

void appendFieldIds(
    const RowType& rowType,
    const std::vector<PaimonFieldId>& fieldIds,
    std::vector<FieldId>& result);

// Returns the IDs of the element of an array or the key or value of a map, a
// node of type 'type' with the ID 'id' that is 'depth' collections deep in the
// field 'fieldId', and of the nodes nested in it. 'child' holds the IDs of the
// fields nested in the node.
FieldId collectionChildFieldIds(
    const Type& type,
    int32_t id,
    int32_t fieldId,
    int32_t depth,
    const PaimonFieldId& child);

// Returns the IDs of a node of type 'type' with the ID 'id' and of the nodes
// nested in it. The node is the field 'fieldId', or is 'depth' collections
// deep in it. 'fieldIds' holds the IDs of the fields nested in the node.
FieldId nodeFieldIds(
    const Type& type,
    int32_t id,
    int32_t fieldId,
    int32_t depth,
    const PaimonFieldId& fieldIds) {
  FieldId result{id, {}};
  switch (type.kind()) {
    case TypeKind::ROW:
      appendFieldIds(type.asRow(), fieldIds.children, result.children);
      break;
    case TypeKind::ARRAY:
      VELOX_USER_CHECK_EQ(
          fieldIds.children.size(),
          1,
          "Paimon field IDs of an array must have one child");
      result.children.push_back(collectionChildFieldIds(
          *type.childAt(0),
          arrayElementFieldId(fieldId, depth + 1),
          fieldId,
          depth + 1,
          fieldIds.children[0]));
      break;
    case TypeKind::MAP:
      VELOX_USER_CHECK_EQ(
          fieldIds.children.size(),
          2,
          "Paimon field IDs of a map must have two children");
      result.children.push_back(collectionChildFieldIds(
          *type.childAt(0),
          mapKeyFieldId(fieldId, depth + 1),
          fieldId,
          depth + 1,
          fieldIds.children[0]));
      result.children.push_back(collectionChildFieldIds(
          *type.childAt(1),
          arrayElementFieldId(fieldId, depth + 1),
          fieldId,
          depth + 1,
          fieldIds.children[1]));
      break;
    default:
      VELOX_USER_CHECK_EQ(
          fieldIds.children.size(),
          0,
          "Paimon field IDs of a primitive type must have no children");
      break;
  }
  return result;
}

FieldId collectionChildFieldIds(
    const Type& type,
    int32_t id,
    int32_t fieldId,
    int32_t depth,
    const PaimonFieldId& child) {
  VELOX_USER_CHECK_EQ(
      child.id,
      -1,
      "Paimon field ID of an array element or a map key or value must be -1");
  return nodeFieldIds(type, id, fieldId, depth, child);
}

// Appends the IDs of the fields of 'rowType' and of the nodes nested in them to
// 'result'. Each field has its own ID in 'fieldIds', and counts the depth of
// the collections nested in it from 0.
void appendFieldIds(
    const RowType& rowType,
    const std::vector<PaimonFieldId>& fieldIds,
    std::vector<FieldId>& result) {
  VELOX_USER_CHECK_EQ(
      fieldIds.size(),
      rowType.size(),
      "Paimon field IDs must have one tree per field of a row");
  result.reserve(result.size() + rowType.size());
  for (column_index_t i = 0; i < rowType.size(); ++i) {
    const auto id = fieldIds[i].id;
    VELOX_USER_CHECK_GE(
        id,
        0,
        "Paimon field ID of a row field must not be negative: {}",
        rowType.nameOf(i));
    result.push_back(
        nodeFieldIds(*rowType.childAt(i), id, id, /*depth=*/0, fieldIds[i]));
  }
}

void appendPreorderFieldIds(const FieldId& node, std::vector<int32_t>& result) {
  result.push_back(node.fieldId);
  for (const auto& child : node.children) {
    appendPreorderFieldIds(child, result);
  }
}

} // namespace

folly::dynamic PaimonFieldId::serialize() const {
  folly::dynamic obj = folly::dynamic::object("id", id);
  if (!children.empty()) {
    folly::dynamic childrenArray = folly::dynamic::array;
    for (const auto& child : children) {
      childrenArray.push_back(child.serialize());
    }
    obj["children"] = std::move(childrenArray);
  }
  return obj;
}

// static
PaimonFieldId PaimonFieldId::create(const folly::dynamic& obj) {
  const auto id = obj.at("id").asInt();
  VELOX_USER_CHECK_GE(id, -1, "Paimon field ID must not be less than -1");
  VELOX_USER_CHECK_LE(
      id,
      std::numeric_limits<int32_t>::max(),
      "Paimon field ID must not be larger than the largest int");
  PaimonFieldId fieldId{static_cast<int32_t>(id), {}};
  if (const auto* children = obj.get_ptr("children")) {
    fieldId.children.reserve(children->size());
    for (const auto& child : *children) {
      fieldId.children.push_back(create(child));
    }
  }
  return fieldId;
}

// static
std::vector<int32_t> PaimonSpecialFields::preorderFieldIds(
    const RowType& rowType,
    const std::vector<PaimonFieldId>& fieldIds) {
  std::vector<int32_t> result{-1};
  for (const auto& column : fieldIdTree(rowType, fieldIds)) {
    appendPreorderFieldIds(column, result);
  }
  return result;
}

// static
std::vector<dwio::common::FieldId> PaimonSpecialFields::fieldIdTree(
    const RowType& rowType,
    const std::vector<PaimonFieldId>& fieldIds) {
  std::vector<FieldId> result;
  appendFieldIds(rowType, fieldIds, result);
  return result;
}

} // namespace facebook::velox::connector::paimon
