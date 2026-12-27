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

#include "velox/experimental/wave/dwio/parquet/ParquetSchema.h"

#include <folly/container/F14Set.h>

namespace facebook::velox::wave {

using parquet::ParquetTypeWithId;

ParquetSchema::ParquetSchema(
    const std::shared_ptr<const dwio::common::TypeWithId>& fileType) {
  addColumn(*std::dynamic_pointer_cast<const ParquetTypeWithId>(fileType), -1);
}

int32_t ParquetSchema::addColumn(
    const ParquetTypeWithId& type,
    int32_t parent) {
  const auto index = static_cast<int32_t>(columns_.size());
  ParquetColumn column;
  column.type = &type;
  column.parent = parent;
  const auto kind = type.type()->kind();
  const bool isRepeated = kind == TypeKind::ARRAY || kind == TypeKind::MAP;
  const int32_t maxDefine = static_cast<int32_t>(type.maxDefine_);
  const int32_t maxRepeat = static_cast<int32_t>(type.maxRepeat_);
  if (parent >= 0) {
    // The levels of an array or map are those of its repeated group, one
    // above those of the array or map itself.
    column.nonNullDefine = isRepeated ? maxDefine - 1 : maxDefine;
    column.rowDefine = column.nonNullDefine - (type.isOptional_ ? 1 : 0);
    column.rowRepeat = isRepeated ? maxRepeat - 1 : maxRepeat;
  }
  if (isRepeated) {
    column.elementDefine = maxDefine;
    column.elementRepeat = maxRepeat;
  }
  // The children read the levels of 'column'. 'columns_' may grow while they
  // are added.
  columns_.push_back(std::move(column));
  for (auto i = 0; i < type.size(); ++i) {
    const auto childIdx = addColumn(type.parquetChildAt(i), index);
    // 'columns_' grows while the children are added.
    columns_[index].children.push_back(childIdx);
  }
  return index;
}

int32_t ParquetSchema::child(int32_t column, const std::string& name) const {
  VELOX_CHECK_LT(column, columns_.size());
  const auto& type = *columns_[column].type->type();
  if (!type.isRow()) {
    return -1;
  }
  const auto childIdx = type.asRow().getChildIdxIfExists(name);
  return childIdx.has_value() ? columns_[column].children[*childIdx] : -1;
}

void ParquetSchema::addStreamIds(
    int32_t column,
    const common::ScanSpec* FOLLY_NULLABLE scanSpec,
    std::vector<uint32_t>& streamIds) const {
  VELOX_CHECK_LT(column, columns_.size());
  const auto& parquetColumn = columns_[column];
  streamIds.push_back(static_cast<uint32_t>(column));
  const auto& type = *parquetColumn.type->type();
  for (auto i = 0; i < parquetColumn.children.size(); ++i) {
    const common::ScanSpec* FOLLY_NULLABLE childSpec = nullptr;
    if (scanSpec && type.isRow()) {
      childSpec = scanSpec->childByName(type.asRow().nameOf(i));
      if (!childSpec) {
        // The reader reads only the fields in the ScanSpec.
        continue;
      }
    } else if (scanSpec) {
      childSpec = scanSpec->childByName(
          type.isArray() ? common::ScanSpec::kArrayElementsFieldName
              : i == 0   ? common::ScanSpec::kMapKeysFieldName
                         : common::ScanSpec::kMapValuesFieldName);
    }
    addStreamIds(parquetColumn.children[i], childSpec, streamIds);
  }
}

template <typename Predicate>
int32_t ParquetSchema::firstLeaf(int32_t column, Predicate predicate) const {
  const auto& parquetColumn = columns_[column];
  if (parquetColumn.isLeaf()) {
    return predicate(column) ? column : -1;
  }
  for (auto child : parquetColumn.children) {
    if (auto leaf = firstLeaf(child, predicate); leaf >= 0) {
      return leaf;
    }
  }
  return -1;
}

namespace {

void checkStreamLevels(
    const ParquetColumn& column,
    const ParquetColumn& parent) {
  const auto& parentType = *parent.type->type();
  const bool parentRepeated = parentType.isArray() || parentType.isMap();
  const int32_t expectedDefine =
      parentRepeated ? parent.elementDefine : parent.nonNullDefine;
  const int32_t expectedRepeat =
      parentRepeated ? parent.elementRepeat : parent.rowRepeat;
  if (column.rowDefine != expectedDefine ||
      column.rowRepeat != expectedRepeat) {
    VELOX_NYI(
        "Parquet schema not supported in the Wave Parquet reader: {}",
        column.type->name_);
  }
}

} // namespace

ParquetStreamPlan ParquetSchema::plan(
    const std::vector<uint32_t>& streamIds) const {
  ParquetStreamPlan plan;
  plan.streamIds = streamIds;
  folly::F14FastSet<int32_t> selected(streamIds.begin(), streamIds.end());
  // Leaf column -> whether its values are read.
  folly::F14FastMap<int32_t, bool> leaves;
  for (auto id : streamIds) {
    VELOX_CHECK_LT(id, columns_.size());
    const auto column = static_cast<int32_t>(id);
    const auto& parquetColumn = columns_[column];
    if (parquetColumn.parent >= 0) {
      checkStreamLevels(parquetColumn, columns_[parquetColumn.parent]);
    }
    if (parquetColumn.isLeaf()) {
      leaves[column] = true;
      continue;
    }
    auto source = firstLeaf(
        column, [&](int32_t leaf) { return selected.contains(leaf); });
    if (source < 0) {
      source = firstLeaf(column, [](int32_t /*leaf*/) { return true; });
    }
    VELOX_CHECK_GE(source, 0);
    plan.levelSources[id] = source;
    leaves.emplace(source, false);
  }
  for (const auto& [column, values] : leaves) {
    plan.leaves.push_back({column, values});
  }
  std::sort(
      plan.leaves.begin(),
      plan.leaves.end(),
      [](const auto& lhs, const auto& rhs) { return lhs.column < rhs.column; });
  return plan;
}

} // namespace facebook::velox::wave
