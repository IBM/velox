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
#include "velox/connectors/paimon/PaimonFileIndexWriter.h"

#include <numeric>
#include <span>
#include <string_view>
#include <utility>

#include <fmt/format.h>

#include "velox/common/base/Exceptions.h"
#include "velox/connectors/paimon/PaimonBitmapIndex.h"
#include "velox/connectors/paimon/PaimonBloomFilterIndex.h"
#include "velox/connectors/paimon/PaimonBsiIndex.h"
#include "velox/connectors/paimon/PaimonJava.h"
#include "velox/connectors/paimon/PaimonRangeBitmapIndex.h"

namespace facebook::velox::connector::paimon {
namespace {

using FileIndex = PaimonInsertTableHandle::WriteOptions::FileIndex;

} // namespace

PaimonFileIndexWriter::PaimonFileIndexWriter(
    const PaimonInsertTableHandle& handle,
    memory::MemoryPool* pool) {
  VELOX_CHECK_NOT_NULL(pool);
  const auto& indexes = handle.writeOptions().fileIndexes;
  VELOX_CHECK(!indexes.empty(), "Paimon table must have file indexes");
  const auto& rowType = *handle.rowType();
  for (const auto& index : indexes) {
    const auto channel = rowType.getChildIdx(index.column);
    const auto* type = rowType.childAt(channel).get();
    auto name = index.column;
    // The handle rejects indexes of TIMESTAMP map values, so only indexes of
    // columns take a precision.
    int32_t timestampPrecision{0};
    if (index.mapKey.has_value()) {
      type = type->childAt(1).get();
      name = fmt::format("{}[{}]", index.column, *index.mapKey);
    } else if (type->kind() == TypeKind::TIMESTAMP) {
      timestampPrecision = handle.timestampPrecision(index.column);
    }
    IndexColumn indexColumn{
        .channel = channel,
        .mapKey = index.mapKey,
        .name = name,
        .type = "",
        .index = nullptr,
    };
    switch (index.kind) {
      case FileIndex::Kind::kBloomFilter:
        indexColumn.type = "bloom-filter";
        indexColumn.index = std::make_unique<PaimonBloomFilterIndex>(
            index, *type, timestampPrecision, pool);
        break;
      case FileIndex::Kind::kBitmap:
        indexColumn.type = "bitmap";
        indexColumn.index = std::make_unique<PaimonBitmapIndex>(
            index, *type, timestampPrecision, std::move(name), pool);
        break;
      case FileIndex::Kind::kBsi:
        indexColumn.type = "bsi";
        indexColumn.index = std::make_unique<PaimonBsiIndex>(
            *type, timestampPrecision, std::move(name), pool);
        break;
      case FileIndex::Kind::kRangeBitmap:
        indexColumn.type = "range-bitmap";
        indexColumn.index = std::make_unique<PaimonRangeBitmapIndex>(
            index, *type, timestampPrecision, pool);
        break;
    }
    indexColumns_.emplace_back(std::move(indexColumn));
  }
}

PaimonFileIndexWriter::~PaimonFileIndexWriter() = default;

void PaimonFileIndexWriter::add(const RowVector& rows) {
  const auto numRows = rows.size();
  if (rowNumbers_.size() < static_cast<size_t>(numRows)) {
    const auto oldSize = static_cast<vector_size_t>(rowNumbers_.size());
    rowNumbers_.resize(numRows);
    std::iota(rowNumbers_.begin() + oldSize, rowNumbers_.end(), oldSize);
  }
  for (auto& indexColumn : indexColumns_) {
    decoded_.decode(*rows.childAt(indexColumn.channel));
    if (!indexColumn.mapKey.has_value()) {
      indexColumn.index->add(
          decoded_,
          std::span<const vector_size_t>(rowNumbers_.data(), numRows));
      continue;
    }
    // MapFileIndexMaintainer: the value of the key in each map, or a null for
    // a map without the key. A map that repeats the key gives its first value,
    // as subscripts read it, where Paimon Java adds a row for each value and
    // so shifts the rows after the map.
    const auto* map = decoded_.base()->asUnchecked<MapVector>();
    decodedKeys_.decode(*map->mapKeys());
    decodedValues_.decode(*map->mapValues());
    const std::string_view mapKey{*indexColumn.mapKey};
    valueRows_.clear();
    for (vector_size_t row = 0; row < numRows; ++row) {
      const auto numValueRows = valueRows_.size();
      if (!decoded_.isNullAt(row)) {
        const auto index = decoded_.index(row);
        const auto offset = map->offsetAt(index);
        const auto end = offset + map->sizeAt(index);
        for (auto element = offset; element < end; ++element) {
          if (decodedKeys_.isNullAt(element)) {
            continue;
          }
          // Paimon Java indexes only keys of maps with CHAR or VARCHAR keys,
          // and the handle rejects indexes of map keys of other types.
          const auto key = decodedKeys_.valueAt<StringView>(element);
          if (std::string_view(key.data(), key.size()) == mapKey) {
            valueRows_.push_back(element);
            break;
          }
        }
      }
      if (valueRows_.size() == numValueRows) {
        valueRows_.push_back(PaimonColumnIndex::kNullRow);
      }
    }
    indexColumn.index->add(decodedValues_, valueRows_);
  }
}

std::string PaimonFileIndexWriter::serialize() {
  // Paimon Java's FileIndexFormat.Writer writes a head, then the body of the
  // indexes. Numbers are big endian, with their sizes in bytes below, and names
  // and types are in Java's writeUTF bytes: a 2-byte size, then modified UTF-8.
  //
  //   +-----------------------------------------------------+
  //   | magic (8) | version 1 (4) | head size (4)           |  head
  //   | number of columns (4)                               |
  //   | column name | number of indexes of the column (4)   |  each column
  //   |   index type | start (4) | size (4)                 |  each index
  //   | size of the redundant bytes, 0 (4)                  |
  //   +-----------------------------------------------------+
  //   | bytes of each index, in the order of the head       |  body
  //   +-----------------------------------------------------+
  //
  // The start of an index is its offset in the file.
  constexpr int64_t kMagic{1'493'475'289'347'502};
  // A column in the format, with its name in Java's writeUTF bytes.
  struct Column {
    std::string name{};
    // Type, in Java's writeUTF bytes, and bytes of each index of the column.
    std::vector<std::pair<std::string, std::string>> indexes{};
  };
  std::vector<Column> columns;
  // The magic, version, head size, number of columns and redundant size.
  int64_t headSize{8 + 4 + 4 + 4 + 4};
  for (const auto& indexColumn : indexColumns_) {
    auto name = PaimonJava::writeUtf(indexColumn.name);
    // A column can have indexes of several types, but only one of each, as
    // Paimon Java's FileIndexOptions keeps them. The indexes of a column are
    // next to each other, and go under one column of the format.
    if (columns.empty() || columns.back().name != name) {
      // The column name and its number of indexes.
      headSize += static_cast<int64_t>(name.size()) + 4;
      columns.push_back({.name = std::move(name), .indexes = {}});
    }
    auto& index = columns.back().indexes.emplace_back(
        PaimonJava::writeUtf(indexColumn.type), indexColumn.index->serialize());
    // The index type, start and size.
    headSize += static_cast<int64_t>(index.first.size()) + 8;
  }
  std::string bytes;
  PaimonJava::appendBigEndian(kMagic, bytes);
  PaimonJava::appendBigEndian(int32_t{1}, bytes);
  PaimonJava::appendBigEndian(static_cast<int32_t>(headSize), bytes);
  PaimonJava::appendBigEndian(static_cast<int32_t>(columns.size()), bytes);
  auto start = headSize;
  for (const auto& column : columns) {
    bytes += column.name;
    PaimonJava::appendBigEndian(
        static_cast<int32_t>(column.indexes.size()), bytes);
    for (const auto& [type, index] : column.indexes) {
      bytes += type;
      PaimonJava::appendBigEndian(static_cast<int32_t>(start), bytes);
      PaimonJava::appendBigEndian(static_cast<int32_t>(index.size()), bytes);
      start += static_cast<int64_t>(index.size());
    }
  }
  PaimonJava::appendBigEndian(int32_t{0}, bytes);
  for (const auto& column : columns) {
    for (const auto& [_, index] : column.indexes) {
      bytes += index;
    }
  }
  return bytes;
}

} // namespace facebook::velox::connector::paimon
