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
#include "velox/exec/sort/KeyNormalizer.h"

#include <cstring>
#include <vector>

#include "velox/exec/RowContainer.h"
#include "velox/serializers/KeyEncoder.h"

namespace facebook::velox::exec {

namespace {

struct PackedKey {
  TypeKind kind;
  RowColumn column;
  bool hasNullByte;
  CompareFlags compareFlags;
};

// Encodes 'key' of 'row' into 'out[offset .. payloadBytes)' and advances
// 'offset'. Returns true if the entire key (including null marker and string
// terminator) fit in 'payloadBytes'; returns false if the key was truncated or
// did not fit.
FOLLY_ALWAYS_INLINE bool encodePackedRowCell(
    const RowContainer& container,
    const PackedKey& key,
    const char* row,
    bool isNull,
    uint8_t* out,
    uint32_t payloadBytes,
    uint32_t& offset,
    BufferPtr& stringStorage) {
  if (!isNull && is_string_kind(key.kind)) {
    const uint32_t nullBytes = key.hasNullByte ? 1u : 0u;
    const uint32_t maxInputBytes = (payloadBytes > offset + nullBytes)
        ? (payloadBytes - offset - nullBytes)
        : 0u;
    bool truncated{false};
    // Even when maxInputBytes == 0 (only 1 byte left for the non-null marker),
    // still call KeyEncoder::encode with an empty view so it writes the
    // non-null marker before returning false; otherwise zero-padding could
    // collide with a NULL cell (0x00) at the same offset.
    const StringView value = maxInputBytes > 0
        ? container.extractStringView(
              row, key.column, stringStorage, truncated, maxInputBytes)
        : StringView{};
    const bool fullEncoded = serializer::KeyEncoder::encode(
        key.kind,
        &value,
        /*isNull=*/false,
        key.hasNullByte,
        key.compareFlags.ascending,
        key.compareFlags.nullsFirst,
        out,
        offset,
        payloadBytes);
    VELOX_DCHECK(!truncated || !fullEncoded);
    return fullEncoded && !truncated;
  }
  return serializer::KeyEncoder::encode(
      key.kind,
      row + key.column.offset(),
      isNull,
      key.hasNullByte,
      key.compareFlags.ascending,
      key.compareFlags.nullsFirst,
      out,
      offset,
      payloadBytes);
}

FOLLY_ALWAYS_INLINE void swapWords(char* entry, uint32_t normalizedBufferSize) {
  auto* word = reinterpret_cast<uint64_t*>(entry);
  for (uint32_t bytes = normalizedBufferSize; bytes != 0;
       bytes -= static_cast<uint32_t>(NormalizedKeyLayout::kAlignment)) {
    *word = __builtin_bswap64(*word);
    ++word;
  }
}

void normalizePackedRows(
    const NormalizedKeyLayout& layout,
    const RowContainer& container,
    std::span<char* const> rows,
    char* entries) {
  const auto entrySize = layout.entrySize;
  const uint32_t numKeys = layout.numNormalizedKeys;
  const uint32_t payloadBytes = layout.packedPayloadSize();

  std::vector<PackedKey> keys;
  keys.reserve(numKeys);
  for (uint32_t key{0}; key < numKeys; ++key) {
    keys.emplace_back(
        container.keyTypes()[key]->kind(),
        container.columnAt(key),
        layout.normalizedKeyHasNullByte[key],
        layout.compareFlags[key]);
  }

  BufferPtr stringStorage;
  for (size_t i{0}; i < rows.size(); ++i) {
    char* row = rows[i];
    char* entry = entries + entrySize * i;
    auto* out = reinterpret_cast<uint8_t*>(entry);
    uint32_t offset{0};
    uint8_t completeKeys{0};
    for (const auto& key : keys) {
      const bool isNull =
          key.hasNullByte && RowContainer::isNullAt(row, key.column);
      if (!encodePackedRowCell(
              container,
              key,
              row,
              isNull,
              out,
              payloadBytes,
              offset,
              stringStorage)) {
        break;
      }
      ++completeKeys;
      if (offset >= payloadBytes) {
        break;
      }
    }
    if (offset < payloadBytes) {
      std::memset(out + offset, 0, payloadBytes - offset);
    }
    if (layout.hasCompleteKeysFooter) {
      out[payloadBytes] = completeKeys;
    }
    swapWords(entry, layout.normalizedBufferSize);
    *reinterpret_cast<char**>(entry + layout.normalizedBufferSize) = row;
  }
}

} // namespace

template <typename T>
FOLLY_ALWAYS_INLINE void KeyNormalizer::normalizeFixedKey(
    uint32_t index,
    const RowColumn& rowColumn,
    char* row,
    char* entry) const {
  std::optional<T> value;
  if (!layout_.normalizedKeyHasNullByte[index] ||
      !RowContainer::isNullAt(row, rowColumn)) {
    value = *(reinterpret_cast<T*>(row + rowColumn.offset()));
  } else {
    value = std::nullopt;
  }
  encodeKey(index, value, entry);
}

FOLLY_ALWAYS_INLINE void KeyNormalizer::normalizeStringKey(
    const RowContainer& container,
    uint32_t index,
    const RowColumn& rowColumn,
    char* row,
    char* entry,
    BufferPtr& stringStorage) const {
  if (layout_.normalizedKeyHasNullByte[index] &&
      RowContainer::isNullAt(row, rowColumn)) {
    encodeKey<StringView>(index, std::nullopt, entry);
    return;
  }
  const uint32_t maxStringBytes = layout_.encodeSizes[index] -
      (layout_.normalizedKeyHasNullByte[index] ? 1u : 0u);
  bool truncated{false};
  const auto value = maxStringBytes > 0
      ? container.extractStringView(
            row, rowColumn, stringStorage, truncated, maxStringBytes)
      : StringView{};
  encodeKey<StringView>(index, value, entry);
}

FOLLY_ALWAYS_INLINE void KeyNormalizer::normalizeRowKey(
    const RowContainer& container,
    TypeKind typeKind,
    uint32_t index,
    const RowColumn& rowColumn,
    char* row,
    char* entry,
    BufferPtr& stringStorage) const {
  switch (typeKind) {
    case TypeKind::SMALLINT: {
      normalizeFixedKey<int16_t>(index, rowColumn, row, entry);
      return;
    }
    case TypeKind::INTEGER: {
      normalizeFixedKey<int32_t>(index, rowColumn, row, entry);
      return;
    }
    case TypeKind::BIGINT: {
      normalizeFixedKey<int64_t>(index, rowColumn, row, entry);
      return;
    }
    case TypeKind::REAL: {
      normalizeFixedKey<float>(index, rowColumn, row, entry);
      return;
    }
    case TypeKind::DOUBLE: {
      normalizeFixedKey<double>(index, rowColumn, row, entry);
      return;
    }
    case TypeKind::TIMESTAMP: {
      normalizeFixedKey<Timestamp>(index, rowColumn, row, entry);
      return;
    }
    case TypeKind::HUGEINT: {
      normalizeFixedKey<int128_t>(index, rowColumn, row, entry);
      return;
    }
    case TypeKind::VARCHAR:
      [[fallthrough]];
    case TypeKind::VARBINARY: {
      normalizeStringKey(
          container, index, rowColumn, row, entry, stringStorage);
      return;
    }
    default:
      VELOX_UNSUPPORTED("Cannot normalize keys of type kind: {}", typeKind);
  }
}

void KeyNormalizer::normalizeFixedRows(
    const RowContainer& container,
    std::span<char* const> rows,
    char* entries) const {
  const auto entrySize = layout_.entrySize;
  BufferPtr stringStorage;
  for (size_t i{0}; i < rows.size(); ++i) {
    char* row = rows[i];
    char* entry = entries + entrySize * i;

    // Encode the normalized keys of the row.
    for (uint32_t key{0}; key < layout_.numNormalizedKeys; ++key) {
      normalizeRowKey(
          container,
          container.keyTypes()[key]->kind(),
          key,
          container.columnAt(key),
          row,
          entry,
          stringStorage);
    }
    finishEntry(entry);

    // Store the row pointer after the normalized keys.
    *reinterpret_cast<char**>(entry + layout_.normalizedBufferSize) = row;
  }
}

void KeyNormalizer::normalizeRows(
    const RowContainer& container,
    std::span<char* const> rows,
    char* entries) const {
  if (layout_.packed) {
    normalizePackedRows(layout_, container, rows, entries);
  } else {
    normalizeFixedRows(container, rows, entries);
  }
}

} // namespace facebook::velox::exec
