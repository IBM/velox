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
#include "velox/connectors/paimon/PaimonRowKeys.h"

#include "velox/common/base/Exceptions.h"
#include "velox/connectors/paimon/PaimonColumnIndex.h"
#include "velox/connectors/paimon/PaimonJava.h"

namespace facebook::velox::connector::paimon {
namespace {

// Returns the kind of the keys that Paimon Java's bitmap and range-bitmap
// indexes make of values of 'kind': the values themselves, except timestamps,
// which they key by their milliseconds or microseconds as longs.
TypeKind keyKindOf(TypeKind kind) {
  switch (kind) {
    case TypeKind::BOOLEAN:
    case TypeKind::TINYINT:
    case TypeKind::SMALLINT:
    case TypeKind::INTEGER:
    case TypeKind::BIGINT:
    case TypeKind::REAL:
    case TypeKind::DOUBLE:
    case TypeKind::VARCHAR:
      return kind;
    case TypeKind::TIMESTAMP:
      return TypeKind::BIGINT;
    default:
      VELOX_UNREACHABLE("Paimon file indexes do not key: {}", kind);
  }
}

} // namespace

PaimonRowKeys::PaimonRowKeys(
    const Type& type,
    int32_t timestampPrecision,
    memory::MemoryPool* pool)
    : kind_(type.kind()),
      keyKind_(keyKindOf(kind_)),
      timestampPrecision_(timestampPrecision),
      pool_(pool) {}

template <typename T, typename ToKey>
void PaimonRowKeys::addKeys(
    const DecodedVector& values,
    std::span<const vector_size_t> rows,
    const ToKey& toKey) {
  auto* rowKeys = rowKeys_->asMutable<uint32_t>();
  for (const auto row : rows) {
    if (row == PaimonColumnIndex::kNullRow || values.isNullAt(row)) {
      rowKeys[numRows_++] = kNullKey;
      continue;
    }
    const auto value = values.valueAt<T>(row);
    rowKeys[numRows_++] = addKey(toKey(value));
  }
}

void PaimonRowKeys::add(
    const DecodedVector& values,
    std::span<const vector_size_t> rows) {
  if (rows.empty()) {
    return;
  }
  PaimonColumnIndex::reserveValues<uint32_t>(
      numRows_ + rows.size(), pool_, rowKeys_);
  switch (kind_) {
    case TypeKind::BOOLEAN:
      addKeys<bool>(values, rows, [](bool value) { return int64_t{value}; });
      break;
    case TypeKind::TINYINT:
      addKeys<int8_t>(
          values, rows, [](int8_t value) { return int64_t{value}; });
      break;
    case TypeKind::SMALLINT:
      addKeys<int16_t>(
          values, rows, [](int16_t value) { return int64_t{value}; });
      break;
    case TypeKind::INTEGER:
      addKeys<int32_t>(
          values, rows, [](int32_t value) { return int64_t{value}; });
      break;
    case TypeKind::BIGINT:
      addKeys<int64_t>(values, rows, [](int64_t value) { return value; });
      break;
    case TypeKind::REAL:
      addKeys<float>(values, rows, [](float value) {
        return int64_t{std::bit_cast<uint32_t>(value)};
      });
      break;
    case TypeKind::DOUBLE:
      addKeys<double>(values, rows, [](double value) {
        return std::bit_cast<int64_t>(value);
      });
      break;
    case TypeKind::TIMESTAMP:
      addKeys<Timestamp>(values, rows, [this](const Timestamp& value) {
        return PaimonColumnIndex::timestampValue(value, timestampPrecision_);
      });
      break;
    case TypeKind::VARCHAR:
      // Takes the value by reference: a StringView holds a short string in
      // itself, so a view of a copy would outlive the copy.
      addKeys<StringView>(values, rows, [](const StringView& value) {
        return std::string_view(value.data(), value.size());
      });
      break;
    default:
      VELOX_UNREACHABLE("Paimon file indexes do not key: {}", kind_);
  }
}

int32_t PaimonRowKeys::compareKeys(uint32_t left, uint32_t right) const {
  switch (keyKind_) {
    case TypeKind::VARCHAR:
      return stringKeys_[left]->compare(*stringKeys_[right]);
    case TypeKind::REAL:
      return PaimonJava::compare(floatKey(left), floatKey(right));
    case TypeKind::DOUBLE:
      return PaimonJava::compare(doubleKey(left), doubleKey(right));
    default:
      return PaimonJava::compare(fixedKeys_[left], fixedKeys_[right]);
  }
}

int32_t PaimonRowKeys::keySize(uint32_t key) const {
  switch (keyKind_) {
    case TypeKind::BOOLEAN:
    case TypeKind::TINYINT:
      return 1;
    case TypeKind::SMALLINT:
      return 2;
    case TypeKind::INTEGER:
    case TypeKind::REAL:
      return 4;
    case TypeKind::BIGINT:
    case TypeKind::DOUBLE:
      return 8;
    case TypeKind::VARCHAR:
      return 4 + static_cast<int32_t>(stringKeys_[key]->size());
    default:
      VELOX_UNREACHABLE("Paimon file indexes do not key: {}", keyKind_);
  }
}

void PaimonRowKeys::appendKey(uint32_t key, std::string& bytes) const {
  switch (keyKind_) {
    case TypeKind::BOOLEAN:
    case TypeKind::TINYINT:
      bytes.push_back(static_cast<char>(fixedKeys_[key]));
      break;
    case TypeKind::SMALLINT:
      PaimonJava::appendBigEndian(static_cast<int16_t>(fixedKeys_[key]), bytes);
      break;
    case TypeKind::INTEGER:
    case TypeKind::REAL:
      PaimonJava::appendBigEndian(static_cast<int32_t>(fixedKeys_[key]), bytes);
      break;
    case TypeKind::BIGINT:
    case TypeKind::DOUBLE:
      PaimonJava::appendBigEndian(fixedKeys_[key], bytes);
      break;
    case TypeKind::VARCHAR:
      PaimonJava::appendBigEndian(
          static_cast<int32_t>(stringKeys_[key]->size()), bytes);
      bytes += *stringKeys_[key];
      break;
    default:
      VELOX_UNREACHABLE("Paimon file indexes do not key: {}", keyKind_);
  }
}

uint32_t PaimonRowKeys::addKey(int64_t value) {
  ++numKeyedRows_;
  const auto [it, inserted] = fixedIds_.try_emplace(
      javaBits(value), static_cast<uint32_t>(fixedKeys_.size()));
  if (inserted) {
    fixedKeys_.push_back(value);
    lastNewKeyRow_ = numKeyedRows_;
  }
  return it->second;
}

uint32_t PaimonRowKeys::addKey(std::string_view value) {
  ++numKeyedRows_;
  if (const auto it = stringIds_.find(value); it != stringIds_.end()) {
    return it->second;
  }
  const auto key = static_cast<uint32_t>(stringKeys_.size());
  const auto [it, _] = stringIds_.emplace(std::string(value), key);
  stringKeys_.push_back(&it->first);
  lastNewKeyRow_ = numKeyedRows_;
  return key;
}

int64_t PaimonRowKeys::javaBits(int64_t value) const {
  switch (keyKind_) {
    case TypeKind::REAL:
      return int64_t{static_cast<uint32_t>(PaimonJava::floatToIntBits(
          std::bit_cast<float>(static_cast<uint32_t>(value))))};
    case TypeKind::DOUBLE:
      return PaimonJava::doubleToLongBits(std::bit_cast<double>(value));
    default:
      return value;
  }
}

} // namespace facebook::velox::connector::paimon
