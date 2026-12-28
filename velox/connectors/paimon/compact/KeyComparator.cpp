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
#include "velox/connectors/paimon/compact/KeyComparator.h"

#include "velox/common/base/Exceptions.h"
#include "velox/connectors/paimon/PaimonBinaryRow.h"

namespace facebook::velox::connector::paimon::compact {
namespace {

// Returns -1, 0 or 1 as 'left' is smaller than, equal to or larger than
// 'right'. Compares with < as Paimon Java does, so NaN equals every number.
template <typename T>
int32_t compareValues(const T& left, const T& right) {
  if (left < right) {
    return -1;
  }
  return right < left ? 1 : 0;
}

void checkKeyType(const Type& type) {
  switch (type.kind()) {
    case TypeKind::BOOLEAN:
    case TypeKind::TINYINT:
    case TypeKind::SMALLINT:
    case TypeKind::INTEGER: // Includes Velox DATE (days since the epoch).
    case TypeKind::BIGINT:
    case TypeKind::REAL:
    case TypeKind::DOUBLE:
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY:
    case TypeKind::TIMESTAMP:
      return;
    case TypeKind::HUGEINT:
      if (type.isDecimal()) {
        return;
      }
      break;
    default:
      break;
  }
  VELOX_USER_FAIL(
      "Unsupported type of a Paimon primary key: {}", type.toString());
}

// Compares field 'pos' of 'left' and 'right', which are not null, of 'type'.
// 'timestampPrecision' is the Paimon precision of a TIMESTAMP.
int32_t compareField(
    const PaimonBinaryReader& left,
    const PaimonBinaryReader& right,
    int32_t pos,
    const Type& type,
    int32_t timestampPrecision) {
  if (type.isDecimal()) {
    const auto precision = getDecimalPrecisionScale(type).first;
    return compareValues(
        left.getDecimal(pos, precision), right.getDecimal(pos, precision));
  }
  switch (type.kind()) {
    case TypeKind::BOOLEAN:
      return compareValues(left.getBoolean(pos), right.getBoolean(pos));
    case TypeKind::TINYINT:
      return compareValues(left.getByte(pos), right.getByte(pos));
    case TypeKind::SMALLINT:
      return compareValues(left.getShort(pos), right.getShort(pos));
    case TypeKind::INTEGER:
      return compareValues(left.getInt(pos), right.getInt(pos));
    case TypeKind::BIGINT:
      return compareValues(left.getLong(pos), right.getLong(pos));
    case TypeKind::REAL:
      return compareValues(left.getFloat(pos), right.getFloat(pos));
    case TypeKind::DOUBLE:
      return compareValues(left.getDouble(pos), right.getDouble(pos));
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY:
      // std::string_view compares chars as unsigned bytes.
      return compareValues(left.getBinary(pos), right.getBinary(pos));
    case TypeKind::TIMESTAMP:
      return compareValues(
          left.getTimestamp(pos, timestampPrecision),
          right.getTimestamp(pos, timestampPrecision));
    default:
      VELOX_UNREACHABLE();
  }
}

} // namespace

KeyComparator::KeyComparator(
    RowTypePtr keyType,
    std::vector<int32_t> timestampPrecisions)
    : keyType_(std::move(keyType)),
      timestampPrecisions_(std::move(timestampPrecisions)) {
  VELOX_CHECK_EQ(keyType_->size(), timestampPrecisions_.size());
  for (const auto& type : keyType_->children()) {
    checkKeyType(*type);
  }
}

int32_t KeyComparator::compare(std::string_view left, std::string_view right)
    const {
  const auto numKeys = static_cast<int32_t>(keyType_->size());
  // The serialized form starts with the number of fields.
  const auto leftRow = PaimonBinaryReader::row(
      PaimonBinaryRow::deserialize(left, numKeys), numKeys);
  const auto rightRow = PaimonBinaryReader::row(
      PaimonBinaryRow::deserialize(right, numKeys), numKeys);
  for (int32_t i = 0; i < numKeys; ++i) {
    const bool leftNull = leftRow.isNullAt(i);
    const bool rightNull = rightRow.isNullAt(i);
    if (leftNull || rightNull) {
      if (leftNull != rightNull) {
        return leftNull ? -1 : 1;
      }
      continue;
    }
    const auto result = compareField(
        leftRow, rightRow, i, *keyType_->childAt(i), timestampPrecisions_[i]);
    if (result != 0) {
      return result;
    }
  }
  return 0;
}

} // namespace facebook::velox::connector::paimon::compact
