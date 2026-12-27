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

#include "velox/connectors/paimon/PaimonPartitionComputer.h"

#include <cstdlib>
#include <ctime>
#include <iterator>

#include <fmt/format.h>

#include "velox/common/base/Exceptions.h"
#include "velox/connectors/paimon/PaimonConstants.h"
#include "velox/connectors/paimon/PaimonPartitionPath.h"
#include "velox/type/DecimalUtil.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::connector::paimon {
namespace {

void checkKey(const PaimonPartitionComputer::Key& key) {
  VELOX_CHECK_NOT_NULL(
      key.type, "Paimon partition key must have a type: {}", key.name);
  const auto& type = *key.type;
  // Compares whole types rather than kinds, so that logical types on the
  // same kinds, such as intervals on INTEGER and BIGINT, fail here.
  static const std::vector<TypePtr> kTypes = {
      BOOLEAN(),
      TINYINT(),
      SMALLINT(),
      INTEGER(),
      BIGINT(),
      VARCHAR(),
      TIMESTAMP(),
  };
  const bool supported = type.isDecimal() || type.isDate() ||
      std::any_of(kTypes.begin(), kTypes.end(), [&](const auto& keyType) {
                           return *keyType == type;
                         });
  VELOX_USER_CHECK(
      supported,
      "Type of a Paimon partition key is not supported: {} {}",
      key.name,
      type.toString());
  if (type.isTimestamp()) {
    VELOX_USER_CHECK_GE(
        key.timestampPrecision,
        0,
        "Precision of a Paimon TIMESTAMP partition key must be from 0 to 9");
    VELOX_USER_CHECK_LE(
        key.timestampPrecision,
        kMaxTimestampPrecision,
        "Precision of a Paimon TIMESTAMP partition key must be from 0 to 9");
  }
}

std::vector<PaimonPartitionComputer::Key> checkKeys(
    std::vector<PaimonPartitionComputer::Key> keys) {
  for (const auto& key : keys) {
    checkKey(key);
  }
  return keys;
}

// Returns the non-null value of 'key' in row 'row' of 'decoded' as Paimon Java
// writes partition values in paths: Java's toString() of Paimon's value when
// 'legacy', or else the value cast to STRING. The two differ for DATE and
// TIMESTAMP only.
std::string formatValue(
    const PaimonPartitionComputer::Key& key,
    const DecodedVector& decoded,
    vector_size_t row,
    bool legacy) {
  const auto& type = *key.type;
  if (type.isDecimal()) {
    const int128_t unscaled = type.isShortDecimal()
        ? decoded.valueAt<int64_t>(row)
        : decoded.valueAt<int128_t>(row);
    return DecimalUtil::toString(unscaled, type);
  }
  if (type.isDate()) {
    const auto days = decoded.valueAt<int32_t>(row);
    if (legacy) {
      return std::to_string(days);
    }
    return PaimonPartitionPath::castDate(days);
  }
  switch (type.kind()) {
    case TypeKind::BOOLEAN:
      return decoded.valueAt<bool>(row) ? "true" : "false";
    case TypeKind::TINYINT:
      return std::to_string(decoded.valueAt<int8_t>(row));
    case TypeKind::SMALLINT:
      return std::to_string(decoded.valueAt<int16_t>(row));
    case TypeKind::INTEGER:
      return std::to_string(decoded.valueAt<int32_t>(row));
    case TypeKind::BIGINT:
      return std::to_string(decoded.valueAt<int64_t>(row));
    case TypeKind::VARCHAR:
      return std::string(decoded.valueAt<StringView>(row));
    case TypeKind::TIMESTAMP: {
      auto value = decoded.valueAt<Timestamp>(row);
      // A BinaryRow holds a timestamp of precision 3 or less in milliseconds,
      // and Paimon Java formats the value that the BinaryRow holds.
      if (key.timestampPrecision <= kMaxCompactTimestampPrecision) {
        value = Timestamp::fromMillis(value.toMillis());
      }
      return legacy
          ? PaimonPartitionPath::legacyTimestamp(value)
          : PaimonPartitionPath::castTimestamp(value, key.timestampPrecision);
    }
    default:
      VELOX_UNREACHABLE(
          "Unexpected type of a Paimon partition key: {}", type.toString());
  }
}

} // namespace

PaimonPartitionComputer::PaimonPartitionComputer(
    std::vector<Key> keys,
    std::string defaultPartitionName,
    bool legacyPartitionName)
    : keys_(checkKeys(std::move(keys))),
      defaultPartitionName_(std::move(defaultPartitionName)),
      legacyPartitionName_(legacyPartitionName),
      rowWriter_{PaimonBinaryWriter::row(static_cast<int32_t>(keys_.size()))} {}

std::string PaimonPartitionComputer::partitionPath(
    const RowVector& values,
    vector_size_t row) const {
  const auto formattedValues = partitionValues(values, row);
  std::string path;
  for (column_index_t i = 0; i < keys_.size(); ++i) {
    PaimonPartitionPath::appendEscaped(keys_[i].name, path);
    path += '=';
    PaimonPartitionPath::appendEscaped(formattedValues[i], path);
    path += '/';
  }
  return path;
}

std::vector<std::string> PaimonPartitionComputer::partitionValues(
    const RowVector& values,
    vector_size_t row) const {
  VELOX_CHECK_EQ(values.childrenSize(), keys_.size());
  std::vector<std::string> formattedValues;
  formattedValues.reserve(keys_.size());
  for (column_index_t i = 0; i < keys_.size(); ++i) {
    const DecodedVector decoded(*values.childAt(i));
    auto value = decoded.isNullAt(row)
        ? std::string()
        : formatValue(keys_[i], decoded, row, legacyPartitionName_);
    if (PaimonPartitionPath::isBlank(value)) {
      VELOX_USER_CHECK(
          !defaultPartitionName_.empty(),
          "Paimon table option 'partition.default-name' must not be empty");
      value = defaultPartitionName_;
    }
    formattedValues.emplace_back(std::move(value));
  }
  return formattedValues;
}

std::string PaimonPartitionComputer::partitionRow(
    const RowVector& values,
    vector_size_t row) {
  VELOX_CHECK_EQ(values.childrenSize(), keys_.size());
  rowWriter_.reset();
  for (column_index_t i = 0; i < keys_.size(); ++i) {
    const DecodedVector decoded(*values.childAt(i));
    rowWriter_.writeField(
        static_cast<int32_t>(i),
        decoded,
        row,
        *keys_[i].type,
        keys_[i].timestampPrecision);
  }
  return std::string(rowWriter_.complete());
}

} // namespace facebook::velox::connector::paimon
