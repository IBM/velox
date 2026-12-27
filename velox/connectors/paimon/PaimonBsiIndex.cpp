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
#include "velox/connectors/paimon/PaimonBsiIndex.h"

#include <algorithm>
#include <bit>
#include <utility>
#include <vector>

#include "velox/common/base/Exceptions.h"
#include "velox/connectors/paimon/PaimonJava.h"
#include "velox/connectors/paimon/PaimonRoaringBitmap.h"

namespace facebook::velox::connector::paimon {

PaimonBsiIndex::PaimonBsiIndex(
    const Type& type,
    int32_t timestampPrecision,
    std::string name,
    memory::MemoryPool* pool)
    : kind_(type.kind()),
      timestampPrecision_(timestampPrecision),
      name_(std::move(name)),
      pool_(pool) {}

template <typename T, typename ToValue>
void PaimonBsiIndex::addValues(
    const DecodedVector& values,
    std::span<const vector_size_t> rows,
    const ToValue& toValue) {
  auto* rowValues = values_->asMutable<int64_t>();
  for (const auto row : rows) {
    if (row == kNullRow || values.isNullAt(row)) {
      rowValues[numRows_++] = kNullValue;
      continue;
    }
    const auto value = toValue(values.valueAt<T>(row));
    // StatsCollectList takes the magnitude of the smallest long, which
    // Math.abs leaves negative, as the smallest magnitude, and the appender
    // of the negative values rejects it.
    VELOX_USER_CHECK_NE(
        value,
        kNullValue,
        "Paimon bsi index must not have the smallest BIGINT value: {}",
        name_);
    rowValues[numRows_++] = value;
    if (value < 0) {
      maxNegative_ = std::max(maxNegative_, -value);
    } else {
      maxPositive_ = std::max(maxPositive_, value);
    }
  }
}

void PaimonBsiIndex::add(
    const DecodedVector& values,
    std::span<const vector_size_t> rows) {
  if (rows.empty()) {
    return;
  }
  reserveValues<int64_t>(numRows_ + rows.size(), pool_, values_);
  // The value mapper of BitSliceIndexBitmapFileIndex: integers and the
  // unscaled values of decimals as longs, and timestamps as their
  // milliseconds or microseconds.
  switch (kind_) {
    case TypeKind::TINYINT:
      addValues<int8_t>(
          values, rows, [](int8_t value) { return int64_t{value}; });
      break;
    case TypeKind::SMALLINT:
      addValues<int16_t>(
          values, rows, [](int16_t value) { return int64_t{value}; });
      break;
    case TypeKind::INTEGER:
      addValues<int32_t>(
          values, rows, [](int32_t value) { return int64_t{value}; });
      break;
    case TypeKind::BIGINT:
      addValues<int64_t>(values, rows, [](int64_t value) { return value; });
      break;
    case TypeKind::HUGEINT:
      // Decimal.toUnscaledLong of a decimal of a precision above 18 fails
      // unless its unscaled value fits in a long.
      addValues<int128_t>(values, rows, [this](int128_t value) {
        VELOX_USER_CHECK_GE(
            value,
            std::numeric_limits<int64_t>::min(),
            "Paimon bsi index must have DECIMAL values whose unscaled "
            "values fit in a BIGINT: {}",
            name_);
        VELOX_USER_CHECK_LE(
            value,
            std::numeric_limits<int64_t>::max(),
            "Paimon bsi index must have DECIMAL values whose unscaled "
            "values fit in a BIGINT: {}",
            name_);
        return static_cast<int64_t>(value);
      });
      break;
    case TypeKind::TIMESTAMP:
      addValues<Timestamp>(values, rows, [this](const Timestamp& value) {
        return timestampValue(value, timestampPrecision_);
      });
      break;
    default:
      VELOX_UNREACHABLE("Paimon bsi indexes do not take: {}", kind_);
  }
}

std::string PaimonBsiIndex::serialize() {
  std::string bytes;
  bytes.push_back(kVersion);
  PaimonJava::appendBigEndian(static_cast<int32_t>(numRows_), bytes);
  appendSlices(/*negative=*/false, bytes);
  appendSlices(/*negative=*/true, bytes);
  return bytes;
}

void PaimonBsiIndex::appendSlices(bool negative, std::string& bytes) const {
  const auto* rowValues = values_ == nullptr ? nullptr : values_->as<int64_t>();
  std::vector<uint32_t> rows;
  rows.reserve(numRows_);
  for (uint32_t row = 0; row < numRows_; ++row) {
    if (rowValues[row] != kNullValue && (rowValues[row] < 0) == negative) {
      rows.push_back(row);
    }
  }
  bytes.push_back(rows.empty() ? 0 : 1);
  if (rows.empty()) {
    return;
  }
  const auto maxMagnitude = negative ? maxNegative_ : maxPositive_;
  bytes.push_back(kSlicesVersion);
  PaimonJava::appendBigEndian(int64_t{0}, bytes);
  PaimonJava::appendBigEndian(maxMagnitude, bytes);
  bytes += PaimonRoaringBitmap::serialize32(rows);
  const auto numSlices =
      static_cast<int32_t>(std::bit_width(static_cast<uint64_t>(maxMagnitude)));
  PaimonJava::appendBigEndian(numSlices, bytes);
  std::vector<uint32_t> sliceRows;
  sliceRows.reserve(rows.size());
  for (int32_t bit = 0; bit < numSlices; ++bit) {
    sliceRows.clear();
    for (const auto row : rows) {
      const auto magnitude =
          static_cast<uint64_t>(negative ? -rowValues[row] : rowValues[row]);
      if (((magnitude >> bit) & 1) != 0) {
        sliceRows.push_back(row);
      }
    }
    bytes += PaimonRoaringBitmap::serialize32(sliceRows);
  }
}

} // namespace facebook::velox::connector::paimon
