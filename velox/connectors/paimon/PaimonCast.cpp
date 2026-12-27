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
#include "velox/connectors/paimon/PaimonCast.h"

#include <cmath>
#include <cstdlib>
#include <limits>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>

#include "velox/connectors/paimon/PaimonJava.h"
#include "velox/type/Conversions.h"
#include "velox/type/DecimalUtil.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::connector::paimon {
namespace {

// Compares whole types, as DATE and short DECIMAL types are of integer kinds.
bool isInteger(const Type& type) {
  return type == *TINYINT() || type == *SMALLINT() || type == *INTEGER() ||
      type == *BIGINT();
}

bool isFloatingPoint(const Type& type) {
  return type == *REAL() || type == *DOUBLE();
}

// Returns the unscaled decimal 'value' of scale 'fromScale' at scale
// 'toScale', rounded half away from zero as Java's RoundingMode.HALF_UP, or
// nullopt if the result has more than 'toPrecision' digits, as Paimon Java's
// Decimal.fromBigDecimal() returns null. 'fromScale' may be negative.
std::optional<int128_t> rescale(
    int128_t value,
    int32_t fromScale,
    int32_t toPrecision,
    int32_t toScale) {
  constexpr int32_t kMaxDigits = LongDecimalType::kMaxPrecision;
  const int128_t maxUnscaled = DecimalUtil::kPowersOfTen[toPrecision] - 1;
  if (value == 0) {
    return 0;
  }
  if (toScale >= fromScale) {
    if (toScale - fromScale > kMaxDigits) {
      return std::nullopt;
    }
    const auto factor = DecimalUtil::kPowersOfTen[toScale - fromScale];
    if (value > maxUnscaled / factor || value < -(maxUnscaled / factor)) {
      return std::nullopt;
    }
    return value * factor;
  }
  // A value of at most 38 digits divided by 10^39 or more rounds to zero.
  if (fromScale - toScale > kMaxDigits) {
    return 0;
  }
  const auto divisor = DecimalUtil::kPowersOfTen[fromScale - toScale];
  auto quotient = value / divisor;
  const auto remainder = value % divisor;
  const auto absRemainder = remainder < 0 ? -remainder : remainder;
  // Rounds half away from zero, as HALF_UP does, when the dropped digits are
  // at least half of 'divisor'. Comparing with the difference avoids doubling
  // the remainder, which can overflow int128_t for 38-digit values.
  if (absRemainder >= divisor - absRemainder) {
    quotient += value < 0 ? -1 : 1;
  }
  if (quotient > maxUnscaled || quotient < -maxUnscaled) {
    return std::nullopt;
  }
  return quotient;
}

// Returns 'value' as an unscaled decimal of 'precision' and 'scale', as Paimon
// Java's DecimalUtils.castFrom(double) does, or nullopt if it overflows.
std::optional<int128_t>
doubleToDecimal(double value, int32_t precision, int32_t scale) {
  // Java's BigDecimal.valueOf() fails to parse what Double.toString() prints
  // for these.
  VELOX_USER_CHECK(
      std::isfinite(value),
      "Cannot cast a NaN or infinite value to DECIMAL({}, {}): {}",
      precision,
      scale,
      value);
  // Java parses what Double.toString() prints, which the VARCHAR converter
  // prints too, and rounds it half up to 'scale', as castFromString() does.
  const auto text = util::Converter<TypeKind::VARCHAR>::tryCast(value).value();
  int128_t decimal;
  if (!DecimalUtil::castFromString(StringView(text), precision, scale, decimal)
           .ok()) {
    return std::nullopt;
  }
  return decimal;
}

// Returns the unscaled decimal 'value' of 'precision' and 'scale' as a DOUBLE,
// as Paimon Java's DecimalUtils.doubleValue() does.
double decimalToDouble(int128_t value, int32_t precision, int32_t scale) {
  if (precision <= ShortDecimalType::kMaxPrecision) {
    // Rounds the unscaled value to a DOUBLE before dividing, as Java does.
    return static_cast<double>(static_cast<int64_t>(value)) /
        static_cast<double>(DecimalUtil::kPowersOfTen[scale]);
  }
  // Java's BigDecimal.doubleValue() returns the nearest DOUBLE, as strtod()
  // does.
  const auto text = DecimalUtil::toString(value, *DECIMAL(precision, scale));
  return std::strtod(text.c_str(), nullptr);
}

// Returns the unscaled decimal 'value' of 'scale' truncated toward zero, as
// Paimon Java's DecimalUtils.castToIntegral() does, with the low 64 bits of the
// integer, as Java's BigDecimal.longValue() returns.
int64_t decimalToLong(int128_t value, int32_t scale) {
  const int128_t integral = value / DecimalUtil::kPowersOfTen[scale];
  return static_cast<int64_t>(
      static_cast<uint64_t>(static_cast<uint128_t>(integral)));
}

int32_t scaleOf(const Type& decimalType) {
  return getDecimalPrecisionScale(decimalType).second;
}

// Returns 'value', of type 'fromType', cast to integer type 'To' as Paimon Java
// casts it.
template <typename To, typename From>
To castToInteger(From value, const Type& fromType) {
  if constexpr (std::is_same_v<From, bool>) {
    return value ? 1 : 0;
  } else if constexpr (std::is_floating_point_v<From>) {
    if constexpr (std::is_same_v<To, int64_t>) {
      return PaimonJava::longCast(value);
    } else {
      // Java converts to INT first, and then narrows the INT.
      return static_cast<To>(PaimonJava::intCast(value));
    }
  } else {
    if (fromType.isDecimal()) {
      return static_cast<To>(decimalToLong(value, scaleOf(fromType)));
    }
    return static_cast<To>(value);
  }
}

// Returns 'value', of type 'fromType', cast to DOUBLE as Paimon Java casts it.
template <typename From>
double castToDouble(From value, const Type& fromType) {
  if constexpr (std::is_same_v<From, bool>) {
    return value ? 1.0 : 0.0;
  } else if constexpr (std::is_floating_point_v<From>) {
    return static_cast<double>(value);
  } else {
    if (fromType.isDecimal()) {
      const auto [precision, scale] = getDecimalPrecisionScale(fromType);
      return decimalToDouble(value, precision, scale);
    }
    return static_cast<double>(value);
  }
}

// Returns 'value', of type 'fromType', cast to REAL as Paimon Java casts it.
template <typename From>
float castToReal(From value, const Type& fromType) {
  if constexpr (std::is_same_v<From, bool>) {
    return value ? 1.0f : 0.0f;
  } else if constexpr (std::is_floating_point_v<From>) {
    return static_cast<float>(value);
  } else {
    if (fromType.isDecimal()) {
      // Java rounds a decimal to a DOUBLE and then to a REAL.
      return static_cast<float>(castToDouble(value, fromType));
    }
    // Rounds an integer to the nearest REAL directly, as Java does.
    return static_cast<float>(value);
  }
}

// Returns 'value', of type 'fromType', cast to an unscaled decimal of
// 'precision' and 'scale' as Paimon Java casts it, or nullopt if it overflows.
template <typename From>
std::optional<int128_t> castToDecimal(
    From value,
    const Type& fromType,
    int32_t precision,
    int32_t scale) {
  if constexpr (std::is_same_v<From, bool>) {
    return rescale(value ? 1 : 0, 0, precision, scale);
  } else if constexpr (std::is_floating_point_v<From>) {
    // Java widens a REAL to a DOUBLE first.
    return doubleToDecimal(static_cast<double>(value), precision, scale);
  } else {
    if (fromType.isDecimal()) {
      return rescale(value, scaleOf(fromType), precision, scale);
    }
    return rescale(value, 0, precision, scale);
  }
}

// Returns the values of 'input', of native type 'From', converted to values of
// native type 'To' of 'toType' by 'convert', which returns nullopt for a null
// result.
template <typename From, typename To, typename Convert>
VectorPtr convertValues(
    const BaseVector& input,
    const TypePtr& toType,
    memory::MemoryPool* pool,
    Convert convert) {
  const DecodedVector decoded(input);
  const auto size = input.size();
  auto result = BaseVector::create<FlatVector<To>>(toType, size, pool);
  for (vector_size_t row = 0; row < size; ++row) {
    if (decoded.isNullAt(row)) {
      result->setNull(row, true);
      continue;
    }
    const std::optional<To> value = convert(decoded.valueAt<From>(row));
    if (value.has_value()) {
      result->set(row, *value);
    } else {
      result->setNull(row, true);
    }
  }
  return result;
}

// Returns the values of 'input', of native type 'From', cast to 'toType'.
template <typename From>
VectorPtr castFrom(
    const BaseVector& input,
    const TypePtr& toType,
    memory::MemoryPool* pool) {
  const auto& fromType = *input.type();
  if (toType->isDecimal()) {
    const auto [precision, scale] = getDecimalPrecisionScale(*toType);
    const auto toDecimal = [&](From value) {
      return castToDecimal(value, fromType, precision, scale);
    };
    if (toType->isShortDecimal()) {
      return convertValues<From, int64_t>(
          input, toType, pool, [&](From value) -> std::optional<int64_t> {
            const auto decimal = toDecimal(value);
            if (!decimal.has_value()) {
              return std::nullopt;
            }
            return static_cast<int64_t>(*decimal);
          });
    }
    return convertValues<From, int128_t>(input, toType, pool, toDecimal);
  }
  switch (toType->kind()) { // NOLINT(clang-diagnostic-switch-enum)
    case TypeKind::BOOLEAN:
      return convertValues<From, bool>(input, toType, pool, [](From value) {
        return std::optional<bool>(value != 0);
      });
    case TypeKind::TINYINT:
      return convertValues<From, int8_t>(input, toType, pool, [&](From value) {
        return std::optional<int8_t>(castToInteger<int8_t>(value, fromType));
      });
    case TypeKind::SMALLINT:
      return convertValues<From, int16_t>(input, toType, pool, [&](From value) {
        return std::optional<int16_t>(castToInteger<int16_t>(value, fromType));
      });
    case TypeKind::INTEGER:
      return convertValues<From, int32_t>(input, toType, pool, [&](From value) {
        return std::optional<int32_t>(castToInteger<int32_t>(value, fromType));
      });
    case TypeKind::BIGINT:
      return convertValues<From, int64_t>(input, toType, pool, [&](From value) {
        return std::optional<int64_t>(castToInteger<int64_t>(value, fromType));
      });
    case TypeKind::REAL:
      return convertValues<From, float>(input, toType, pool, [&](From value) {
        return std::optional<float>(castToReal(value, fromType));
      });
    case TypeKind::DOUBLE:
      return convertValues<From, double>(input, toType, pool, [&](From value) {
        return std::optional<double>(castToDouble(value, fromType));
      });
    default:
      VELOX_UNREACHABLE(
          "Unexpected kind of Paimon cast result: {}", toType->kind());
  }
}

// Returns the values of 'input', of a type that is not ROW, ARRAY or MAP, cast
// to 'toType'.
VectorPtr castPrimitive(
    const BaseVector& input,
    const TypePtr& toType,
    memory::MemoryPool* pool) {
  const auto& fromType = *input.type();
  VELOX_CHECK(
      PaimonCast::canCast(fromType, *toType),
      "Paimon cast is not supported: {} to {}",
      fromType.toString(),
      toType->toString());
  switch (fromType.kind()) { // NOLINT(clang-diagnostic-switch-enum)
    case TypeKind::BOOLEAN:
      return castFrom<bool>(input, toType, pool);
    case TypeKind::TINYINT:
      return castFrom<int8_t>(input, toType, pool);
    case TypeKind::SMALLINT:
      return castFrom<int16_t>(input, toType, pool);
    case TypeKind::INTEGER:
      return castFrom<int32_t>(input, toType, pool);
    case TypeKind::BIGINT:
      return castFrom<int64_t>(input, toType, pool);
    case TypeKind::HUGEINT:
      return castFrom<int128_t>(input, toType, pool);
    case TypeKind::REAL:
      return castFrom<float>(input, toType, pool);
    case TypeKind::DOUBLE:
      return castFrom<double>(input, toType, pool);
    default:
      VELOX_UNREACHABLE(
          "Unexpected kind of Paimon cast input: {}", fromType.kind());
  }
}

} // namespace

bool PaimonCast::canCast(const Type& fromType, const Type& toType) {
  if (toType == *BOOLEAN()) {
    return fromType == *BOOLEAN() || isInteger(fromType);
  }
  if (isInteger(toType) || isFloatingPoint(toType) || toType.isDecimal()) {
    return fromType == *BOOLEAN() || isInteger(fromType) ||
        isFloatingPoint(fromType) || fromType.isDecimal();
  }
  return false;
}

VectorPtr PaimonCast::cast(
    const VectorPtr& input,
    const TypePtr& toType,
    memory::MemoryPool* pool) {
  if (*input->type() == *toType) {
    return input;
  }
  auto loaded = BaseVector::loadedVectorShared(input);
  const auto& fromType = loaded->type();
  if (!toType->isRow() && !toType->isArray() && !toType->isMap()) {
    return castPrimitive(*loaded, toType, pool);
  }
  VELOX_CHECK_EQ(fromType->kind(), toType->kind());
  VELOX_CHECK_EQ(fromType->size(), toType->size());
  if (loaded->encoding() != VectorEncoding::Simple::ROW &&
      loaded->encoding() != VectorEncoding::Simple::ARRAY &&
      loaded->encoding() != VectorEncoding::Simple::MAP) {
    BaseVector::flattenVector(loaded);
  }
  if (toType->isRow()) {
    const auto* row = loaded->asChecked<RowVector>();
    std::vector<VectorPtr> children;
    children.reserve(toType->size());
    for (column_index_t i = 0; i < toType->size(); ++i) {
      children.push_back(cast(row->childAt(i), toType->childAt(i), pool));
    }
    return std::make_shared<RowVector>(
        pool, toType, row->nulls(), row->size(), std::move(children));
  }
  if (toType->isArray()) {
    const auto* array = loaded->asChecked<ArrayVector>();
    return std::make_shared<ArrayVector>(
        pool,
        toType,
        array->nulls(),
        array->size(),
        array->offsets(),
        array->sizes(),
        cast(array->elements(), toType->childAt(0), pool));
  }
  const auto* map = loaded->asChecked<MapVector>();
  // Paimon Java casts no map keys.
  VELOX_CHECK(map->mapKeys()->type()->equivalent(*toType->childAt(0)));
  return std::make_shared<MapVector>(
      pool,
      toType,
      map->nulls(),
      map->size(),
      map->offsets(),
      map->sizes(),
      map->mapKeys(),
      cast(map->mapValues(), toType->childAt(1), pool));
}

} // namespace facebook::velox::connector::paimon
