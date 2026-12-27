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
#include "velox/connectors/paimon/aggregate/PaimonValues.h"

#include <type_traits>

#include "velox/functions/lib/HiveHash.h"
#include "velox/functions/lib/Murmur3Hash32Base.h"
#include "velox/functions/sparksql/JavaFloatingPoint.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::connector::paimon::aggregate {
namespace {

using functions::sparksql::JavaFloatingPoint;

// Exposes the byte hash of Murmur3Hash32Base, which keeps it protected.
// Paimon Java's MurmurHashUtils.hashBytes is the same as Spark's
// hashUnsafeBytes.
struct Murmur3Hash : functions::Murmur3Hash32Base {
  using Murmur3Hash32Base::hashBytes;
};

// Java's Long.hashCode, which xors the high and low words as Hive does.
int32_t longHashCode(int64_t value) {
  return functions::HiveHash::hashInt64(value);
}

// Java's BigDecimal.hashCode, which Paimon Java's Decimal returns: 31 times
// the hash code of the unscaled BigInteger, whose magnitude hashes as
// big-endian ints, plus the scale.
int32_t decimalHashCode(int128_t unscaled, uint8_t scale) {
  const bool negative = unscaled < 0;
  auto magnitude = negative ? -static_cast<unsigned __int128>(unscaled)
                            : static_cast<unsigned __int128>(unscaled);
  uint32_t hash{0};
  bool leading{true};
  for (int32_t shift = 96; shift >= 0; shift -= 32) {
    const auto word = static_cast<uint32_t>(magnitude >> shift);
    if (leading && word == 0) {
      continue;
    }
    leading = false;
    hash = 31 * hash + word;
  }
  if (negative) {
    hash = 0 - hash;
  }
  return static_cast<int32_t>(31 * hash + scale);
}

// Paimon Java's Timestamp.hashCode, of the epoch milliseconds and the
// nanoseconds within the millisecond.
int32_t timestampHashCode(const Timestamp& value) {
  const int64_t millis = value.toMillisAllowOverflow();
  const auto nanoOfMilli = static_cast<uint32_t>(value.getNanos() % 1'000'000);
  const auto hash = static_cast<uint32_t>(longHashCode(millis));
  return static_cast<int32_t>(31 * hash + nanoOfMilli);
}

// Returns the entry of the Java map that Paimon Java converts 'entries' to
// for key 'key', the last entry of the key, or nullptr if 'key' has none.
// 'keyType' must not compare by identity.
const MapEntry* findJavaMapEntry(
    const Type& keyType,
    const std::vector<MapEntry>& entries,
    const ValueRef& key) {
  for (auto it = entries.rbegin(); it != entries.rend(); ++it) {
    const bool keyNull = key.isNull();
    const bool entryKeyNull = it->key.isNull();
    if (keyNull || entryKeyNull) {
      if (keyNull && entryKeyNull) {
        return &*it;
      }
      continue;
    }
    if (javaEquals(keyType, key, it->key)) {
      return &*it;
    }
  }
  return nullptr;
}

} // namespace

// The functions below read one value, so they peel the dictionary and constant
// wrappers of that value with wrappedVector() and wrappedIndex(), as
// ArrayVector::compare does, rather than decode the whole vector.
std::vector<ValueRef> arrayElements(const ValueRef& array) {
  const auto* base = array.vector->wrappedVector()->asUnchecked<ArrayVector>();
  const auto index = array.vector->wrappedIndex(array.index);
  const auto offset = base->offsetAt(index);
  const auto size = base->sizeAt(index);
  std::vector<ValueRef> elements;
  elements.reserve(size);
  for (vector_size_t i = 0; i < size; ++i) {
    elements.push_back({base->elements().get(), offset + i});
  }
  return elements;
}

std::vector<MapEntry> mapEntries(const ValueRef& map) {
  const auto* base = map.vector->wrappedVector()->asUnchecked<MapVector>();
  const auto index = map.vector->wrappedIndex(map.index);
  const auto offset = base->offsetAt(index);
  const auto size = base->sizeAt(index);
  std::vector<MapEntry> entries;
  entries.reserve(size);
  for (vector_size_t i = 0; i < size; ++i) {
    entries.push_back(
        {{base->mapKeys().get(), offset + i},
         {base->mapValues().get(), offset + i}});
  }
  return entries;
}

ValueRef rowField(const ValueRef& row, column_index_t field) {
  const auto* base = row.vector->wrappedVector()->asUnchecked<RowVector>();
  if (field >= base->childrenSize()) {
    return {};
  }
  return {base->childAt(field).get(), row.vector->wrappedIndex(row.index)};
}

std::vector<ValueRef> rowFields(const ValueRef& row) {
  const auto* base = row.vector->wrappedVector()->asUnchecked<RowVector>();
  const auto index = row.vector->wrappedIndex(row.index);
  std::vector<ValueRef> fields;
  fields.reserve(base->type()->size());
  for (const auto& child : base->children()) {
    fields.push_back({child.get(), index});
  }
  fields.resize(base->type()->size());
  return fields;
}

void copyValue(const ValueRef& value, vector_size_t index, BaseVector& target) {
  if (value.isNull()) {
    target.setNull(index, true);
    return;
  }
  const BaseVector::CopyRange range{value.index, index, 1};
  target.copyRanges(value.vector, folly::Range(&range, 1));
}

namespace {

template <typename T>
void setValue(
    const BaseVector& source,
    vector_size_t sourceRow,
    vector_size_t row,
    BaseVector& output) {
  output.asUnchecked<FlatVector<T>>()->set(row, valueAt<T>(source, sourceRow));
}

} // namespace

void writeValue(
    const BaseVector& source,
    vector_size_t sourceRow,
    vector_size_t row,
    BaseVector& output) {
  switch (output.typeKind()) {
    case TypeKind::BOOLEAN:
      setValue<bool>(source, sourceRow, row, output);
      return;
    case TypeKind::TINYINT:
      setValue<int8_t>(source, sourceRow, row, output);
      return;
    case TypeKind::SMALLINT:
      setValue<int16_t>(source, sourceRow, row, output);
      return;
    case TypeKind::INTEGER:
      setValue<int32_t>(source, sourceRow, row, output);
      return;
    case TypeKind::BIGINT:
      setValue<int64_t>(source, sourceRow, row, output);
      return;
    case TypeKind::HUGEINT:
      setValue<int128_t>(source, sourceRow, row, output);
      return;
    case TypeKind::REAL:
      setValue<float>(source, sourceRow, row, output);
      return;
    case TypeKind::DOUBLE:
      setValue<double>(source, sourceRow, row, output);
      return;
    case TypeKind::TIMESTAMP:
      setValue<Timestamp>(source, sourceRow, row, output);
      return;
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY: {
      const auto value = valueAt<StringView>(source, sourceRow);
      if (value.isInline()) {
        output.asUnchecked<FlatVector<StringView>>()->set(row, value);
        return;
      }
      copyValue({&source, sourceRow}, row, output);
      return;
    }
    case TypeKind::ARRAY:
    case TypeKind::MAP:
    case TypeKind::ROW:
    case TypeKind::UNKNOWN:
    case TypeKind::FUNCTION:
    case TypeKind::OPAQUE:
    case TypeKind::INVALID:
      copyValue({&source, sourceRow}, row, output);
      return;
    default:
      VELOX_FAIL("Unknown TypeKind: {}", static_cast<int>(output.typeKind()));
  }
}

void writeArray(
    const std::vector<ValueRef>& elements,
    vector_size_t row,
    BaseVector& output) {
  auto* array = output.asUnchecked<ArrayVector>();
  const auto& outputElements = array->elements();
  const auto offset = outputElements->size();
  const auto size = static_cast<vector_size_t>(elements.size());
  outputElements->resize(offset + size);
  copyValues(
      size,
      [&](vector_size_t i) -> const ValueRef& { return elements[i]; },
      offset,
      *outputElements);
  array->setOffsetAndSize(row, offset, size);
  array->setNull(row, false);
}

void writeMap(
    const std::vector<MapEntry>& entries,
    vector_size_t row,
    BaseVector& output) {
  auto* map = output.asUnchecked<MapVector>();
  const auto& keys = map->mapKeys();
  const auto& values = map->mapValues();
  const auto offset = keys->size();
  const auto size = static_cast<vector_size_t>(entries.size());
  keys->resize(offset + size);
  values->resize(offset + size);
  copyValues(
      size,
      [&](vector_size_t i) -> const ValueRef& { return entries[i].key; },
      offset,
      *keys);
  copyValues(
      size,
      [&](vector_size_t i) -> const ValueRef& { return entries[i].value; },
      offset,
      *values);
  map->setOffsetAndSize(row, offset, size);
  map->setNull(row, false);
}

int32_t hashBytes(std::string_view bytes) {
  return static_cast<int32_t>(
      Murmur3Hash::hashBytes(bytes.data(), bytes.size(), /*seed=*/42));
}

bool comparesByIdentity(const Type& type) {
  return type.kind() == TypeKind::VARBINARY || type.kind() == TypeKind::ARRAY;
}

JavaValueType::JavaValueType(const Type& type)
    : type_(type),
      decimalScale_(
          type.isDecimal()
              ? std::optional<uint8_t>(getDecimalPrecisionScale(type).second)
              : std::nullopt) {}

int32_t JavaValueType::hashCode(const ValueRef& value) const {
  if (decimalScale_.has_value()) {
    const int128_t unscaled = type_.kind() == TypeKind::BIGINT
        ? valueAt<int64_t>(value)
        : valueAt<int128_t>(value);
    return decimalHashCode(unscaled, *decimalScale_);
  }
  switch (type_.kind()) {
    case TypeKind::BOOLEAN:
      return valueAt<bool>(value) ? 1231 : 1237;
    case TypeKind::TINYINT:
      return valueAt<int8_t>(value);
    case TypeKind::SMALLINT:
      return valueAt<int16_t>(value);
    case TypeKind::INTEGER:
      return valueAt<int32_t>(value);
    case TypeKind::BIGINT:
      return longHashCode(valueAt<int64_t>(value));
    case TypeKind::REAL:
      return static_cast<int32_t>(
          JavaFloatingPoint::bits(valueAt<float>(value)));
    case TypeKind::DOUBLE:
      return longHashCode(
          static_cast<int64_t>(
              JavaFloatingPoint::bits(valueAt<double>(value))));
    case TypeKind::VARCHAR: {
      const auto text = valueAt<StringView>(value);
      return hashBytes(text);
    }
    case TypeKind::TIMESTAMP:
      return timestampHashCode(valueAt<Timestamp>(value));
    case TypeKind::VARBINARY:
    case TypeKind::HUGEINT:
    case TypeKind::ARRAY:
    case TypeKind::MAP:
    case TypeKind::ROW:
    case TypeKind::UNKNOWN:
    case TypeKind::FUNCTION:
    case TypeKind::OPAQUE:
    case TypeKind::INVALID:
      // Callers compare binaries and arrays by identity and never hash rows or
      // maps. HUGEINT holds only long decimals, which return above.
      VELOX_UNREACHABLE(
          "Unexpected type of a hashed value: {}", type_.toString());
    default:
      VELOX_FAIL("Unknown TypeKind: {}", static_cast<int>(type_.kind()));
  }
}

namespace {

// Java's equals of the non-null values 'left' and 'right' of 'type'. Booleans,
// integers, decimals, timestamps and strings are equal by value.
bool javaEqualsOfType(
    const Type& type,
    const ValueRef& left,
    const ValueRef& right) {
  switch (type.kind()) {
    case TypeKind::REAL:
      return JavaFloatingPoint::Equals<float>{}(
          valueAt<float>(left), valueAt<float>(right));
    case TypeKind::DOUBLE:
      return JavaFloatingPoint::Equals<double>{}(
          valueAt<double>(left), valueAt<double>(right));
    case TypeKind::BOOLEAN:
      return valueAt<bool>(left) == valueAt<bool>(right);
    case TypeKind::TINYINT:
      return valueAt<int8_t>(left) == valueAt<int8_t>(right);
    case TypeKind::SMALLINT:
      return valueAt<int16_t>(left) == valueAt<int16_t>(right);
    case TypeKind::INTEGER:
      return valueAt<int32_t>(left) == valueAt<int32_t>(right);
    case TypeKind::BIGINT:
      return valueAt<int64_t>(left) == valueAt<int64_t>(right);
    case TypeKind::HUGEINT:
      return valueAt<int128_t>(left) == valueAt<int128_t>(right);
    case TypeKind::TIMESTAMP:
      return valueAt<Timestamp>(left) == valueAt<Timestamp>(right);
    case TypeKind::VARCHAR:
      return valueAt<StringView>(left) == valueAt<StringView>(right);
    case TypeKind::VARBINARY:
    case TypeKind::ARRAY:
    case TypeKind::MAP:
    case TypeKind::ROW:
    case TypeKind::UNKNOWN:
    case TypeKind::FUNCTION:
    case TypeKind::OPAQUE:
    case TypeKind::INVALID:
      // JavaValueType does not take these types.
      VELOX_UNREACHABLE(
          "Unexpected type of compared values: {}", type.toString());
    default:
      VELOX_FAIL("Unknown TypeKind: {}", static_cast<int>(type.kind()));
  }
}

} // namespace

bool JavaValueType::equals(const ValueRef& left, const ValueRef& right) const {
  return javaEqualsOfType(type_, left, right);
}

int32_t javaHashCode(const Type& type, const ValueRef& value) {
  return JavaValueType(type).hashCode(value);
}

bool javaEquals(const Type& type, const ValueRef& left, const ValueRef& right) {
  return javaEqualsOfType(type, left, right);
}

bool generatedRowEquals(
    const RowType& type,
    const ValueRef& left,
    const ValueRef& right) {
  for (column_index_t i = 0; i < type.size(); ++i) {
    const auto leftField = rowField(left, i);
    const auto rightField = rowField(right, i);
    const bool leftNull = leftField.isNull();
    const bool rightNull = rightField.isNull();
    if (leftNull && rightNull) {
      continue;
    }
    if (leftNull || rightNull ||
        !generatedEquals(*type.childAt(i), leftField, rightField)) {
      return false;
    }
  }
  return true;
}

bool isHashable(const Type& type) {
  return type.kind() != TypeKind::ROW && type.kind() != TypeKind::MAP;
}

bool generatedEquals(
    const Type& type,
    const ValueRef& left,
    const ValueRef& right) {
  switch (type.kind()) {
    case TypeKind::REAL:
      return valueAt<float>(left) == valueAt<float>(right);
    case TypeKind::DOUBLE:
      return valueAt<double>(left) == valueAt<double>(right);
    case TypeKind::ROW:
      return generatedRowEquals(type.asRow(), left, right);
    case TypeKind::ARRAY: {
      const auto leftElements = arrayElements(left);
      const auto rightElements = arrayElements(right);
      if (leftElements.size() != rightElements.size()) {
        return false;
      }
      for (size_t i = 0; i < leftElements.size(); ++i) {
        if (leftElements[i].isNull() || rightElements[i].isNull() ||
            !generatedEquals(
                *type.childAt(0), leftElements[i], rightElements[i])) {
          return false;
        }
      }
      return true;
    }
    case TypeKind::MAP: {
      const auto& keyType = *type.childAt(0);
      const auto leftEntries = mapEntries(left);
      const auto rightEntries = mapEntries(right);
      if (leftEntries.size() != rightEntries.size()) {
        return false;
      }
      if (leftEntries.empty()) {
        return true;
      }
      if (comparesByIdentity(keyType)) {
        return false;
      }
      // Java puts the entries in HashMaps, which hash the keys.
      if (!isHashable(keyType)) {
        VELOX_USER_FAIL(
            "Paimon aggregate functions cannot compare maps with keys of type "
            "{}, as Paimon Java cannot",
            keyType.toString());
      }
      for (const auto& entry : leftEntries) {
        const auto* leftEntry =
            findJavaMapEntry(keyType, leftEntries, entry.key);
        const auto* rightEntry =
            findJavaMapEntry(keyType, rightEntries, entry.key);
        if (rightEntry == nullptr || leftEntry->value.isNull() ||
            rightEntry->value.isNull() ||
            !generatedEquals(
                *type.childAt(1), leftEntry->value, rightEntry->value)) {
          return false;
        }
      }
      return true;
    }
    case TypeKind::BOOLEAN:
    case TypeKind::TINYINT:
    case TypeKind::SMALLINT:
    case TypeKind::INTEGER:
    case TypeKind::BIGINT:
    case TypeKind::HUGEINT:
    case TypeKind::TIMESTAMP:
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY:
      // Booleans, integers, decimals, timestamps, strings and binaries are
      // equal by value.
      return left.vector->equalValueAt(right.vector, left.index, right.index);
    case TypeKind::UNKNOWN:
    case TypeKind::FUNCTION:
    case TypeKind::OPAQUE:
    case TypeKind::INVALID:
      // No Paimon type maps to these types.
      VELOX_UNREACHABLE(
          "Unexpected type of compared values: {}", type.toString());
    default:
      VELOX_FAIL("Unknown TypeKind: {}", static_cast<int>(type.kind()));
  }
}

template <typename T>
int32_t compareValues(const T& left, const T& right) {
  if constexpr (std::is_floating_point_v<T>) {
    // Velox orders -0.0 and 0.0 as equal, and Java does not.
    return JavaFloatingPoint::compare(left, right);
  } else {
    // Integers and decimals by value, timestamps by time, and strings and
    // binaries by unsigned bytes, as Java compares them.
    return SimpleVector<T>::comparePrimitiveAsc(left, right);
  }
}

template int32_t compareValues(const int8_t&, const int8_t&);
template int32_t compareValues(const int16_t&, const int16_t&);
template int32_t compareValues(const int32_t&, const int32_t&);
template int32_t compareValues(const int64_t&, const int64_t&);
template int32_t compareValues(const int128_t&, const int128_t&);
template int32_t compareValues(const float&, const float&);
template int32_t compareValues(const double&, const double&);
template int32_t compareValues(const Timestamp&, const Timestamp&);
template int32_t compareValues(const StringView&, const StringView&);

namespace {

template <typename T>
int32_t compareValuesAt(
    const BaseVector& left,
    vector_size_t leftRow,
    const BaseVector& right,
    vector_size_t rightRow) {
  return compareValues(valueAt<T>(left, leftRow), valueAt<T>(right, rightRow));
}

} // namespace

int32_t compareValues(
    const BaseVector& left,
    vector_size_t leftRow,
    const BaseVector& right,
    vector_size_t rightRow) {
  switch (left.typeKind()) {
    case TypeKind::TINYINT:
      return compareValuesAt<int8_t>(left, leftRow, right, rightRow);
    case TypeKind::SMALLINT:
      return compareValuesAt<int16_t>(left, leftRow, right, rightRow);
    case TypeKind::INTEGER:
      return compareValuesAt<int32_t>(left, leftRow, right, rightRow);
    case TypeKind::BIGINT:
      return compareValuesAt<int64_t>(left, leftRow, right, rightRow);
    case TypeKind::HUGEINT:
      return compareValuesAt<int128_t>(left, leftRow, right, rightRow);
    case TypeKind::REAL:
      return compareValuesAt<float>(left, leftRow, right, rightRow);
    case TypeKind::DOUBLE:
      return compareValuesAt<double>(left, leftRow, right, rightRow);
    case TypeKind::TIMESTAMP:
      return compareValuesAt<Timestamp>(left, leftRow, right, rightRow);
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY:
      return compareValuesAt<StringView>(left, leftRow, right, rightRow);
    case TypeKind::BOOLEAN:
    case TypeKind::ARRAY:
    case TypeKind::MAP:
    case TypeKind::ROW:
    case TypeKind::UNKNOWN:
    case TypeKind::FUNCTION:
    case TypeKind::OPAQUE:
    case TypeKind::INVALID:
      // Neither min and max nor the tree bins of a PaimonHashMap compare these
      // types.
      VELOX_UNREACHABLE();
    default:
      VELOX_FAIL("Unknown TypeKind: {}", static_cast<int>(left.typeKind()));
  }
}

} // namespace facebook::velox::connector::paimon::aggregate
