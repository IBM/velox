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
#pragma once

#include <folly/small_vector.h>
#include <optional>
#include <string_view>
#include <vector>

#include "velox/type/Type.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/SimpleVector.h"

namespace facebook::velox::connector::paimon::aggregate {

/// Whether row 'row' of 'vector' is null. Calls BaseVector::isNullAt()
/// without virtual dispatch if 'vector' is flat.
inline bool isNullAt(const BaseVector& vector, vector_size_t row) {
  return vector.isFlatEncoding() ? vector.BaseVector::isNullAt(row)
                                 : vector.isNullAt(row);
}

/// Returns the non-null value of type T at row 'row' of 'vector'. Calls
/// FlatVector::valueAtFast(), which is not virtual, if 'vector' is flat.
/// Loads 'vector' if it is lazy.
template <typename T>
T valueAt(const BaseVector& vector, vector_size_t row) {
  return vector.isFlatEncoding()
      ? vector.asUnchecked<FlatVector<T>>()->valueAtFast(row)
      : vector.loadedVector()->asUnchecked<SimpleVector<T>>()->valueAt(row);
}

/// Reference to a value in a vector of any encoding. A null 'vector' stands for
/// a null value.
struct ValueRef {
  const BaseVector* vector{nullptr};
  vector_size_t index{0};

  bool isNull() const {
    return vector == nullptr || isNullAt(*vector, index);
  }
};

/// Returns the non-null value 'value', of type T.
template <typename T>
T valueAt(const ValueRef& value) {
  return valueAt<T>(*value.vector, value.index);
}

/// An entry of a map value.
struct MapEntry {
  ValueRef key;
  ValueRef value;
};

/// Returns the elements of the non-null array 'array'.
std::vector<ValueRef> arrayElements(const ValueRef& array);

/// Returns the entries of the non-null map 'map'.
std::vector<MapEntry> mapEntries(const ValueRef& map);

/// Returns field 'field' of the non-null row 'row'. A field that the row
/// vector has no child for, because a query does not project it, is null.
ValueRef rowField(const ValueRef& row, column_index_t field);

/// Returns the fields of the non-null row 'row', one for each field of its
/// type. Fields that the row vector has no child for are null.
std::vector<ValueRef> rowFields(const ValueRef& row);

/// Copies 'value' to row 'index' of 'target' with BaseVector::copyRanges(),
/// which unlike a copy() of a RowVector does not allocate in proportion to the
/// rows of 'target'.
void copyValue(const ValueRef& value, vector_size_t index, BaseVector& target);

/// Writes the non-null value at row 'sourceRow' of 'source' to row 'row' of
/// 'output', a flat vector of the type of 'source'. Sets fixed-width values and
/// strings that a StringView holds inline, which costs less than a copy, and
/// copies other values with copyValue(), so that a longer string shares the
/// string buffer of 'source' rather than copying its bytes.
void writeValue(
    const BaseVector& source,
    vector_size_t sourceRow,
    vector_size_t row,
    BaseVector& output);

/// Copies 'count' values to rows 'offset' to 'offset + count - 1' of
/// 'target': 'valueAt(i)', a ValueRef, to row 'offset + i'. Writes each value
/// of a primitive type with writeValue(), which costs less than a
/// BaseVector::copyRanges(). Copies each run of consecutive rows of one vector
/// of another type with one copyRanges(), which costs about as much as a copy
/// of a single row. Values with more than 16 runs allocate the runs.
template <typename ValueAt>
void copyValues(
    vector_size_t count,
    ValueAt valueAt,
    vector_size_t offset,
    BaseVector& target) {
  if (target.type()->isPrimitiveType()) {
    for (vector_size_t i = 0; i < count; ++i) {
      const ValueRef& value = valueAt(i);
      if (value.isNull()) {
        target.setNull(offset + i, true);
        continue;
      }
      writeValue(*value.vector, value.index, offset + i, target);
    }
    return;
  }

  folly::small_vector<BaseVector::CopyRange, 16> ranges;
  const BaseVector* source{nullptr};
  const auto flush = [&] {
    if (!ranges.empty()) {
      target.copyRanges(source, folly::Range(ranges.data(), ranges.size()));
      ranges.clear();
    }
  };
  for (vector_size_t i = 0; i < count; ++i) {
    const ValueRef& value = valueAt(i);
    const auto row = offset + i;
    if (value.isNull()) {
      target.setNull(row, true);
      continue;
    }
    if (value.vector != source) {
      flush();
      source = value.vector;
    }
    if (!ranges.empty()) {
      auto& range = ranges.back();
      if (range.sourceIndex + range.count == value.index &&
          range.targetIndex + range.count == row) {
        ++range.count;
        continue;
      }
    }
    auto& range = ranges.emplace_back();
    range.sourceIndex = value.index;
    range.targetIndex = row;
    range.count = 1;
  }
  flush();
}

/// Writes 'elements' to row 'row' of 'output', a flat array vector, after the
/// elements of its other rows.
void writeArray(
    const std::vector<ValueRef>& elements,
    vector_size_t row,
    BaseVector& output);

/// Writes 'entries' to row 'row' of 'output', a flat map vector, after the
/// entries of its other rows.
void writeMap(
    const std::vector<MapEntry>& entries,
    vector_size_t row,
    BaseVector& output);

/// Paimon Java's MurmurHashUtils.hashBytes with seed 42: hashes the 4-byte
/// little-endian words, then each remaining byte, sign-extended, as a word of
/// its own. Equals MurmurHashUtils.hashBytesByWords for sizes that are
/// multiples of 4.
int32_t hashBytes(std::string_view bytes);

/// Whether Java's HashMap and HashSet tell the values of 'type' apart by
/// identity, as Paimon Java's element getters return byte[] for binaries and
/// ColumnarArray, which does not override hashCode, for arrays. Such values
/// are never equal.
bool comparesByIdentity(const Type& type);

/// Java's hashCode and equals of the non-null values of one type, a type that
/// Paimon Java's element getters return as a boxed primitive, BinaryString,
/// Decimal or Timestamp. Resolves the type once for the values of a column,
/// as Type::isDecimal() costs a dynamic_cast for each BIGINT value.
class JavaValueType {
 public:
  /// Takes values of 'type', which must outlive this.
  explicit JavaValueType(const Type& type);

  /// Java's hashCode of 'value'.
  int32_t hashCode(const ValueRef& value) const;

  /// Java's equals of 'left' and 'right'.
  bool equals(const ValueRef& left, const ValueRef& right) const;

 private:
  const Type& type_;
  // Scale of a decimal type, or nullopt for other types.
  const std::optional<uint8_t> decimalScale_;
};

/// Java's hashCode of the non-null value 'value' of 'type', a type that
/// JavaValueType takes.
int32_t javaHashCode(const Type& type, const ValueRef& value);

/// Java's equals of the non-null values 'left' and 'right' of 'type', a type
/// that JavaValueType takes.
bool javaEquals(const Type& type, const ValueRef& left, const ValueRef& right);

/// Whether Java can hash the values of 'type', which it cannot for rows and
/// maps: their ColumnarRow and ColumnarMap throw on hashCode.
bool isHashable(const Type& type);

/// Equality of the non-null values 'left' and 'right' of 'type' as Paimon
/// Java's generated RecordEqualiser compares fields: primitives with ==, so
/// that NaN is not equal to itself and -0.0 equals 0.0, binaries by content,
/// rows field by field, arrays element by element, where a null element equals
/// no element, and maps as Java maps, where a null value equals no value.
bool generatedEquals(
    const Type& type,
    const ValueRef& left,
    const ValueRef& right);

/// Equality of the non-null rows 'left' and 'right' of 'type' as the
/// RecordEqualiser that Paimon Java generates compares them: two null fields
/// are equal.
bool generatedRowEquals(
    const RowType& type,
    const ValueRef& left,
    const ValueRef& right);

/// Compares two non-null values as Paimon Java's InternalRowUtils.compare
/// does. Takes the types that 'min' and 'max' compare, and the hashed key types
/// whose PaimonHashMap bins can become trees, which excludes booleans.
int32_t compareValues(
    const BaseVector& left,
    vector_size_t leftRow,
    const BaseVector& right,
    vector_size_t rightRow);

/// Compares the non-null values 'left' and 'right' of type T as
/// compareValues() compares values of T: int8_t, int16_t, int32_t, int64_t,
/// int128_t, float, double, Timestamp or StringView. Returns -1, 0 or 1.
template <typename T>
int32_t compareValues(const T& left, const T& right);

} // namespace facebook::velox::connector::paimon::aggregate
