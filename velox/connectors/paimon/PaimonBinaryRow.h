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

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include "velox/connectors/paimon/PaimonRowKind.h"
#include "velox/type/HugeInt.h"
#include "velox/type/Timestamp.h"
#include "velox/type/Type.h"
#include "velox/vector/TypeAliases.h"

namespace facebook::velox {
class DecodedVector;
class Variant;
} // namespace facebook::velox

namespace facebook::velox::connector::paimon {

/// Writes Paimon BinaryRows and BinaryArrays byte for byte as Paimon Java's
/// BinaryRowWriter and BinaryArrayWriter write them. Paimon stores partition
/// values, bucket keys, the min and max keys and values of data files, and
/// the data file metadata of commit messages as BinaryRows.
///
/// A row or an array has a fixed-length part, of null bits and a slot per
/// field or element, then a variable-length part. A slot holds a primitive
/// value, a string or binary value of up to 7 bytes, or the offset of a value
/// in the variable-length part, from the start of the row or array, and its
/// size. Each value in the variable-length part is padded with zeros to a
/// multiple of 8 bytes. Numbers are little endian.
///
/// Call reset() before each row or array, then write each field or element
/// once, in any order. Fields left unwritten are 0.
class PaimonBinaryWriter {
 public:
  /// Returns a writer of rows of 'numFields' fields. A row starts with a
  /// header byte that holds the row kind, then a null bit per field, padded
  /// to 8-byte words. Each field has an 8-byte slot.
  static PaimonBinaryWriter row(int32_t numFields);

  /// Returns a writer of arrays of 'numElements' elements of 'elementType'. An
  /// array starts with the number of elements as a 4-byte int, then a null bit
  /// per element, padded to 4-byte words. Each element has a slot of
  /// elementSize(elementType) bytes, and the slots are padded to 8 bytes.
  static PaimonBinaryWriter array(int32_t numElements, const Type& elementType);

  /// Returns the size of the slot of an array element of 'type': 1 byte for
  /// BOOLEAN and TINYINT, 2 for SMALLINT, 4 for INTEGER and REAL, and 8 for
  /// all other types.
  static int32_t elementSize(const Type& type);

  /// Returns the BinaryMap of the BinaryArrays 'keys' and 'values': the size
  /// of 'keys' as a 4-byte int, then 'keys' and 'values'.
  static std::string map(std::string_view keys, std::string_view values);

  /// Clears the row or array to write the next one.
  void reset();

  /// Sets the row kind of a row.
  void writeRowKind(PaimonRowKind kind);

  /// Sets field or element 'pos' to null.
  void setNullAt(int32_t pos);

  /// Writes a BOOLEAN as the byte 1 or 0.
  void writeBoolean(int32_t pos, bool value);

  /// Writes a TINYINT.
  void writeByte(int32_t pos, int8_t value);

  /// Writes a SMALLINT.
  void writeShort(int32_t pos, int16_t value);

  /// Writes an INT, or a DATE as days since the epoch.
  void writeInt(int32_t pos, int32_t value);

  /// Writes a BIGINT.
  void writeLong(int32_t pos, int64_t value);

  /// Writes 'value'. An array writes a NaN as Java's canonical NaN, while a
  /// row keeps its bits, as Paimon Java does.
  void writeFloat(int32_t pos, float value);

  /// Writes 'value'. An array writes a NaN as Java's canonical NaN, while a
  /// row keeps its bits, as Paimon Java does.
  void writeDouble(int32_t pos, double value);

  /// Writes a string or binary value.
  void writeBinary(int32_t pos, std::string_view value);

  /// Writes the decimal of 'precision' whose unscaled value is 'unscaled'. A
  /// decimal of precision 18 or less fills its slot and must not be null. A
  /// decimal of higher precision takes 16 bytes of the variable-length part,
  /// even when null: its unscaled value as Java's BigInteger.toByteArray()
  /// returns it, then zeros. Paimon Java writes null fields of rows this way
  /// and null elements of arrays with setNullAt().
  void writeDecimal(
      int32_t pos,
      const std::optional<int128_t>& unscaled,
      int32_t precision);

  /// Writes the timestamp 'value' of 'precision'. A timestamp of precision 3
  /// or less fills its slot with its epoch milliseconds and must not be null.
  /// A timestamp of higher precision takes 8 bytes of the variable-length
  /// part, even when null, for its epoch milliseconds, and its slot holds the
  /// nanoseconds of its millisecond. Paimon Java writes null fields of rows
  /// this way and null elements of arrays with setNullAt().
  void writeTimestamp(
      int32_t pos,
      const std::optional<Timestamp>& value,
      int32_t precision);

  /// Writes the nested row, array or map 'bytes'.
  void writeNested(int32_t pos, std::string_view bytes);

  /// Sets field 'pos' of a row, a field of 'type', to null as Paimon Java's
  /// BinaryRowWriter writes a null field. A DECIMAL of precision over 18 and a
  /// TIMESTAMP of 'timestampPrecision' over 3 still take their bytes of the
  /// variable-length part, and fields of other types only set their null bit.
  /// 'timestampPrecision' is the Paimon precision of a TIMESTAMP, which
  /// Velox's TIMESTAMP type does not have.
  void setNullField(int32_t pos, const Type& type, int32_t timestampPrecision);

  /// Writes field 'pos' of a row from row 'row' of 'decoded', as Paimon Java
  /// writes the fields of rows: a null field is setNullField(). 'type' is the
  /// type of 'decoded': BOOLEAN, TINYINT,
  /// SMALLINT, INTEGER, BIGINT, REAL, DOUBLE, DATE, DECIMAL, VARCHAR,
  /// VARBINARY or TIMESTAMP. 'timestampPrecision' is the Paimon precision of a
  /// TIMESTAMP, which Velox's TIMESTAMP type does not have.
  void writeField(
      int32_t pos,
      const DecodedVector& decoded,
      vector_size_t row,
      const Type& type,
      int32_t timestampPrecision);

  /// Writes field 'pos' of a row from 'value' of 'type', as writeField() of a
  /// vector writes a value: a null 'value' is setNullField(). A DECIMAL is the
  /// BIGINT or HUGEINT of its unscaled value, and a DATE the INTEGER of its
  /// days, as BaseVector::variantAt() returns them.
  void writeField(
      int32_t pos,
      const Variant& value,
      const Type& type,
      int32_t timestampPrecision);

  /// Returns the row or array. It stays valid until the next write or reset().
  std::string_view complete() const {
    return buffer_;
  }

 private:
  PaimonBinaryWriter(
      bool isArray,
      int32_t size,
      int32_t nullBitsOffset,
      int32_t firstNullBit,
      int32_t slotsOffset,
      int32_t slotSize,
      int32_t fixedSize);

  // Returns the offset of the slot of 'pos'.
  int32_t slotOffset(int32_t pos) const;

  // Sets the null bit of field or element 'pos', and leaves its slot alone.
  void setNullBit(int32_t pos);

  // Stores 'value' at 'offset'.
  template <typename T>
  void store(int32_t offset, T value);

  // Sets the slot of 'pos' to the offset 'offset' and the size 'size' of a
  // value in the variable-length part.
  void setOffsetAndSize(int32_t pos, int32_t offset, uint32_t size);

  // Appends 'size' zeros, rounded up to a multiple of 8, to the
  // variable-length part, and returns their offset.
  int32_t appendZeros(int32_t size);

  // Appends 'bytes' to the variable-length part and points the slot of 'pos'
  // to them.
  void writeVariableLength(int32_t pos, std::string_view bytes);

  // True for arrays, false for rows.
  const bool isArray_;
  // Number of fields or elements.
  const int32_t size_;
  // Offset of the null bits.
  const int32_t nullBitsOffset_;
  // Null bit of field or element 0. A row keeps its header in the first 8
  // bits.
  const int32_t firstNullBit_;
  // Offset of the slot of field or element 0.
  const int32_t slotsOffset_;
  // Size of a slot.
  const int32_t slotSize_;
  // Size of the fixed-length part.
  const int32_t fixedSize_;

  // The row or array written so far.
  //
  // TODO: Consider a Velox Buffer from a MemoryPool, so that the memory counts
  // against the query. row(), array() and their callers then need a pool.
  std::string buffer_;
};

/// Reads a Paimon BinaryRow, BinaryArray or BinaryMap as Paimon Java's
/// BinaryRow, BinaryArray and BinaryMap read them. See PaimonBinaryWriter for
/// the format. Holds no copy of the bytes, which must outlive the reader.
class PaimonBinaryReader {
 public:
  /// Returns a reader of the row 'bytes' of 'numFields' fields.
  static PaimonBinaryReader row(std::string_view bytes, int32_t numFields);

  /// Returns a reader of the array 'bytes'.
  static PaimonBinaryReader array(std::string_view bytes);

  /// Returns readers of the keys and the values of the map 'bytes'.
  static std::pair<PaimonBinaryReader, PaimonBinaryReader> map(
      std::string_view bytes);

  /// Returns the number of fields or elements.
  int32_t size() const {
    return size_;
  }

  /// Returns the row kind of a row.
  PaimonRowKind rowKind() const;

  /// Returns whether field or element 'pos' is null.
  bool isNullAt(int32_t pos) const;

  /// Returns a BOOLEAN.
  bool getBoolean(int32_t pos) const;

  /// Returns a TINYINT.
  int8_t getByte(int32_t pos) const;

  /// Returns a SMALLINT.
  int16_t getShort(int32_t pos) const;

  /// Returns an INT, or a DATE as days since the epoch.
  int32_t getInt(int32_t pos) const;

  /// Returns a BIGINT.
  int64_t getLong(int32_t pos) const;

  /// Returns a FLOAT.
  float getFloat(int32_t pos) const;

  /// Returns a DOUBLE.
  double getDouble(int32_t pos) const;

  /// Returns a string or binary value.
  std::string_view getBinary(int32_t pos) const;

  /// Returns the unscaled value of a decimal of 'precision'.
  int128_t getDecimal(int32_t pos, int32_t precision) const;

  /// Returns a timestamp of 'precision'.
  Timestamp getTimestamp(int32_t pos, int32_t precision) const;

  /// Returns the bytes of a nested row, array or map.
  std::string_view getNested(int32_t pos) const;

 private:
  PaimonBinaryReader(
      std::string_view bytes,
      bool isArray,
      int32_t size,
      int32_t nullBitsOffset,
      int32_t firstNullBit,
      int32_t slotsOffset);

  // Returns the offset of the slot of 'pos', whose array elements take
  // 'elementSize' bytes. Computes in 64 bits, so that the slot of an element
  // of a malformed array cannot wrap around to an offset before the bytes.
  uint64_t slotOffset(int32_t pos, int32_t elementSize) const;

  // Returns the value of type 'T' at 'offset'.
  template <typename T>
  T load(uint64_t offset) const;

  // Returns the 'size' bytes at 'offset' of the variable-length part.
  std::string_view variableLength(uint64_t offset, uint64_t size) const;

  // Bytes of the row or array, which the caller owns.
  const std::string_view bytes_;
  // True for arrays, false for rows.
  const bool isArray_;
  // Number of fields or elements.
  const int32_t size_;
  // Offset of the null bits.
  const int32_t nullBitsOffset_;
  // Null bit of field or element 0.
  const int32_t firstNullBit_;
  // Offset of the slot of field or element 0.
  const int32_t slotsOffset_;
};

/// The schemaless serialized form of BinaryRows, as Paimon Java's
/// SerializationUtils.serializeBinaryRow and deserializeBinaryRow handle it:
/// the number of fields of the row as a big-endian int, then the BinaryRow.
/// Commit messages and data file metadata hold partition values and the min
/// and max keys of files in this form.
class PaimonBinaryRow {
 public:
  /// Returns the serialized form of the BinaryRow 'row' of 'numFields'
  /// fields.
  static std::string serialize(int32_t numFields, std::string_view row);

  /// Returns the BinaryRow in 'serialized', the serialized form of a row of
  /// 'numFields' fields. Throws a user error if 'serialized', which comes from
  /// outside, is shorter than its header or holds a row of another number of
  /// fields.
  static std::string_view deserialize(
      std::string_view serialized,
      int32_t numFields);
};

} // namespace facebook::velox::connector::paimon
