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
#include "velox/connectors/paimon/PaimonBinaryRow.h"

#include <folly/Portability.h>
#include <folly/lang/Bits.h>
#include <cmath>
#include <cstring>
#include <limits>

#include "velox/common/base/BitUtil.h"
#include "velox/common/base/Exceptions.h"
#include "velox/connectors/paimon/PaimonConstants.h"
#include "velox/type/DecimalUtil.h"
#include "velox/type/Variant.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::connector::paimon {
namespace {

static_assert(
    folly::kIsLittleEndian,
    "Paimon BinaryRows are read and written on little-endian hosts only.");

// Size of the variable-length part of a decimal of higher precision.
constexpr int32_t kDecimalSize{16};
// Longest string or binary value that Paimon stores in a slot.
constexpr int32_t kMaxInlineSize{7};
// Mark in the highest bit of a slot that holds a string or binary value.
constexpr uint64_t kInlineMark{1ULL << 63};
// Number of bits of the header of a row, which holds the row kind.
constexpr int32_t kRowHeaderBits{8};

// Returns the size of the header and the null bits of a row of 'numFields'
// fields: Java's BinaryRow.calculateBitSetWidthInBytes().
int32_t rowNullBitsSize(int32_t numFields) {
  return static_cast<int32_t>(
      bits::nwords(kRowHeaderBits + static_cast<uint64_t>(numFields)) *
      sizeof(uint64_t));
}

// Returns the size of the number of elements and the null bits of an array of
// 'numElements' elements: Java's BinaryArray.calculateHeaderInBytes().
int32_t arrayHeaderSize(int32_t numElements) {
  return static_cast<int32_t>(
      sizeof(int32_t) +
      bits::divRoundUp(static_cast<uint64_t>(numElements), 32) *
          sizeof(int32_t));
}

// Returns 'size', the size of a row or an array, as the int32_t of the offsets
// in slots.
int32_t checkedSize(int64_t size) {
  VELOX_CHECK_LE(
      size,
      std::numeric_limits<int32_t>::max(),
      "BinaryRow or BinaryArray is too large: {} bytes",
      size);
  return static_cast<int32_t>(size);
}

} // namespace

PaimonBinaryWriter PaimonBinaryWriter::row(int32_t numFields) {
  VELOX_CHECK_GE(numFields, 0);
  // A row of n fields:
  //
  //   0      1           nullBitsSize                         fixedSize
  //   +------+-----------+--------+--------+-----+------------+----------+
  //   | kind | null bits | slot 0 | slot 1 | ... | slot n - 1 | variable |
  //   +------+-----------+--------+--------+-----+------------+----------+
  //
  // Field i has null bit 8 + i, counting from byte 0, and its slot at
  // nullBitsSize + 8 * i. The row kind and the null bits fill whole 8-byte
  // words. The variable-length part holds the values that do not fit a slot.
  const auto nullBitsSize = rowNullBitsSize(numFields);
  return PaimonBinaryWriter(
      /*isArray=*/false,
      numFields,
      /*nullBitsOffset=*/0,
      /*firstNullBit=*/kRowHeaderBits,
      /*slotsOffset=*/nullBitsSize,
      /*slotSize=*/8,
      /*fixedSize=*/checkedSize(nullBitsSize + int64_t{8} * numFields));
}

PaimonBinaryWriter PaimonBinaryWriter::array(
    int32_t numElements,
    const Type& elementType) {
  VELOX_CHECK_GE(numElements, 0);
  // An array of n elements:
  //
  //   0      4           headerSize                            fixedSize
  //   +------+-----------+--------+-----+------------+---------+----------+
  //   | n    | null bits | slot 0 | ... | slot n - 1 | padding | variable |
  //   +------+-----------+--------+-----+------------+---------+----------+
  //
  // n is a 4-byte int. Element i has null bit i, counting from byte 4, and
  // its slot at headerSize + slotSize * i. The null bits fill whole 4-byte
  // words, and the padding rounds the slots up to 8 bytes.
  const auto headerSize = arrayHeaderSize(numElements);
  const auto slotSize = elementSize(elementType);
  const auto fixedSize = checkedSize(
      bits::roundUp(headerSize + int64_t{slotSize} * numElements, 8));
  return PaimonBinaryWriter(
      /*isArray=*/true,
      numElements,
      /*nullBitsOffset=*/4,
      /*firstNullBit=*/0,
      /*slotsOffset=*/headerSize,
      slotSize,
      fixedSize);
}

int32_t PaimonBinaryWriter::elementSize(const Type& type) {
  switch (type.kind()) {
    case TypeKind::BOOLEAN:
    case TypeKind::TINYINT:
      return 1;
    case TypeKind::SMALLINT:
      return 2;
    case TypeKind::INTEGER:
    case TypeKind::REAL:
      return 4;
    default:
      return 8;
  }
}

std::string PaimonBinaryWriter::map(
    std::string_view keys,
    std::string_view values) {
  // A map:
  //
  //   0          4                4 + keysSize
  //   +----------+----------------+----------------+
  //   | keysSize | keys           | values         |
  //   +----------+----------------+----------------+
  //
  // keysSize is a 4-byte int, the size of the BinaryArray of the keys. The
  // BinaryArrays of the keys and the values follow unpadded. Each keeps its
  // offsets from its own start, so both are copied as they are.
  std::string map(4 + keys.size() + values.size(), '\0');
  const auto keysSize = static_cast<int32_t>(keys.size());
  std::memcpy(map.data(), &keysSize, sizeof(keysSize));
  std::memcpy(map.data() + 4, keys.data(), keys.size());
  std::memcpy(map.data() + 4 + keys.size(), values.data(), values.size());
  return map;
}

PaimonBinaryWriter::PaimonBinaryWriter(
    bool isArray,
    int32_t size,
    int32_t nullBitsOffset,
    int32_t firstNullBit,
    int32_t slotsOffset,
    int32_t slotSize,
    int32_t fixedSize)
    : isArray_(isArray),
      size_(size),
      nullBitsOffset_(nullBitsOffset),
      firstNullBit_(firstNullBit),
      slotsOffset_(slotsOffset),
      slotSize_(slotSize),
      fixedSize_(fixedSize) {
  reset();
}

void PaimonBinaryWriter::reset() {
  buffer_.assign(fixedSize_, '\0');
  if (isArray_) {
    store<int32_t>(0, size_);
  }
}

void PaimonBinaryWriter::writeRowKind(PaimonRowKind kind) {
  VELOX_CHECK(!isArray_, "Row kind must be written to a row, not an array.");
  store<int8_t>(0, static_cast<int8_t>(kind));
}

void PaimonBinaryWriter::setNullAt(int32_t pos) {
  setNullBit(pos);
  std::memset(buffer_.data() + slotOffset(pos), 0, slotSize_);
}

void PaimonBinaryWriter::writeBoolean(int32_t pos, bool value) {
  store<uint8_t>(slotOffset(pos), value ? 1 : 0);
}

void PaimonBinaryWriter::writeByte(int32_t pos, int8_t value) {
  store(slotOffset(pos), value);
}

void PaimonBinaryWriter::writeShort(int32_t pos, int16_t value) {
  store(slotOffset(pos), value);
}

void PaimonBinaryWriter::writeInt(int32_t pos, int32_t value) {
  store(slotOffset(pos), value);
}

void PaimonBinaryWriter::writeLong(int32_t pos, int64_t value) {
  store(slotOffset(pos), value);
}

void PaimonBinaryWriter::writeFloat(int32_t pos, float value) {
  if (isArray_ && std::isnan(value)) {
    value = std::numeric_limits<float>::quiet_NaN();
  }
  store(slotOffset(pos), value);
}

void PaimonBinaryWriter::writeDouble(int32_t pos, double value) {
  if (isArray_ && std::isnan(value)) {
    value = std::numeric_limits<double>::quiet_NaN();
  }
  store(slotOffset(pos), value);
}

void PaimonBinaryWriter::writeBinary(int32_t pos, std::string_view value) {
  if (value.size() > kMaxInlineSize) {
    writeVariableLength(pos, value);
    return;
  }
  // The value fills the low bytes of the slot, and the mark and the size the
  // highest byte.
  uint64_t slot{0};
  std::memcpy(&slot, value.data(), value.size());
  slot |= kInlineMark | (static_cast<uint64_t>(value.size()) << 56);
  store(slotOffset(pos), slot);
}

void PaimonBinaryWriter::writeDecimal(
    int32_t pos,
    const std::optional<int128_t>& unscaled,
    int32_t precision) {
  if (precision <= kMaxCompactDecimalPrecision) {
    VELOX_CHECK(
        unscaled.has_value(),
        "A null decimal of precision 18 or less must be written with setNullAt(): precision {}",
        precision);
    writeLong(pos, static_cast<int64_t>(*unscaled));
    return;
  }
  const auto offset = appendZeros(kDecimalSize);
  if (!unscaled.has_value()) {
    setNullBit(pos);
    setOffsetAndSize(pos, offset, 0);
    return;
  }
  char bytes[sizeof(int128_t)];
  const auto size = DecimalUtil::toByteArray(*unscaled, bytes);
  std::memcpy(buffer_.data() + offset, bytes, size);
  setOffsetAndSize(pos, offset, size);
}

void PaimonBinaryWriter::writeTimestamp(
    int32_t pos,
    const std::optional<Timestamp>& value,
    int32_t precision) {
  if (precision <= kMaxCompactTimestampPrecision) {
    VELOX_CHECK(
        value.has_value(),
        "A null timestamp of precision 3 or less must be written with setNullAt(): precision {}",
        precision);
    writeLong(pos, value->toMillis());
    return;
  }
  const auto offset = appendZeros(sizeof(int64_t));
  if (!value.has_value()) {
    setNullBit(pos);
    setOffsetAndSize(pos, offset, 0);
    return;
  }
  store(offset, value->toMillis());
  setOffsetAndSize(
      pos,
      offset,
      static_cast<uint32_t>(
          value->getNanos() % Timestamp::kNanosecondsInMillisecond));
}

void PaimonBinaryWriter::writeNested(int32_t pos, std::string_view bytes) {
  writeVariableLength(pos, bytes);
}

void PaimonBinaryWriter::setNullField(
    int32_t pos,
    const Type& type,
    int32_t timestampPrecision) {
  if (type.isLongDecimal()) {
    writeDecimal(pos, std::nullopt, getDecimalPrecisionScale(type).first);
    return;
  }
  if (type.isTimestamp() &&
      timestampPrecision > kMaxCompactTimestampPrecision) {
    writeTimestamp(pos, std::nullopt, timestampPrecision);
    return;
  }
  setNullAt(pos);
}

void PaimonBinaryWriter::writeField(
    int32_t pos,
    const DecodedVector& decoded,
    vector_size_t row,
    const Type& type,
    int32_t timestampPrecision) {
  if (decoded.isNullAt(row)) {
    setNullField(pos, type, timestampPrecision);
    return;
  }
  if (type.isDecimal()) {
    const int128_t unscaled = type.isShortDecimal()
        ? decoded.valueAt<int64_t>(row)
        : decoded.valueAt<int128_t>(row);
    writeDecimal(pos, unscaled, getDecimalPrecisionScale(type).first);
    return;
  }
  switch (type.kind()) {
    case TypeKind::BOOLEAN:
      writeBoolean(pos, decoded.valueAt<bool>(row));
      return;
    case TypeKind::TINYINT:
      writeByte(pos, decoded.valueAt<int8_t>(row));
      return;
    case TypeKind::SMALLINT:
      writeShort(pos, decoded.valueAt<int16_t>(row));
      return;
    case TypeKind::INTEGER:
      writeInt(pos, decoded.valueAt<int32_t>(row));
      return;
    case TypeKind::BIGINT:
      writeLong(pos, decoded.valueAt<int64_t>(row));
      return;
    case TypeKind::REAL:
      writeFloat(pos, decoded.valueAt<float>(row));
      return;
    case TypeKind::DOUBLE:
      writeDouble(pos, decoded.valueAt<double>(row));
      return;
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY: {
      // An inline StringView holds its bytes.
      const auto value = decoded.valueAt<StringView>(row);
      writeBinary(pos, value);
      return;
    }
    case TypeKind::TIMESTAMP:
      writeTimestamp(pos, decoded.valueAt<Timestamp>(row), timestampPrecision);
      return;
    default:
      VELOX_FAIL(
          "Type of a Paimon BinaryRow field is not supported: {}",
          type.toString());
  }
}

void PaimonBinaryWriter::writeField(
    int32_t pos,
    const Variant& value,
    const Type& type,
    int32_t timestampPrecision) {
  if (value.isNull()) {
    setNullField(pos, type, timestampPrecision);
    return;
  }
  if (type.isDecimal()) {
    const int128_t unscaled = type.isShortDecimal() ? value.value<int64_t>()
                                                    : value.value<int128_t>();
    writeDecimal(pos, unscaled, getDecimalPrecisionScale(type).first);
    return;
  }
  switch (type.kind()) {
    case TypeKind::BOOLEAN:
      writeBoolean(pos, value.value<bool>());
      return;
    case TypeKind::TINYINT:
      writeByte(pos, value.value<int8_t>());
      return;
    case TypeKind::SMALLINT:
      writeShort(pos, value.value<int16_t>());
      return;
    case TypeKind::INTEGER:
      writeInt(pos, value.value<int32_t>());
      return;
    case TypeKind::BIGINT:
      writeLong(pos, value.value<int64_t>());
      return;
    case TypeKind::REAL:
      writeFloat(pos, value.value<float>());
      return;
    case TypeKind::DOUBLE:
      writeDouble(pos, value.value<double>());
      return;
    case TypeKind::VARCHAR:
      writeBinary(pos, value.value<TypeKind::VARCHAR>());
      return;
    case TypeKind::VARBINARY:
      writeBinary(pos, value.value<TypeKind::VARBINARY>());
      return;
    case TypeKind::TIMESTAMP:
      writeTimestamp(pos, value.value<Timestamp>(), timestampPrecision);
      return;
    default:
      VELOX_FAIL(
          "Type of a Paimon BinaryRow field is not supported: {}",
          type.toString());
  }
}

int32_t PaimonBinaryWriter::slotOffset(int32_t pos) const {
  VELOX_CHECK_GE(pos, 0);
  VELOX_CHECK_LT(pos, size_);
  return slotsOffset_ + slotSize_ * pos;
}

void PaimonBinaryWriter::setNullBit(int32_t pos) {
  VELOX_CHECK_GE(pos, 0);
  VELOX_CHECK_LT(pos, size_);
  bits::setBit(
      reinterpret_cast<uint8_t*>(buffer_.data()) + nullBitsOffset_,
      firstNullBit_ + pos);
}

template <typename T>
void PaimonBinaryWriter::store(int32_t offset, T value) {
  std::memcpy(buffer_.data() + offset, &value, sizeof(T));
}

void PaimonBinaryWriter::setOffsetAndSize(
    int32_t pos,
    int32_t offset,
    uint32_t size) {
  store(slotOffset(pos), static_cast<uint64_t>(offset) << 32 | size);
}

int32_t PaimonBinaryWriter::appendZeros(int32_t size) {
  const auto offset = static_cast<int32_t>(buffer_.size());
  buffer_.resize(checkedSize(offset + bits::roundUp(int64_t{size}, 8)), '\0');
  return offset;
}

void PaimonBinaryWriter::writeVariableLength(
    int32_t pos,
    std::string_view bytes) {
  VELOX_CHECK_LE(bytes.size(), std::numeric_limits<int32_t>::max());
  const auto size = static_cast<int32_t>(bytes.size());
  const auto offset = appendZeros(size);
  std::memcpy(buffer_.data() + offset, bytes.data(), size);
  setOffsetAndSize(pos, offset, size);
}

PaimonBinaryReader PaimonBinaryReader::row(
    std::string_view bytes,
    int32_t numFields) {
  VELOX_CHECK_GE(numFields, 0);
  const auto nullBitsSize = rowNullBitsSize(numFields);
  VELOX_CHECK_GE(
      bytes.size(),
      nullBitsSize + 8 * static_cast<uint64_t>(numFields),
      "BinaryRow is too short for its fields: {}",
      numFields);
  return PaimonBinaryReader(
      bytes,
      /*isArray=*/false,
      numFields,
      /*nullBitsOffset=*/0,
      /*firstNullBit=*/kRowHeaderBits,
      /*slotsOffset=*/nullBitsSize);
}

PaimonBinaryReader PaimonBinaryReader::array(std::string_view bytes) {
  VELOX_CHECK_GE(bytes.size(), 4, "BinaryArray is too short.");
  int32_t numElements{0};
  std::memcpy(&numElements, bytes.data(), sizeof(numElements));
  VELOX_CHECK_GE(numElements, 0);
  const auto headerSize = arrayHeaderSize(numElements);
  // The slot of an element takes at least a byte.
  VELOX_CHECK_GE(
      bytes.size(),
      headerSize + static_cast<uint64_t>(numElements),
      "BinaryArray is too short for its elements: {}",
      numElements);
  return PaimonBinaryReader(
      bytes,
      /*isArray=*/true,
      numElements,
      /*nullBitsOffset=*/4,
      /*firstNullBit=*/0,
      /*slotsOffset=*/headerSize);
}

std::pair<PaimonBinaryReader, PaimonBinaryReader> PaimonBinaryReader::map(
    std::string_view bytes) {
  VELOX_CHECK_GE(bytes.size(), 4, "BinaryMap is too short.");
  int32_t keysSize{0};
  std::memcpy(&keysSize, bytes.data(), sizeof(keysSize));
  VELOX_CHECK_GE(keysSize, 0);
  VELOX_CHECK_LE(
      static_cast<size_t>(keysSize),
      bytes.size() - 4,
      "BinaryMap is too short.");
  auto keys = array(bytes.substr(4, keysSize));
  auto values = array(bytes.substr(4 + keysSize));
  VELOX_CHECK_EQ(
      keys.size(),
      values.size(),
      "BinaryMap must have as many keys as values.");
  return {keys, values};
}

PaimonBinaryReader::PaimonBinaryReader(
    std::string_view bytes,
    bool isArray,
    int32_t size,
    int32_t nullBitsOffset,
    int32_t firstNullBit,
    int32_t slotsOffset)
    : bytes_(bytes),
      isArray_(isArray),
      size_(size),
      nullBitsOffset_(nullBitsOffset),
      firstNullBit_(firstNullBit),
      slotsOffset_(slotsOffset) {}

PaimonRowKind PaimonBinaryReader::rowKind() const {
  VELOX_CHECK(!isArray_, "Row kind must be read from a row, not an array.");
  return paimonRowKindFromValue(load<int8_t>(0));
}

bool PaimonBinaryReader::isNullAt(int32_t pos) const {
  VELOX_CHECK_GE(pos, 0);
  VELOX_CHECK_LT(pos, size_);
  return bits::isBitSet(
      reinterpret_cast<const uint8_t*>(bytes_.data()) + nullBitsOffset_,
      firstNullBit_ + static_cast<uint64_t>(pos));
}

bool PaimonBinaryReader::getBoolean(int32_t pos) const {
  return load<uint8_t>(slotOffset(pos, 1)) != 0;
}

int8_t PaimonBinaryReader::getByte(int32_t pos) const {
  return load<int8_t>(slotOffset(pos, 1));
}

int16_t PaimonBinaryReader::getShort(int32_t pos) const {
  return load<int16_t>(slotOffset(pos, 2));
}

int32_t PaimonBinaryReader::getInt(int32_t pos) const {
  return load<int32_t>(slotOffset(pos, 4));
}

int64_t PaimonBinaryReader::getLong(int32_t pos) const {
  return load<int64_t>(slotOffset(pos, 8));
}

float PaimonBinaryReader::getFloat(int32_t pos) const {
  return load<float>(slotOffset(pos, 4));
}

double PaimonBinaryReader::getDouble(int32_t pos) const {
  return load<double>(slotOffset(pos, 8));
}

std::string_view PaimonBinaryReader::getBinary(int32_t pos) const {
  const auto offset = slotOffset(pos, 8);
  const auto slot = load<uint64_t>(offset);
  if ((slot & kInlineMark) == 0) {
    return variableLength(slot >> 32, static_cast<uint32_t>(slot));
  }
  const auto size = (slot >> 56) & 0x7f;
  VELOX_CHECK_LE(size, kMaxInlineSize, "Invalid inline size in BinaryRow.");
  return bytes_.substr(offset, size);
}

int128_t PaimonBinaryReader::getDecimal(int32_t pos, int32_t precision) const {
  if (precision <= kMaxCompactDecimalPrecision) {
    return getLong(pos);
  }
  const auto slot = load<uint64_t>(slotOffset(pos, 8));
  const auto bytes = variableLength(slot >> 32, static_cast<uint32_t>(slot));
  VELOX_CHECK_GE(bytes.size(), 1, "Decimal in BinaryRow has no bytes.");
  VELOX_CHECK_LE(
      bytes.size(),
      sizeof(int128_t),
      "Decimal in BinaryRow has too many bytes.");
  // Java's BigInteger.toByteArray(): big endian two's complement.
  int128_t unscaled{static_cast<int8_t>(bytes[0]) < 0 ? -1 : 0};
  for (const auto byte : bytes) {
    unscaled = static_cast<int128_t>(
        (static_cast<uint128_t>(unscaled) << 8) | static_cast<uint8_t>(byte));
  }
  return unscaled;
}

Timestamp PaimonBinaryReader::getTimestamp(int32_t pos, int32_t precision)
    const {
  if (precision <= kMaxCompactTimestampPrecision) {
    return Timestamp::fromMillis(getLong(pos));
  }
  const auto slot = load<uint64_t>(slotOffset(pos, 8));
  const auto nanosOfMilli = static_cast<uint32_t>(slot);
  VELOX_CHECK_LT(nanosOfMilli, Timestamp::kNanosecondsInMillisecond);
  const auto millis = variableLength(slot >> 32, sizeof(int64_t));
  int64_t epochMillis{0};
  std::memcpy(&epochMillis, millis.data(), sizeof(epochMillis));
  const auto timestamp = Timestamp::fromMillis(epochMillis);
  return Timestamp(timestamp.getSeconds(), timestamp.getNanos() + nanosOfMilli);
}

std::string_view PaimonBinaryReader::getNested(int32_t pos) const {
  const auto slot = load<uint64_t>(slotOffset(pos, 8));
  return variableLength(slot >> 32, static_cast<uint32_t>(slot));
}

uint64_t PaimonBinaryReader::slotOffset(int32_t pos, int32_t elementSize)
    const {
  VELOX_CHECK_GE(pos, 0);
  VELOX_CHECK_LT(pos, size_);
  return slotsOffset_ + static_cast<uint64_t>(isArray_ ? elementSize : 8) * pos;
}

template <typename T>
T PaimonBinaryReader::load(uint64_t offset) const {
  VELOX_CHECK_LE(offset + sizeof(T), bytes_.size(), "BinaryRow is too short.");
  T value;
  std::memcpy(&value, bytes_.data() + offset, sizeof(T));
  return value;
}

std::string_view PaimonBinaryReader::variableLength(
    uint64_t offset,
    uint64_t size) const {
  VELOX_CHECK_LE(
      offset + size,
      bytes_.size(),
      "Value in BinaryRow is out of bounds: offset {}, size {}.",
      offset,
      size);
  return bytes_.substr(offset, size);
}

std::string PaimonBinaryRow::serialize(
    int32_t numFields,
    std::string_view row) {
  VELOX_CHECK_GE(numFields, 0);
  const auto header = folly::Endian::big(numFields);
  std::string serialized;
  serialized.reserve(sizeof(header) + row.size());
  serialized.append(reinterpret_cast<const char*>(&header), sizeof(header));
  serialized.append(row);
  return serialized;
}

std::string_view PaimonBinaryRow::deserialize(
    std::string_view serialized,
    int32_t numFields) {
  int32_t header;
  VELOX_USER_CHECK_GE(
      serialized.size(),
      sizeof(header),
      "Serialized BinaryRow is too short for its number of fields.");
  std::memcpy(&header, serialized.data(), sizeof(header));
  VELOX_USER_CHECK_EQ(
      folly::Endian::big(header),
      numFields,
      "Serialized BinaryRow must have the expected number of fields.");
  return serialized.substr(sizeof(header));
}

} // namespace facebook::velox::connector::paimon
