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
#include <span>

#include "velox/buffer/Buffer.h"
#include "velox/common/base/SimdUtil.h"
#include "velox/exec/sort/NormalizedKeyLayout.h"
#include "velox/type/Timestamp.h"
#include "velox/type/Type.h"

namespace facebook::velox::exec {

class RowContainer;
class RowColumn;

/// Normalizes sort keys: encodes each key value into bytes that, compared as
/// unsigned bytes in order, compare the same as the values. Writes the keys of
/// a row into an entry laid out by a NormalizedKeyLayout (either fixed-slot or
/// packed).
class KeyNormalizer {
 public:
  /// 'layout' must outlive the normalizer.
  explicit KeyNormalizer(const NormalizedKeyLayout& layout) : layout_(layout) {}

  /// Writes the entry of each row of 'rows' into 'entries', one every
  /// 'layout.entrySize' bytes: the normalized keys read from 'container', then
  /// the row pointer.
  void normalizeRows(
      const RowContainer& container,
      std::span<char* const> rows,
      char* entries) const;

  /// Encodes a value of a primitive type (int16_t, int32_t, int64_t, int128_t,
  /// their unsigned versions, float, double, Timestamp, StringView) into
  /// 'encodeSize' bytes at 'dest':
  /// 1. If 'includeNullByte', the first byte is the null byte. It is 0 if the
  ///    value is null and nulls go first, or the value is not null and nulls
  ///    go last. Otherwise it is 1. A key without nulls can skip it.
  /// 2. The remaining bytes encode the value:
  ///    - All zeros if the value is null. They do not affect the comparison.
  ///    - The result of encodeNoNulls() otherwise.
  template <typename T>
  FOLLY_ALWAYS_INLINE static void encode(
      std::optional<T> value,
      char* dest,
      uint32_t encodeSize,
      bool includeNullByte,
      const CompareFlags& flags) {
    if (!includeNullByte) {
      encodeNoNulls(value.value(), dest, encodeSize, flags.ascending);
    } else if (value.has_value()) {
      dest[0] = flags.nullsFirst ? 1 : 0;
      encodeNoNulls(value.value(), dest + 1, encodeSize - 1, flags.ascending);
    } else {
      dest[0] = flags.nullsFirst ? 0 : 1;
      simd::memset(dest + 1, 0, encodeSize - 1);
    }
  }

  /// Encodes a value that is not null. If not 'ascending', inverts the bits so
  /// that larger values compare first. See encode() for the supported types.
  template <typename T>
  FOLLY_ALWAYS_INLINE static void
  encodeNoNulls(T value, char* dest, uint32_t encodeSize, bool ascending);

  /// Returns the encoded size of a key of type 'typeKind', with a null byte if
  /// 'columnHasNulls'. A string key is encoded up to 'maxStringPrefixLength'
  /// bytes. Returns std::nullopt for types that cannot be normalized.
  FOLLY_ALWAYS_INLINE static std::optional<uint32_t> encodedSize(
      TypeKind typeKind,
      uint32_t maxStringPrefixLength,
      bool columnHasNulls) {
    const uint32_t nullByteSize = columnHasNulls ? 1 : 0;
    switch ((typeKind)) {
#define SCALAR_CASE(kind) \
  case TypeKind::kind:    \
    return nullByteSize + sizeof(TypeTraits<TypeKind::kind>::NativeType);
      SCALAR_CASE(SMALLINT)
      SCALAR_CASE(INTEGER)
      SCALAR_CASE(BIGINT)
      SCALAR_CASE(HUGEINT)
      SCALAR_CASE(REAL)
      SCALAR_CASE(DOUBLE)
      SCALAR_CASE(TIMESTAMP)
#undef SCALAR_CASE
      case TypeKind::VARBINARY:
        [[fallthrough]];
      case TypeKind::VARCHAR: {
        return nullByteSize + maxStringPrefixLength;
      }
      default:
        return std::nullopt;
    }
  }

 private:
  // Fixed-slot helpers (valid only when '!layout_.packed'). Kept private so
  // callers cannot invoke slot-indexed encoding on a packed layout.
  template <typename T>
  FOLLY_ALWAYS_INLINE void
  encodeKey(uint32_t index, std::optional<T> value, char* entry) const {
    VELOX_DCHECK(!layout_.packed, "encodeKey requires a fixed-slot layout");
    encode(
        value,
        entry + layout_.keyOffsets[index],
        layout_.encodeSizes[index],
        layout_.normalizedKeyHasNullByte[index],
        layout_.compareFlags[index]);
  }

  FOLLY_ALWAYS_INLINE void finishEntry(char* entry) const {
    VELOX_DCHECK(!layout_.packed, "finishEntry requires a fixed-slot layout");
    simd::memset(
        entry + layout_.normalizedBufferSize - layout_.numPaddingBytes,
        0,
        layout_.numPaddingBytes);
    auto* word = reinterpret_cast<uint64_t*>(entry);
    for (uint32_t bytes = layout_.normalizedBufferSize; bytes != 0;
         bytes -= static_cast<uint32_t>(NormalizedKeyLayout::kAlignment)) {
      *word = __builtin_bswap64(*word);
      ++word;
    }
  }

  template <typename T>
  FOLLY_ALWAYS_INLINE void normalizeFixedKey(
      uint32_t index,
      const RowColumn& rowColumn,
      char* row,
      char* entry) const;

  FOLLY_ALWAYS_INLINE void normalizeStringKey(
      const RowContainer& container,
      uint32_t index,
      const RowColumn& rowColumn,
      char* row,
      char* entry,
      BufferPtr& stringStorage) const;

  FOLLY_ALWAYS_INLINE void normalizeRowKey(
      const RowContainer& container,
      TypeKind typeKind,
      uint32_t index,
      const RowColumn& rowColumn,
      char* row,
      char* entry,
      BufferPtr& stringStorage) const;

  void normalizeFixedRows(
      const RowContainer& container,
      std::span<char* const> rows,
      char* entries) const;

  // Converts a double to a uint64_t that compares the same.
  FOLLY_ALWAYS_INLINE static uint64_t encodeDouble(double value);

  // Converts a float to a uint32_t that compares the same.
  FOLLY_ALWAYS_INLINE static uint32_t encodeFloat(float value);

  const NormalizedKeyLayout& layout_;
};

/// Assuming that value is little-endian encoded, means:
/// for an unsigned integer '0x aa bb cc dd', The content of bytes,
/// starting at the address of it, would be '0xdd 0xcc 0xbb 0xaa'. If we store
/// them into a buffer, and reverse the bytes of the buffer : [0xaa, 0xbb,
/// 0xcc, 0xdd], and then we can compare two buffers from the first byte to
/// last byte, the compare result is equal to value-compare. For any two
/// unsigned integers, a < b <==> ~a > ~b so we invert bits when descending
/// order.
template <>
FOLLY_ALWAYS_INLINE void KeyNormalizer::encodeNoNulls(
    uint32_t value,
    char* dest,
    uint32_t /*encodeSize*/,
    bool ascending) {
  auto& v = *reinterpret_cast<uint32_t*>(dest);
  v = __builtin_bswap32(value);
  if (!ascending) {
    v = ~v;
  }
}

/// Compare two positive signed integers: storage layout is as same as
/// unsigned integer, their sign-bit are same, flip sign-bit do not change
/// result. Compare two negative signed integers: -n = ~n + 1, we can treat ~n
/// + 1 as an unsigned integer, so the logic is as same as unsigned integer,
/// also flip sign-bit do not change result. Compare positive vs negative:
/// flip sign-bit to promise that positive always bigger than negative.
template <>
FOLLY_ALWAYS_INLINE void KeyNormalizer::encodeNoNulls(
    int32_t value,
    char* dest,
    uint32_t encodeSize,
    bool ascending) {
  encodeNoNulls((uint32_t)(value ^ (1u << 31)), dest, encodeSize, ascending);
}

/// Logic is as same as int32_t.
template <>
FOLLY_ALWAYS_INLINE void KeyNormalizer::encodeNoNulls(
    uint64_t value,
    char* dest,
    uint32_t /*encodeSize*/,
    bool ascending) {
  auto& v = *reinterpret_cast<uint64_t*>(dest);
  v = __builtin_bswap64(value);
  if (!ascending) {
    v = ~v;
  }
}

template <>
FOLLY_ALWAYS_INLINE void KeyNormalizer::encodeNoNulls(
    int64_t value,
    char* dest,
    uint32_t encodeSize,
    bool ascending) {
  encodeNoNulls((uint64_t)(value ^ (1ull << 63)), dest, encodeSize, ascending);
}

/// Logic is as same as int32_t.
template <>
FOLLY_ALWAYS_INLINE void KeyNormalizer::encodeNoNulls(
    uint16_t value,
    char* dest,
    uint32_t /*encodeSize*/,
    bool ascending) {
  auto& v = *reinterpret_cast<uint16_t*>(dest);
  v = __builtin_bswap16(value);
  if (!ascending) {
    v = ~v;
  }
}

template <>
FOLLY_ALWAYS_INLINE void KeyNormalizer::encodeNoNulls(
    int16_t value,
    char* dest,
    uint32_t encodeSize,
    bool ascending) {
  encodeNoNulls(
      static_cast<uint16_t>(value ^ (1u << 15)), dest, encodeSize, ascending);
}

template <>
FOLLY_ALWAYS_INLINE void KeyNormalizer::encodeNoNulls(
    int128_t value,
    char* dest,
    uint32_t encodeSize,
    bool ascending) {
  encodeNoNulls<int64_t>(HugeInt::upper(value), dest, encodeSize, ascending);
  encodeNoNulls<uint64_t>(
      HugeInt::lower(value), dest + sizeof(int64_t), encodeSize, ascending);
}

// static
inline uint64_t KeyNormalizer::encodeDouble(double value) {
  // Zero is the smallest positive value.
  if (value == 0) {
    return 1ull << 63;
  }
  // Nan is max value.
  if (std::isnan(value)) {
    return std::numeric_limits<uint64_t>::max();
  }
  // Infinity is the second max value.
  if (value > std::numeric_limits<double>::max()) {
    return std::numeric_limits<uint64_t>::max() - 1;
  }
  // -Infinity is the smallest value.
  if (value < -std::numeric_limits<double>::max()) {
    return 0;
  }
  auto encoded = *reinterpret_cast<uint64_t*>(&value);
  if ((encoded & (1ull << 63)) == 0) {
    // For positive numbers, set sign bit to 1.
    encoded |= (1ull << 63);
  } else {
    // For negative numbers, invert bits to get the opposite order.
    encoded = ~encoded;
  }
  return encoded;
}

// static
inline uint32_t KeyNormalizer::encodeFloat(float value) {
  if (value == 0) {
    return 1u << 31;
  }
  if (std::isnan(value)) {
    return std::numeric_limits<uint32_t>::max();
  }
  if (value > std::numeric_limits<float>::max()) {
    return std::numeric_limits<uint32_t>::max() - 1;
  }
  if (value < -std::numeric_limits<float>::max()) {
    return 0;
  }
  auto encoded = *reinterpret_cast<uint32_t*>(&value);
  if ((encoded & (1u << 31)) == 0) {
    encoded |= (1u << 31);
  } else {
    encoded = ~encoded;
  }
  return encoded;
}

/// The result of encodeDouble() keeps value comparison semantics, then we
/// can treat it as an unsigned-integer.
template <>
FOLLY_ALWAYS_INLINE void KeyNormalizer::encodeNoNulls(
    double value,
    char* dest,
    uint32_t encodeSize,
    bool ascending) {
  encodeNoNulls(encodeDouble(value), dest, encodeSize, ascending);
}

template <>
FOLLY_ALWAYS_INLINE void KeyNormalizer::encodeNoNulls(
    float value,
    char* dest,
    uint32_t encodeSize,
    bool ascending) {
  encodeNoNulls(encodeFloat(value), dest, encodeSize, ascending);
}

/// When comparing Timestamp, first compare seconds and then compare nanos, so
/// when encoding, just encode seconds and nanos in sequence.
template <>
FOLLY_ALWAYS_INLINE void KeyNormalizer::encodeNoNulls(
    Timestamp value,
    char* dest,
    uint32_t encodeSize,
    bool ascending) {
  encodeNoNulls(value.getSeconds(), dest, encodeSize, ascending);
  encodeNoNulls(value.getNanos(), dest + 8, encodeSize, ascending);
}

/// Encode String type.
/// The string prefix is formatted as 'null byte + string content + padding
/// zeros'. If not 'ascending', the bits for both the content and padding zeros
/// need to be inverted. Reads the first bytes of 'value' as one contiguous
/// piece of memory.
template <>
FOLLY_ALWAYS_INLINE void KeyNormalizer::encodeNoNulls(
    StringView value,
    char* dest,
    uint32_t encodeSize,
    bool ascending) {
  const uint32_t copySize = std::min<uint32_t>(value.size(), encodeSize);
  std::memcpy(dest, value.data(), copySize);

  if (value.size() < encodeSize) {
    std::memset(dest + value.size(), 0, encodeSize - value.size());
  }

  if (!ascending) {
    for (auto i = 0; i < encodeSize; ++i) {
      dest[i] = ~dest[i];
    }
  }
}

} // namespace facebook::velox::exec
