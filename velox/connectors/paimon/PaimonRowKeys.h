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

#include <bit>
#include <cstdint>
#include <limits>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <folly/container/F14Map.h>

#include "velox/buffer/Buffer.h"
#include "velox/common/memory/MemoryPool.h"
#include "velox/type/Type.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::connector::paimon {

/// Keys of the rows of an index, as Paimon Java's bitmap and range-bitmap
/// indexes key their maps of rows by value: values that Java's equals() of
/// their class tells apart have different keys, so NaNs have one key, and -0.0
/// and 0.0 have two. Numbers the keys in the order of their first rows, and
/// keeps the value of the first row of each, as Java's maps keep their first
/// keys.
class PaimonRowKeys {
 public:
  /// Key of the row of a null.
  static constexpr uint32_t kNullKey{std::numeric_limits<uint32_t>::max()};

  /// Keys of values of 'type', of Paimon precision 'timestampPrecision' for a
  /// TIMESTAMP, in buffers of 'pool'.
  PaimonRowKeys(
      const Type& type,
      int32_t timestampPrecision,
      memory::MemoryPool* pool);

  /// Adds the keys of the values of 'rows' of 'values', in order, after the
  /// rows it added before. A row of PaimonColumnIndex::kNullRow adds a null.
  void add(const DecodedVector& values, std::span<const vector_size_t> rows);

  /// Returns the kind of the keys: that of the values, or BIGINT for
  /// timestamps, which Paimon Java keys by their milliseconds or microseconds.
  TypeKind keyKind() const {
    return keyKind_;
  }

  /// Returns the number of rows added.
  uint32_t numRows() const {
    return numRows_;
  }

  /// Returns the number of keys: of distinct non-null values.
  uint32_t numKeys() const {
    return static_cast<uint32_t>(
        keyKind_ == TypeKind::VARCHAR ? stringKeys_.size() : fixedKeys_.size());
  }

  /// Returns the key of row 'row', or kNullKey.
  uint32_t keyOf(uint32_t row) const {
    return rowKeys_->as<uint32_t>()[row];
  }

  /// Returns the value of 'key' of a type other than VARCHAR as a long: a
  /// boolean as 0 or 1, the milliseconds or microseconds of a timestamp, and
  /// the bits of a floating-point number.
  int64_t fixedKey(uint32_t key) const {
    return fixedKeys_[key];
  }

  /// Returns the value of 'key' of REAL values.
  float floatKey(uint32_t key) const {
    return std::bit_cast<float>(static_cast<uint32_t>(fixedKeys_[key]));
  }

  /// Returns the value of 'key' of DOUBLE values.
  double doubleKey(uint32_t key) const {
    return std::bit_cast<double>(fixedKeys_[key]);
  }

  /// Returns the value of 'key' of VARCHAR values.
  std::string_view stringKey(uint32_t key) const {
    return *stringKeys_[key];
  }

  /// Returns the order of Java's comparator of the values of keys 'left' and
  /// 'right'.
  int32_t compareKeys(uint32_t left, uint32_t right) const;

  /// Returns the number of bytes of the value of 'key' as Java's DataOutput and
  /// ByteBuffer write it.
  int32_t keySize(uint32_t key) const;

  /// Appends the value of 'key' as Java's ByteBuffer writes it: a string as its
  /// size and bytes, and a floating-point number with its bits.
  void appendKey(uint32_t key, std::string& bytes) const;

  /// Returns whether the last non-null row repeats an earlier key, as the
  /// second 'a' of 'a, b, a' does. Paimon Java looks the key of each non-null
  /// row up with HashMap.computeIfAbsent, which resizes the map at the start of
  /// a call once the map holds more keys than its threshold. So the lookup of
  /// such a row can still resize the map, and change the order of its keys.
  bool endsWithRepeatedKey() const {
    return numKeyedRows_ > lastNewKeyRow_;
  }

 private:
  // Adds the key of the value that 'toKey' makes of the value of each of
  // 'rows', and records the key of each row.
  template <typename T, typename ToKey>
  void addKeys(
      const DecodedVector& values,
      std::span<const vector_size_t> rows,
      const ToKey& toKey);

  // Returns the key of the value of a type other than VARCHAR whose long is
  // 'value', which it adds unless an earlier row has it.
  uint32_t addKey(int64_t value);

  // Returns the key of the string 'value', which it adds unless an earlier row
  // has it.
  uint32_t addKey(std::string_view value);

  // Returns the long 'value' of a value as the bits that Java's equals() of
  // its class compares: those of the canonical NaN for each NaN.
  int64_t javaBits(int64_t value) const;

  // Kind of the values.
  const TypeKind kind_;
  // Kind of the keys: that of the values, or BIGINT for timestamps.
  const TypeKind keyKind_;
  // Paimon precision of TIMESTAMP values.
  const int32_t timestampPrecision_;
  // Pool of 'rowKeys_'.
  memory::MemoryPool* const pool_;

  // Key of each row, or kNullKey.
  BufferPtr rowKeys_;
  // Number of rows added.
  uint32_t numRows_{0};

  // Keys of values of types other than VARCHAR by the bits that Java's
  // equals() compares, and the long of the value of each key.
  folly::F14FastMap<int64_t, uint32_t> fixedIds_;
  std::vector<int64_t> fixedKeys_;

  // Keys of strings by value, and the value of each key.
  folly::F14NodeMap<std::string, uint32_t> stringIds_;
  std::vector<const std::string*> stringKeys_;

  // Number of non-null rows, and of those up to the first row of the last
  // new key.
  int64_t numKeyedRows_{0};
  int64_t lastNewKeyRow_{0};
};

} // namespace facebook::velox::connector::paimon
