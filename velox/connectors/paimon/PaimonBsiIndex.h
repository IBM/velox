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
#include <limits>
#include <span>
#include <string>

#include "velox/connectors/paimon/PaimonColumnIndex.h"
#include "velox/type/Type.h"

namespace facebook::velox::connector::paimon {

/// The rows of each bit of integer values, as Paimon Java's
/// BitSliceIndexBitmapFileIndex writes them: a bit-sliced index of the values
/// that are not negative, and one of the magnitudes of the negative values.
/// It takes integers, the unscaled values of decimals that fit in a BIGINT,
/// and timestamps as their milliseconds or microseconds.
class PaimonBsiIndex : public PaimonColumnIndex {
 public:
  /// Bit-sliced index, named 'name', of values of 'type', of Paimon precision
  /// 'timestampPrecision' for a TIMESTAMP, in buffers of 'pool'.
  PaimonBsiIndex(
      const Type& type,
      int32_t timestampPrecision,
      std::string name,
      memory::MemoryPool* pool);

  void add(const DecodedVector& values, std::span<const vector_size_t> rows)
      override;

  /// BitSliceIndexBitmapFileIndex.Writer.serializedBytes: version 1, the
  /// number of rows, then whether a value is not negative and the bit-sliced
  /// index of those values, and whether a value is negative and the bit-sliced
  /// index of the magnitudes of those values.
  std::string serialize() override;

 private:
  // Version of the index, BitSliceIndexBitmapFileIndex.VERSION_1.
  static constexpr char kVersion{1};

  // Version of the bit-sliced index of the values of a sign,
  // BitSliceIndexRoaringBitmap.VERSION_1.
  static constexpr char kSlicesVersion{1};

  // Value of the row of a null. Values do not have it, as Paimon Java fails to
  // negate it.
  static constexpr int64_t kNullValue{std::numeric_limits<int64_t>::min()};

  // Adds the value that 'toValue' makes of the value of each of 'rows'.
  template <typename T, typename ToValue>
  void addValues(
      const DecodedVector& values,
      std::span<const vector_size_t> rows,
      const ToValue& toValue);

  // Appends whether a value has the sign 'negative', and if one has,
  // BitSliceIndexRoaringBitmap.Appender.serialize of the magnitudes of those
  // values: version 1, the smallest magnitude 0 and the largest magnitude as
  // longs, the bitmap of the rows of the values, the number of bits of the
  // largest magnitude, then the bitmap of the rows of each bit, lowest first.
  //
  // TODO: Write the index into a buffer preallocated for its size, as Nimble's
  // writers do, to avoid reallocating 'bytes' as it grows, and allocate the
  // vectors of rows from the memory pool as Velox buffers, so that the pool
  // tracks their memory.
  void appendSlices(bool negative, std::string& bytes) const;

  // Kind of the values.
  const TypeKind kind_;
  // Paimon precision of TIMESTAMP values.
  const int32_t timestampPrecision_;
  // Name of the index in errors: the column, or 'column[key]'.
  const std::string name_;
  // Pool of 'values_'.
  memory::MemoryPool* const pool_;

  // Value of each row as a long, or kNullValue.
  BufferPtr values_;
  // Number of rows added.
  uint32_t numRows_{0};

  // The largest value that is not negative, and the largest magnitude of a
  // negative value.
  int64_t maxPositive_{0};
  int64_t maxNegative_{0};
};

} // namespace facebook::velox::connector::paimon
