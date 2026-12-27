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

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>

#include "velox/buffer/Buffer.h"
#include "velox/common/memory/MemoryPool.h"
#include "velox/type/Timestamp.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::connector::paimon {

/// Index of the values of a column of a data file, or of a key of a map
/// column, as a FileIndexWriter of Paimon Java writes it for its type.
/// PaimonFileIndexWriter adds the rows of a data file to each index of the
/// file, then puts the indexes into the file index of the data file.
class PaimonColumnIndex {
 public:
  /// Row of a value that add() takes as a null. Only the rows of the values of
  /// a map key have it: PaimonFileIndexWriter::add() gives it to a null map
  /// and to a map without the key, where Paimon Java's MapFileIndexMaintainer
  /// writes a null.
  static constexpr vector_size_t kNullRow{-1};

  virtual ~PaimonColumnIndex() = default;

  /// Adds the values of 'rows' of 'values', in order, after the values it
  /// added before. A row of kNullRow adds a null.
  virtual void add(
      const DecodedVector& values,
      std::span<const vector_size_t> rows) = 0;

  /// Returns the index of the values added, as Paimon Java's FileIndexWriter
  /// of its type serializes it.
  virtual std::string serialize() = 0;

  /// Returns the value that Paimon Java's file indexes take of a timestamp of
  /// Paimon precision 'precision': its milliseconds up to precision 3, and its
  /// microseconds above.
  static int64_t timestampValue(const Timestamp& timestamp, int32_t precision);

  /// Sizes 'buffer' for at least 'numValues' values of T from 'pool', doubling
  /// its size as it grows, and keeps its values: reallocate() keeps the bytes
  /// within the size of a buffer.
  template <typename T>
  static void
  reserveValues(size_t numValues, memory::MemoryPool* pool, BufferPtr& buffer);
};

} // namespace facebook::velox::connector::paimon
