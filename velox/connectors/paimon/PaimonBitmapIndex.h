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
#include <span>
#include <string>
#include <vector>

#include "velox/connectors/paimon/PaimonColumnIndex.h"
#include "velox/connectors/paimon/PaimonInsertTableHandle.h"
#include "velox/connectors/paimon/PaimonRowKeys.h"

namespace facebook::velox::connector::paimon {

/// The rows of each value, as Paimon Java's BitmapFileIndex writes them:
/// version 1 or 2, a meta that lists the values with the offset of the bitmap
/// of the rows of each in a body, then the body of the bitmaps. The meta of
/// version 1 lists the values in the order of Java's HashMap of them, and that
/// of version 2 lists them sorted by value, in blocks that readers search.
class PaimonBitmapIndex : public PaimonColumnIndex {
 public:
  /// Bitmap index 'index', named 'name', of values of 'type', of Paimon
  /// precision 'timestampPrecision' for a TIMESTAMP, in buffers of 'pool'.
  PaimonBitmapIndex(
      const PaimonInsertTableHandle::WriteOptions::FileIndex& index,
      const Type& type,
      int32_t timestampPrecision,
      std::string name,
      memory::MemoryPool* pool);

  void add(const DecodedVector& values, std::span<const vector_size_t> rows)
      override;

  /// BitmapFileIndex.Writer.serializedBytes: the version, the meta of the
  /// version, then the bitmap of the nulls unless a meta holds its one row,
  /// and the bitmaps of the values that the meta does not hold the one row of,
  /// in the order of Java's HashMap of the values.
  std::string serialize() override;

 private:
  // Returns the keys in the order of Java's HashMap of them. Java looks each
  // key of a non-null row up with computeIfAbsent, which resizes the map in a
  // call after the call that fills it.
  //
  // PaimonHashMap takes a key by its index in 'keys', which holds the Java
  // value of key i at index i, and hashes and compares the values there. So
  // computeIfAbsent(key) adds the value of 'key', and adding keys 0 to
  // 'numKeys' - 1 adds the values in the order of their first rows.
  std::vector<uint32_t> javaOrder(uint32_t numKeys) const;

  // Returns the keys as Java's values: a vector of the type that holds them.
  VectorPtr javaKeys(uint32_t numKeys) const;

  // Returns a vector of 'type' of the 'numKeys' values that 'toValue' makes of
  // the keys.
  template <typename T, typename ToValue>
  VectorPtr
  makeKeys(const TypePtr& type, uint32_t numKeys, const ToValue& toValue) const;

  // Appends the value of 'key' as Java's DataOutput writes it, with the bits
  // of the canonical NaN for a NaN.
  void appendKey(uint32_t key, std::string& bytes) const;

  // BitmapFileIndexMetaV2.serialize after the null bitmap: the entries of the
  // values sorted by Java's comparator, in blocks of at most 'blockSize_'
  // bytes: the number of blocks, the first value and offset of each block, the
  // size of the blocks, then each block: its number of entries and the value,
  // offset and length of each entry, with -1 as the length of a value of one
  // row.
  void appendIndexBlocks(
      const std::vector<uint32_t>& orderedKeys,
      const std::vector<int32_t>& offsets,
      const std::vector<std::string>& bitmaps,
      std::string& bytes) const;

  // The 'version' option: 1 or 2.
  const int32_t version_;
  // The 'index-block-size' option of version 2: the most bytes of a block of
  // its entries.
  const int64_t blockSize_;
  // Name of the index in errors: the column, or 'column[key]'.
  const std::string name_;
  // Pool of the vectors of the keys.
  memory::MemoryPool* const pool_;
  // Keys of the rows.
  PaimonRowKeys keys_;
};

} // namespace facebook::velox::connector::paimon
