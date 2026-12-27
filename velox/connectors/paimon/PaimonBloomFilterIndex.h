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

#include "velox/connectors/paimon/PaimonColumnIndex.h"
#include "velox/connectors/paimon/PaimonInsertTableHandle.h"

namespace facebook::velox::connector::paimon {

/// Bloom filter of the hashes of the values, as Paimon Java's
/// BloomFilterFileIndex writes it: the number of hash functions as a
/// big-endian int, then the bits of Paimon Java's BloomFilter64 of the hashes
/// that Paimon Java's FastHash makes of the non-null values.
class PaimonBloomFilterIndex : public PaimonColumnIndex {
 public:
  /// Bloom filter of 'index' of values of 'type', of Paimon precision
  /// 'timestampPrecision' for a TIMESTAMP, with its bits in a buffer of
  /// 'pool'. Paimon Java's BloomFilter64 sizes the filter from the options of
  /// 'index'.
  PaimonBloomFilterIndex(
      const PaimonInsertTableHandle::WriteOptions::FileIndex& index,
      const Type& type,
      int32_t timestampPrecision,
      memory::MemoryPool* pool);

  void add(const DecodedVector& values, std::span<const vector_size_t> rows)
      override;

  std::string serialize() override;

 private:
  // Adds the hash that 'hash' makes of the value of each non-null row of
  // 'rows' to the filter.
  template <typename T, typename Hash>
  void addHashes(
      const DecodedVector& values,
      std::span<const vector_size_t> rows,
      const Hash& hash);

  // Kind of the values.
  const TypeKind kind_;
  // Paimon precision of TIMESTAMP values.
  const int32_t timestampPrecision_;
  // Number of bits of the filter, a multiple of 8.
  const int32_t numBits_;
  // Number of hash functions of the filter.
  const int32_t numHashFunctions_;
  // Bits of the filter.
  const BufferPtr bits_;
};

} // namespace facebook::velox::connector::paimon
