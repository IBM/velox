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
#include <string_view>

namespace facebook::velox::connector::paimon {

/// Bit set of Paimon Java's BloomFilter64, which bloom filter file indexes
/// hold. Each of its hash functions picks one bit for a 64-bit hash by
/// combining the halves of the hash with Java's int arithmetic, which wraps.
/// Velox's BloomFilter sets its bits otherwise, so Paimon readers could not
/// read it.
class PaimonBloomFilter64 {
 public:
  /// Sets the bits of 'hash' for 'numHashFunctions' hash functions in 'bits',
  /// a bit set of 'numBits' bits, as BloomFilter64.addHash does.
  static void addHash(
      int64_t hash,
      int32_t numHashFunctions,
      int32_t numBits,
      uint8_t* bits);

  /// Returns whether the bit set 'bits' may hold 'hash' for
  /// 'numHashFunctions' hash functions, as BloomFilter64.testHash tells.
  static bool
  testHash(int64_t hash, int32_t numHashFunctions, std::string_view bits);
};

} // namespace facebook::velox::connector::paimon
