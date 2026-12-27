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
#include "velox/connectors/paimon/PaimonBloomFilter64.h"

namespace facebook::velox::connector::paimon {
namespace {

// Returns the bit that hash function 'i' picks in a bit set of 'numBits' bits
// for a hash of halves 'low' and 'high': Java's int 'low' + 'i' * 'high', with
// its bits flipped if negative, modulo 'numBits'.
int32_t bitOf(uint32_t low, uint32_t high, int32_t i, int32_t numBits) {
  auto combined = static_cast<int32_t>(low + static_cast<uint32_t>(i) * high);
  if (combined < 0) {
    combined = ~combined;
  }
  return combined % numBits;
}

} // namespace

// static
void PaimonBloomFilter64::addHash(
    int64_t hash,
    int32_t numHashFunctions,
    int32_t numBits,
    uint8_t* bits) {
  const auto low = static_cast<uint32_t>(hash);
  const auto high = static_cast<uint32_t>(static_cast<uint64_t>(hash) >> 32);
  for (int32_t i = 1; i <= numHashFunctions; ++i) {
    const auto bit = bitOf(low, high, i, numBits);
    bits[bit >> 3] |= static_cast<uint8_t>(1 << (bit & 7));
  }
}

// static
bool PaimonBloomFilter64::testHash(
    int64_t hash,
    int32_t numHashFunctions,
    std::string_view bits) {
  const auto numBits = static_cast<int32_t>(bits.size() * 8);
  const auto low = static_cast<uint32_t>(hash);
  const auto high = static_cast<uint32_t>(static_cast<uint64_t>(hash) >> 32);
  for (int32_t i = 1; i <= numHashFunctions; ++i) {
    const auto bit = bitOf(low, high, i, numBits);
    if ((static_cast<uint8_t>(bits[bit >> 3]) & (1 << (bit & 7))) == 0) {
      return false;
    }
  }
  return true;
}

} // namespace facebook::velox::connector::paimon
