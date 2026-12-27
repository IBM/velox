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

#include <fmt/format.h>
#include <folly/String.h>
#include <gtest/gtest.h>
#include <limits>
#include <string>
#include <vector>

namespace facebook::velox::connector::paimon {
namespace {

// The expected bits are those of Paimon Java 1.4.1's BloomFilter64 after
// addHash() of the hash into an empty filter.
TEST(PaimonBloomFilter64Test, addHash) {
  struct TestParam {
    int32_t numBits;
    int32_t numHashFunctions;
    int64_t hash;
    std::string bits;

    std::string debugString() const {
      return fmt::format(
          "numBits {}, numHashFunctions {}, hash {}",
          numBits,
          numHashFunctions,
          hash);
    }
  };
  constexpr auto kMin = std::numeric_limits<int64_t>::min();
  constexpr auto kMax = std::numeric_limits<int64_t>::max();
  const std::vector<TestParam> testSettings = {
      {64, 3, 0, "0100000000000000"},
      {64, 3, 1, "0200000000000000"},
      {64, 3, -1, "0e00000000000000"},
      // Hash functions of a hash with no high bits pick the same bit.
      {64, 3, 42, "0000000000040000"},
      {64, 3, kMin, "0100000000000080"},
      {64, 3, kMax, "0400000000000050"},
      {64, 3, 0x0123'4567'89ab'cdef, "0400000800020000"},
      {24, 5, 0, "010000"},
      {24, 5, -1, "3e0000"},
      {24, 5, kMin, "810000"},
      {24, 5, kMax, "540000"},
      {24, 5, 0x0123'4567'89ab'cdef, "241208"},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    std::string bits(testData.numBits / 8, '\0');
    PaimonBloomFilter64::addHash(
        testData.hash,
        testData.numHashFunctions,
        testData.numBits,
        reinterpret_cast<uint8_t*>(bits.data()));
    EXPECT_EQ(folly::hexlify(bits), testData.bits);
  }
}

TEST(PaimonBloomFilter64Test, testHash) {
  std::string bits(3, '\0');
  PaimonBloomFilter64::addHash(
      42, 5, 24, reinterpret_cast<uint8_t*>(bits.data()));
  EXPECT_TRUE(PaimonBloomFilter64::testHash(42, 5, bits));
  for (const int64_t hash : {int64_t{0}, int64_t{1}, int64_t{-1}}) {
    SCOPED_TRACE(fmt::format("hash {}", hash));
    EXPECT_FALSE(PaimonBloomFilter64::testHash(hash, 5, bits));
  }
}

} // namespace
} // namespace facebook::velox::connector::paimon
