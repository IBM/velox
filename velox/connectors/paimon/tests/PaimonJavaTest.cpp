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
#include "velox/connectors/paimon/PaimonJava.h"

#include <fmt/format.h>
#include <folly/String.h>
#include <gtest/gtest.h>

#include <bit>
#include <limits>
#include <string>
#include <vector>

#include "velox/common/base/Exceptions.h"
#include "velox/common/base/tests/GTestUtils.h"

// The expected values are the ones that Java 8 computes, and Paimon Java 1.4.1
// for FastHash.
namespace facebook::velox::connector::paimon {
namespace {

TEST(PaimonJavaTest, appendBigEndian) {
  std::string bytes;
  PaimonJava::appendBigEndian(int16_t{-2}, bytes);
  PaimonJava::appendBigEndian(int32_t{0x01020304}, bytes);
  PaimonJava::appendBigEndian(int64_t{-2}, bytes);
  EXPECT_EQ(folly::hexlify(bytes), "fffe01020304fffffffffffffffe");
}

TEST(PaimonJavaTest, writeUtf) {
  using namespace std::string_literals;
  struct TestParam {
    std::string testName;
    std::string value;
    std::string expected;

    std::string debugString() const {
      return testName;
    }
  };
  const std::vector<TestParam> testSettings = {
      {"empty", "", "0000"},
      // U+0000 takes two bytes, and U+1F600 the six bytes of its surrogate
      // pair.
      {"characters of each size",
       "a\0\xc3\xa9\xe2\x82\xac\xf0\x9f\x98\x80"s,
       "000e61c080c3a9e282aceda0bdedb880"},
      // Each group of bytes that Java's decoder takes as malformed becomes one
      // U+FFFD.
      {"invalid byte", "\xff\x61", "0004efbfbd61"},
      {"truncated character", "\xe2\x82\x61", "0004efbfbd61"},
      {"truncated 4-byte character", "\xf0\x9f\x98\x61", "0004efbfbd61"},
      {"surrogate", "\xed\xa0\x80", "0003efbfbd"},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    EXPECT_EQ(
        folly::hexlify(PaimonJava::writeUtf(testData.value)),
        testData.expected);
  }
  // 65,535 bytes of characters fit after the size, and 65,536 do not.
  EXPECT_EQ(PaimonJava::writeUtf(std::string(65'535, 'a')).size(), 65'537);
  VELOX_ASSERT_THROW(
      PaimonJava::writeUtf(std::string(65'536, 'a')),
      "String for Java's DataOutput.writeUTF must be at most 65,535 bytes in "
      "modified UTF-8");
}

TEST(PaimonJavaTest, floatingPointBits) {
  // Each NaN has the bits of the canonical NaN.
  EXPECT_EQ(
      PaimonJava::floatToIntBits(std::bit_cast<float>(0x7fc00001)), 0x7fc00000);
  EXPECT_EQ(
      PaimonJava::floatToIntBits(-0.0f), std::numeric_limits<int32_t>::min());
  EXPECT_EQ(PaimonJava::floatToIntBits(1.0f), 0x3f800000);
  EXPECT_EQ(
      PaimonJava::doubleToLongBits(std::bit_cast<double>(0x7ff0000000000001LL)),
      0x7ff8000000000000LL);
  EXPECT_EQ(
      PaimonJava::doubleToLongBits(-0.0), std::numeric_limits<int64_t>::min());
}

TEST(PaimonJavaTest, compare) {
  constexpr auto kFloatNaN = std::numeric_limits<float>::quiet_NaN();
  constexpr auto kDoubleNaN = std::numeric_limits<double>::quiet_NaN();
  // -0.0 sorts before 0.0, and NaN after every other value.
  EXPECT_EQ(PaimonJava::compare(-0.0f, 0.0f), -1);
  EXPECT_EQ(
      PaimonJava::compare(kFloatNaN, std::numeric_limits<float>::infinity()),
      1);
  EXPECT_EQ(PaimonJava::compare(kFloatNaN, kFloatNaN), 0);
  EXPECT_EQ(PaimonJava::compare(1.0f, 2.0f), -1);
  EXPECT_EQ(PaimonJava::compare(-0.0, 0.0), -1);
  EXPECT_EQ(
      PaimonJava::compare(kDoubleNaN, std::numeric_limits<double>::infinity()),
      1);
  EXPECT_EQ(PaimonJava::compare(kDoubleNaN, kDoubleNaN), 0);
  EXPECT_EQ(PaimonJava::compare(2.0, 1.0), 1);
  EXPECT_EQ(PaimonJava::compare(int64_t{-1}, int64_t{1}), -1);
  EXPECT_EQ(PaimonJava::compare(int32_t{3}, int32_t{3}), 0);
}

TEST(PaimonJavaTest, casts) {
  struct TestParam {
    double value;
    int32_t intValue;
    int64_t longValue;

    std::string debugString() const {
      return fmt::format("value {}", value);
    }
  };
  const std::vector<TestParam> testSettings = {
      {std::numeric_limits<double>::quiet_NaN(), 0, 0},
      {1e20,
       std::numeric_limits<int32_t>::max(),
       std::numeric_limits<int64_t>::max()},
      {-1e20,
       std::numeric_limits<int32_t>::min(),
       std::numeric_limits<int64_t>::min()},
      {-2.7, -2, -2},
      {2'147'483'647.5, std::numeric_limits<int32_t>::max(), 2'147'483'647},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    EXPECT_EQ(PaimonJava::intCast(testData.value), testData.intValue);
    EXPECT_EQ(PaimonJava::longCast(testData.value), testData.longValue);
  }
}

TEST(PaimonJavaTest, round) {
  struct TestParam {
    double value;
    int64_t expected;

    std::string debugString() const {
      return fmt::format("value {}", value);
    }
  };
  const std::vector<TestParam> testSettings = {
      {2.5, 3},
      {-2.5, -2},
      {-0.5, 0},
      // The largest double below 1/2, which adding 1/2 in doubles rounds up
      // to 1.
      {0.49999999999999994, 0},
      {std::numeric_limits<double>::quiet_NaN(), 0},
      {1e20, std::numeric_limits<int64_t>::max()},
      {-1e20, std::numeric_limits<int64_t>::min()},
      {4'503'599'627'370'497.0, 4'503'599'627'370'497},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    EXPECT_EQ(PaimonJava::round(testData.value), testData.expected);
  }
}

TEST(PaimonJavaTest, longHash) {
  struct TestParam {
    int64_t key;
    int64_t expected;

    std::string debugString() const {
      return fmt::format("key {}", key);
    }
  };
  const std::vector<TestParam> testSettings = {
      {0, 0},
      {1, 6'614'235'796'240'398'542},
      {-1, 6'614'246'905'173'314'819},
      {42, 1'098'236'396'662'648'698},
      {std::numeric_limits<int64_t>::min(), 4'316'648'529'147'585'864},
      {std::numeric_limits<int64_t>::max(), -9'102'528'624'353'286'089},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    EXPECT_EQ(PaimonJava::longHash(testData.key), testData.expected);
  }
}

} // namespace
} // namespace facebook::velox::connector::paimon
