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
#include "velox/connectors/paimon/PaimonCast.h"

#include <gtest/gtest.h>

#include <limits>
#include <optional>
#include <vector>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/type/HugeInt.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

// The expected values are what Paimon Java 1.4.1's CastExecutors returns for
// the same inputs.
namespace facebook::velox::connector::paimon {
namespace {

constexpr auto kNaN = std::numeric_limits<double>::quiet_NaN();
constexpr auto kInfinity = std::numeric_limits<double>::infinity();
constexpr auto kNaNReal = std::numeric_limits<float>::quiet_NaN();
constexpr auto kInfinityReal = std::numeric_limits<float>::infinity();
constexpr auto kMaxInt = std::numeric_limits<int32_t>::max();
constexpr auto kMinInt = std::numeric_limits<int32_t>::min();
constexpr auto kMaxLong = std::numeric_limits<int64_t>::max();
constexpr auto kMinLong = std::numeric_limits<int64_t>::min();

int128_t hugeint(const std::string& value) {
  return HugeInt::parse(value);
}

class PaimonCastTest : public testing::Test, public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  // A column of values and what they cast to.
  struct TestParam {
    VectorPtr input;
    VectorPtr expected;

    std::string debugString() const {
      return fmt::format(
          "{} to {}", input->type()->toString(), expected->type()->toString());
    }
  };

  void assertCasts(const std::vector<TestParam>& testSettings) {
    for (const auto& testData : testSettings) {
      SCOPED_TRACE(testData.debugString());
      test::assertEqualVectors(
          testData.expected,
          PaimonCast::cast(testData.input, testData.expected->type(), pool()));
    }
  }
};

TEST_F(PaimonCastTest, canCast) {
  const std::vector<TypePtr> numbers{
      TINYINT(),
      SMALLINT(),
      INTEGER(),
      BIGINT(),
      REAL(),
      DOUBLE(),
      DECIMAL(10, 2),
      DECIMAL(38, 4),
  };
  for (const auto& from : numbers) {
    EXPECT_TRUE(PaimonCast::canCast(*BOOLEAN(), *from));
    for (const auto& to : numbers) {
      EXPECT_TRUE(PaimonCast::canCast(*from, *to))
          << from->toString() << " to " << to->toString();
    }
  }
  for (const auto& from :
       std::vector<TypePtr>{TINYINT(), SMALLINT(), INTEGER(), BIGINT()}) {
    EXPECT_TRUE(PaimonCast::canCast(*from, *BOOLEAN()));
  }
  // Paimon allows no change of a floating-point or decimal type to BOOLEAN.
  for (const auto& from :
       std::vector<TypePtr>{REAL(), DOUBLE(), DECIMAL(10, 2), DECIMAL(38, 4)}) {
    EXPECT_FALSE(PaimonCast::canCast(*from, *BOOLEAN()));
  }
  // DATE has the physical type of INTEGER.
  EXPECT_FALSE(PaimonCast::canCast(*DATE(), *INTEGER()));
  EXPECT_FALSE(PaimonCast::canCast(*INTEGER(), *DATE()));
  EXPECT_FALSE(PaimonCast::canCast(*INTEGER(), *VARCHAR()));
  EXPECT_FALSE(PaimonCast::canCast(*VARCHAR(), *INTEGER()));
  EXPECT_FALSE(PaimonCast::canCast(*TIMESTAMP(), *BIGINT()));
  EXPECT_FALSE(PaimonCast::canCast(*VARBINARY(), *VARCHAR()));
  EXPECT_FALSE(PaimonCast::canCast(*ARRAY(INTEGER()), *ARRAY(BIGINT())));
}

TEST_F(PaimonCastTest, integerNarrowing) {
  // Integers keep their low bits.
  assertCasts({
      {makeNullableFlatVector<int32_t>(
           {0,
            1,
            -1,
            127,
            128,
            -129,
            255,
            383,
            -383,
            32'767,
            32'768,
            -32'769,
            65'535,
            kMaxInt,
            kMinInt,
            std::nullopt}),
       makeNullableFlatVector<int8_t>(
           {0,
            1,
            -1,
            127,
            -128,
            127,
            -1,
            127,
            -127,
            -1,
            0,
            -1,
            -1,
            -1,
            0,
            std::nullopt})},
      {makeNullableFlatVector<int32_t>(
           {127, 128, -129, 32'767, 32'768, -32'769, 65'535, kMaxInt, kMinInt}),
       makeNullableFlatVector<int16_t>(
           {127, 128, -129, 32'767, -32'768, 32'767, -1, -1, 0})},
      {makeNullableFlatVector<int16_t>({127, 128, -129, 383, 32'767, -32'768}),
       makeNullableFlatVector<int8_t>({127, -128, 127, 127, -1, 0})},
      {makeNullableFlatVector<int64_t>(
           {0,
            -1,
            383,
            2'147'483'648,
            -2'147'483'649,
            4'294'967'297,
            1'099'511'627'781,
            kMaxLong,
            kMinLong,
            16'777'217}),
       makeNullableFlatVector<int32_t>(
           {0, -1, 383, kMinInt, kMaxInt, 1, 5, -1, 0, 16'777'217})},
      {makeNullableFlatVector<int64_t>(
           {383, 2'147'483'648, -2'147'483'649, 1'099'511'627'781, kMaxLong}),
       makeNullableFlatVector<int16_t>({383, 0, -1, 5, -1})},
      {makeNullableFlatVector<int64_t>(
           {383, 2'147'483'648, -2'147'483'649, 1'099'511'627'781, kMinLong}),
       makeNullableFlatVector<int8_t>({127, 0, -1, 5, 0})},
  });
}

TEST_F(PaimonCastTest, booleans) {
  assertCasts({
      {makeNullableFlatVector<int32_t>({0, 1, -1, kMinInt, std::nullopt}),
       makeNullableFlatVector<bool>({false, true, true, true, std::nullopt})},
      {makeNullableFlatVector<int8_t>({0, 1, -128}),
       makeNullableFlatVector<bool>({false, true, true})},
      {makeNullableFlatVector<int64_t>({0, -1, 4'294'967'296, kMinLong}),
       makeNullableFlatVector<bool>({false, true, true, true})},
      {makeNullableFlatVector<bool>({true, false, std::nullopt}),
       makeNullableFlatVector<int8_t>({1, 0, std::nullopt})},
      {makeNullableFlatVector<bool>({true, false}),
       makeNullableFlatVector<int16_t>({1, 0})},
      {makeNullableFlatVector<bool>({true, false}),
       makeNullableFlatVector<int32_t>({1, 0})},
      {makeNullableFlatVector<bool>({true, false}),
       makeNullableFlatVector<int64_t>({1, 0})},
      {makeNullableFlatVector<bool>({true, false}),
       makeNullableFlatVector<float>({1.0f, 0.0f})},
      {makeNullableFlatVector<bool>({true, false}),
       makeNullableFlatVector<double>({1.0, 0.0})},
      {makeNullableFlatVector<bool>({true, false}),
       makeNullableFlatVector<int64_t>({1, 0}, DECIMAL(1, 0))},
      // 1.0 has two digits.
      {makeNullableFlatVector<bool>({true, false}),
       makeNullableFlatVector<int64_t>({std::nullopt, 0}, DECIMAL(1, 1))},
      {makeNullableFlatVector<bool>({true, false}),
       makeNullableFlatVector<int64_t>({100, 0}, DECIMAL(5, 2))},
      {makeNullableFlatVector<bool>({true, false}),
       makeNullableFlatVector<int128_t>({10'000'000'000, 0}, DECIMAL(38, 10))},
  });
}

TEST_F(PaimonCastTest, integersToFloatingPoint) {
  assertCasts({
      {makeNullableFlatVector<int32_t>(
           {kMaxInt, kMinInt, 32'767, -32'769, std::nullopt}),
       makeNullableFlatVector<float>(
           {0x1.0p31f, -0x1.0p31f, 32'767.0f, -32'769.0f, std::nullopt})},
      {makeNullableFlatVector<int32_t>({kMaxInt, kMinInt}),
       makeNullableFlatVector<double>({2'147'483'647.0, -2'147'483'648.0})},
      // BIGINT rounds to REAL directly, not through DOUBLE.
      {makeNullableFlatVector<int64_t>(
           {kMaxLong,
            kMinLong,
            9'007'199'254'740'993,
            16'777'217,
            4'294'967'297,
            1'099'511'627'781}),
       makeNullableFlatVector<float>(
           {0x1.0p63f,
            -0x1.0p63f,
            0x1.0p53f,
            0x1.0p24f,
            0x1.0p32f,
            0x1.0p40f})},
      {makeNullableFlatVector<int64_t>(
           {kMaxLong,
            kMinLong,
            9'007'199'254'740'993,
            16'777'217,
            -2'147'483'649}),
       makeNullableFlatVector<double>(
           {0x1.0p63, -0x1.0p63, 0x1.0p53, 16'777'217.0, -2'147'483'649.0})},
  });
}

TEST_F(PaimonCastTest, floatingPointToIntegers) {
  // Values truncate toward zero and saturate at the bounds of INT, and
  // TINYINT and SMALLINT keep the low bits of the INT.
  const auto doubles = makeNullableFlatVector<double>(
      {kNaN,
       kInfinity,
       -kInfinity,
       -0.0,
       1.5,
       -1.5,
       2.9,
       -2.9,
       127.9,
       128.5,
       -129.5,
       300.7,
       -300.7,
       32'768.2,
       1e10,
       -1e10,
       16'777'217,
       2'147'483'647.5,
       -2'147'483'648.9,
       4.9e-324,
       std::nullopt});
  assertCasts({
      {doubles,
       makeNullableFlatVector<int8_t>(
           {0,  -1,  0, 0,  1, -1, 2,  -2, 127, -128,        127,
            44, -44, 0, -1, 0, 1,  -1, 0,  0,   std::nullopt})},
      {doubles,
       makeNullableFlatVector<int16_t>(
           {0,   -1,   0,       0,  1, -1, 2,  -2, 127, 128,         -129,
            300, -300, -32'768, -1, 0, 1,  -1, 0,  0,   std::nullopt})},
      {doubles,
       makeNullableFlatVector<int32_t>(
           {0,       kMaxInt, kMinInt,     0,       1,          -1,
            2,       -2,      127,         128,     -129,       300,
            -300,    32'768,  kMaxInt,     kMinInt, 16'777'217, kMaxInt,
            kMinInt, 0,       std::nullopt})},
      {makeNullableFlatVector<double>(
           {kNaN, kInfinity, -kInfinity, 1e10, -1e10, 1e19, -1e19, 0x1.0p63}),
       makeNullableFlatVector<int64_t>(
           {0,
            kMaxLong,
            kMinLong,
            10'000'000'000,
            -10'000'000'000,
            kMaxLong,
            kMinLong,
            kMaxLong})},
      {makeNullableFlatVector<float>(
           {kNaNReal,
            kInfinityReal,
            -kInfinityReal,
            300.7f,
            3e9f,
            -3e9f,
            16'777'217.0f,
            2'147'483'647.0f}),
       makeNullableFlatVector<int8_t>({0, -1, 0, 44, -1, 0, 0, -1})},
      {makeNullableFlatVector<float>({kNaNReal, 300.7f, 16'777'217.0f, 3e9f}),
       makeNullableFlatVector<int16_t>({0, 300, 0, -1})},
      {makeNullableFlatVector<float>(
           {kInfinityReal, -kInfinityReal, 3e9f, 16'777'217.0f}),
       makeNullableFlatVector<int32_t>(
           {kMaxInt, kMinInt, kMaxInt, 16'777'216})},
      {makeNullableFlatVector<float>(
           {kInfinityReal, 3e9f, -3e9f, 1e19f, 2'147'483'647.0f}),
       makeNullableFlatVector<int64_t>(
           {kMaxLong, 3'000'000'000, -3'000'000'000, kMaxLong, 2'147'483'648})},
  });
}

TEST_F(PaimonCastTest, doubleToReal) {
  assertCasts({
      {makeNullableFlatVector<double>(
           {kNaN,
            kInfinity,
            -kInfinity,
            0.1,
            2.9,
            1e10,
            0x1.0p63,
            4.9e-324,
            1.7976931348623157e308,
            3.4028235e38,
            3.4028236e38,
            1e-46,
            1.401298464324817e-45,
            16'777'217,
            std::nullopt}),
       makeNullableFlatVector<float>(
           {kNaNReal,
            kInfinityReal,
            -kInfinityReal,
            0x1.99999ap-4f,
            0x1.733334p1f,
            0x1.2a05f2p33f,
            0x1.0p63f,
            0.0f,
            kInfinityReal,
            0x1.fffffep127f,
            kInfinityReal,
            0.0f,
            0x0.000002p-126f,
            0x1.0p24f,
            std::nullopt})},
  });
}

TEST_F(PaimonCastTest, integersToDecimals) {
  // Values with more digits than the precision cast to null.
  assertCasts({
      {makeNullableFlatVector<int32_t>(
           {999, 1'000, -999, -1'000, 0, std::nullopt}),
       makeNullableFlatVector<int64_t>(
           {999, std::nullopt, -999, std::nullopt, 0, std::nullopt},
           DECIMAL(3, 0))},
      {makeNullableFlatVector<int32_t>({999, 1'000, -999, -1'000, 0}),
       makeNullableFlatVector<int64_t>(
           {99'900, std::nullopt, -99'900, std::nullopt, 0}, DECIMAL(5, 2))},
      {makeNullableFlatVector<int8_t>({-128, 127}),
       makeNullableFlatVector<int64_t>({-128, 127}, DECIMAL(3, 0))},
      {makeNullableFlatVector<int64_t>({kMaxLong, kMinLong}),
       makeNullableFlatVector<int128_t>({kMaxLong, kMinLong}, DECIMAL(19, 0))},
      {makeNullableFlatVector<int64_t>(
           {999'999'999'999'999'999, 1'000'000'000'000'000'000}),
       makeNullableFlatVector<int64_t>(
           {999'999'999'999'999'999, std::nullopt}, DECIMAL(18, 0))},
      {makeNullableFlatVector<int64_t>({kMaxLong, kMinLong}),
       makeNullableFlatVector<int128_t>(
           {hugeint("9223372036854775807000000000000000000"),
            hugeint("-9223372036854775808000000000000000000")},
           DECIMAL(38, 18))},
      {makeNullableFlatVector<int64_t>(
           {kMaxLong, 99'999'999'999'999'999, 100'000'000'000'000'000}),
       makeNullableFlatVector<int128_t>(
           {std::nullopt,
            hugeint("9999999999999999900000000000000000000"),
            hugeint("10000000000000000000000000000000000000")},
           DECIMAL(38, 20))},
  });
}

TEST_F(PaimonCastTest, floatingPointToDecimals) {
  // Values cast through the shortest decimal that reads back as the DOUBLE,
  // rounded half away from zero, so 1.005 casts to 1.01.
  assertCasts({
      {makeNullableFlatVector<double>(
           {0.1,
            0.125,
            -0.125,
            0.115,
            1.005,
            -1.005,
            123.456,
            -123.455,
            1e10,
            99'999'999.995,
            99'999'999.994,
            1e-5,
            -0.0,
            4.9e-324,
            0.005,
            -0.005,
            0.004999999999999999,
            std::nullopt}),
       makeNullableFlatVector<int64_t>(
           {10,
            13,
            -13,
            12,
            101,
            -101,
            12'346,
            -12'346,
            std::nullopt,
            std::nullopt,
            9'999'999'999,
            0,
            0,
            0,
            1,
            -1,
            0,
            std::nullopt},
           DECIMAL(10, 2))},
      {makeNullableFlatVector<double>({2.5, -2.5, 99.4, 99.5, 1.5, 0.5}),
       makeNullableFlatVector<int64_t>(
           {3, -3, 99, std::nullopt, 2, 1}, DECIMAL(2, 0))},
      {makeNullableFlatVector<double>(
           {1.2345678901234567e8,
            1.7976931348623157e308,
            1e33,
            1e34,
            -1e33,
            123'456'789.123456789,
            1e-3,
            5e-5,
            4.9e-5}),
       makeNullableFlatVector<int128_t>(
           {1'234'567'890'123,
            std::nullopt,
            hugeint("10000000000000000000000000000000000000"),
            std::nullopt,
            hugeint("-10000000000000000000000000000000000000"),
            1'234'567'891'235,
            10,
            1,
            0},
           DECIMAL(38, 4))},
      {makeNullableFlatVector<double>({0.1, 1e-5, 1.1, 10.0}),
       makeNullableFlatVector<int128_t>(
           {100'000'000'000'000'000,
            10'000'000'000'000,
            1'100'000'000'000'000'000,
            hugeint("10000000000000000000")},
           DECIMAL(20, 18))},
      // REAL widens to DOUBLE first: 0.1f is 0.10000000149011612.
      {makeNullableFlatVector<float>(
           {0.1f, 1.5f, -2.9f, 3.4028235e38f, 1.4e-45f}),
       makeNullableFlatVector<int128_t>(
           {100'000'001'490'116'120,
            1'500'000'000'000'000'000,
            -2'900'000'095'367'431'600,
            std::nullopt,
            0},
           DECIMAL(20, 18))},
      {makeNullableFlatVector<float>({3.4028235e38f, 1e38f, 16'777'217.0f}),
       makeNullableFlatVector<int128_t>(
           {std::nullopt,
            hugeint("99999996802856920000000000000000000000"),
            16'777'216},
           DECIMAL(38, 0))},
      {makeNullableFlatVector<float>({0.125f, 1.005f, 123.456f}),
       makeNullableFlatVector<int64_t>({13, 100, 12'346}, DECIMAL(10, 2))},
  });

  // Java's BigDecimal.valueOf() fails to parse NaN and infinities.
  VELOX_ASSERT_THROW(
      PaimonCast::cast(
          makeFlatVector<double>({1.0, kNaN}), DECIMAL(10, 2), pool()),
      "Cannot cast a NaN or infinite value to DECIMAL(10, 2): nan");
  VELOX_ASSERT_THROW(
      PaimonCast::cast(
          makeFlatVector<double>({-kInfinity}), DECIMAL(10, 2), pool()),
      "Cannot cast a NaN or infinite value to DECIMAL(10, 2): -inf");
  VELOX_ASSERT_THROW(
      PaimonCast::cast(
          makeFlatVector<float>({kInfinityReal}), DECIMAL(38, 0), pool()),
      "Cannot cast a NaN or infinite value to DECIMAL(38, 0): inf");
}

TEST_F(PaimonCastTest, decimalsToDecimals) {
  // Values round half away from zero to the new scale, and values with more
  // digits than the new precision cast to null.
  assertCasts({
      {makeNullableFlatVector<int64_t>(
           {1'234'567'891, -1'234'567'891, 1, std::nullopt}, DECIMAL(10, 2)),
       makeNullableFlatVector<int64_t>(
           {1'234'567'891, -1'234'567'891, 1, std::nullopt}, DECIMAL(12, 2))},
      {makeNullableFlatVector<int64_t>(
           {1'234'567'895, -1'234'567'895, 1'234'567'894, 9'999'999'999},
           DECIMAL(10, 2)),
       makeNullableFlatVector<int64_t>(
           {123'456'790, -123'456'790, 123'456'789, 1'000'000'000},
           DECIMAL(10, 1))},
      {makeNullableFlatVector<int64_t>(
           {123'456'789, 1'234'567'891, -1'234'567'891}, DECIMAL(10, 2)),
       makeNullableFlatVector<int64_t>(
           {123'456'789, std::nullopt, std::nullopt}, DECIMAL(9, 2))},
      {makeNullableFlatVector<int64_t>(
           {12'345, 12'355, -12'355, 12'350, -12'350, 99'999}, DECIMAL(5, 3)),
       makeNullableFlatVector<int64_t>(
           {123, 124, -124, 124, -124, 1'000}, DECIMAL(5, 1))},
      {makeNullableFlatVector<int64_t>({1'230, 1, -9'999}, DECIMAL(5, 3)),
       makeNullableFlatVector<int64_t>(
           {123'000, 100, -999'900}, DECIMAL(6, 5))},
      {makeNullableFlatVector<int128_t>(
           {123'456'789'876'543'210,
            hugeint("99999999999999999950000000"),
            hugeint("-99999999999999999940000000"),
            hugeint("12345678901234567890123456780123456789")},
           DECIMAL(38, 10)),
       makeNullableFlatVector<int64_t>(
           {1'234'567'899,
            std::nullopt,
            -999'999'999'999'999'999,
            std::nullopt},
           DECIMAL(18, 2))},
      {makeNullableFlatVector<int64_t>(
           {999'999'999'999'999'999, -999'999'999'999'999'999, 0},
           DECIMAL(18, 0)),
       makeNullableFlatVector<int128_t>(
           {hugeint("9999999999999999990000000000"),
            hugeint("-9999999999999999990000000000"),
            0},
           DECIMAL(38, 10))},
      {makeNullableFlatVector<int128_t>(
           {hugeint("99999999999999999999999999999999999999"),
            hugeint("9999999999999999999999999999999999999"),
            hugeint("-9999999999999999999999999999999999999")},
           DECIMAL(38, 0)),
       makeNullableFlatVector<int128_t>(
           {std::nullopt,
            hugeint("99999999999999999999999999999999999990"),
            hugeint("-99999999999999999999999999999999999990")},
           DECIMAL(38, 1))},
      {makeNullableFlatVector<int128_t>(
           {hugeint("99999999999999999999999999999999999999"),
            hugeint("-5000000000000000000000000000000000000"),
            hugeint("4999999999999999999999999999999999999")},
           DECIMAL(38, 37)),
       makeNullableFlatVector<int128_t>({10, -1, 0}, DECIMAL(38, 0))},
      {makeNullableFlatVector<int128_t>(
           {999'999'999'999'999'999, 1'000'000'000'000'000'000},
           DECIMAL(38, 0)),
       makeNullableFlatVector<int64_t>(
           {999'999'999'999'999'999, std::nullopt}, DECIMAL(18, 0))},
  });
}

TEST_F(PaimonCastTest, decimalsToIntegers) {
  // Values truncate toward zero and keep the low bits.
  const auto shortDecimals = makeNullableFlatVector<int64_t>(
      {12'399,
       -12'399,
       30'050,
       -30'050,
       1,
       9'999'999'999,
       -9'999'999'999,
       115,
       std::nullopt},
      DECIMAL(10, 2));
  const auto longDecimals = makeNullableFlatVector<int128_t>(
      {hugeint("18446744073709551621"),
       hugeint("9223372036854775808"),
       hugeint("-9223372036854775809"),
       hugeint("99999999999999999999999999999999999999"),
       4'294'967'296,
       hugeint("36893488147419103231")},
      DECIMAL(38, 0));
  assertCasts({
      {shortDecimals,
       makeNullableFlatVector<int8_t>(
           {123, -123, 44, -44, 0, -1, 1, 1, std::nullopt})},
      {shortDecimals,
       makeNullableFlatVector<int16_t>(
           {123, -123, 300, -300, 0, -7'937, 7'937, 1, std::nullopt})},
      {shortDecimals,
       makeNullableFlatVector<int32_t>(
           {123,
            -123,
            300,
            -300,
            0,
            99'999'999,
            -99'999'999,
            1,
            std::nullopt})},
      {shortDecimals,
       makeNullableFlatVector<int64_t>(
           {123,
            -123,
            300,
            -300,
            0,
            99'999'999,
            -99'999'999,
            1,
            std::nullopt})},
      {longDecimals, makeNullableFlatVector<int8_t>({5, 0, -1, -1, 0, -1})},
      {longDecimals, makeNullableFlatVector<int32_t>({5, 0, -1, -1, 0, -1})},
      {longDecimals,
       makeNullableFlatVector<int64_t>(
           {5,
            kMinLong,
            kMaxLong,
            687'399'551'400'673'279,
            4'294'967'296,
            -1})},
  });
}

TEST_F(PaimonCastTest, decimalsToFloatingPoint) {
  // Decimals of precision up to 18 divide their unscaled value, rounded to a
  // DOUBLE, by a power of ten. Others round to the nearest DOUBLE. REAL rounds
  // the DOUBLE.
  const auto shortDecimals = makeNullableFlatVector<int64_t>(
      {12'399, 1, 9'999'999'999, 10, 115, std::nullopt}, DECIMAL(10, 2));
  const auto unscaledDecimals = makeNullableFlatVector<int64_t>(
      {16'777'217, 9'007'199'254'740'993, -9'007'199'254'740'993, 33'554'435},
      DECIMAL(17, 0));
  const auto longDecimals = makeNullableFlatVector<int128_t>(
      {hugeint("12345678901234567812345678901234567890"),
       hugeint("10000000000000000555"),
       hugeint("-30000000000000001665")},
      DECIMAL(38, 20));
  assertCasts({
      {shortDecimals,
       makeNullableFlatVector<double>(
           {0x1.eff5c28f5c28fp6,
            0x1.47ae147ae147bp-7,
            0x1.7d783fff5c28fp26,
            0x1.999999999999ap-4,
            0x1.2666666666666p0,
            std::nullopt})},
      {shortDecimals,
       makeNullableFlatVector<float>(
           {0x1.eff5c2p6f,
            0x1.47ae14p-7f,
            0x1.7d784p26f,
            0x1.99999ap-4f,
            0x1.266666p0f,
            std::nullopt})},
      {makeNullableFlatVector<int64_t>(
           {123'456'789'012'345'678, 999'999'999'999'999'999, 1},
           DECIMAL(18, 18)),
       makeNullableFlatVector<double>(
           {0x1.f9add3746f65fp-4, 1.0, 0x1.2725dd1d243acp-60})},
      {unscaledDecimals,
       makeNullableFlatVector<double>(
           {16'777'217.0, 0x1.0p53, -0x1.0p53, 33'554'435.0})},
      {unscaledDecimals,
       makeNullableFlatVector<float>(
           {0x1.0p24f, 0x1.0p53f, -0x1.0p53f, 0x1.000002p25f})},
      {makeNullableFlatVector<int64_t>(
           {300'000'000, 1'000'000'001}, DECIMAL(10, 9)),
       makeNullableFlatVector<double>(
           {0x1.3333333333333p-2, 0x1.000000044b83p0})},
      {longDecimals,
       makeNullableFlatVector<double>(
           {0x1.b69b4ba630f35p56,
            0x1.999999999999ap-4,
            -0x1.3333333333333p-2})},
      {longDecimals,
       makeNullableFlatVector<float>(
           {0x1.b69b4cp56f, 0x1.99999ap-4f, -0x1.333334p-2f})},
      {makeNullableFlatVector<int128_t>(
           {hugeint("18446744073709551621"),
            hugeint("99999999999999999999999999999999999999"),
            hugeint("36893488147419103231")},
           DECIMAL(38, 0)),
       makeNullableFlatVector<double>(
           {0x1.0p64, 0x1.2ced32a16a1b1p126, 0x1.0p65})},
  });
}

TEST_F(PaimonCastTest, nestedTypes) {
  // A row casts its fields by position and takes the names of the new type,
  // keeping the fields whose types do not change.
  {
    const auto unchanged = makeNullableFlatVector<std::string>({"a", "b", "c"});
    const auto input = makeRowVector(
        {"x", "y", "z"},
        {makeNullableFlatVector<int32_t>({383, std::nullopt, -1}),
         unchanged,
         makeRowVector(
             {"w"}, {makeNullableFlatVector<double>({1.5, 300.7, -2.9})})},
        /*isNullAt=*/[](vector_size_t row) { return row == 2; });
    const auto expected = makeRowVector(
        {"a", "b", "c"},
        {makeNullableFlatVector<int8_t>({127, std::nullopt, -1}),
         unchanged,
         makeRowVector({"d"}, {makeNullableFlatVector<int16_t>({1, 300, -2})})},
        /*isNullAt=*/[](vector_size_t row) { return row == 2; });
    const auto result = PaimonCast::cast(input, expected->type(), pool());
    test::assertEqualVectors(expected, result);
    EXPECT_EQ(result->asChecked<RowVector>()->childAt(1), unchanged);
  }

  // An array casts its elements, and a map its values but not its keys.
  {
    const auto keys = makeFlatVector<std::string>({"k1", "k2", "k3"});
    const auto map = std::make_shared<MapVector>(
        pool(),
        MAP(VARCHAR(), BIGINT()),
        /*nulls=*/nullptr,
        /*length=*/2,
        makeIndices({0, 2}),
        makeIndices({2, 1}),
        keys,
        makeNullableFlatVector<int64_t>({4'294'967'297, std::nullopt, -1}));
    const auto result =
        PaimonCast::cast(map, MAP(VARCHAR(), INTEGER()), pool());
    test::assertEqualVectors(
        std::make_shared<MapVector>(
            pool(),
            MAP(VARCHAR(), INTEGER()),
            /*nulls=*/nullptr,
            /*length=*/2,
            makeIndices({0, 2}),
            makeIndices({2, 1}),
            keys,
            makeNullableFlatVector<int32_t>({1, std::nullopt, -1})),
        result);
    EXPECT_EQ(result->asChecked<MapVector>()->mapKeys(), keys);

    assertCasts({
        {makeNullableArrayVector<double>(
             {{{1.005, std::nullopt}}, std::nullopt, {{-0.125}}}),
         makeNullableArrayVector<int64_t>(
             {{{101, std::nullopt}}, std::nullopt, {{-13}}},
             ARRAY(DECIMAL(5, 2)))},
    });
  }

  // Encoded inputs cast too.
  {
    const auto base = makeRowVector(
        {"x"}, {makeNullableFlatVector<int64_t>({1, 2'147'483'648, 3})});
    assertCasts({
        {BaseVector::wrapInDictionary(
             /*nulls=*/nullptr, makeIndices({2, 1, 1}), 3, base),
         makeRowVector(
             {"x"}, {makeNullableFlatVector<int32_t>({3, kMinInt, kMinInt})})},
        {BaseVector::createNullConstant(ROW("x", BIGINT()), 2, pool()),
         BaseVector::createNullConstant(ROW("x", INTEGER()), 2, pool())},
        {makeConstant<int64_t>(4'294'967'297, 2),
         makeFlatVector<int32_t>({1, 1})},
    });
  }

  // A column whose type does not change is kept.
  {
    const auto input = makeFlatVector<int32_t>({1, 2});
    EXPECT_EQ(PaimonCast::cast(input, INTEGER(), pool()), input);
  }
}

} // namespace
} // namespace facebook::velox::connector::paimon
