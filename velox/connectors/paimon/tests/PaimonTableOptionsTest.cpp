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
#include "velox/connectors/paimon/PaimonTableOptions.h"

#include <fmt/format.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <cmath>
#include <limits>

#include "velox/common/base/Exceptions.h"
#include "velox/common/base/tests/GTestUtils.h"

namespace facebook::velox::connector::paimon {
namespace {

TEST(PaimonTableOptionsTest, fieldStatsMode) {
  EXPECT_EQ(PaimonTableOptions::fieldStatsMode("id"), "fields.id.stats-mode");
  EXPECT_EQ(
      PaimonTableOptions::fieldStatsMode("_KEY_id"),
      "fields._KEY_id.stats-mode");
}

TEST(PaimonTableOptionsTest, parseBoolean) {
  EXPECT_TRUE(PaimonTableOptions::parseBoolean("k", "true"));
  EXPECT_TRUE(PaimonTableOptions::parseBoolean("k", "TRUE"));
  EXPECT_FALSE(PaimonTableOptions::parseBoolean("k", "False"));
  for (const auto* value : {"", "yes", "1", " true"}) {
    SCOPED_TRACE(value);
    VELOX_ASSERT_THROW(
        PaimonTableOptions::parseBoolean("k", value),
        "Paimon table option must be true or false: k");
  }
}

TEST(PaimonTableOptionsTest, isDigit) {
  for (char character = '0'; character <= '9'; ++character) {
    EXPECT_TRUE(isDigit(character)) << character;
  }
  // The characters around the digits, and the first byte of the UTF-8 of the
  // Arabic-Indic digit zero.
  for (const char character :
       {'/', ':', 'a', ' ', '-', '+', '.', '\0', '\xd9'}) {
    EXPECT_FALSE(isDigit(character)) << static_cast<int>(character);
  }
}

TEST(PaimonTableOptionsTest, parseInteger) {
  EXPECT_EQ(PaimonTableOptions::parseInteger("k", "42"), 42);
  EXPECT_EQ(PaimonTableOptions::parseInteger("k", "+7"), 7);
  EXPECT_EQ(PaimonTableOptions::parseInteger("k", "-1"), -1);
  EXPECT_EQ(
      PaimonTableOptions::parseInteger("k", "2147483647"),
      std::numeric_limits<int32_t>::max());
  EXPECT_EQ(
      PaimonTableOptions::parseInteger("k", "-2147483648"),
      std::numeric_limits<int32_t>::min());
  for (const auto* value :
       {"", "-", "1.5", " 1", "1 ", "2147483648", "-2147483649"}) {
    SCOPED_TRACE(value);
    VELOX_ASSERT_THROW(
        PaimonTableOptions::parseInteger("k", value),
        "Paimon table option must be an integer: k");
  }
}

TEST(PaimonTableOptionsTest, parseDouble) {
  struct TestParam {
    std::string value;
    double expected;

    std::string debugString() const {
      return fmt::format("value '{}', expected {}", value, expected);
    }
  };
  std::vector<TestParam> testSettings = {
      {"0.1", 0.1},
      {"1e-2", 0.01},
      {" \t0.5\n", 0.5},
      {"+.5", 0.5},
      {"5.", 5.0},
      {"1E3", 1'000.0},
      {"2.5f", 2.5},
      {"-2.5D", -2.5},
      {"Infinity", std::numeric_limits<double>::infinity()},
      {"-Infinity", -std::numeric_limits<double>::infinity()},
      {"1e400", std::numeric_limits<double>::infinity()},
      {"1e-400", 0.0},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    EXPECT_EQ(
        PaimonTableOptions::parseDouble("k", testData.value),
        testData.expected);
  }
  EXPECT_TRUE(std::isnan(PaimonTableOptions::parseDouble("k", "NaN")));
  EXPECT_TRUE(std::isnan(PaimonTableOptions::parseDouble("k", "-NaN")));
  EXPECT_TRUE(std::signbit(PaimonTableOptions::parseDouble("k", "-0")));
  for (const auto* value :
       {"",
        " ",
        "-",
        ".",
        "e5",
        "1e",
        "1e+",
        "0x1p3",
        "inf",
        "Inf",
        "infinity",
        "nan",
        "NaNd",
        "1ff",
        "1.5.5",
        "1 5",
        "1 d",
        "1_000",
        "--1"}) {
    SCOPED_TRACE(value);
    VELOX_ASSERT_THROW(
        PaimonTableOptions::parseDouble("k", value),
        "Paimon table option must be a number: k");
  }
}

TEST(PaimonTableOptionsTest, parseMemorySize) {
  struct TestParam {
    std::string value;
    int64_t bytes;

    std::string debugString() const {
      return fmt::format("value '{}', bytes {}", value, bytes);
    }
  };
  // Units take any capitalization, and Java's String.trim() removes the
  // whitespace around a value.
  const std::vector<TestParam> testSettings = {
      {"0", 0},
      {"1234", 1'234},
      {"1234b", 1'234},
      {"1234 bytes", 1'234},
      {"1k", 1'024},
      {"1 KB", 1'024},
      {"1kibibytes", 1'024},
      {"256 mb", 268'435'456},
      {"1 Mebibytes", 1 << 20},
      {"1g", int64_t{1} << 30},
      {"2 gibibytes", int64_t{2} << 30},
      {"1 TB", int64_t{1} << 40},
      {"1 tebibytes", int64_t{1} << 40},
      {"\t 64 m \n", 64 << 20},
      {"9223372036854775807", std::numeric_limits<int64_t>::max()},
      {"8388607 t", int64_t{8'388'607} << 40},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    EXPECT_EQ(
        PaimonTableOptions::parseMemorySize("k", testData.value),
        testData.bytes);
  }

  for (const auto* value :
       {"",
        " ",
        "mb",
        "-1",
        "1.5 mb",
        "1 pb",
        "1 m b",
        "9223372036854775808",
        "8388608 t"}) {
    SCOPED_TRACE(value);
    VELOX_ASSERT_THROW(
        PaimonTableOptions::parseMemorySize("k", value),
        "Paimon table option must be a memory size: k");
  }
}

TEST(PaimonTableOptionsTest, parseDuration) {
  struct TestParam {
    std::string value;
    int64_t millis;

    std::string debugString() const {
      return fmt::format("value '{}', millis {}", value, millis);
    }
  };
  // Units take any capitalization, and Java's String.trim() removes the
  // whitespace around a value. Durations below a millisecond round down.
  const std::vector<TestParam> testSettings = {
      {"0", 0},
      {"1500", 1'500},
      {"1500 ms", 1'500},
      {"2 Milliseconds", 2},
      {"3s", 3'000},
      {"3 secs", 3'000},
      {"30 min", 1'800'000},
      {"2m", 120'000},
      {"1 H", 3'600'000},
      {"2 days", 172'800'000},
      {"1999 µs", 1},
      {"1999999 nanos", 1},
      {"\t 5 seconds \n", 5'000},
      {"9223372036854775807 ns", 9'223'372'036'854},
      {"106751991167 d", int64_t{106'751'991'167} * 86'400'000},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    EXPECT_EQ(
        PaimonTableOptions::parseDuration("k", testData.value),
        testData.millis);
  }

  for (const auto* value :
       {"",
        " ",
        "ms",
        "-1",
        "1.5 s",
        "1 week",
        "1 m s",
        "9223372036854775808",
        "106751991168 d"}) {
    SCOPED_TRACE(value);
    VELOX_ASSERT_THROW(
        PaimonTableOptions::parseDuration("k", value),
        "Paimon table option must be a duration: k");
  }
}

TEST(PaimonTableOptionsTest, splitList) {
  EXPECT_THAT(
      PaimonTableOptions::splitList("a,b , c"),
      testing::ElementsAre("a", "b ", " c"));
  // A value without commas stays whole, even when empty.
  EXPECT_THAT(PaimonTableOptions::splitList(""), testing::ElementsAre(""));
  EXPECT_THAT(
      PaimonTableOptions::splitList(" a "), testing::ElementsAre(" a "));
  // Trailing empty fields are dropped, but not leading or inner ones.
  EXPECT_THAT(
      PaimonTableOptions::splitList(",a,,b,,"),
      testing::ElementsAre("", "a", "", "b"));
  EXPECT_THAT(PaimonTableOptions::splitList(",,"), testing::IsEmpty());
}

TEST(PaimonTableOptionsTest, split) {
  EXPECT_THAT(
      PaimonTableOptions::split("bloom-filter.id.items", '.'),
      testing::ElementsAre("bloom-filter", "id", "items"));
  // A value without the delimiter stays whole, even when empty.
  EXPECT_THAT(PaimonTableOptions::split("", '.'), testing::ElementsAre(""));
  // Trailing empty fields are dropped, but not leading or inner ones.
  EXPECT_THAT(
      PaimonTableOptions::split(".a..b..", '.'),
      testing::ElementsAre("", "a", "", "b"));
  EXPECT_THAT(PaimonTableOptions::split("..", '.'), testing::IsEmpty());
}

TEST(PaimonTableOptionsTest, trim) {
  using namespace std::string_view_literals;
  EXPECT_EQ(PaimonTableOptions::trim(" a b "), "a b");
  EXPECT_EQ(PaimonTableOptions::trim(" \t "), "");
  EXPECT_EQ(PaimonTableOptions::trim(""), "");
  // Java's String.trim() removes the control characters, NUL included, but
  // not DEL or other whitespace, such as U+3000.
  EXPECT_EQ(PaimonTableOptions::trim("\0\t\n\v\f\r\x1f a\x01"sv), "a");
  EXPECT_EQ(PaimonTableOptions::trim("\x7f"), "\x7f");
  EXPECT_EQ(PaimonTableOptions::trim("\xe3\x80\x80"), "\xe3\x80\x80");
}

TEST(PaimonTableOptionsTest, isBlank) {
  using namespace std::string_view_literals;
  for (const auto value : {""sv, " "sv, "\t\n\v\f\r"sv, "\x1c\x1d\x1e\x1f"sv}) {
    SCOPED_TRACE(testing::PrintToString(value));
    EXPECT_TRUE(PaimonTableOptions::isBlank(value));
  }
  // Control characters that are not whitespace in Java, NUL included, and
  // whitespace beyond ASCII, such as U+3000, which Java's
  // Character.isWhitespace() also takes.
  for (const auto value :
       {"a"sv, " a "sv, "\0"sv, "\x01"sv, "\x1b"sv, "\xe3\x80\x80"sv}) {
    SCOPED_TRACE(testing::PrintToString(value));
    EXPECT_FALSE(PaimonTableOptions::isBlank(value));
  }
}

TEST(PaimonTableOptionsTest, parseIndexColumn) {
  struct TestParam {
    std::string name;
    std::string column;
    std::optional<std::string> mapKey;

    std::string debugString() const {
      return fmt::format("name '{}'", name);
    }
  };
  const std::vector<TestParam> testSettings = {
      {"id", "id", std::nullopt},
      {"attrs[color]", "attrs", "color"},
      // The key is between the first '[' and the last ']'.
      {"attrs[]", "attrs", ""},
      {"m[a][b]", "m", "a][b"},
      // A name that does not end with ']' names a column.
      {"attrs[color", "attrs[color", std::nullopt},
      {"attrs]", "attrs]", std::nullopt},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    const auto column = PaimonTableOptions::parseIndexColumn(testData.name);
    EXPECT_EQ(column.column, testData.column);
    EXPECT_EQ(column.mapKey, testData.mapKey);
  }
}

TEST(PaimonTableOptionsTest, fileIndexKind) {
  using Kind = PaimonTableOptions::FileIndexKind;
  EXPECT_EQ(
      PaimonTableOptions::fileIndexKind("bloom-filter"), Kind::kBloomFilter);
  EXPECT_EQ(PaimonTableOptions::fileIndexKind("bitmap"), Kind::kBitmap);
  EXPECT_EQ(PaimonTableOptions::fileIndexKind("bsi"), Kind::kBsi);
  EXPECT_EQ(
      PaimonTableOptions::fileIndexKind("range-bitmap"), Kind::kRangeBitmap);
  // Paimon Java looks the type up by its exact name.
  VELOX_ASSERT_THROW(
      PaimonTableOptions::fileIndexKind("Bitmap"),
      "Paimon file index type must be bloom-filter, bitmap, bsi or range-bitmap: Bitmap");
}

} // namespace
} // namespace facebook::velox::connector::paimon
