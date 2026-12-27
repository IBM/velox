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

#include "velox/connectors/paimon/PaimonPartitionPath.h"

#include <gtest/gtest.h>

namespace facebook::velox::connector::paimon {
namespace {

std::string escaped(std::string_view value) {
  std::string out;
  PaimonPartitionPath::appendEscaped(value, out);
  return out;
}

TEST(PaimonPartitionPathTest, appendEscaped) {
  // The characters of Paimon Java's PartitionPathUtils.CHAR_TO_ESCAPE, '}'
  // included, and the ASCII control characters.
  EXPECT_EQ(
      escaped("\"#%'*/:=?\\\x7f{}[]^"),
      "%22%23%25%27%2A%2F%3A%3D%3F%5C%7F%7B%7D%5B%5D%5E");
  EXPECT_EQ(escaped(std::string("\0\x01\x1f", 3)), "%00%01%1F");
  // Other characters, non-ASCII ones included, stay as they are.
  EXPECT_EQ(escaped("a b-c_d.e~f"), "a b-c_d.e~f");
  EXPECT_EQ(escaped("\xc3\xa9\xe6\xbc\xa2"), "\xc3\xa9\xe6\xbc\xa2");
  // Appends to what 'out' holds.
  std::string out{"p="};
  PaimonPartitionPath::appendEscaped("a/b", out);
  EXPECT_EQ(out, "p=a%2Fb");
}

TEST(PaimonPartitionPathTest, isBlank) {
  // Java's Character.isWhitespace(): ASCII tab to carriage return, the file,
  // group, record and unit separators, space, and the Unicode space, line
  // and paragraph separators.
  for (const std::string_view value : {
           "",
           " \t\n\v\f\r\x1c\x1d\x1e\x1f",
           "\xe1\x9a\x80", // U+1680
           "\xe2\x80\x80\xe2\x80\x86", // U+2000, U+2006
           "\xe2\x80\x88\xe2\x80\x8a", // U+2008, U+200A
           "\xe2\x80\xa8\xe2\x80\xa9", // U+2028, U+2029
           "\xe2\x81\x9f", // U+205F
           "\xe3\x80\x80", // U+3000
       }) {
    SCOPED_TRACE(value);
    EXPECT_TRUE(PaimonPartitionPath::isBlank(value));
  }
  // The no-break spaces U+00A0, U+2007 and U+202F are not whitespace in Java,
  // nor are other characters and bytes that start no valid character.
  for (const std::string_view value : {
           "\xc2\xa0",
           "\xe2\x80\x87",
           "\xe2\x80\xaf",
           " a ",
           "\xe2\x80\x94", // U+2014
           "\xff",
       }) {
    SCOPED_TRACE(value);
    EXPECT_FALSE(PaimonPartitionPath::isBlank(value));
  }
}

TEST(PaimonPartitionPathTest, castDate) {
  EXPECT_EQ(PaimonPartitionPath::castDate(0), "1970-01-01");
  EXPECT_EQ(PaimonPartitionPath::castDate(-1), "1969-12-31");
  EXPECT_EQ(PaimonPartitionPath::castDate(19'724), "2024-01-02");
  // A year of 5 digits keeps its last 4, as DateTimeUtils.int4() writes it:
  // 10000-01-01.
  EXPECT_EQ(PaimonPartitionPath::castDate(2'932'897), "0000-01-01");
}

TEST(PaimonPartitionPathTest, castTimestamp) {
  const Timestamp seconds(1'704'164'645, 0); // 2024-01-02 03:04:05
  // Trailing zeros of the nanoseconds go beyond the precision only.
  EXPECT_EQ(
      PaimonPartitionPath::castTimestamp(seconds, 0), "2024-01-02 03:04:05");
  EXPECT_EQ(
      PaimonPartitionPath::castTimestamp(seconds, 3),
      "2024-01-02 03:04:05.000");
  EXPECT_EQ(
      PaimonPartitionPath::castTimestamp(
          Timestamp(1'704'164'645, 120'000'000), 6),
      "2024-01-02 03:04:05.120000");
  EXPECT_EQ(
      PaimonPartitionPath::castTimestamp(
          Timestamp(1'704'164'645, 120'000'000), 0),
      "2024-01-02 03:04:05.12");
  EXPECT_EQ(
      PaimonPartitionPath::castTimestamp(Timestamp(1'704'164'645, 1), 9),
      "2024-01-02 03:04:05.000000001");
}

TEST(PaimonPartitionPathTest, legacyTimestamp) {
  // Java's LocalDateTime.toString(): no seconds when they and the
  // nanoseconds are 0, and the fraction in 3, 6 or 9 digits.
  EXPECT_EQ(
      PaimonPartitionPath::legacyTimestamp(Timestamp(1'704'164'640, 0)),
      "2024-01-02T03:04");
  EXPECT_EQ(
      PaimonPartitionPath::legacyTimestamp(Timestamp(1'704'164'645, 0)),
      "2024-01-02T03:04:05");
  EXPECT_EQ(
      PaimonPartitionPath::legacyTimestamp(
          Timestamp(1'704'164'645, 678'000'000)),
      "2024-01-02T03:04:05.678");
  EXPECT_EQ(
      PaimonPartitionPath::legacyTimestamp(
          Timestamp(1'704'164'645, 678'901'000)),
      "2024-01-02T03:04:05.678901");
  EXPECT_EQ(
      PaimonPartitionPath::legacyTimestamp(Timestamp(1'704'164'640, 1)),
      "2024-01-02T03:04:00.000000001");
  // A year of more than 4 digits takes a sign: 10000-01-01.
  EXPECT_EQ(
      PaimonPartitionPath::legacyTimestamp(Timestamp(253'402'300'800, 0)),
      "+10000-01-01T00:00");
}

} // namespace
} // namespace facebook::velox::connector::paimon
