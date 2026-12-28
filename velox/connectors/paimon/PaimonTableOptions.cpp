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

#include <algorithm>
#include <limits>
#include <optional>

#include <fmt/format.h>
#include <folly/Conv.h>
#include <folly/String.h>

#include "velox/common/base/Exceptions.h"

namespace facebook::velox::connector::paimon {
namespace {

// Returns the number of bytes of the lowercase memory size unit 'unit', as
// Paimon Java's MemorySize.MemoryUnit has them, 1 for no unit, or nullopt for
// an unknown unit.
std::optional<int64_t> memoryUnitBytes(std::string_view unit) {
  if (unit.empty() || unit == "b" || unit == "bytes") {
    return 1;
  }
  if (unit == "k" || unit == "kb" || unit == "kibibytes") {
    return int64_t{1} << 10;
  }
  if (unit == "m" || unit == "mb" || unit == "mebibytes") {
    return int64_t{1} << 20;
  }
  if (unit == "g" || unit == "gb" || unit == "gibibytes") {
    return int64_t{1} << 30;
  }
  if (unit == "t" || unit == "tb" || unit == "tebibytes") {
    return int64_t{1} << 40;
  }
  return std::nullopt;
}

// Returns the nanoseconds of the lowercase duration unit 'unit', as Paimon
// Java's TimeUtils.TimeUnit has them, those of a millisecond for no unit, or
// nullopt for an unknown unit.
std::optional<int64_t> durationUnitNanos(std::string_view unit) {
  if (unit == "d" || unit == "day" || unit == "days") {
    return int64_t{86'400} * 1'000'000'000;
  }
  if (unit == "h" || unit == "hour" || unit == "hours") {
    return int64_t{3'600} * 1'000'000'000;
  }
  if (unit == "min" || unit == "m" || unit == "minute" || unit == "minutes") {
    return int64_t{60} * 1'000'000'000;
  }
  if (unit == "s" || unit == "sec" || unit == "secs" || unit == "second" ||
      unit == "seconds") {
    return 1'000'000'000;
  }
  if (unit.empty() || unit == "ms" || unit == "milli" || unit == "millis" ||
      unit == "millisecond" || unit == "milliseconds") {
    return 1'000'000;
  }
  if (unit == "µs" || unit == "micro" || unit == "micros" ||
      unit == "microsecond" || unit == "microseconds") {
    return 1'000;
  }
  if (unit == "ns" || unit == "nano" || unit == "nanos" ||
      unit == "nanosecond" || unit == "nanoseconds") {
    return 1;
  }
  return std::nullopt;
}

} // namespace

// static
bool PaimonTableOptions::parseBoolean(
    std::string_view key,
    std::string_view value) {
  std::string lower{value};
  folly::toLowerAscii(lower);
  if (lower == "true") {
    return true;
  }
  VELOX_USER_CHECK_EQ(
      lower, "false", "Paimon table option must be true or false: {}", key);
  return false;
}

// static
int32_t PaimonTableOptions::parseInteger(
    std::string_view key,
    std::string_view value) {
  // folly::tryTo skips whitespace around a number, which Java's
  // Integer.parseInt rejects.
  const bool javaNumber = !value.empty() && isDigit(value.back()) &&
      (isDigit(value.front()) || value.front() == '-' || value.front() == '+');
  VELOX_USER_CHECK(
      javaNumber, "Paimon table option must be an integer: {}", key);
  const auto result = folly::tryTo<int32_t>(value);
  VELOX_USER_CHECK(
      result.hasValue(), "Paimon table option must be an integer: {}", key);
  return result.value();
}

// static
double PaimonTableOptions::parseDouble(
    std::string_view key,
    std::string_view value) {
  auto number = trim(value);
  const bool negative = number.starts_with('-');
  if (negative || number.starts_with('+')) {
    number.remove_prefix(1);
  }
  if (number == "NaN") {
    return std::numeric_limits<double>::quiet_NaN();
  }
  if (number == "Infinity") {
    return negative ? -std::numeric_limits<double>::infinity()
                    : std::numeric_limits<double>::infinity();
  }
  if (number.ends_with('f') || number.ends_with('F') || number.ends_with('d') ||
      number.ends_with('D')) {
    number.remove_suffix(1);
  }
  // folly::tryTo also takes names such as 'inf' and whitespace around the
  // number, which Java's Double.parseDouble rejects.
  const bool javaNumber = !number.empty() &&
      (isDigit(number.front()) || number.front() == '.') &&
      (isDigit(number.back()) || number.back() == '.');
  VELOX_USER_CHECK(javaNumber, "Paimon table option must be a number: {}", key);
  const auto magnitude = folly::tryTo<double>(number);
  VELOX_USER_CHECK(
      magnitude.hasValue(), "Paimon table option must be a number: {}", key);
  return negative ? -magnitude.value() : magnitude.value();
}

// static
int64_t PaimonTableOptions::parseMemorySize(
    std::string_view key,
    std::string_view value) {
  const auto trimmed = trim(value);
  const auto numDigits = static_cast<size_t>(
      std::find_if_not(trimmed.begin(), trimmed.end(), isDigit) -
      trimmed.begin());
  VELOX_USER_CHECK_GT(
      numDigits, 0, "Paimon table option must be a memory size: {}", key);
  std::string unit{trim(trimmed.substr(numDigits))};
  folly::toLowerAscii(unit);
  const auto unitBytes = memoryUnitBytes(unit);
  VELOX_USER_CHECK(
      unitBytes.has_value(),
      "Paimon table option must be a memory size: {}",
      key);
  const auto number = folly::tryTo<int64_t>(trimmed.substr(0, numDigits));
  VELOX_USER_CHECK(
      number.hasValue(), "Paimon table option must be a memory size: {}", key);
  int64_t bytes{0};
  const bool overflow =
      __builtin_mul_overflow(number.value(), *unitBytes, &bytes);
  VELOX_USER_CHECK(
      !overflow, "Paimon table option must be a memory size: {}", key);
  return bytes;
}

// static
int64_t PaimonTableOptions::parseDuration(
    std::string_view key,
    std::string_view value) {
  const auto trimmed = trim(value);
  const auto numDigits = static_cast<size_t>(
      std::find_if_not(trimmed.begin(), trimmed.end(), isDigit) -
      trimmed.begin());
  VELOX_USER_CHECK_GT(
      numDigits, 0, "Paimon table option must be a duration: {}", key);
  std::string unit{trim(trimmed.substr(numDigits))};
  folly::toLowerAscii(unit);
  const auto unitNanos = durationUnitNanos(unit);
  VELOX_USER_CHECK(
      unitNanos.has_value(), "Paimon table option must be a duration: {}", key);
  int64_t number{0};
  for (const char digit : trimmed.substr(0, numDigits)) {
    const bool overflow = __builtin_mul_overflow(number, 10, &number) ||
        __builtin_add_overflow(number, digit - '0', &number);
    VELOX_USER_CHECK(
        !overflow, "Paimon table option must be a duration: {}", key);
  }
  constexpr int64_t kNanosPerMilli{1'000'000};
  if (*unitNanos < kNanosPerMilli) {
    return number / (kNanosPerMilli / *unitNanos);
  }
  int64_t millis{0};
  VELOX_USER_CHECK(
      !__builtin_mul_overflow(number, *unitNanos / kNanosPerMilli, &millis),
      "Paimon table option must be a duration: {}",
      key);
  return millis;
}

// static
std::vector<std::string> PaimonTableOptions::splitList(std::string_view value) {
  const auto fields = split(value, ',');
  return {fields.begin(), fields.end()};
}

// static
std::vector<std::string_view> PaimonTableOptions::split(
    std::string_view value,
    char delimiter) {
  if (value.find(delimiter) == std::string_view::npos) {
    return {value};
  }
  std::vector<std::string_view> fields;
  folly::split(delimiter, value, fields);
  // Not folly::split's 'ignoreEmpty', which also drops empty fields in the
  // middle. Java keeps those, so a list option 'a,,b' fails as an unknown
  // column.
  while (!fields.empty() && fields.back().empty()) {
    fields.pop_back();
  }
  return fields;
}

// static
std::string_view PaimonTableOptions::trim(std::string_view value) {
  const auto trimmed = folly::trim(value, [](char character) {
    return static_cast<unsigned char>(character) <= ' ';
  });
  return {trimmed.data(), trimmed.size()};
}

// static
bool PaimonTableOptions::isBlank(std::string_view value) {
  return std::all_of(value.begin(), value.end(), [](char character) {
    return character == ' ' || (character >= '\t' && character <= '\r') ||
        (character >= '\x1c' && character <= '\x1f');
  });
}

// static
PaimonTableOptions::IndexColumn PaimonTableOptions::parseIndexColumn(
    std::string_view name) {
  const auto start = name.find('[');
  if (start != std::string_view::npos && name.ends_with(']')) {
    return {
        .column = std::string(name.substr(0, start)),
        .mapKey = std::string(name.substr(start + 1, name.size() - start - 2)),
    };
  }
  return {.column = std::string(name), .mapKey = std::nullopt};
}

// static
PaimonTableOptions::FileIndexKind PaimonTableOptions::fileIndexKind(
    std::string_view type) {
  if (type == "bloom-filter") {
    return FileIndexKind::kBloomFilter;
  }
  if (type == "bitmap") {
    return FileIndexKind::kBitmap;
  }
  if (type == "bsi") {
    return FileIndexKind::kBsi;
  }
  if (type == "range-bitmap") {
    return FileIndexKind::kRangeBitmap;
  }
  VELOX_USER_FAIL(
      "Paimon file index type must be bloom-filter, bitmap, bsi or "
      "range-bitmap: {}",
      type);
}

// static
std::string PaimonTableOptions::fieldAggregateFunction(
    std::string_view column) {
  return fmt::format("fields.{}.aggregate-function", column);
}

// static
std::string PaimonTableOptions::fieldIgnoreRetract(std::string_view column) {
  return fmt::format("fields.{}.ignore-retract", column);
}

// static
std::string PaimonTableOptions::fieldDistinct(std::string_view column) {
  return fmt::format("fields.{}.distinct", column);
}

// static
std::string PaimonTableOptions::fieldListAggDelimiter(std::string_view column) {
  return fmt::format("fields.{}.list-agg-delimiter", column);
}

// static
std::string PaimonTableOptions::fieldNestedKey(std::string_view column) {
  return fmt::format("fields.{}.nested-key", column);
}

// static
std::string PaimonTableOptions::fieldCountLimit(std::string_view column) {
  return fmt::format("fields.{}.count-limit", column);
}

// static
std::string PaimonTableOptions::fieldTsField(std::string_view column) {
  return fmt::format("fields.{}.ts-field", column);
}

// static
std::string PaimonTableOptions::fieldStatsMode(std::string_view column) {
  return fmt::format("fields.{}.stats-mode", column);
}

} // namespace facebook::velox::connector::paimon
