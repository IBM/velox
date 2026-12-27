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

#include <cstdlib>
#include <ctime>
#include <iterator>

#include <fmt/format.h>

#include "velox/common/base/Exceptions.h"
#include "velox/functions/lib/string/StringImpl.h"

namespace facebook::velox::connector::paimon {
namespace {

// Returns the calendar fields of the UTC time 'seconds' after the epoch.
std::tm toCalendar(int64_t seconds) {
  std::tm calendar{};
  VELOX_USER_CHECK(
      Timestamp::epochToCalendarUtc(seconds, calendar),
      "Paimon partition value is out of range: {} seconds",
      seconds);
  return calendar;
}

// Appends the last 4 digits of 'value', as Paimon Java's DateTimeUtils.int4
// does.
void appendInt4(int32_t value, std::string& out) {
  out += static_cast<char>('0' + (value / 1'000) % 10);
  out += static_cast<char>('0' + (value / 100) % 10);
  out += static_cast<char>('0' + (value / 10) % 10);
  out += static_cast<char>('0' + value % 10);
}

// Appends the last 2 digits of 'value', as Paimon Java's DateTimeUtils.int2
// does.
void appendInt2(int32_t value, std::string& out) {
  out += static_cast<char>('0' + (value / 10) % 10);
  out += static_cast<char>('0' + value % 10);
}

// Appends the date of 'calendar' as 'yyyy-MM-dd', as castDate() writes it.
void appendCastDate(const std::tm& calendar, std::string& out) {
  appendInt4(calendar.tm_year + 1'900, out);
  out += '-';
  appendInt2(calendar.tm_mon + 1, out);
  out += '-';
  appendInt2(calendar.tm_mday, out);
}

// Returns whether Paimon Java's PartitionPathUtils escapes 'character' in
// paths.
bool needsEscaping(unsigned char character) {
  if (character < ' ') {
    return true;
  }
  switch (character) {
    case '"':
    case '#':
    case '%':
    case '\'':
    case '*':
    case '/':
    case ':':
    case '=':
    case '?':
    case '\\':
    case 0x7F:
    case '{':
    case '}':
    case '[':
    case ']':
    case '^':
      return true;
    default:
      return false;
  }
}

} // namespace

void PaimonPartitionPath::appendEscaped(
    std::string_view value,
    std::string& out) {
  for (const char character : value) {
    const auto byte = static_cast<unsigned char>(character);
    if (needsEscaping(byte)) {
      fmt::format_to(std::back_inserter(out), "%{:02X}", byte);
    } else {
      out += character;
    }
  }
}

bool PaimonPartitionPath::isBlank(std::string_view value) {
  const char* position = value.data();
  const char* const end = value.data() + value.size();
  while (position < end) {
    int size{0};
    const auto codePoint = utf8proc_codepoint(position, end, size);
    // Velox's whitespace is Java's Character.isWhitespace(). A byte that does
    // not start a valid character is not whitespace.
    if (size <= 0 || !functions::stringImpl::isUnicodeWhiteSpace(codePoint)) {
      return false;
    }
    position += size;
  }
  return true;
}

std::string PaimonPartitionPath::castDate(int32_t days) {
  std::string result;
  appendCastDate(toCalendar(int64_t{days} * Timestamp::kSecondsInDay), result);
  return result;
}

std::string PaimonPartitionPath::castTimestamp(
    const Timestamp& value,
    int32_t precision) {
  const auto calendar = toCalendar(value.getSeconds());
  std::string result;
  appendCastDate(calendar, result);
  result += ' ';
  appendInt2(calendar.tm_hour, result);
  result += ':';
  appendInt2(calendar.tm_min, result);
  result += ':';
  appendInt2(calendar.tm_sec, result);
  auto fraction = fmt::format("{:09}", value.getNanos());
  while (fraction.size() > static_cast<size_t>(precision) &&
         fraction.back() == '0') {
    fraction.pop_back();
  }
  if (!fraction.empty()) {
    result += '.';
    result += fraction;
  }
  return result;
}

std::string PaimonPartitionPath::legacyTimestamp(const Timestamp& value) {
  const auto calendar = toCalendar(value.getSeconds());
  const int32_t year = calendar.tm_year + 1'900;
  std::string result;
  if (year > -1'000 && year < 1'000) {
    result = fmt::format("{}{:04}", year < 0 ? "-" : "", std::abs(year));
  } else {
    result = fmt::format("{}{}", year > 9'999 ? "+" : "", year);
  }
  const auto nanos = value.getNanos();
  fmt::format_to(
      std::back_inserter(result),
      "-{:02}-{:02}T{:02}:{:02}",
      calendar.tm_mon + 1,
      calendar.tm_mday,
      calendar.tm_hour,
      calendar.tm_min);
  if (calendar.tm_sec == 0 && nanos == 0) {
    return result;
  }
  fmt::format_to(std::back_inserter(result), ":{:02}", calendar.tm_sec);
  if (nanos == 0) {
    return result;
  }
  if (nanos % 1'000'000 == 0) {
    fmt::format_to(std::back_inserter(result), ".{:03}", nanos / 1'000'000);
  } else if (nanos % 1'000 == 0) {
    fmt::format_to(std::back_inserter(result), ".{:06}", nanos / 1'000);
  } else {
    fmt::format_to(std::back_inserter(result), ".{:09}", nanos);
  }
  return result;
}

} // namespace facebook::velox::connector::paimon
