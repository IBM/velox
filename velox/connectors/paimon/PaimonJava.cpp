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

#include <bit>
#include <cmath>
#include <limits>
#include <type_traits>

#include <folly/lang/Bits.h>

#include "velox/common/base/Exceptions.h"
#include "velox/functions/lib/Utf8Utils.h"
#include "velox/functions/sparksql/JavaFloatingPoint.h"

namespace facebook::velox::connector::paimon {

using functions::sparksql::JavaFloatingPoint;

// static
template <typename T>
void PaimonJava::appendBigEndian(T value, std::string& out) {
  const auto bigEndian = folly::Endian::big(value);
  out.append(reinterpret_cast<const char*>(&bigEndian), sizeof(bigEndian));
}

template void PaimonJava::appendBigEndian(int8_t value, std::string& out);
template void PaimonJava::appendBigEndian(uint8_t value, std::string& out);
template void PaimonJava::appendBigEndian(int16_t value, std::string& out);
template void PaimonJava::appendBigEndian(uint16_t value, std::string& out);
template void PaimonJava::appendBigEndian(int32_t value, std::string& out);
template void PaimonJava::appendBigEndian(uint32_t value, std::string& out);
template void PaimonJava::appendBigEndian(int64_t value, std::string& out);
template void PaimonJava::appendBigEndian(uint64_t value, std::string& out);

// static
std::string PaimonJava::writeUtf(std::string_view value) {
  std::string characters;
  const auto appendUnit = [&](uint32_t unit) {
    if (unit != 0 && unit < 0x80) {
      characters.push_back(static_cast<char>(unit));
    } else if (unit < 0x800) {
      characters.push_back(static_cast<char>(0xc0 | (unit >> 6)));
      characters.push_back(static_cast<char>(0x80 | (unit & 0x3f)));
    } else {
      characters.push_back(static_cast<char>(0xe0 | (unit >> 12)));
      characters.push_back(static_cast<char>(0x80 | ((unit >> 6) & 0x3f)));
      characters.push_back(static_cast<char>(0x80 | (unit & 0x3f)));
    }
  };
  for (size_t i = 0; i < value.size();) {
    int32_t codePoint{0};
    i += functions::decodeUtf8CodePointOrReplacement(
        value.data() + i, static_cast<int64_t>(value.size() - i), codePoint);
    const auto character = static_cast<uint32_t>(codePoint);
    if (character < 0x1'0000) {
      appendUnit(character);
    } else {
      appendUnit(0xd800 | ((character - 0x1'0000) >> 10));
      appendUnit(0xdc00 | ((character - 0x1'0000) & 0x3ff));
    }
  }
  VELOX_USER_CHECK_LE(
      characters.size(),
      size_t{std::numeric_limits<uint16_t>::max()},
      "String for Java's DataOutput.writeUTF must be at most 65,535 bytes in "
      "modified UTF-8: {}",
      value);
  std::string bytes;
  appendBigEndian(static_cast<uint16_t>(characters.size()), bytes);
  return bytes + characters;
}

// static
int32_t PaimonJava::floatToIntBits(float value) {
  return static_cast<int32_t>(JavaFloatingPoint::bits(value));
}

// static
int64_t PaimonJava::doubleToLongBits(double value) {
  return static_cast<int64_t>(JavaFloatingPoint::bits(value));
}

// static
template <typename T>
int32_t PaimonJava::compare(T left, T right) {
  if constexpr (std::is_floating_point_v<T>) {
    return JavaFloatingPoint::compare(left, right);
  } else {
    return left < right ? -1 : (left > right ? 1 : 0);
  }
}

template int32_t PaimonJava::compare(int32_t left, int32_t right);
template int32_t PaimonJava::compare(int64_t left, int64_t right);
template int32_t PaimonJava::compare(float left, float right);
template int32_t PaimonJava::compare(double left, double right);

// static
int32_t PaimonJava::intCast(double value) {
  if (std::isnan(value)) {
    return 0;
  }
  if (value >= static_cast<double>(std::numeric_limits<int32_t>::max())) {
    return std::numeric_limits<int32_t>::max();
  }
  if (value <= static_cast<double>(std::numeric_limits<int32_t>::min())) {
    return std::numeric_limits<int32_t>::min();
  }
  return static_cast<int32_t>(value);
}

// static
int64_t PaimonJava::longCast(double value) {
  if (std::isnan(value)) {
    return 0;
  }
  // 2^63, the first double above the largest long.
  constexpr double kTwoTo63{9'223'372'036'854'775'808.0};
  if (value >= kTwoTo63) {
    return std::numeric_limits<int64_t>::max();
  }
  if (value <= -kTwoTo63) {
    return std::numeric_limits<int64_t>::min();
  }
  return static_cast<int64_t>(value);
}

// static
int64_t PaimonJava::round(double value) {
  const auto bits = std::bit_cast<int64_t>(value);
  const int64_t biasedExponent = (bits & 0x7ff0000000000000LL) >> 52;
  const int64_t shift = 1'074 - biasedExponent;
  if ((shift & -64) != 0) {
    // 'value' is an integer, smaller than 1/2 in magnitude, infinite or NaN.
    return longCast(value);
  }
  int64_t significand = (bits & 0x000fffffffffffffLL) | 0x0010000000000000LL;
  if (bits < 0) {
    significand = -significand;
  }
  return ((significand >> shift) + 1) >> 1;
}

// static
int64_t PaimonJava::longHash(int64_t key) {
  const auto shiftRight = [](uint64_t value, int32_t shift) {
    return static_cast<uint64_t>(static_cast<int64_t>(value) >> shift);
  };
  auto hash = static_cast<uint64_t>(key);
  hash = ~hash + (hash << 21);
  hash = hash ^ shiftRight(hash, 24);
  hash = (hash + (hash << 3)) + (hash << 8);
  hash = hash ^ shiftRight(hash, 14);
  hash = (hash + (hash << 2)) + (hash << 4);
  hash = hash ^ shiftRight(hash, 28);
  hash = hash + (hash << 31);
  return static_cast<int64_t>(hash);
}

} // namespace facebook::velox::connector::paimon
