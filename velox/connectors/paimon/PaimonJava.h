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
#include <string>
#include <string_view>

namespace facebook::velox::connector::paimon {

/// Java behavior that the bytes of Paimon files depend on, as Paimon Java gets
/// it from the JDK: what Java's DataOutput writes, the bits and order of
/// floating-point numbers, the casts and rounding of doubles, and the hash of
/// Paimon Java's FastHash.
class PaimonJava {
 public:
  /// Appends the integer 'value' in big-endian order, as Java's DataOutput
  /// writes it.
  template <typename T>
  static void appendBigEndian(T value, std::string& out);

  /// Returns the UTF-8 string 'value' as Java's DataOutput.writeUTF writes it:
  /// its size as a big-endian short, then its characters in modified UTF-8,
  /// where U+0000 takes two bytes and a character above U+FFFF takes the six
  /// bytes of its surrogate pair. Malformed UTF-8 becomes U+FFFD, one for each
  /// group of bytes that Java's UTF-8 decoder takes as malformed. Throws a user
  /// error if the result has more than 65,535 bytes of characters.
  static std::string writeUtf(std::string_view value);

  /// Returns Java's Float.floatToIntBits of 'value', which makes each NaN the
  /// canonical NaN.
  static int32_t floatToIntBits(float value);

  /// Returns Java's Double.doubleToLongBits of 'value', which makes each NaN
  /// the canonical NaN.
  static int64_t doubleToLongBits(double value);

  /// Returns -1, 0 or 1 as Java's compare of the boxed type of T orders 'left'
  /// and 'right'. Float.compare and Double.compare put -0.0 before 0.0, and NaN
  /// after every other value.
  template <typename T>
  static int32_t compare(T left, T right);

  /// Returns 'value' as Java's cast of a double to an int does: NaN as 0, and
  /// a value out of range as the closest int.
  static int32_t intCast(double value);

  /// Returns 'value' as Java's cast of a double to a long does: NaN as 0, and
  /// a value out of range as the closest long.
  static int64_t longCast(double value);

  /// Returns Java's Math.round of 'value', by the JDK's computation: the floor
  /// of 'value' + 1/2, exact for every double.
  static int64_t round(double value);

  /// Returns Thomas Wang's 64-bit hash of 'key', as Paimon Java's
  /// FastHash.getLongHash computes it with Java's arithmetic shifts.
  static int64_t longHash(int64_t key);
};

} // namespace facebook::velox::connector::paimon
