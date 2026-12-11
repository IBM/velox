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

#include "velox/type/HugeInt.h"

#include <cctype>

namespace facebook::velox {

int128_t HugeInt::parse(const std::string& str) {
  int128_t result = 0;
  bool negative = false;
  size_t idx = 0;

  for (; idx < str.length() && str.at(idx) == ' '; ++idx) {
  }

  if (idx < str.length() && str.at(idx) == '+') {
    ++idx;
  } else if (idx < str.length() && str.at(idx) == '-') {
    ++idx;
    negative = true;
  }

  VELOX_CHECK(idx < str.size(), "Input string contains no digits: {}", str);

  // Accumulate negatively because int128_t cannot represent the magnitude of
  // its minimum value.
  const int128_t limit = negative ? std::numeric_limits<int128_t>::min()
                                  : -std::numeric_limits<int128_t>::max();
  const int128_t cutoff = limit / 10;
  const int128_t lastDigitLimit = -(limit % 10);
  for (; idx < str.size(); ++idx) {
    VELOX_CHECK(
        std::isdigit(static_cast<unsigned char>(str[idx])),
        "Invalid character {} in the string.",
        str[idx]);

    const int128_t digit = str[idx] - '0';
    if (result < cutoff || (result == cutoff && digit > lastDigitLimit)) {
      VELOX_FAIL("Value is out of range of int128_t: {}", str);
    }

    result = result * 10 - digit;
  }

  return negative ? result : -result;
}
} // namespace facebook::velox

namespace std {

string to_string(facebook::velox::int128_t x) {
  if (x == 0) {
    return "0";
  }
  string ans;
  bool negative = x < 0;
  while (x != 0) {
    ans += '0' + abs(static_cast<int>(x % 10));
    x /= 10;
  }
  if (negative) {
    ans += '-';
  }
  reverse(ans.begin(), ans.end());
  return ans;
}

} // namespace std
