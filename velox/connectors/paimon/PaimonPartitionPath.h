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

#include "velox/type/Timestamp.h"

namespace facebook::velox::connector::paimon {

/// Writes partition values into the paths of Paimon partitions, as Paimon
/// Java's PartitionPathUtils, InternalRowPartitionComputer and DateTimeUtils
/// do: escaping, blank values, and DATE and TIMESTAMP values.
class PaimonPartitionPath {
 public:
  /// Appends 'value' with each character that Paimon Java's
  /// PartitionPathUtils.escapePathName() escapes replaced with '%' and its 2
  /// uppercase hex digits: the ASCII control characters and the characters
  /// " # % ' * / : = ? \ DEL { } [ ] ^. Only ASCII characters are escaped, so
  /// escaping the UTF-8 bytes is the same as escaping Java's UTF-16
  /// characters. Velox's Hive FileUtils::escapePathName() leaves '}' as is,
  /// which Paimon Java escapes.
  static void appendEscaped(std::string_view value, std::string& out);

  /// Returns whether 'value' is empty or holds only the characters that
  /// Java's Character.isWhitespace() accepts, as Paimon Java's
  /// StringUtils.isNullOrWhitespaceOnly() decides for a non-null value. Paths
  /// name the partition of such a value by the default partition name.
  static bool isBlank(std::string_view value);

  /// Returns the DATE of 'days' after the epoch as Paimon Java casts a DATE to
  /// STRING: 'yyyy-MM-dd', with the last 4 digits of the year, as Paimon
  /// Java's DateTimeUtils.int4() writes a year of more digits or a negative
  /// year.
  static std::string castDate(int32_t days);

  /// Returns 'value' as Paimon Java casts a TIMESTAMP of 'precision' to
  /// STRING: the date as castDate() writes it, ' HH:mm:ss', then the 9 digits
  /// of the nanoseconds without the trailing zeros beyond 'precision', if any
  /// digits are left.
  static std::string castTimestamp(const Timestamp& value, int32_t precision);

  /// Returns 'value' as Java's LocalDateTime.toString() writes it, which
  /// paths of the 'partition.legacy-name' option hold: the date as
  /// 'yyyy-MM-dd', with a sign before a year of more than 4 digits, 'T',
  /// 'HH:mm', then ':ss' unless the seconds and nanoseconds are 0, then the
  /// fraction of the second in 3, 6 or 9 digits unless the nanoseconds are 0.
  static std::string legacyTimestamp(const Timestamp& value);
};

} // namespace facebook::velox::connector::paimon
