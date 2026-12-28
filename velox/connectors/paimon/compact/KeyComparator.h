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
#include <string_view>
#include <vector>

#include "velox/type/Type.h"

namespace facebook::velox::connector::paimon::compact {

/// Compares primary keys of a Paimon table as the key comparator that Paimon
/// Java generates does: field by field, with nulls first. Numbers compare by
/// value, but NaN equals every number and the two zeros are equal. Strings
/// and binaries compare as unsigned bytes, then by length.
class KeyComparator {
 public:
  /// 'keyType' holds the types of the primary key columns: BOOLEAN, TINYINT,
  /// SMALLINT, INTEGER, BIGINT, REAL, DOUBLE, DATE, DECIMAL, VARCHAR,
  /// VARBINARY or TIMESTAMP. 'timestampPrecisions' holds the Paimon precision
  /// of each TIMESTAMP key, which Velox's TIMESTAMP type does not have, and 0
  /// for other keys.
  KeyComparator(RowTypePtr keyType, std::vector<int32_t> timestampPrecisions);

  /// Returns a negative number, 0 or a positive number as the key 'left' is
  /// smaller than, equal to or larger than the key 'right'. Each key is a
  /// BinaryRow of the key columns in the schemaless serialized form of
  /// PaimonBinaryRow::serialize(), as data files hold their min and max
  /// keys.
  int32_t compare(std::string_view left, std::string_view right) const;

 private:
  const RowTypePtr keyType_;
  const std::vector<int32_t> timestampPrecisions_;
};

} // namespace facebook::velox::connector::paimon::compact
