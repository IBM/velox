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
#include <vector>

namespace facebook::velox::dwio::common {

/// Field IDs of a column and of its nested fields. Table formats such as
/// Iceberg and Paimon identify columns by field ID, so that reads survive
/// renamed, moved and dropped columns. Parquet files store the IDs as field
/// IDs, and DWRF, ORC and Nimble files as type attributes. Writer-provided IDs
/// must be unique positive numbers within their containing schema level and do
/// not need to be sequential. Reader code may use negative sentinel IDs
/// internally to represent requested fields that should not match any physical
/// field.
struct FieldId {
  int32_t fieldId;

  /// Field IDs of the fields of a ROW, of the element of an ARRAY, or of the
  /// key and value of a MAP, in order.
  std::vector<FieldId> children;
};

// TODO: Remove the ParquetFieldId aliases once callers outside Velox, such as
// Prestissimo, use FieldId.

/// Former name of FieldId.
using ParquetFieldId = FieldId;

} // namespace facebook::velox::dwio::common

namespace facebook::velox::parquet {

/// Former name of dwio::common::FieldId.
using ParquetFieldId = dwio::common::FieldId;

} // namespace facebook::velox::parquet
