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

#include "velox/vector/BaseVector.h"

namespace facebook::velox::connector::paimon {

/// Casts the values of a field of a Paimon data file to the type of the table
/// field that reads it, as Paimon Java 1.4.1's CastExecutors does, after a
/// schema change changed the type of the field. Readers read the values in the
/// type of the file, and the casts follow the read.
///
/// Paimon does not rewrite data files when a schema change changes the type of
/// a column: each file keeps the schema it was written with. Paimon Java allows
/// every type change that DataTypeCasts.supportsCast() accepts, including
/// narrowing ones such as BIGINT to INT unless the table sets
/// 'disable-explicit-type-casting', so scans and merge reads of the files
/// written before such a change need these casts.
///
/// Supports the casts among BOOLEAN, the integer types, REAL, DOUBLE and
/// DECIMAL that Paimon allows for a type change:
/// - Integers narrow as Java's primitive conversions do: they wrap around.
/// - REAL and DOUBLE convert to an integer type as Java's primitive
///   conversions do: they truncate toward zero, saturate at the bounds of INT,
///   or of BIGINT for BIGINT, and NaN converts to zero. TINYINT and SMALLINT
///   then take the low bits of the INT.
/// - Casts to DECIMAL round half away from zero, and a value with more digits
///   than the precision casts to null. REAL and DOUBLE values cast through the
///   shortest decimal that reads back as the DOUBLE, as BigDecimal.valueOf()
///   does in Java 19 and later, and NaN and infinities fail to cast. Java 8 to
///   18 print more digits for some values of 16 or 17 significant digits,
///   which can then round differently.
/// - DECIMAL converts to an integer type by truncating toward zero and taking
///   the low bits. DECIMAL with a precision of at most 18 converts to DOUBLE
///   by dividing its unscaled value, as a DOUBLE, by a power of ten. Other
///   decimals convert to the nearest DOUBLE, and to REAL through DOUBLE.
/// - Integers convert to BOOLEAN by comparing with zero, and BOOLEAN converts
///   to 1 and 0.
class PaimonCast {
 public:
  /// Returns whether cast() casts values of type 'fromType' to 'toType', two
  /// types that are not ROW, ARRAY or MAP.
  static bool canCast(const Type& fromType, const Type& toType);

  /// Returns the values of 'input' cast to 'toType'. A ROW casts its fields by
  /// position, an ARRAY its elements and a MAP its values, as Paimon Java casts
  /// no map keys. The types of 'input' and 'toType' must have the same shape,
  /// and every pair of types that differ must be one that canCast() accepts.
  /// Keeps 'input', or a field of it, whose type equals that of 'toType'.
  /// Throws a user error for a value that Paimon Java fails to cast.
  static VectorPtr
  cast(const VectorPtr& input, const TypePtr& toType, memory::MemoryPool* pool);
};

} // namespace facebook::velox::connector::paimon
