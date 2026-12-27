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
#include <algorithm>

#include "velox/functions/lib/Sequence.h"
#include "velox/functions/sparksql/ArraySizeLimit.h"
#include "velox/functions/sparksql/SparkErrors.h"

namespace facebook::velox::functions::sparksql {
namespace {

// Spark raises _LEGACY_ERROR_TEMP_3243 when the step does not lead from start
// to stop.
void throwIllegalSequenceBoundaries(int64_t start, int64_t stop, int64_t step) {
  SPARK_USER_FAIL(
      kLegacyErrorTemp3243,
      "Illegal sequence boundaries: {} to {} by {}",
      start,
      stop,
      step);
}

// Spark raises COLLECTION_SIZE_LIMIT_EXCEEDED.PARAMETER whenever the result
// would exceed its array length limit, also when
// max_elements_size_in_repeat_and_sequence is higher. A count above a lower
// configured limit but within Spark's limit keeps the default error.
void checkSequenceElementCount(int128_t count, int32_t maxElementsSize) {
  if (count <= kMaxRoundedArrayLength) {
    return;
  }
  SPARK_USER_FAIL(
      kCollectionSizeLimitExceededParameter,
      "result of sequence function must not have more than {} entries, but "
      "got {}",
      std::min(maxElementsSize, kMaxRoundedArrayLength),
      std::to_string(count));
}

constexpr SequenceErrorHandlers kSequenceErrorHandlers{
    .invalidBoundaries = throwIllegalSequenceBoundaries,
    .checkElementCount = checkSequenceElementCount};

std::vector<std::shared_ptr<exec::FunctionSignature>> sequenceSignatures() {
  // Integer types: 2-arg (start, stop) and 3-arg (start, stop, step).
  std::vector<std::shared_ptr<exec::FunctionSignature>> signatures = {
      exec::FunctionSignatureBuilder()
          .returnType("array(bigint)")
          .argumentType("bigint")
          .argumentType("bigint")
          .build(),
      exec::FunctionSignatureBuilder()
          .returnType("array(bigint)")
          .argumentType("bigint")
          .argumentType("bigint")
          .argumentType("bigint")
          .build(),
      exec::FunctionSignatureBuilder()
          .returnType("array(integer)")
          .argumentType("integer")
          .argumentType("integer")
          .build(),
      exec::FunctionSignatureBuilder()
          .returnType("array(integer)")
          .argumentType("integer")
          .argumentType("integer")
          .argumentType("integer")
          .build(),
      exec::FunctionSignatureBuilder()
          .returnType("array(smallint)")
          .argumentType("smallint")
          .argumentType("smallint")
          .build(),
      exec::FunctionSignatureBuilder()
          .returnType("array(smallint)")
          .argumentType("smallint")
          .argumentType("smallint")
          .argumentType("smallint")
          .build(),
      exec::FunctionSignatureBuilder()
          .returnType("array(tinyint)")
          .argumentType("tinyint")
          .argumentType("tinyint")
          .build(),
      exec::FunctionSignatureBuilder()
          .returnType("array(tinyint)")
          .argumentType("tinyint")
          .argumentType("tinyint")
          .argumentType("tinyint")
          .build(),
  };
  return signatures;
}

std::shared_ptr<exec::VectorFunction> makeSequence(
    const std::string& /* name */,
    const std::vector<exec::VectorFunctionArg>& inputArgs,
    const core::QueryConfig& /* config */) {
  switch (inputArgs[0].type->kind()) {
    case TypeKind::BIGINT:
      return std::make_shared<SequenceFunction<int64_t, int64_t>>(
          kSequenceErrorHandlers);
    // Use K=int64_t for INTEGER to avoid conflicting with the
    // add<int32_t, int32_t> specialization used for date year-to-month
    // intervals. getStep handles reading the step vector as int32_t when
    // isDate is false.
    case TypeKind::INTEGER:
      return std::make_shared<SequenceFunction<int32_t, int64_t>>(
          kSequenceErrorHandlers);
    case TypeKind::SMALLINT:
      return std::make_shared<SequenceFunction<int16_t, int16_t>>(
          kSequenceErrorHandlers);
    case TypeKind::TINYINT:
      return std::make_shared<SequenceFunction<int8_t, int8_t>>(
          kSequenceErrorHandlers);
    default:
      VELOX_UNREACHABLE(
          "Unexpected type for Spark sequence: {}",
          inputArgs[0].type->toString());
  }
}

} // namespace

VELOX_DECLARE_STATEFUL_VECTOR_FUNCTION(
    udf_spark_sequence,
    sequenceSignatures(),
    makeSequence);

} // namespace facebook::velox::functions::sparksql
