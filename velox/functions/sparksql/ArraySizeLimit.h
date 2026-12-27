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
#include <limits>

namespace facebook::velox::functions::sparksql {

/// Spark's array size limit, ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH. Spark
/// functions such as concat, flatten and array_insert fail with
/// COLLECTION_SIZE_LIMIT_EXCEEDED.FUNCTION when the result array would have
/// more elements.
inline constexpr int32_t kMaxRoundedArrayLength =
    std::numeric_limits<int32_t>::max() - 15;

} // namespace facebook::velox::functions::sparksql
