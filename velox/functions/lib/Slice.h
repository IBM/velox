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

namespace facebook::velox::functions {

/// Optional callbacks with which a dialect raises its own errors for invalid
/// arguments of slice, e.g. errors with an error code. A callback is expected
/// to throw. If a callback is not set or returns, slice raises its default
/// error.
struct SliceErrorHandlers {
  /// Called when 'start' is 0.
  void (*zeroStart)() = nullptr;
  /// Called with 'length' when 'length' is negative.
  void (*negativeLength)(int64_t length) = nullptr;
};

// BIGINT type for start and length (Presto's behavior).
void registerBigintSliceFunction(
    const std::string& prefix,
    std::string_view defaultOwner = {});

// INTEGER type for start and length (Spark's behavior).
void registerIntegerSliceFunction(
    const std::string& prefix,
    std::string_view defaultOwner,
    SliceErrorHandlers errorHandlers);
} // namespace facebook::velox::functions
