/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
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
#include <functional>
#include <string>
#include <string_view>
#include <unordered_map>

#include "velox/dwio/nimble/common/Types.h"
#include "velox/dwio/nimble/tools/EncodingUtilities.h"

namespace facebook::nimble::sample {

/// Calls @p visitor for every encoding nested in the encoded chunk
/// @p stream, outermost first, like tools::traverseEncodings. The
/// EncodedSize property of each encoding carries its bytes in 'data', so a
/// caller finds the compressed leaf payloads (OpenZL or zstd frames) by the
/// Compression property. Stops when @p visitor returns false.
void traverseEncodings(
    std::string_view stream,
    const std::function<bool(
        EncodingType,
        DataType,
        uint32_t /* level */,
        uint32_t /* index */,
        std::string /* nestedEncodingName */,
        std::unordered_map<
            tools::EncodingPropertyType,
            tools::EncodingProperty> /* properties */)>& visitor);

} // namespace facebook::nimble::sample
