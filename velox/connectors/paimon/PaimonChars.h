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

#include "velox/vector/BaseVector.h"

namespace facebook::velox::connector::paimon {

/// Returns the VARCHAR vector 'values' with each value of fewer than
/// 'charLength' characters padded with spaces to 'charLength' characters, as
/// Paimon Java stores the values of a CHAR('charLength') column
/// (BinaryStringUtils.toCharacterString). Velox reads CHAR as VARCHAR without
/// the padding, so a write pads the values of a CHAR column to hash, compare
/// and store the bytes that Paimon Java does. Counts characters as UTF-8 code
/// points, as Java's BinaryString.numChars() does. Returns 'values' itself if
/// no value needs padding, or else a flat vector from 'pool'.
VectorPtr padPaimonChars(
    const VectorPtr& values,
    int32_t charLength,
    memory::MemoryPool* pool);

} // namespace facebook::velox::connector::paimon
