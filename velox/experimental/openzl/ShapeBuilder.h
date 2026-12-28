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

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "velox/experimental/openzl/ShapeProgram.h"

namespace facebook::velox::openzl::setup {

/// Puts the shape key of the frame at @p frame in @p key, as the parse
/// kernel makes it. With @p wholeFrame, @p size is the frame's size; else
/// the @p size bytes are the start of the frame, through the chunk header.
/// Returns the status of the parse; the key is valid if it is Ok.
FrameStatus shapeKeyOf(
    const uint8_t* frame,
    size_t size,
    std::vector<uint32_t>& key,
    bool wholeFrame = true);

/// Builds the program of the frames whose shape key is @p key, without
/// OpenZL: it wires the frame's streams as OpenZL's chunk decode does, and
/// gives each codec run to the zstd pipeline, the fused kernel, or no kernel
/// for a conversion that views its input. Returns false, with the reason in
/// @p why if not null, for a shape that the GPU path does not decode.
bool buildShape(
    const std::vector<uint32_t>& key,
    ShapeProgram& program,
    std::string* why = nullptr);

} // namespace facebook::velox::openzl::setup
