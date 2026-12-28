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

#ifdef __CUDACC__
#define ZLGPU_HD __host__ __device__
#else
#define ZLGPU_HD
#endif

// Values of the OpenZL wire format that the GPU decoder needs. They are
// fixed by the format (OpenZL's ZL_StandardTransformID and ZL_Type), so the
// decoder does not include OpenZL headers.

namespace facebook::velox::openzl {

/// Stream types, as ZL_Type.
constexpr uint32_t kTypeSerial = 1;
constexpr uint32_t kTypeStruct = 2;
constexpr uint32_t kTypeNumeric = 4;
constexpr uint32_t kTypeString = 8;

/// Codec kinds in a frame header: standard or custom.
constexpr uint32_t kStandardCodec = 0;

/// Ids of the standard codecs, as ZL_StandardTransformID.
namespace codec {
constexpr uint32_t kDeltaInt = 1;
constexpr uint32_t kTransposeSplit = 4;
constexpr uint32_t kConvertSerialToStruct = 5;
constexpr uint32_t kConvertStructToSerial = 6;
constexpr uint32_t kConvertStructToNumLe = 7;
constexpr uint32_t kConvertNumToStructLe = 8;
constexpr uint32_t kConvertSerialToNumLe = 9;
constexpr uint32_t kConvertNumToSerialLe = 10;
constexpr uint32_t kFseDeprecated = 15;
constexpr uint32_t kHuffmanDeprecated = 16;
constexpr uint32_t kHuffmanFixedDeprecated = 17;
constexpr uint32_t kZstd = 22;
constexpr uint32_t kFieldLz = 24;
constexpr uint32_t kQuantizeOffsets = 25;
constexpr uint32_t kQuantizeLengths = 26;
constexpr uint32_t kBitpackSerial = 27;
constexpr uint32_t kBitpackInt = 28;
constexpr uint32_t kFlatpack = 29;
constexpr uint32_t kRangePack = 35;
constexpr uint32_t kTokenizeFixed = 36;
constexpr uint32_t kTokenizeNumeric = 37;
constexpr uint32_t kSplitN = 40;
constexpr uint32_t kConstantSerial = 44;
constexpr uint32_t kConstantFixed = 45;
constexpr uint32_t kSplitNStruct = 47;
constexpr uint32_t kSplitNNum = 48;
constexpr uint32_t kFseV2 = 49;
constexpr uint32_t kHuffmanV2 = 50;
constexpr uint32_t kFseNcount = 52;
} // namespace codec

} // namespace facebook::velox::openzl
