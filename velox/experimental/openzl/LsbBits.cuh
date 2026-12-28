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

// Device reads of LSB-first bit fields and of little-endian integers of a
// runtime width, for the decoders of bitpack, quantize, delta, and tokenize.

#include <cstdint>

namespace facebook::velox::openzl {

/**
 * The @p nbBits (at most 64) bits at bit @p bitOffset of the LSB-first bit
 * stream [src, src + srcBytes): bit i is bit (i % 8) of byte i / 8. Bits
 * past the end read as zero.
 */
__device__ inline uint64_t readLsbBits(
    const uint8_t* src,
    uint64_t srcBytes,
    uint64_t bitOffset,
    uint32_t nbBits) {
  if (nbBits == 0) {
    return 0;
  }
  const uint64_t first = bitOffset >> 3;
  const uint32_t shift = static_cast<uint32_t>(bitOffset & 7);
  const uint32_t bytes = (shift + nbBits + 7) >> 3; // at most 9
  unsigned __int128 window = 0;
  for (uint32_t k = 0; k < bytes; ++k) {
    const uint64_t at = first + k;
    const uint8_t byte = at < srcBytes ? src[at] : 0;
    window |= static_cast<unsigned __int128>(byte) << (8 * k);
  }
  const uint64_t value = static_cast<uint64_t>(window >> shift);
  return nbBits == 64 ? value : value & ((uint64_t{1} << nbBits) - 1);
}

/// The little-endian integer of @p width (1, 2, 4, or 8) bytes at @p p.
__device__ inline uint64_t loadIntLE(const uint8_t* p, uint32_t width) {
  uint64_t value = 0;
  for (uint32_t b = 0; b < width; ++b) {
    value |= static_cast<uint64_t>(p[b]) << (8 * b);
  }
  return value;
}

/// Stores the low @p width bytes of @p value at @p p, little-endian.
__device__ inline void storeIntLE(uint8_t* p, uint32_t width, uint64_t value) {
  for (uint32_t b = 0; b < width; ++b) {
    p[b] = static_cast<uint8_t>(value >> (8 * b));
  }
}

} // namespace facebook::velox::openzl
