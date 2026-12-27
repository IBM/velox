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
#include <optional>
#include <vector>

#include "velox/common/base/CompareFlags.h"
#include "velox/common/base/IdentityProjection.h"
#include "velox/type/Type.h"

namespace facebook::velox::exec {

/// The layout of an entry of normalized keys. Each entry holds:
/// 1. The normalized keys, padded to a multiple of kAlignment bytes: either at
///    fixed per-key offsets ('packed' = false) or encoded back-to-back per row
///    via KeyEncoder with an optional 1-byte complete-keys footer ('packed' =
///    true).
/// 2. A pointer to the row of the container the keys come from.
///
/// Leading keys are normalized in order, stopping at the first key that cannot
/// be normalized or does not fit. A string key may be normalized only up to a
/// prefix of its values.
struct NormalizedKeyLayout {
  /// Normalized keys are padded to a multiple of this many bytes, so they
  /// compare word by word.
  static constexpr int32_t kAlignment = 8;

  /// Number of bytes of an entry: the normalized keys, padding included, and
  /// the row pointer.
  uint64_t entrySize{0};

  /// Number of bytes of the normalized keys of an entry, padding included.
  uint32_t normalizedBufferSize{0};

  uint32_t numNormalizedKeys{0};

  /// Number of sort keys, normalized or not.
  uint32_t numKeys{0};

  /// CompareFlags of all sort keys.
  std::vector<CompareFlags> compareFlags;

  /// Whether at least one key is normalized. Same as 'numNormalizedKeys != 0'.
  bool hasNormalizedKeys{false};

  /// Whether entries that tie on normalized keys may still differ on
  /// unnormalized or truncated keys (always true when 'hasCompleteKeysFooter'
  /// is true).
  bool hasNonNormalizedKey{false};

  /// When 'hasCompleteKeysFooter' is false, the first key to compare in the
  /// container when normalized keys tie: 'numNormalizedKeys - 1' if the last
  /// normalized key holds only a fixed string prefix, 'numNormalizedKeys'
  /// otherwise. When 'hasCompleteKeysFooter' is true, set to 0 and callers use
  /// per-entry 'completeKeysAt(entry)' instead.
  uint32_t firstTieBreakKey{0};

  /// Whether each normalized key has a byte for null.
  std::vector<bool> normalizedKeyHasNullByte;

  /// Fixed-layout mode only (empty when 'packed' is true): byte offset of each
  /// normalized key in an entry.
  std::vector<uint32_t> keyOffsets;

  /// Fixed-layout mode only (empty when 'packed' is true): byte width of each
  /// normalized key.
  std::vector<uint32_t> encodeSizes;

  /// Fixed-layout mode only (0 when 'packed' is true): number of trailing
  /// bytes that pad the normalized keys to a multiple of kAlignment.
  int32_t numPaddingBytes{0};

  /// True when keys are packed back-to-back per row via KeyEncoder instead of
  /// placed at fixed per-key offsets ('keyOffsets' and 'encodeSizes' are
  /// empty, and 'numPaddingBytes' is 0).
  bool packed{false};

  /// True when a packed entry reserves the last byte of 'normalizedBufferSize'
  /// to store the count of complete keys encoded on that row.
  bool hasCompleteKeysFooter{false};

  /// Returns the number of payload bytes available for encoded keys in a
  /// packed entry (excluding the complete-keys count byte when
  /// 'hasCompleteKeysFooter' is true).
  uint32_t packedPayloadSize() const {
    VELOX_DCHECK(packed);
    return normalizedBufferSize - (hasCompleteKeysFooter ? 1u : 0u);
  }

  /// Returns the complete-keys count stored in the last byte of a word-swapped
  /// packed entry. Caller must ensure 'hasCompleteKeysFooter' is true.
  ///
  /// Packed entry layout (N = normalizedBufferSize, kAlignment = 8):
  ///   Before bswap64 (logical bytes; ck = 1-byte completeKeys):
  ///     | payload [0..N-9] | payload [N-8..N-2] | ck [N-1] | row* [N..N+7] |
  ///                        |<--- last 8B uint64_t word --->|
  ///                        ^-- entry + N - kAlignment
  ///
  ///   After bswap64 of each 8B uint64_t word:
  ///     lastWord = *(const uint64_t*)(entry + N - kAlignment)
  ///     bits 63..8: payload [N-8..N-2] | bits 7..0: ck [N-1]
  ///     => (lastWord & 0xFFu) returns completeKeys.
  uint32_t completeKeysAt(const char* entry) const {
    VELOX_DCHECK(packed, "Layout is not packed");
    VELOX_DCHECK(
        hasCompleteKeysFooter, "Packed layout has no complete-keys footer");
    VELOX_DCHECK_GE(normalizedBufferSize, static_cast<uint32_t>(kAlignment));
    return static_cast<uint32_t>(
        *reinterpret_cast<const uint64_t*>(
            entry + normalizedBufferSize - kAlignment) &
        0xFFu);
  }

  /// Builds the normalized-key entry layout for 'types' and 'compareFlags' up
  /// to 'maxNormalizedKeySize' bytes. When 'packed' is false (default), assigns
  /// fixed per-key slots and caps each string slot to
  /// min(maxStringPrefixLength, maxStringLengths[i]). When 'packed' is true,
  /// packs keys back-to-back via KeyEncoder without per-key slots, sizing
  /// strings from 'maxStringLengths[i]' when known (up to
  /// 'maxNormalizedKeySize') and falling back to 'maxStringPrefixLength' only
  /// when 'maxStringLengths[i]' is std::nullopt.
  static NormalizedKeyLayout generate(
      const std::vector<TypePtr>& types,
      const std::vector<bool>& columnHasNulls,
      const std::vector<CompareFlags>& compareFlags,
      uint32_t maxNormalizedKeySize,
      uint32_t maxStringPrefixLength,
      const std::vector<std::optional<uint32_t>>& maxStringLengths,
      bool packed = false);

  /// Optimizes the order of sort key columns to maximize the number of
  /// normalized keys. This only applies to uses that do not need a total
  /// order, such as the spill sort of hash aggregation.
  /// 'keyColumnProjections' maps the original key column order to the
  /// channels of 'rowType'. Reorders 'keyColumnProjections' by the encoded
  /// size of each key column type, smaller first.
  static void optimizeSortKeysOrder(
      const RowTypePtr& rowType,
      std::vector<IdentityProjection>& keyColumnProjections);
};

} // namespace facebook::velox::exec
