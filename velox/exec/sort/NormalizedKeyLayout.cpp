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
#include "velox/exec/sort/NormalizedKeyLayout.h"

#include <algorithm>
#include <climits>
#include <limits>

#include "velox/common/base/BitUtil.h"
#include "velox/exec/sort/KeyNormalizer.h"
#include "velox/serializers/KeyEncoder.h"

namespace facebook::velox::exec {

namespace {

FOLLY_ALWAYS_INLINE int32_t alignmentPadding(int32_t size, int32_t alignment) {
  const auto extra = size % alignment;
  return extra == 0 ? 0 : alignment - extra;
}

NormalizedKeyLayout generatePackedLayout(
    const std::vector<TypePtr>& types,
    const std::vector<bool>& columnHasNulls,
    const std::vector<CompareFlags>& compareFlags,
    uint32_t maxNormalizedKeySize,
    uint32_t maxStringPrefixLength,
    const std::vector<std::optional<uint32_t>>& maxStringLengths) {
  const auto numKeys = static_cast<uint32_t>(types.size());
  // Packed mode tracks complete key counts in a uint8_t (and 1-byte footer when
  // present), so admit at most 255 keys and tie-break any remaining keys via
  // row comparison.
  const uint32_t maxEncodableKeys =
      std::min<uint32_t>(numKeys, std::numeric_limits<uint8_t>::max());
  const uint32_t maxAllowedBytes = bits::roundDown(
      maxNormalizedKeySize,
      static_cast<uint32_t>(NormalizedKeyLayout::kAlignment));

  // Reserve a 1-byte complete-keys footer iff any admitted key is a string
  // (escaping or unknown lengths can exceed maxBytes) or worst-case size
  // exceeds maxAllowedBytes.
  const auto needsCompleteKeysFooter = [&](bool anyString,
                                           uint64_t totalMaxBytes) {
    return anyString || totalMaxBytes > maxAllowedBytes;
  };

  uint32_t numNormalizedKeys{0};
  // 'maxBytes' sums the widest row to size the allocated slot; 'minBytes' sums
  // the narrowest row (1B for strings or nullable columns) to stop adding keys
  // that can never fit on any row.
  uint64_t maxBytes{0};
  uint64_t minBytes{0};
  bool hasString{false};

  for (uint32_t i{0}; i < maxEncodableKeys; ++i) {
    const auto& type = types[i];
    if (!serializer::KeyEncoder::canEncode(type, compareFlags[i])) {
      break;
    }
    const uint32_t nullByte = columnHasNulls[i] ? 1u : 0u;
    const bool isString = is_string_kind(type->kind());
    const uint64_t maxKeyBytes = nullByte +
        (isString ? static_cast<uint64_t>(
                        maxStringLengths[i].value_or(maxStringPrefixLength)) +
                 1u
                  : static_cast<uint64_t>(type->cppSizeInBytes()));
    const uint64_t minKeyBytes = (isString || columnHasNulls[i])
        ? 1u
        : static_cast<uint64_t>(type->cppSizeInBytes());
    const uint64_t footerBytes =
        needsCompleteKeysFooter(hasString || isString, maxBytes + maxKeyBytes)
        ? 1u
        : 0u;
    if (minBytes + minKeyBytes + footerBytes > maxAllowedBytes) {
      break;
    }
    hasString = hasString || isString;
    maxBytes += maxKeyBytes;
    minBytes += minKeyBytes;
    ++numNormalizedKeys;
  }

  const bool hasCompleteKeysFooter =
      needsCompleteKeysFooter(hasString, maxBytes);
  const uint32_t footerBytes = hasCompleteKeysFooter ? 1u : 0u;
  uint32_t normalizedKeySize{0};
  if (numNormalizedKeys > 0) {
    normalizedKeySize = bits::roundUp(
        static_cast<uint32_t>(
            std::min<uint64_t>(maxBytes + footerBytes, maxAllowedBytes)),
        static_cast<uint32_t>(NormalizedKeyLayout::kAlignment));
  }
  return NormalizedKeyLayout{
      .entrySize = normalizedKeySize + sizeof(char*),
      .normalizedBufferSize = normalizedKeySize,
      .numNormalizedKeys = numNormalizedKeys,
      .numKeys = numKeys,
      .compareFlags = compareFlags,
      .hasNormalizedKeys = numNormalizedKeys != 0,
      .hasNonNormalizedKey =
          hasCompleteKeysFooter || (numNormalizedKeys < numKeys),
      .firstTieBreakKey = hasCompleteKeysFooter ? 0u : numNormalizedKeys,
      .normalizedKeyHasNullByte = std::vector<bool>(
          columnHasNulls.begin(),
          columnHasNulls.begin() +
              static_cast<std::ptrdiff_t>(numNormalizedKeys)),
      .keyOffsets = {},
      .encodeSizes = {},
      .numPaddingBytes = 0,
      .packed = true,
      .hasCompleteKeysFooter = hasCompleteKeysFooter,
  };
}

} // namespace

// static.
NormalizedKeyLayout NormalizedKeyLayout::generate(
    const std::vector<TypePtr>& types,
    const std::vector<bool>& columnHasNulls,
    const std::vector<CompareFlags>& compareFlags,
    uint32_t maxNormalizedKeySize,
    uint32_t maxStringPrefixLength,
    const std::vector<std::optional<uint32_t>>& maxStringLengths,
    bool packed) {
  if (packed) {
    return generatePackedLayout(
        types,
        columnHasNulls,
        compareFlags,
        maxNormalizedKeySize,
        maxStringPrefixLength,
        maxStringLengths);
  }
  const uint32_t numKeys = types.size();
  std::vector<bool> normalizedKeyHasNullByte;
  normalizedKeyHasNullByte.reserve(numKeys);
  std::vector<uint32_t> keyOffsets;
  keyOffsets.reserve(numKeys);
  std::vector<uint32_t> encodeSizes;
  encodeSizes.reserve(numKeys);

  // Calculate key offsets and sizes, and stop the loop if a key that
  // cannot be normalized is encountered or only partial data of a key is
  // normalized.
  uint32_t normalizedKeySize{0};
  uint32_t numNormalizedKeys{0};

  bool lastPrefixKeyPartial{false};
  for (auto i = 0; i < numKeys; ++i) {
    const std::optional<uint32_t> encodedSize = KeyNormalizer::encodedSize(
        types[i]->kind(),
        maxStringLengths[i].has_value()
            ? std::min(maxStringLengths[i].value(), maxStringPrefixLength)
            : maxStringPrefixLength,
        columnHasNulls[i]);
    if (!encodedSize.has_value() ||
        normalizedKeySize + encodedSize.value() > maxNormalizedKeySize) {
      break;
    }
    keyOffsets.push_back(normalizedKeySize);
    encodeSizes.push_back(encodedSize.value());
    normalizedKeyHasNullByte.push_back(columnHasNulls[i]);
    normalizedKeySize += encodedSize.value();
    ++numNormalizedKeys;
    if ((types[i]->kind() == TypeKind::VARCHAR ||
         types[i]->kind() == TypeKind::VARBINARY) &&
        (!maxStringLengths[i].has_value() ||
         maxStringPrefixLength < maxStringLengths[i].value())) {
      lastPrefixKeyPartial = true;
      break;
    }
  }

  const auto numPaddingBytes = alignmentPadding(normalizedKeySize, kAlignment);
  normalizedKeySize += numPaddingBytes;

  return NormalizedKeyLayout{
      .entrySize = normalizedKeySize + sizeof(char*),
      .normalizedBufferSize = normalizedKeySize,
      .numNormalizedKeys = numNormalizedKeys,
      .numKeys = numKeys,
      .compareFlags = compareFlags,
      .hasNormalizedKeys = numNormalizedKeys != 0,
      .hasNonNormalizedKey = numNormalizedKeys < numKeys,
      .firstTieBreakKey =
          lastPrefixKeyPartial ? numNormalizedKeys - 1 : numNormalizedKeys,
      .normalizedKeyHasNullByte = std::move(normalizedKeyHasNullByte),
      .keyOffsets = std::move(keyOffsets),
      .encodeSizes = std::move(encodeSizes),
      .numPaddingBytes = numPaddingBytes,
      .packed = false,
      .hasCompleteKeysFooter = false,
  };
}

// static.
void NormalizedKeyLayout::optimizeSortKeysOrder(
    const RowTypePtr& rowType,
    std::vector<IdentityProjection>& keyColumnProjections) {
  std::vector<std::optional<uint32_t>> encodedKeySizes(
      rowType->size(), std::nullopt);
  for (const auto& projection : keyColumnProjections) {
    // Set maxStringPrefixLength to UINT_MAX - 1 to ensure VARCHAR columns are
    // placed after all other supported types and before un-supported types.
    encodedKeySizes[projection.inputChannel] = KeyNormalizer::encodedSize(
        rowType->childAt(projection.inputChannel)->kind(), UINT_MAX - 1, true);
  }

  std::sort(
      keyColumnProjections.begin(),
      keyColumnProjections.end(),
      [&](const IdentityProjection& lhs, const IdentityProjection& rhs) {
        const auto& lhsEncodedSize = encodedKeySizes[lhs.inputChannel];
        const auto& rhsEncodedSize = encodedKeySizes[rhs.inputChannel];
        if (lhsEncodedSize.has_value() && !rhsEncodedSize.has_value()) {
          return true;
        }
        if (!lhsEncodedSize.has_value() && rhsEncodedSize.has_value()) {
          return false;
        }
        if (lhsEncodedSize.has_value() && rhsEncodedSize.has_value()) {
          if (lhsEncodedSize.value() < rhsEncodedSize.value()) {
            return true;
          }
          if (lhsEncodedSize.value() > rhsEncodedSize.value()) {
            return false;
          }
        }
        // Tie breaks with the original key column order.
        return lhs.outputChannel < rhs.outputChannel;
      });
}

} // namespace facebook::velox::exec
