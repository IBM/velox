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

#include <type_traits>

#include "velox/common/memory/Memory.h"
#include "velox/exec/sort/NormalizedKeyLayout.h"

namespace facebook::velox::exec {

/// A contiguous array of entries laid out by a NormalizedKeyLayout, one entry
/// per row: the normalized keys of the row, then the row pointer.
class NormalizedKeyBuffer {
 public:
  /// Allocates entries for 'numRows' rows from 'pool'. Allocates nothing for
  /// no rows. 'layout' must outlive the buffer.
  NormalizedKeyBuffer(
      const NormalizedKeyLayout& layout,
      size_t numRows,
      memory::MemoryPool* pool);

  /// Returns the number of bytes the constructor allocates for 'numRows' rows.
  static uint64_t requiredBytes(
      const NormalizedKeyLayout& layout,
      size_t numRows);

  /// Returns the first entry.
  char* begin() const {
    return entries_;
  }

  /// Returns the end of the last entry.
  char* end() const {
    return entries_ + numRows_ * layout_.entrySize;
  }

  /// Returns entry 'index'.
  char* entryAt(size_t index) const {
    return entries_ + index * layout_.entrySize;
  }

  /// Returns the row pointer stored in 'entry'.
  FOLLY_ALWAYS_INLINE char* rowAt(const char* entry) const {
    return *reinterpret_cast<char* const*>(
        entry + layout_.normalizedBufferSize);
  }

  /// Compares the normalized keys of two entries word by word as unsigned
  /// integers. Returns a negative number, 0 or a positive number if 'left' is
  /// less than, equal to or greater than 'right'.
  FOLLY_ALWAYS_INLINE int compareKeys(const char* left, const char* right)
      const {
    const auto* leftWord = reinterpret_cast<const uint64_t*>(left);
    const auto* rightWord = reinterpret_cast<const uint64_t*>(right);
    uint32_t bytes = layout_.normalizedBufferSize;
    while (bytes != 0) {
      if (*leftWord == *rightWord) {
        ++leftWord;
        ++rightWord;
        bytes -= NormalizedKeyLayout::kAlignment;
        continue;
      }
      if (*leftWord > *rightWord) {
        return 1;
      } else {
        return -1;
      }
    }
    return 0;
  }

  /// Same as compareKeys() for entries of 'kEntrySize' bytes, with the number
  /// of words known at compile time. 'kEntrySize' 0 is compareKeys().
  template <uint32_t kEntrySize>
  FOLLY_ALWAYS_INLINE int compareKeys(const char* left, const char* right)
      const {
    if constexpr (kEntrySize == 0) {
      return compareKeys(left, right);
    } else {
      constexpr uint32_t kNumWords =
          (kEntrySize - sizeof(char*)) / NormalizedKeyLayout::kAlignment;
      VELOX_DCHECK_EQ(
          layout_.normalizedBufferSize,
          kNumWords * NormalizedKeyLayout::kAlignment);
      const auto* leftWord = reinterpret_cast<const uint64_t*>(left);
      const auto* rightWord = reinterpret_cast<const uint64_t*>(right);
      for (uint32_t i = 0; i < kNumWords; ++i) {
        if (leftWord[i] != rightWord[i]) {
          return leftWord[i] > rightWord[i] ? 1 : -1;
        }
      }
      return 0;
    }
  }

 private:
  const NormalizedKeyLayout& layout_;
  const size_t numRows_;
  memory::ContiguousAllocation allocation_;
  char* entries_{nullptr};
};

/// Returns true if entries of 'entrySize' bytes sort with the size known at
/// compile time: entries of 16 to 64 bytes, 1 to 7 words of keys.
constexpr bool hasCompileTimeEntrySize(uint64_t entrySize) {
  return entrySize >= 16 && entrySize <= 64 &&
      entrySize % NormalizedKeyLayout::kAlignment == 0;
}

/// Calls 'func' with std::integral_constant<uint32_t, N>, where N is
/// 'entrySize' if hasCompileTimeEntrySize(entrySize), or 0 for the run-time
/// size.
template <typename Func>
FOLLY_ALWAYS_INLINE decltype(auto) withEntrySize(
    uint64_t entrySize,
    Func&& func) {
  if (!hasCompileTimeEntrySize(entrySize)) {
    return func(std::integral_constant<uint32_t, 0>{});
  }
  switch (entrySize) {
#define VELOX_ENTRY_SIZE_CASE(size) \
  case size:                        \
    return func(std::integral_constant<uint32_t, size>{});
    VELOX_ENTRY_SIZE_CASE(16)
    VELOX_ENTRY_SIZE_CASE(24)
    VELOX_ENTRY_SIZE_CASE(32)
    VELOX_ENTRY_SIZE_CASE(40)
    VELOX_ENTRY_SIZE_CASE(48)
    VELOX_ENTRY_SIZE_CASE(56)
    VELOX_ENTRY_SIZE_CASE(64)
#undef VELOX_ENTRY_SIZE_CASE
    default:
      VELOX_UNREACHABLE();
  }
}

} // namespace facebook::velox::exec
