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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>

#include <fmt/format.h>

#include "folly/algorithm/StableRadixSort.h"
#include "velox/common/base/SuccinctPrinter.h"

namespace facebook::velox::common {

/// Defines a disk region to read.
struct Region {
  uint64_t offset;
  uint64_t length;
  /// Optional label used by lower layers for cache warm up.
  std::string_view label;

  Region(uint64_t offset = 0, uint64_t length = 0, std::string_view label = {})
      : offset{offset}, length{length}, label{label} {}

  bool operator<(const Region& other) const {
    return offset < other.offset ||
        (offset == other.offset && length < other.length);
  }

  std::string toString() const {
    return fmt::format(
        "Region{{offset: {}, length: {}, label: {}}}",
        offset,
        succinctBytes(length),
        label);
  }
};

/// Sorts a contiguous range by the tuple returned by getKey, whose first
/// element is the unsigned file offset. Uses radix sort by offset for large
/// ranges, then orders the regions at each offset by the full key.
template <typename Iterator, typename GetKey>
void sortRegions(Iterator begin, Iterator end, GetKey getKey) {
  using Key = std::remove_cvref_t<decltype(getKey(*begin))>;
  static_assert(
      std::is_unsigned_v<std::tuple_element_t<0, Key>>,
      "The first key element must be the unsigned file offset");
  const auto compare = [&](const auto& lhs, const auto& rhs) {
    return getKey(lhs) < getKey(rhs);
  };

  // Use radix sort rather than comparison sort from this number of regions.
  constexpr size_t kMinRadixSortRegions{256};
  if (static_cast<size_t>(end - begin) < kMinRadixSortRegions) {
    std::sort(begin, end, compare);
    return;
  }

  const auto getOffset = [&](const auto& region) {
    return std::get<0>(getKey(region));
  };
  folly::stable_radix_sort(begin, end, getOffset);

  // Radix sort keeps the input order of the regions at one offset. Sort those
  // that are not already in key order.
  for (auto runBegin = begin; runBegin != end;) {
    const auto offset = getOffset(*runBegin);
    const auto runEnd =
        std::find_if(runBegin + 1, end, [&](const auto& region) {
          return getOffset(region) != offset;
        });
    if (!std::is_sorted(runBegin, runEnd, compare)) {
      std::sort(runBegin, runEnd, compare);
    }
    runBegin = runEnd;
  }
}

} // namespace facebook::velox::common
