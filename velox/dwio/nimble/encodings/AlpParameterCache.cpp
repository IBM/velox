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

#include "velox/dwio/nimble/encodings/AlpParameterCache.h"

#include <string_view>

namespace facebook::nimble {

namespace {

std::string_view asStringView(std::span<const std::byte> bytes) {
  return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
}

} // namespace

AlpParameterCache::AlpParameterCache(uint32_t maxCandidateReuses)
    : maxCandidateReuses_{maxCandidateReuses} {}

std::optional<AlpParameterCache::Parameters> AlpParameterCache::find(
    std::span<const std::byte> sample,
    uint64_t exceptionBits) const {
  const auto key = asStringView(sample);
  for (const auto& search : searches_) {
    if (search.exceptionBits == exceptionBits && search.sample == key) {
      return search.parameters;
    }
  }
  return std::nullopt;
}

void AlpParameterCache::add(
    std::span<const std::byte> sample,
    uint64_t exceptionBits,
    Parameters parameters) {
  Search search{
      .exceptionBits = exceptionBits,
      .sample = std::string{asStringView(sample)},
      .parameters = parameters,
  };
  if (searches_.size() < kCapacity) {
    searches_.push_back(std::move(search));
    return;
  }
  searches_[nextSlot_] = std::move(search);
  nextSlot_ = (nextSlot_ + 1) % kCapacity;
}

void AlpParameterCache::clearSearches() {
  searches_.clear();
  nextSlot_ = 0;
}

const AlpParameterCache::Candidates* FOLLY_NULLABLE
AlpParameterCache::reuseCandidates() {
  if (!candidates_.has_value() || numCandidateReuses_ >= maxCandidateReuses_) {
    return nullptr;
  }
  ++numCandidateReuses_;
  return &*candidates_;
}

void AlpParameterCache::setCandidates(Candidates candidates) {
  if (maxCandidateReuses_ == 0) {
    return;
  }
  if (candidates.pairs.empty()) {
    candidates_.reset();
  } else {
    candidates_ = std::move(candidates);
  }
  numCandidateReuses_ = 0;
}

} // namespace facebook::nimble
