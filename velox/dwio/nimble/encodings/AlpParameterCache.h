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
#include <optional>
#include <span>
#include <string>
#include <vector>

#include <folly/CppAttributes.h>

namespace facebook::nimble {

/// Remembers the (exponent, factor) pairs that ALP parameter searches selected
/// while one stream is encoded, so that a search of the same input returns the
/// remembered pair instead of searching again.
///
/// Encoding one floating-point stream searches the same input several times.
/// For example, when RLE wins for a stream of 100 floats with 60 runs, the
/// writer searches the 60 run values to estimate RLE's size, again to select
/// the encoding of the run values, and again when ALP encodes them. A search's
/// result depends only on its sample values and on the estimated bits of one
/// exception, which together form the key, so a remembered pair is the pair
/// the search would select.
///
/// Holds the last kCapacity searches. Not thread-safe: one stream encode uses
/// it at a time.
///
/// Optionally also keeps the candidate pairs of the stream's last full search,
/// for later searches to compare instead of searching every pair, as the ALP
/// paper does across the vectors of a row group. A writer that keeps one cache
/// per stream across stripes then searches each stream fully about once every
/// 'maxCandidateReuses' searches. Unlike remembered searches, reused
/// candidates can select a different pair than a full search would.
class AlpParameterCache {
 public:
  /// An ALP (exponent, factor) pair.
  struct Parameters {
    uint8_t exponent{0};
    uint8_t factor{0};

    bool operator==(const Parameters& other) const = default;
  };

  /// The candidate pairs and selected pair's estimated bits per sampled
  /// value, with the source stream's row count and cost per exception.
  struct Candidates {
    std::vector<Parameters> pairs;
    double bitsPerValue{0};
    uint32_t rowCount{0};
    uint64_t exceptionBits{0};
  };

  /// Creates a cache that reuses the candidates of a full search up to
  /// 'maxCandidateReuses' times. 0 keeps no candidates.
  explicit AlpParameterCache(uint32_t maxCandidateReuses = 0);

  /// Returns the pair a search of 'sample', the bytes of its sample values,
  /// with 'exceptionBits' per exception selected, if remembered.
  std::optional<Parameters> find(
      std::span<const std::byte> sample,
      uint64_t exceptionBits) const;

  /// Remembers that a search of 'sample' with 'exceptionBits' selected
  /// 'parameters', replacing the oldest search when full.
  void add(
      std::span<const std::byte> sample,
      uint64_t exceptionBits,
      Parameters parameters);

  /// Forgets every search. Keeps the candidates.
  void clearSearches();

  /// Returns the candidates a search may compare instead of searching every
  /// pair, counting one reuse. Returns nullptr when there are none, or when
  /// they were reused 'maxCandidateReuses' times since they were set.
  /// The pointer is valid until the next setCandidates() or cache destruction.
  const Candidates* FOLLY_NULLABLE reuseCandidates();

  /// Returns the saved candidates, even if their reuse budget is exhausted.
  /// The pointer is valid until the next setCandidates() or cache destruction.
  const Candidates* FOLLY_NULLABLE candidates() const {
    return candidates_ ? &*candidates_ : nullptr;
  }

  /// Keeps the candidates of a full search, replacing earlier ones.
  /// Empty pairs clear the saved candidates.
  void setCandidates(Candidates candidates);

 private:
  // One remembered search.
  struct Search {
    // Estimated bits of one exception.
    uint64_t exceptionBits{0};
    // Bytes of the sample values.
    std::string sample;
    // Selected pair.
    Parameters parameters;
  };

  // Searches remembered. A stream encode searches a handful of distinct
  // inputs: the values, the dictionary alphabet and the run values, and those
  // of their children.
  static constexpr size_t kCapacity{8};

  // Reuses of one set of candidates before a full search replaces them.
  uint32_t maxCandidateReuses_;

  std::vector<Search> searches_;
  // Slot add() replaces next once 'searches_' is full.
  size_t nextSlot_{0};
  std::optional<Candidates> candidates_;
  // Times reuseCandidates() returned 'candidates_'.
  uint32_t numCandidateReuses_{0};
};

} // namespace facebook::nimble
