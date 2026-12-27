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

#include <gtest/gtest.h>

#include <array>
#include <vector>

namespace facebook::nimble {
namespace {

std::span<const std::byte> bytesOf(const std::array<float, 3>& values) {
  return std::as_bytes(std::span{values});
}

TEST(AlpParameterCacheTest, findsWhatWasAdded) {
  AlpParameterCache cache;
  const std::array<float, 3> sample{0.5f, 1.25f, 2.75f};
  const AlpParameterCache::Parameters parameters{.exponent = 2, .factor = 0};

  EXPECT_FALSE(cache.find(bytesOf(sample), /*exceptionBits=*/40).has_value());
  cache.add(bytesOf(sample), /*exceptionBits=*/40, parameters);
  EXPECT_EQ(cache.find(bytesOf(sample), /*exceptionBits=*/40), parameters);
}

TEST(AlpParameterCacheTest, keyIncludesSampleAndExceptionBits) {
  AlpParameterCache cache;
  const std::array<float, 3> sample{0.5f, 1.25f, 2.75f};
  cache.add(bytesOf(sample), /*exceptionBits=*/40, {.exponent = 2});

  const std::array<float, 3> otherSample{0.5f, 1.25f, 2.5f};
  EXPECT_FALSE(cache.find(bytesOf(otherSample), /*exceptionBits=*/40));
  EXPECT_FALSE(cache.find(bytesOf(sample), /*exceptionBits=*/48));
}

TEST(AlpParameterCacheTest, replacesOldestWhenFull) {
  AlpParameterCache cache;
  // Adds one more search than the cache holds.
  for (int i = 0; i <= 8; ++i) {
    const std::array<float, 3> sample{static_cast<float>(i), 0.0f, 0.0f};
    cache.add(bytesOf(sample), /*exceptionBits=*/40, {.exponent = 1});
  }

  const std::array<float, 3> oldest{0.0f, 0.0f, 0.0f};
  const std::array<float, 3> newest{8.0f, 0.0f, 0.0f};
  EXPECT_FALSE(cache.find(bytesOf(oldest), /*exceptionBits=*/40));
  EXPECT_TRUE(cache.find(bytesOf(newest), /*exceptionBits=*/40));
}

TEST(AlpParameterCacheTest, clearSearchesForgetsSearchesButNotCandidates) {
  AlpParameterCache cache{/*maxCandidateReuses=*/2};
  const std::array<float, 3> sample{0.5f, 1.25f, 2.75f};
  cache.add(bytesOf(sample), /*exceptionBits=*/40, {.exponent = 2});
  cache.setCandidates({.pairs = {{.exponent = 2}}, .bitsPerValue = 7});

  ASSERT_NE(cache.reuseCandidates(), nullptr);
  cache.clearSearches();
  EXPECT_FALSE(cache.find(bytesOf(sample), /*exceptionBits=*/40));
  EXPECT_NE(cache.reuseCandidates(), nullptr);
  EXPECT_EQ(cache.reuseCandidates(), nullptr);
}

TEST(AlpParameterCacheTest, reusesCandidatesUpToTheLimit) {
  AlpParameterCache cache{/*maxCandidateReuses=*/2};
  EXPECT_EQ(cache.reuseCandidates(), nullptr);

  const std::vector<AlpParameterCache::Parameters> pairs{
      {.exponent = 2}, {.exponent = 3, .factor = 1}};
  cache.setCandidates({.pairs = pairs, .bitsPerValue = 7});
  for (int i = 0; i < 2; ++i) {
    const auto* candidates = cache.reuseCandidates();
    ASSERT_NE(candidates, nullptr);
    EXPECT_EQ(candidates->pairs, pairs);
    EXPECT_DOUBLE_EQ(candidates->bitsPerValue, 7);
  }
  EXPECT_EQ(cache.reuseCandidates(), nullptr);
}

TEST(AlpParameterCacheTest, replacesCandidatesBeforeTheLimit) {
  AlpParameterCache cache{/*maxCandidateReuses=*/2};
  cache.setCandidates({.pairs = {{.exponent = 2}}, .bitsPerValue = 7});
  ASSERT_NE(cache.reuseCandidates(), nullptr);

  const std::vector<AlpParameterCache::Parameters> newPairs{
      {.exponent = 4, .factor = 1}};
  cache.setCandidates({.pairs = newPairs, .bitsPerValue = 8.5});
  for (int i = 0; i < 2; ++i) {
    const auto* candidates = cache.reuseCandidates();
    ASSERT_NE(candidates, nullptr);
    EXPECT_EQ(candidates->pairs, newPairs);
    EXPECT_DOUBLE_EQ(candidates->bitsPerValue, 8.5);
  }
  EXPECT_EQ(cache.reuseCandidates(), nullptr);
}

TEST(AlpParameterCacheTest, emptyPairsClearCandidates) {
  AlpParameterCache cache{/*maxCandidateReuses=*/2};
  cache.setCandidates({.pairs = {{.exponent = 2}}, .bitsPerValue = 7});
  ASSERT_NE(cache.reuseCandidates(), nullptr);
  cache.setCandidates({});
  EXPECT_EQ(cache.reuseCandidates(), nullptr);
}

TEST(AlpParameterCacheTest, keepsNoCandidatesWithoutReuses) {
  AlpParameterCache cache;
  cache.setCandidates({.pairs = {{.exponent = 2}}, .bitsPerValue = 7});
  EXPECT_EQ(cache.reuseCandidates(), nullptr);
}

} // namespace
} // namespace facebook::nimble
