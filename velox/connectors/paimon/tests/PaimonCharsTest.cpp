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
#include "velox/connectors/paimon/PaimonChars.h"

#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::connector::paimon {
namespace {

// "\u00e9\u6f22\u5b57" in UTF-8: 3 characters in 8 bytes.
const std::string kUnicode{"\xc3\xa9\xe6\xbc\xa2\xe5\xad\x97"};

class PaimonCharsTest : public testing::Test, public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }
};

TEST_F(PaimonCharsTest, noPadding) {
  // Values of 4 characters or more need no padding, so the vector comes back
  // as is.
  const VectorPtr full =
      makeNullableFlatVector<std::string>({"abcd", "abcde", std::nullopt});
  EXPECT_EQ(padPaimonChars(full, 4, pool()), full);
}

TEST_F(PaimonCharsTest, padding) {
  // Shorter values get spaces up to 4 characters, counted as code points.
  // Nulls stay null.
  const auto values = makeNullableFlatVector<std::string>(
      {"", "ab", kUnicode, "abcde", std::nullopt});
  test::assertEqualVectors(
      makeNullableFlatVector<std::string>(
          {"    ", "ab  ", kUnicode + " ", "abcde", std::nullopt}),
      padPaimonChars(values, 4, pool()));
}

TEST_F(PaimonCharsTest, encodedVectors) {
  const auto dictionary = wrapInDictionary(
      makeIndices({1, 0}), makeFlatVector<std::string>({"x", "abcd"}));
  test::assertEqualVectors(
      makeFlatVector<std::string>({"abcd", "x   "}),
      padPaimonChars(dictionary, 4, pool()));

  const auto constant = makeConstant<std::string>("ab", 3);
  test::assertEqualVectors(
      makeFlatVector<std::string>({"ab  ", "ab  ", "ab  "}),
      padPaimonChars(constant, 4, pool()));
}

TEST_F(PaimonCharsTest, invalidArguments) {
  const auto values = makeFlatVector<std::string>({"a"});
  VELOX_ASSERT_THROW(
      padPaimonChars(values, 0, pool()),
      "(0 vs. 0) Length of a Paimon CHAR must be positive");
  VELOX_ASSERT_THROW(
      padPaimonChars(makeFlatVector<int64_t>({1}), 4, pool()),
      "(BIGINT vs. VARCHAR) Paimon CHAR values must be VARCHAR");
}

} // namespace
} // namespace facebook::velox::connector::paimon
