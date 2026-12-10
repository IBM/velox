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

#include "velox/expression/fuzzer/SpecialFormSignatureGenerator.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/functions/prestosql/registration/RegistrationFunctions.h"

namespace facebook::velox::fuzzer::test {
namespace {

class SpecialFormSignatureGeneratorTest : public testing::Test {
 protected:
  static void SetUpTestCase() {
    functions::prestosql::registerAllScalarFunctions();
  }
};

TEST_F(SpecialFormSignatureGeneratorTest, appendsFormsWithSignatures) {
  SpecialFormSignatureGenerator generator;
  FunctionSignatureMap signatureMap;
  generator.appendSpecialForms(
      signatureMap, "at_timezone,cast,and,try_cast,no_such_form");

  // 'cast' reports no signatures and falls back to the generator's own.
  // 'try_cast' reports none either and is skipped, as is the unregistered
  // 'no_such_form'.
  EXPECT_THAT(
      signatureMap,
      testing::UnorderedElementsAre(
          testing::Key("at_timezone"),
          testing::Key("cast"),
          testing::Key("and")));
}

} // namespace
} // namespace facebook::velox::fuzzer::test
