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
#include "velox/functions/prestosql/tests/utils/FunctionBaseTest.h"

namespace facebook::velox::functions::test {
namespace {

class QueryConfigSetterTest : public FunctionBaseTest {};

// Each setter keeps the properties set before it.
TEST_F(QueryConfigSetterTest, keepsOtherProperties) {
  setTimezone("America/Los_Angeles");
  setLegacyCast(true);
  setCastMatchStructByName(true);
  setCastStringToFloatingPointLenientInfNan(true);

  const auto& config = queryCtx_->queryConfig();
  EXPECT_EQ(config.sessionTimezone(), "America/Los_Angeles");
  EXPECT_TRUE(config.adjustTimestampToTimezone());
  EXPECT_TRUE(config.isLegacyCast());
  EXPECT_TRUE(config.isMatchStructByName());
  EXPECT_TRUE(config.isCastStringToFloatingPointLenientInfNan());

  setSessionStartTimeAndTimeZone(1'000, "UTC");
  EXPECT_EQ(config.sessionStartTimeMs(), 1'000);
  EXPECT_EQ(config.sessionTimezone(), "UTC");
  EXPECT_TRUE(config.isLegacyCast());
}

} // namespace
} // namespace facebook::velox::functions::test
