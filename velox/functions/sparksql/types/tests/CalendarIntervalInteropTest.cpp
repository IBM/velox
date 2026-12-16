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
#include "velox/functions/sparksql/types/CalendarInterval.h"

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/expression/CastExpr.h"
#include "velox/expression/SpecialFormRegistry.h"
#include "velox/functions/prestosql/tests/CastBaseTest.h"
#include "velox/functions/sparksql/types/CalendarIntervalRegistration.h"

namespace facebook::velox {
namespace {

class CalendarIntervalInteropTest : public functions::test::CastBaseTest {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
    registerCalendarIntervalType();
    exec::registerFunctionCallToSpecialForm(
        "cast", std::make_unique<exec::CastCallToSpecialForm>());
  }
};

TEST_F(CalendarIntervalInteropTest, customCast) {
  auto values = makeFlatVector<int128_t>(
      {CalendarInterval(0, 0, 0).pack(),
       CalendarInterval(14, 5, 3'723'000'000).pack(),
       CalendarInterval(-14, 0, -1'500'000).pack()},
      CALENDAR_INTERVAL());
  core::ExecCtx execCtx(pool(), nullptr);
  exec::EvalCtx context(&execCtx);
  SelectivityVector rows(values->size());
  VectorPtr result;
  auto cast = getCustomTypeCastOperator("INTERVAL");
  ASSERT_NE(cast, nullptr);
  cast->castFrom(*values, context, rows, VARCHAR(), result);
  test::assertEqualVectors(
      makeFlatVector<std::string>({
          "0 seconds",
          "1 years 2 months 5 days 1 hours 2 minutes 3 seconds",
          "-1 years -2 months -1.5 seconds",
      }),
      result);
  VELOX_ASSERT_RUNTIME_THROW(
      cast->castFrom(*values, context, rows, BIGINT(), result),
      "Unsupported cast from INTERVAL to: BIGINT");
  VELOX_ASSERT_RUNTIME_THROW(
      cast->castTo(*result, context, rows, CALENDAR_INTERVAL(), result),
      "Unsupported cast to INTERVAL from: VARCHAR");
}

TEST_F(CalendarIntervalInteropTest, registeredCast) {
  auto values = makeFlatVector<int128_t>(
      {CalendarInterval(0, 0, 0).pack()}, CALENDAR_INTERVAL());
  VELOX_ASSERT_THROW(
      evaluateCast(CALENDAR_INTERVAL(), BIGINT(), makeRowVector({values})),
      "Cannot cast INTERVAL to BIGINT");
}

} // namespace
} // namespace facebook::velox
