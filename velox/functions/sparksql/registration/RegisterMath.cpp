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
#include "velox/functions/Registerer.h"
#include "velox/functions/lib/RegistrationHelpers.h"
#include "velox/functions/prestosql/Arithmetic.h"
#include "velox/functions/prestosql/DecimalFunctions.h"
#include "velox/functions/sparksql/Arithmetic.h"
#include "velox/functions/sparksql/DecimalArithmetic.h"
#include "velox/functions/sparksql/DecimalCeil.h"
#include "velox/functions/sparksql/Factorial.h"
#include "velox/functions/sparksql/Rand.h"

namespace facebook::velox::functions::sparksql {

void registerMathFunctions(const std::string& prefix) {
  registerUnaryNumeric<sparksql::AbsFunction>({prefix + "abs"});
  registerFunction<
      DecimalAbsFunction,
      LongDecimal<P1, S1>,
      LongDecimal<P1, S1>>({prefix + "abs"});
  registerFunction<
      DecimalAbsFunction,
      ShortDecimal<P1, S1>,
      ShortDecimal<P1, S1>>({prefix + "abs"});
  registerFunction<AcosFunction, double, double>({prefix + "acos"});
  registerFunction<AsinFunction, double, double>({prefix + "asin"});
  registerFunction<AcoshFunction, double, double>({prefix + "acosh"});
  registerFunction<AsinhFunction, double, double>({prefix + "asinh"});
  registerFunction<AtanFunction, double, double>({prefix + "atan"});
  registerFunction<AtanhFunction, double, double>({prefix + "atanh"});
  registerFunction<SecFunction, double, double>({prefix + "sec"});
  registerFunction<CscFunction, double, double>({prefix + "csc"});
  registerFunction<SinFunction, double, double>({prefix + "sin"});
  registerFunction<SinhFunction, double, double>({prefix + "sinh"});
  registerFunction<CosFunction, double, double>({prefix + "cos"});
  registerFunction<CoshFunction, double, double>({prefix + "cosh"});
  registerFunction<CotFunction, double, double>({prefix + "cot"});
  registerFunction<TanFunction, double, double>({prefix + "tan"});
  registerFunction<TanhFunction, double, double>({prefix + "tanh"});
  registerFunction<DegreesFunction, double, double>({prefix + "degrees"});
  registerFunction<RadiansFunction, double, double>({prefix + "radians"});
  registerFunction<Atan2Function, double, double, double>({prefix + "atan2"});
  registerFunction<Log1pFunction, double, double>({prefix + "log1p"});
  registerFunction<ToBinaryStringFunction, Varchar, int64_t>({prefix + "bin"});
  registerFunction<ToHexBigintFunction, Varchar, int64_t>({prefix + "hex"});
  registerFunction<ToHexVarcharFunction, Varchar, Varchar>({prefix + "hex"});
  registerFunction<ToHexVarbinaryFunction, Varchar, Varbinary>(
      {prefix + "hex"});
  registerFunction<ExpFunction, double, double>({prefix + "exp"});
  registerFunction<Expm1Function, double, double>({prefix + "expm1"});
  registerBinaryNumeric<PmodFunction>({prefix + "pmod"});
  registerFunction<PowerFunction, double, double, double>(
      prefixedNames(prefix, {"power", "pow"}));
  registerFunction<RIntFunction, double, double>({prefix + "rint"});
  registerUnaryIntegral<IntegralRoundFunction>({prefix + "round"});
  registerUnaryFloatingPoint<RoundFunction>({prefix + "round"});
  registerFunction<IntegralRoundFunction, int8_t, int8_t, int32_t>(
      {prefix + "round"});
  registerFunction<IntegralRoundFunction, int16_t, int16_t, int32_t>(
      {prefix + "round"});
  registerFunction<IntegralRoundFunction, int32_t, int32_t, int32_t>(
      {prefix + "round"});
  registerFunction<IntegralRoundFunction, int64_t, int64_t, int32_t>(
      {prefix + "round"});
  registerFunction<RoundFunction, double, double, int32_t>({prefix + "round"});
  registerFunction<RoundFunction, float, float, int32_t>({prefix + "round"});
  registerFunction<UnHexFunction, Varbinary, Varchar>({prefix + "unhex"});
  // In Spark only long, double, and decimal have ceil/floor
  const auto ceilNames = prefixedNames(prefix, {"ceil", "ceiling"});
  registerFunction<sparksql::CeilFunction, int64_t, int64_t>(ceilNames);
  registerFunction<sparksql::CeilFunction, int64_t, double>(ceilNames);
  registerDecimalCeil(prefix);
  registerFunction<sparksql::FloorFunction, int64_t, int64_t>(
      {prefix + "floor"});
  registerFunction<sparksql::FloorFunction, int64_t, double>(
      {prefix + "floor"});
  registerDecimalFloor(prefix);
  registerFunction<HypotFunction, double, double, double>({prefix + "hypot"});
  registerFunction<sparksql::LnFunction, double, double>({prefix + "ln"});
  registerFunction<sparksql::Log2Function, double, double>({prefix + "log2"});
  registerFunction<sparksql::Log10Function, double, double>({prefix + "log10"});
  registerFunction<sparksql::LogarithmFunction, double, double, double>(
      {prefix + "log"});
  registerFunction<SqrtFunction, double, double>({prefix + "sqrt"});
  registerFunction<CbrtFunction, double, double>({prefix + "cbrt"});
  registerFunction<
      WidthBucketFunction,
      int64_t,
      double,
      double,
      double,
      int64_t>({prefix + "width_bucket"});
  const auto randNames = prefixedNames(prefix, {"rand", "random"});
  registerFunction<RandFunction, double>(randNames);
  registerFunction<RandFunction, double, Constant<int32_t>>(randNames);
  registerFunction<RandFunction, double, Constant<int64_t>>(randNames);
  registerFunction<RandnFunction, double>({prefix + "randn"});
  registerFunction<RandnFunction, double, Constant<int32_t>>(
      {prefix + "randn"});
  registerFunction<RandnFunction, double, Constant<int64_t>>(
      {prefix + "randn"});
  registerFunction<SignFunction, double, double>(
      prefixedNames(prefix, {"sign", "signum"}));

  // Operators.
  registerBinaryNumeric<PlusFunction>({prefix + "add"});
  registerBinaryNumeric<MinusFunction>({prefix + "subtract"});
  registerBinaryNumeric<MultiplyFunction>({prefix + "multiply"});
  registerFunction<DivideFunction, double, double, double>({prefix + "divide"});
  registerFunction<DivideFunction, double, int64_t, int64_t>(
      {prefix + "divide"});
  registerBinaryNumeric<RemainderFunction>(
      prefixedNames(prefix, {"remainder", "mod"}));
  registerBinaryIntegralWithTReturn<IntegralDivideFunction, int64_t>(
      {prefix + "div"});
  const auto unaryminusNames =
      prefixedNames(prefix, {"unaryminus", "negative"});
  registerUnaryNumeric<UnaryMinusFunction>(unaryminusNames);
  registerFunction<
      UnaryMinusFunction,
      LongDecimal<P1, S1>,
      LongDecimal<P1, S1>>(unaryminusNames);
  registerFunction<
      UnaryMinusFunction,
      ShortDecimal<P1, S1>,
      ShortDecimal<P1, S1>>(unaryminusNames);
  registerFunction<UnaryMinusFunction, IntervalDayTime, IntervalDayTime>(
      unaryminusNames);
  registerFunction<UnaryMinusFunction, IntervalYearMonth, IntervalYearMonth>(
      unaryminusNames);
  // Spark ANSI intervals always use exact arithmetic. Register both names to
  // support legacy plans and plans that route failOnError through checked_*.
  const auto addNames = prefixedNames(prefix, {"add", "checked_add"});
  registerFunction<
      CheckedAddFunction,
      IntervalDayTime,
      IntervalDayTime,
      IntervalDayTime>(addNames);
  registerFunction<
      CheckedAddFunction,
      IntervalYearMonth,
      IntervalYearMonth,
      IntervalYearMonth>(addNames);
  const auto subtractNames =
      prefixedNames(prefix, {"subtract", "checked_subtract"});
  registerFunction<
      CheckedSubtractFunction,
      IntervalDayTime,
      IntervalDayTime,
      IntervalDayTime>(subtractNames);
  registerFunction<
      CheckedSubtractFunction,
      IntervalYearMonth,
      IntervalYearMonth,
      IntervalYearMonth>(subtractNames);

  registerDecimalAdd(prefix);
  registerDecimalSubtract(prefix);
  registerDecimalMultiply(prefix);
  registerDecimalDivide(prefix);
  registerDecimalIntegralDivide(prefix);
  registerFunction<sparksql::IsNanFunction, bool, float>({prefix + "isnan"});
  registerFunction<sparksql::IsNanFunction, bool, double>({prefix + "isnan"});
  registerFunction<sparksql::NormalizeNaNAndZeroFunction, float, float>(
      {prefix + "normalize_nan_and_zero"});
  registerFunction<sparksql::NormalizeNaNAndZeroFunction, double, double>(
      {prefix + "normalize_nan_and_zero"});

  registerBinaryNumeric<CheckedAddFunction>({prefix + "checked_add"});
  registerBinaryNumeric<CheckedSubtractFunction>({prefix + "checked_subtract"});
  registerBinaryNumeric<CheckedMultiplyFunction>({prefix + "checked_multiply"});
  registerBinaryNumeric<CheckedDivideFunction>({prefix + "checked_divide"});
  registerBinaryNumeric<TryAddFunction>({prefix + "try_add"});
  registerBinaryNumeric<TrySubtractFunction>({prefix + "try_subtract"});
  registerBinaryNumeric<TryMultiplyFunction>({prefix + "try_multiply"});
  registerBinaryIntegralWithTReturn<CheckedIntegralDivideFunction, int64_t>(
      {prefix + "checked_div"});
  registerFunction<sparksql::FactorialFunction, int64_t, int32_t>(
      {prefix + "factorial"});
}

} // namespace facebook::velox::functions::sparksql
