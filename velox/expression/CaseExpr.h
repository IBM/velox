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

#include "velox/expression/CaseExprBase.h"
#include "velox/expression/FunctionCallToSpecialForm.h"
#include "velox/expression/VectorFunction.h"

namespace facebook::velox::exec {

/// Simple CASE expression.
///
///   CASE subject
///     WHEN val  THEN result
///     [WHEN val THEN result ...]
///     [ELSE result]
///   END
///
/// Inputs layout:
///   inputs_[0]         = subject expression
///   inputs_[2*i + 1]   = WHEN value for case i  (i = 0..numCases_-1)
///   inputs_[2*i + 2]   = THEN result for case i
///   inputs_.back()     = ELSE result (present only when hasElseClause_)
///
/// Lowering simple CASE to SwitchExpr would evaluate a non-deterministic
/// subject such as rand() once per WHEN. CaseExpr evaluates the subject once
/// per row and compares the cached value with each WHEN using vector equality.
/// As in NULLIF, an indeterminate comparison does not match.
class CaseExpr : public CaseExprBase {
 public:
  CaseExpr(
      TypePtr type,
      const std::vector<ExprPtr>& inputs,
      bool inputsSupportFlatNoNullsFastPath);

  /// Generates standard SQL CASE syntax so that the round-trip in testToSql
  /// produces an identical expression tree.  The base Expr::toSql() would emit
  /// "case"(...) which DuckDB cannot re-parse as a CASE expression.
  std::string toSql(
      std::vector<VectorPtr>* complexConstants = nullptr) const override;

 private:
  void evalCondition(
      size_t index,
      const SelectivityVector& rows,
      const VectorPtr& subject,
      EvalCtx& context,
      VectorPtr& result) override;
};

class CaseCallToSpecialForm : public FunctionCallToSpecialForm {
 public:
  /// Returns the type of the first THEN clause. Throws if:
  ///   - fewer than 3 arguments are provided,
  ///   - a WHEN value has a different type from the subject, or
  ///   - THEN (and optional ELSE) clause types are inconsistent.
  TypePtr resolveType(const std::vector<TypePtr>& argTypes) override;

  /// Like resolveType but also fills in type coercions for the subject and WHEN
  /// values when their types differ.  The subject and all WHEN values are
  /// coerced to their least-common super-type. THEN/ELSE coercions follow
  /// the same widening logic as SwitchCallToSpecialForm.
  TypePtr resolveTypeWithCoercions(
      const std::vector<TypePtr>& argTypes,
      std::vector<TypePtr>& coercions,
      const TypeCoercer& coercer) override;

  ExprPtr constructSpecialForm(
      const TypePtr& type,
      std::vector<ExprPtr>&& compiledChildren,
      bool trackCpuUsage,
      const core::QueryConfig& config) override;

  VectorFunctionMetadata metadata() const override {
    return VectorFunctionMetadataBuilder().defaultNullBehavior(false).build();
  }

  /// Returns (T,T,R) -> R for a comparable subject and one WHEN/THEN pair.
  /// This is partial because signatures cannot repeat WHEN/THEN pairs.
  SpecialFormSignatures signatures() const override;
};

} // namespace facebook::velox::exec
