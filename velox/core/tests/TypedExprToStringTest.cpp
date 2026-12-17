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

#include "velox/core/Expressions.h"

#include <gtest/gtest.h>

namespace facebook::velox::core {
namespace {

FieldAccessTypedExprPtr field(const std::string& name) {
  return std::make_shared<FieldAccessTypedExpr>(BIGINT(), name);
}

FieldAccessTypedExprPtr arrayField(const std::string& name) {
  return std::make_shared<FieldAccessTypedExpr>(ARRAY(BIGINT()), name);
}

CallTypedExprPtr call(std::vector<TypedExprPtr> inputs) {
  return std::make_shared<CallTypedExpr>(
      BIGINT(), std::move(inputs), "multiply");
}

CallTypedExprPtr cardinality(TypedExprPtr array) {
  return std::make_shared<CallTypedExpr>(
      BIGINT(), "cardinality", std::move(array));
}

LambdaTypedExprPtr lambda(TypedExprPtr body) {
  return std::make_shared<LambdaTypedExpr>(ROW("x", BIGINT()), std::move(body));
}

CallTypedExprPtr transform(TypedExprPtr array, TypedExprPtr function) {
  return std::make_shared<CallTypedExpr>(
      ARRAY(BIGINT()), "transform", std::move(array), std::move(function));
}

// An expression with no shared subexpressions prints exactly as before: no
// labels are introduced.
TEST(TypedExprToStringTest, noSharing) {
  auto expr = call({field("a"), field("b")});
  EXPECT_EQ(expr->toString(), "multiply(\"a\",\"b\")");
}

// A subexpression reached from more than one parent is printed once, tagged
// with "as #N", and referenced by "#N" thereafter.
TEST(TypedExprToStringTest, sharedSubexpression) {
  auto shared = call({field("x"), field("x")});
  auto expr = call({shared, shared});
  EXPECT_EQ(expr->toString(), "multiply(multiply(\"x\",\"x\") as #1,#1)");
}

// A leaf reached from more than one parent is cheap to reprint, so it is not
// labeled.
TEST(TypedExprToStringTest, sharedLeafNotLabeled) {
  auto x = field("x");
  auto expr = call({x, x});
  EXPECT_EQ(expr->toString(), "multiply(\"x\",\"x\")");
}

// A deeply shared DAG (each level squares the one below) would expand to a
// tree of 2^depth nodes. Sharing-aware printing keeps it linear, so this
// returns quickly and stays small.
TEST(TypedExprToStringTest, deeplySharedDagIsLinear) {
  constexpr int kDepth = 40;
  TypedExprPtr expr = field("x");
  for (int i = 0; i < kDepth; ++i) {
    expr = call({expr, expr});
  }

  const auto text = expr->toString();
  // Each level contributes one full "multiply(...)" plus one "#N"
  // back-reference, so the output is O(depth), nowhere near 2^depth.
  EXPECT_LT(text.size(), 2000);
  EXPECT_NE(text.find(" as #"), std::string::npos);
}

// Printing a lambda prints a subexpression shared inside its body once.
TEST(TypedExprToStringTest, sharedSubexpressionInLambdaBody) {
  auto shared = call({field("x"), field("x")});
  auto expr = lambda(call({shared, shared}));
  EXPECT_EQ(
      expr->toString(),
      "lambda ROW<x:BIGINT> -> multiply(multiply(\"x\",\"x\") as #1,#1)");
}

// A subexpression shared by two lambda bodies is printed once.
TEST(TypedExprToStringTest, subexpressionSharedAcrossLambdaBodies) {
  auto shared = call({field("x"), field("x")});
  auto expr = call(
      {cardinality(
           transform(arrayField("a"), lambda(call({shared, field("x")})))),
       cardinality(
           transform(arrayField("b"), lambda(call({field("x"), shared}))))});
  EXPECT_EQ(
      expr->toString(),
      "multiply("
      "cardinality(transform(\"a\",lambda ROW<x:BIGINT> -> "
      "multiply(multiply(\"x\",\"x\") as #1,\"x\"))),"
      "cardinality(transform(\"b\",lambda ROW<x:BIGINT> -> "
      "multiply(\"x\",#1))))");
}

// A lambda used in two places prints its body once.
TEST(TypedExprToStringTest, sharedLambdaPrintsBodyOnce) {
  auto shared = lambda(call({field("x"), field("x")}));
  auto expr = call(
      {cardinality(transform(arrayField("a"), shared)),
       cardinality(transform(arrayField("b"), shared))});
  EXPECT_EQ(
      expr->toString(),
      "multiply("
      "cardinality(transform(\"a\",lambda ROW<x:BIGINT> -> "
      "multiply(\"x\",\"x\") as #1)),"
      "cardinality(transform(\"b\",lambda ROW<x:BIGINT> -> #1)))");
}

// A lambda's body can be another lambda. Used in two places, such a lambda
// prints the innermost body once.
TEST(TypedExprToStringTest, sharedLambdaOfLambdaPrintsBodyOnce) {
  auto shared = lambda(lambda(call({field("x"), field("x")})));
  auto expr = call(
      {cardinality(transform(arrayField("a"), shared)),
       cardinality(transform(arrayField("b"), shared))});
  EXPECT_EQ(
      expr->toString(),
      "multiply("
      "cardinality(transform(\"a\",lambda ROW<x:BIGINT> -> "
      "lambda ROW<x:BIGINT> -> multiply(\"x\",\"x\") as #1)),"
      "cardinality(transform(\"b\",lambda ROW<x:BIGINT> -> "
      "lambda ROW<x:BIGINT> -> #1)))");
}

// Each level is a transform whose lambda body uses the level below twice. The
// printed size is linear in the depth, not 2^depth.
TEST(TypedExprToStringTest, deeplySharedDagThroughLambdasIsLinear) {
  constexpr int kDepth = 20;
  TypedExprPtr expr = arrayField("a");
  for (int i = 0; i < kDepth; ++i) {
    expr = transform(
        arrayField("a"), lambda(call({cardinality(expr), cardinality(expr)})));
  }

  EXPECT_LT(expr->toString().size(), 2'000);
}

} // namespace
} // namespace facebook::velox::core
