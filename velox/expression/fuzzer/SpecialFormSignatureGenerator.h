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

#include "velox/functions/FunctionRegistry.h"

namespace facebook::velox::fuzzer {

// Generates signatures of special forms for the expression fuzzer test to use.
class SpecialFormSignatureGenerator {
 public:
  virtual ~SpecialFormSignatureGenerator() {}

  /// Appends the signatures of the specified special forms to the signature
  /// map. Logs and skips a name no special form is registered under. Takes the
  /// signatures from FunctionCallToSpecialForm::signatures(), or from
  /// getSignaturesForCast() for cast, which reports none, and logs and skips a
  /// form with no signatures. This generator keeps the signatures, so it must
  /// outlive the map's use of them.
  /// @param specialForms Specifies a list of special form names delimited by
  /// comma.
  void appendSpecialForms(
      FunctionSignatureMap& signatureMap,
      const std::string& specialForms);

 protected:
  /// Generates signatures for cast from integral types to the given type and
  /// adds them to signatures.
  void addCastFromIntegralSignatures(
      const std::string& toType,
      std::vector<exec::FunctionSignaturePtr>& signatures) const;

  /// Generates signatures for cast from floating-point types to the given type
  /// and adds them to signatures.
  void addCastFromFloatingPointSignatures(
      const std::string& toType,
      std::vector<exec::FunctionSignaturePtr>& signatures) const;

  /// Generates signatures for cast from decimal types to the given type
  /// and adds them to signatures.
  void addCastFromDecimalSignatures(
      const std::string& toType,
      std::vector<exec::FunctionSignaturePtr>& signatures) const;

  /// Generates signatures for cast from varchar to the given type and adds
  /// them to signatures.
  void addCastFromVarcharSignature(
      const std::string& toType,
      std::vector<exec::FunctionSignaturePtr>& signatures) const;

  /// Generates signatures for cast from timestamp to the given type and adds
  /// them to signatures.
  void addCastFromTimestampSignature(
      const std::string& toType,
      std::vector<exec::FunctionSignaturePtr>& signatures) const;

  /// Generates signatures for cast from time to the given type and adds
  /// them to signatures.
  void addCastFromTimeSignature(
      const std::string& toType,
      std::vector<exec::FunctionSignaturePtr>& signatures) const;

  /// Generates signatures for cast from date to the given type and adds them to
  /// signatures.
  void addCastFromDateSignature(
      const std::string& toType,
      std::vector<exec::FunctionSignaturePtr>& signatures) const;

  // Returns the common signatures for the 'cast' special form.
  std::vector<exec::FunctionSignaturePtr> getCommonSignaturesForCast() const;

  // Returns the signatures for the 'cast' special form.
  virtual std::vector<exec::FunctionSignaturePtr> getSignaturesForCast() const;

  // Creates a signature for the cast(fromType as toType).
  exec::FunctionSignaturePtr makeCastSignature(
      const std::string& fromType,
      const std::string& toType) const;

  const std::vector<std::string> kIntegralTypes_{
      "tinyint",
      "smallint",
      "integer",
      "bigint",
      "boolean"};

  const std::vector<std::string> kFloatingPointTypes_{"real", "double"};

  const std::vector<std::string> kDecimalTypes_{
      "DECIMAL(6, 0)",
      "DECIMAL(18, 6)",
      "DECIMAL(38, 18)",
      "DECIMAL(38, 38)"};

 private:
  // Signatures that signature maps point into.
  std::vector<exec::FunctionSignaturePtr> formSignatures_;
};

} // namespace facebook::velox::fuzzer
