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
#include "velox/expression/ExprConstants.h"
#include "velox/expression/SpecialFormRegistry.h"
#include "velox/expression/signature_parser/ParseUtil.h"

namespace facebook::velox::fuzzer {
namespace {

// Returns pointers to the signatures 'signatures' holds.
std::vector<const exec::FunctionSignature*> toRawSignatures(
    const std::vector<exec::FunctionSignaturePtr>& signatures) {
  std::vector<const exec::FunctionSignature*> rawSignatures;
  rawSignatures.reserve(signatures.size());
  for (const auto& signature : signatures) {
    rawSignatures.push_back(signature.get());
  }
  return rawSignatures;
}

} // namespace

void SpecialFormSignatureGenerator::appendSpecialForms(
    FunctionSignatureMap& signatureMap,
    const std::string& specialForms) {
  for (const auto& name : exec::splitNames(specialForms)) {
    const auto* form = exec::specialFormRegistry().getSpecialForm(name);
    if (form == nullptr) {
      LOG(INFO) << "Skipping special form that is not registered: " << name;
      continue;
    }
    auto [formSignatures, complete] = form->signatures();
    VELOX_CHECK(
        !complete || !formSignatures.empty(),
        "Special form must not report an empty signature list as complete: {}",
        name);
    if (formSignatures.empty() && name == expression::kCast) {
      formSignatures = getSignaturesForCast();
    }
    if (formSignatures.empty()) {
      LOG(INFO) << "Skipping special form without signatures: " << name;
      continue;
    }
    signatureMap.insert({name, toRawSignatures(formSignatures)});
    formSignatures_.insert(
        formSignatures_.end(),
        std::make_move_iterator(formSignatures.begin()),
        std::make_move_iterator(formSignatures.end()));
  }
}

void SpecialFormSignatureGenerator::addCastFromIntegralSignatures(
    const std::string& toType,
    std::vector<exec::FunctionSignaturePtr>& signatures) const {
  for (const auto& fromType : kIntegralTypes_) {
    signatures.push_back(makeCastSignature(fromType, toType));
  }
}

void SpecialFormSignatureGenerator::addCastFromFloatingPointSignatures(
    const std::string& toType,
    std::vector<exec::FunctionSignaturePtr>& signatures) const {
  for (const auto& fromType : kFloatingPointTypes_) {
    signatures.push_back(makeCastSignature(fromType, toType));
  }
}

void SpecialFormSignatureGenerator::addCastFromDecimalSignatures(
    const std::string& toType,
    std::vector<exec::FunctionSignaturePtr>& signatures) const {
  for (const auto& fromType : kDecimalTypes_) {
    signatures.push_back(makeCastSignature(fromType, toType));
  }
}

void SpecialFormSignatureGenerator::addCastFromVarcharSignature(
    const std::string& toType,
    std::vector<exec::FunctionSignaturePtr>& signatures) const {
  signatures.push_back(makeCastSignature("varchar", toType));
}

void SpecialFormSignatureGenerator::addCastFromTimestampSignature(
    const std::string& toType,
    std::vector<exec::FunctionSignaturePtr>& signatures) const {
  signatures.push_back(makeCastSignature("timestamp", toType));
}

void SpecialFormSignatureGenerator::addCastFromTimeSignature(
    const std::string& toType,
    std::vector<exec::FunctionSignaturePtr>& signatures) const {
  signatures.push_back(makeCastSignature("time", toType));
}

void SpecialFormSignatureGenerator::addCastFromDateSignature(
    const std::string& toType,
    std::vector<exec::FunctionSignaturePtr>& signatures) const {
  signatures.push_back(makeCastSignature("date", toType));
}

std::vector<exec::FunctionSignaturePtr>
SpecialFormSignatureGenerator::getCommonSignaturesForCast() const {
  std::vector<exec::FunctionSignaturePtr> signatures;

  // To integral types.
  for (const auto& toType : kIntegralTypes_) {
    addCastFromIntegralSignatures(toType, signatures);
    addCastFromFloatingPointSignatures(toType, signatures);
    addCastFromDecimalSignatures(toType, signatures);
    addCastFromVarcharSignature(toType, signatures);
  }

  // To floating-point types.
  for (const auto& toType : kFloatingPointTypes_) {
    addCastFromIntegralSignatures(toType, signatures);
    addCastFromFloatingPointSignatures(toType, signatures);
    addCastFromDecimalSignatures(toType, signatures);
    addCastFromVarcharSignature(toType, signatures);
  }

  // To decimal type.
  for (const auto& toType : kDecimalTypes_) {
    addCastFromIntegralSignatures(toType, signatures);
    addCastFromFloatingPointSignatures(toType, signatures);
    addCastFromDecimalSignatures(toType, signatures);
    addCastFromVarcharSignature(toType, signatures);
  }

  // To varchar type.
  addCastFromIntegralSignatures("varchar", signatures);
  addCastFromFloatingPointSignatures("varchar", signatures);
  addCastFromDecimalSignatures("varchar", signatures);
  addCastFromVarcharSignature("varchar", signatures);
  addCastFromDateSignature("varchar", signatures);
  addCastFromTimestampSignature("varchar", signatures);
  addCastFromTimeSignature("varchar", signatures);

  // To timestamp type.
  addCastFromVarcharSignature("timestamp", signatures);
  addCastFromDateSignature("timestamp", signatures);

  // To date type.
  addCastFromVarcharSignature("date", signatures);
  addCastFromTimestampSignature("date", signatures);

  return signatures;
}

std::vector<exec::FunctionSignaturePtr>
SpecialFormSignatureGenerator::getSignaturesForCast() const {
  std::vector<exec::FunctionSignaturePtr> signatures =
      getCommonSignaturesForCast();

  // Presto-specific: To time type (uses TIME, not TIME_MICRO_UTC).
  addCastFromVarcharSignature("time", signatures);

  // P4HyperLogLog <-> HyperLogLog casts
  signatures.push_back(makeCastSignature("hyperloglog", "p4hyperloglog"));
  signatures.push_back(makeCastSignature("p4hyperloglog", "hyperloglog"));

  // For each supported translation pair T --> U, add signatures of array(T) -->
  // array(U), map(varchar, T) --> map(varchar, U), row(T) --> row(U).
  auto size = signatures.size();
  for (auto i = 0; i < size; ++i) {
    auto from = signatures[i]->argumentTypes()[0].baseName();
    auto to = signatures[i]->returnType().baseName();

    // Signature parsing of nested decimal type is not supported.
    if (from == "DECIMAL" || to == "DECIMAL") {
      continue;
    }

    signatures.push_back(makeCastSignature(
        fmt::format("array({})", from), fmt::format("array({})", to)));

    signatures.push_back(makeCastSignature(
        fmt::format("map(varchar, {})", from),
        fmt::format("map(varchar, {})", to)));

    signatures.push_back(makeCastSignature(
        fmt::format("row({})", from), fmt::format("row({})", to)));
  }
  return signatures;
}

exec::FunctionSignaturePtr SpecialFormSignatureGenerator::makeCastSignature(
    const std::string& fromType,
    const std::string& toType) const {
  return exec::FunctionSignatureBuilder()
      .argumentType(fromType)
      .returnType(toType)
      .build();
}
} // namespace facebook::velox::fuzzer
