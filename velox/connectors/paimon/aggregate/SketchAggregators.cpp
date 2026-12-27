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
#include "velox/connectors/paimon/aggregate/SketchAggregators.h"

#include <string_view>

#include "velox/common/base/Exceptions.h"
#include "velox/connectors/paimon/PaimonHllSketch.h"
#include "velox/connectors/paimon/PaimonThetaSketch.h"
#include "velox/connectors/paimon/aggregate/AggregatorErrors.h"
#include "velox/connectors/paimon/aggregate/PaimonValues.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::connector::paimon::aggregate {
namespace {

// FieldHllSketchAgg and FieldThetaSketchAgg: union the Apache DataSketches
// sketches of a column, HLL sketches as HllSketchUtil.union does and theta
// sketches as ThetaSketch.union does. A null sketch keeps the other as it is.
class SketchAggregator final : public PaimonFieldAggregator {
 public:
  // Returns the union of an accumulator and an input sketch.
  using Merge = std::string (*)(std::string_view, std::string_view);

  SketchAggregator(std::string function, std::string column, Merge merge)
      : function_(std::move(function)),
        column_(std::move(column)),
        merge_(merge) {}

  void reset() override {
    hasValue_ = false;
    // Frees the result of the last merge, which can be large.
    merged_.clear();
    merged_.shrink_to_fit();
  }

  void add(const BaseVector& input, vector_size_t row) override {
    if (isNullAt(input, row)) {
      return;
    }
    if (!hasValue_) {
      take(input, row);
      return;
    }
    const auto accumulator = bytes();
    merge(accumulator, valueAt<StringView>(input, row));
  }

  void addReversed(const BaseVector& input, vector_size_t row) override {
    if (isNullAt(input, row)) {
      return;
    }
    if (!hasValue_) {
      take(input, row);
      return;
    }
    const auto accumulator = bytes();
    merge(valueAt<StringView>(input, row), accumulator);
  }

  void retract(const BaseVector& /*input*/, vector_size_t /*row*/) override {
    failRetract(function_, column_);
  }

  void set(const BaseVector& input, vector_size_t row) override {
    if (isNullAt(input, row)) {
      hasValue_ = false;
      return;
    }
    take(input, row);
  }

  void write(vector_size_t row, BaseVector& output) const override {
    auto* flatOutput = output.asUnchecked<FlatVector<StringView>>();
    if (!hasValue_) {
      flatOutput->setNull(row, true);
      return;
    }
    flatOutput->set(row, bytes());
  }

 private:
  // Makes the non-null value at row 'row' of 'input' the accumulator.
  void take(const BaseVector& input, vector_size_t row) {
    input_ = {&input, row};
    hasValue_ = true;
  }

  // Returns the bytes of the non-null accumulator. A StringView of up to 12
  // bytes holds them itself, so they live as long as the result.
  StringView bytes() const {
    return input_.vector != nullptr ? valueAt<StringView>(input_)
                                    : StringView(merged_);
  }

  // FieldHllSketchAgg.agg and FieldThetaSketchAgg.agg: makes the union of
  // 'accumulator' and 'input' the accumulator.
  void merge(StringView accumulator, StringView input) {
    merged_ = merge_(accumulator, input);
    input_ = {};
  }

  const std::string function_;
  const std::string column_;
  const Merge merge_;
  // The accumulator, unless 'hasValue_' is false: the input value 'input_'
  // refers to until a merge, which keeps the result in 'merged_'. Input
  // vectors stay alive until write(), so the input value needs no copy.
  ValueRef input_;
  std::string merged_;
  bool hasValue_{false};
};

} // namespace

std::unique_ptr<PaimonFieldAggregator> createSketchAggregator(
    const std::string& function,
    const std::string& column,
    const TypePtr& type) {
  VELOX_USER_CHECK(
      function == PaimonAggregateFunction::kHllSketch ||
          function == PaimonAggregateFunction::kThetaSketch,
      "Unknown Paimon aggregate function: {}",
      function);
  // Java also rejects BINARY, which Velox types cannot tell apart from
  // VARBINARY.
  VELOX_USER_CHECK_EQ(
      type->kind(),
      TypeKind::VARBINARY,
      "Paimon aggregate function {} does not support the type of column "
      "{}: {}",
      function,
      column,
      type->toString());
  return std::make_unique<SketchAggregator>(
      function,
      column,
      function == PaimonAggregateFunction::kHllSketch
          ? &PaimonHllSketch::merge
          : &PaimonThetaSketch::merge);
}

} // namespace facebook::velox::connector::paimon::aggregate
