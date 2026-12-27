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
#include "velox/connectors/paimon/aggregate/BitmapAggregators.h"

#include "velox/connectors/paimon/PaimonRoaringBitmap.h"
#include "velox/connectors/paimon/aggregate/AggregatorErrors.h"
#include "velox/connectors/paimon/aggregate/PaimonValues.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::connector::paimon::aggregate {
namespace {

// FieldRoaringBitmap32Agg and FieldRoaringBitmap64Agg: OR the bitmaps of a
// column, in the portable Roaring format for rbm32 and in Java's
// Roaring64Bitmap serialization for rbm64. A null bitmap keeps the other as it
// is. Otherwise Java deserializes both, ORs the input into the accumulator and
// serializes the result after runOptimize, which PaimonRoaringBitmap replays.
class RoaringBitmapAggregator final : public PaimonFieldAggregator {
 public:
  RoaringBitmapAggregator(std::string function, std::string column)
      : function_(std::move(function)),
        column_(std::move(column)),
        type_(
            function_ == PaimonAggregateFunction::kRoaringBitmap64
                ? PaimonRoaringBitmap::Type::k64Bit
                : PaimonRoaringBitmap::Type::k32Bit) {}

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

  // FieldRoaringBitmap32Agg.agg and FieldRoaringBitmap64Agg.agg: makes the
  // union of 'accumulator' and 'input' the accumulator.
  void merge(StringView accumulator, StringView input) {
    auto bitmap = PaimonRoaringBitmap::deserialize(type_, accumulator);
    bitmap->orWith(*PaimonRoaringBitmap::deserialize(type_, input));
    bitmap->optimize();
    merged_ = bitmap->serialize();
    input_ = {};
  }

  const std::string function_;
  const std::string column_;
  const PaimonRoaringBitmap::Type type_;
  // The accumulator, unless 'hasValue_' is false: the input value 'input_'
  // refers to until a merge, which keeps the result in 'merged_'. Input
  // vectors stay alive until write(), so the input value needs no copy.
  ValueRef input_;
  std::string merged_;
  bool hasValue_{false};
};

} // namespace

std::unique_ptr<PaimonFieldAggregator> createBitmapAggregator(
    const std::string& function,
    const std::string& column,
    const TypePtr& type) {
  // Java also rejects BINARY, which Velox types cannot tell apart from
  // VARBINARY.
  if (function == PaimonAggregateFunction::kRoaringBitmap32 ||
      function == PaimonAggregateFunction::kRoaringBitmap64) {
    VELOX_USER_CHECK_EQ(
        type->kind(),
        TypeKind::VARBINARY,
        "Paimon aggregate function {} does not support the type of column "
        "{}: {}",
        function,
        column,
        type->toString());
    return std::make_unique<RoaringBitmapAggregator>(function, column);
  }
  return nullptr;
}

} // namespace facebook::velox::connector::paimon::aggregate
