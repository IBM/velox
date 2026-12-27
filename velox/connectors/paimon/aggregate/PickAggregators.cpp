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
#include "velox/connectors/paimon/aggregate/PickAggregators.h"

#include "velox/connectors/paimon/aggregate/AggregatorErrors.h"
#include "velox/connectors/paimon/aggregate/PaimonValues.h"

namespace facebook::velox::connector::paimon::aggregate {
namespace {

// Base of the functions that pick an input value. Refers to the value in the
// input vector instead of copying it.
class PickAggregator : public PaimonFieldAggregator {
 public:
  PickAggregator(std::string function, std::string column)
      : function_(std::move(function)), column_(std::move(column)) {}

  void reset() override {
    clear();
  }

  void retract(const BaseVector& /*input*/, vector_size_t /*row*/) override {
    failRetract(function_, column_);
  }

  void set(const BaseVector& input, vector_size_t row) override {
    pick(input, row);
  }

  void write(vector_size_t row, BaseVector& output) const override {
    // The accumulator is null when the function:
    // - took no value of the key, e.g. 'min' when every value is null;
    // - took a null value, e.g. 'last_value' when the last value is null;
    // - had its value cleared by a retract, e.g. 'last_value'.
    if (accumulatorIsNull()) {
      output.setNull(row, true);
      return;
    }
    writeValue(*accumulator_.vector, accumulator_.index, row, output);
  }

 protected:
  bool accumulatorIsNull() const {
    return accumulator_.vector == nullptr;
  }

  // Makes row 'row' of 'input' the accumulator. A null value clears it.
  void pick(const BaseVector& input, vector_size_t row) {
    if (isNullAt(input, row)) {
      clear();
      return;
    }
    pickNonNull(input, row);
  }

  // Makes the non-null value at row 'row' of 'input' the accumulator.
  void pickNonNull(const BaseVector& input, vector_size_t row) {
    accumulator_ = {&input, row};
  }

  void clear() {
    accumulator_ = {};
  }

  // Paimon name of the function, for error messages.
  const std::string function_;
  // Name of the column the aggregator merges, for error messages. A retract
  // that the function cannot undo names the 'fields.<column>.ignore-retract'
  // option of the column.
  const std::string column_;

 private:
  // The picked value, or a null ValueRef if the accumulator is null.
  ValueRef accumulator_;
};

// FieldPrimaryKeyAgg, the function of the primary key columns: takes the last
// value as 'last_value' does, but a retract takes its value too instead of
// clearing it. All rows of a key hold the same primary key values, so the
// merged row keeps them whatever the row kinds are.
class PrimaryKeyAggregator final : public PickAggregator {
 public:
  using PickAggregator::PickAggregator;

  void add(const BaseVector& input, vector_size_t row) override {
    pick(input, row);
  }

  // The newer value wins, so an older value changes nothing.
  void addReversed(const BaseVector& /*input*/, vector_size_t /*row*/)
      override {}

  void retract(const BaseVector& input, vector_size_t row) override {
    pick(input, row);
  }
};

// FieldLastValueAgg: takes every value, and a retract clears it.
class LastValueAggregator final : public PickAggregator {
 public:
  using PickAggregator::PickAggregator;

  void add(const BaseVector& input, vector_size_t row) override {
    pick(input, row);
  }

  // The newer value wins, so an older value changes nothing.
  void addReversed(const BaseVector& /*input*/, vector_size_t /*row*/)
      override {}

  void retract(const BaseVector& /*input*/, vector_size_t /*row*/) override {
    clear();
  }
};

// FieldLastNonNullValueAgg: takes every non-null value, and retracting one
// clears it.
class LastNonNullValueAggregator final : public PickAggregator {
 public:
  using PickAggregator::PickAggregator;

  void add(const BaseVector& input, vector_size_t row) override {
    if (!isNullAt(input, row)) {
      pickNonNull(input, row);
    }
  }

  // The newer non-null value wins, so an older value only replaces a null
  // accumulator.
  void addReversed(const BaseVector& input, vector_size_t row) override {
    if (accumulatorIsNull()) {
      pick(input, row);
    }
  }

  void retract(const BaseVector& input, vector_size_t row) override {
    if (!isNullAt(input, row)) {
      clear();
    }
  }
};

// FieldFirstValueAgg and FieldFirstNonNullValueAgg: take the first value, or
// the first non-null value, of a key.
class FirstValueAggregator final : public PickAggregator {
 public:
  FirstValueAggregator(std::string function, std::string column, bool nonNull)
      : PickAggregator(std::move(function), std::move(column)),
        nonNull_(nonNull) {}

  void reset() override {
    PickAggregator::reset();
    initialized_ = false;
  }

  void add(const BaseVector& input, vector_size_t row) override {
    if (initialized_ || (nonNull_ && isNullAt(input, row))) {
      return;
    }
    initialized_ = true;
    pick(input, row);
  }

  // The older value comes first, so it replaces the accumulator, even with a
  // null, as in Paimon Java. A function that has taken no value yet takes the
  // accumulator as its first value instead, unless 'first_non_null_value' has
  // a null accumulator.
  void addReversed(const BaseVector& input, vector_size_t row) override {
    if (!initialized_ && (!nonNull_ || !accumulatorIsNull())) {
      initialized_ = true;
      return;
    }
    pick(input, row);
  }

 private:
  const bool nonNull_;
  // Paimon Java's FieldFirstValueAgg.initialized: whether add() or
  // addReversed() took the first value of the key. set() replaces the
  // accumulator but leaves this unchanged, as Java's initRow does, so after a
  // set() the next add() still takes its value if none was taken.
  bool initialized_{false};
};

// FieldMinAgg and FieldMaxAgg of values of type T. On ties, min takes the
// input and max keeps the accumulator.
template <typename T>
class MinMaxAggregator final : public PickAggregator {
 public:
  MinMaxAggregator(std::string function, std::string column, bool min)
      : PickAggregator(std::move(function), std::move(column)), min_(min) {}

  void add(const BaseVector& input, vector_size_t row) override {
    if (isNullAt(input, row)) {
      return;
    }
    const auto value = valueAt<T>(input, row);
    if (!accumulatorIsNull()) {
      const auto result = compareValues(value_, value);
      if (min_ ? result < 0 : result >= 0) {
        return;
      }
    }
    take(input, row, value);
  }

  // Takes the value add() would take, but with the older value first: on
  // ties, min keeps the accumulator and max takes the input.
  void addReversed(const BaseVector& input, vector_size_t row) override {
    if (isNullAt(input, row)) {
      return;
    }
    const auto value = valueAt<T>(input, row);
    if (!accumulatorIsNull()) {
      const auto result = compareValues(value, value_);
      if (min_ ? result >= 0 : result < 0) {
        return;
      }
    }
    take(input, row, value);
  }

  void set(const BaseVector& input, vector_size_t row) override {
    if (isNullAt(input, row)) {
      clear();
      return;
    }
    take(input, row, valueAt<T>(input, row));
  }

 private:
  // Makes 'value', the non-null value at row 'row' of 'input', the
  // accumulator.
  void take(const BaseVector& input, vector_size_t row, const T& value) {
    pickNonNull(input, row);
    value_ = value;
  }

  const bool min_;
  // Value of the accumulator unless accumulatorIsNull(). A string refers to
  // the input vector, which stays alive until write().
  T value_{};
};

template <typename T>
std::unique_ptr<PaimonFieldAggregator>
makeMinMax(const std::string& function, const std::string& column, bool min) {
  return std::make_unique<MinMaxAggregator<T>>(function, column, min);
}

// Creates 'min' or 'max' of the types Paimon Java's min and max compare, and
// returns nullptr for other types.
std::unique_ptr<PaimonFieldAggregator> createMinMax(
    const std::string& function,
    const std::string& column,
    const Type& type,
    bool min) {
  switch (type.kind()) {
    case TypeKind::TINYINT:
      return makeMinMax<int8_t>(function, column, min);
    case TypeKind::SMALLINT:
      return makeMinMax<int16_t>(function, column, min);
    case TypeKind::INTEGER:
      return makeMinMax<int32_t>(function, column, min);
    case TypeKind::BIGINT:
      return makeMinMax<int64_t>(function, column, min);
    case TypeKind::HUGEINT:
      return makeMinMax<int128_t>(function, column, min);
    case TypeKind::REAL:
      return makeMinMax<float>(function, column, min);
    case TypeKind::DOUBLE:
      return makeMinMax<double>(function, column, min);
    case TypeKind::TIMESTAMP:
      return makeMinMax<Timestamp>(function, column, min);
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY:
      return makeMinMax<StringView>(function, column, min);
    case TypeKind::BOOLEAN:
    case TypeKind::ARRAY:
    case TypeKind::MAP:
    case TypeKind::ROW:
    case TypeKind::UNKNOWN:
    case TypeKind::FUNCTION:
    case TypeKind::OPAQUE:
    case TypeKind::INVALID:
      return nullptr;
    default:
      VELOX_FAIL("Unknown TypeKind: {}", static_cast<int>(type.kind()));
  }
}

} // namespace

std::unique_ptr<PaimonFieldAggregator> createPickAggregator(
    const std::string& function,
    const std::string& column,
    const TypePtr& type) {
  if (function == PaimonAggregateFunction::kPrimaryKey) {
    return std::make_unique<PrimaryKeyAggregator>(function, column);
  }
  if (function == PaimonAggregateFunction::kLastValue) {
    return std::make_unique<LastValueAggregator>(function, column);
  }
  if (function == PaimonAggregateFunction::kLastNonNullValue) {
    return std::make_unique<LastNonNullValueAggregator>(function, column);
  }
  if (function == PaimonAggregateFunction::kFirstValue) {
    return std::make_unique<FirstValueAggregator>(
        function, column, /*nonNull=*/false);
  }
  // kFirstNotNullValue is the legacy name of kFirstNonNullValue.
  if (function == PaimonAggregateFunction::kFirstNonNullValue ||
      function == PaimonAggregateFunction::kFirstNotNullValue) {
    return std::make_unique<FirstValueAggregator>(
        function, column, /*nonNull=*/true);
  }
  if (function == PaimonAggregateFunction::kMin ||
      function == PaimonAggregateFunction::kMax) {
    auto aggregator = createMinMax(
        function,
        column,
        *type,
        /*min=*/function == PaimonAggregateFunction::kMin);
    // Java compares only these types.
    VELOX_USER_CHECK_NOT_NULL(
        aggregator,
        "Paimon aggregate function {} does not support the type of column "
        "{}: {}",
        function,
        column,
        type->toString());
    return aggregator;
  }
  return nullptr;
}

} // namespace facebook::velox::connector::paimon::aggregate
