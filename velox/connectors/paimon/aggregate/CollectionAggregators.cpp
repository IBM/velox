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
#include "velox/connectors/paimon/aggregate/CollectionAggregators.h"

#include <folly/String.h>
#include <folly/container/F14Set.h>
#include <algorithm>
#include <iterator>
#include <optional>
#include <string_view>

#include "velox/connectors/paimon/PaimonBinaryRow.h"
#include "velox/connectors/paimon/PaimonHashMap.h"
#include "velox/connectors/paimon/aggregate/AggregatorErrors.h"
#include "velox/connectors/paimon/aggregate/PaimonValues.h"
#include "velox/functions/lib/Utf8Utils.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::connector::paimon::aggregate {
namespace {

// Keys that are values of one type that JavaValueType takes, which are all
// Comparable.
class ValueKeys final : public PaimonHashMap::Keys {
 public:
  ValueKeys(const Type& type, std::vector<ValueRef> values)
      : type_(type), values_(std::move(values)) {}

  // Adds the key of value 'value' and returns its index.
  int32_t add(const ValueRef& value) {
    values_.push_back(value);
    return static_cast<int32_t>(values_.size()) - 1;
  }

  // Removes the last key, which no node of a map may hold, such as a key that
  // only looked a value up.
  void removeLast() {
    VELOX_CHECK(!values_.empty());
    values_.pop_back();
  }

  // Returns the value of key 'key'.
  const ValueRef& valueOf(int32_t key) const {
    return values_[key];
  }

  bool isNull(int32_t key) const override {
    return valueOf(key).isNull();
  }

  int32_t hashCode(int32_t key) const override {
    return type_.hashCode(valueOf(key));
  }

  bool equals(int32_t left, int32_t right) const override {
    return type_.equals(valueOf(left), valueOf(right));
  }

  bool comparable() const override {
    return true;
  }

  int32_t compareTo(int32_t left, int32_t right) const override {
    const auto& leftValue = valueOf(left);
    const auto& rightValue = valueOf(right);
    return compareValues(
        *leftValue.vector,
        leftValue.index,
        *rightValue.vector,
        rightValue.index);
  }

 private:
  const JavaValueType type_;
  // Values of the keys by index.
  std::vector<ValueRef> values_;
};

// A Java HashMap from values of a key type to values, as Paimon Java's map
// functions build, in Java's order. Keys of types that Java tells apart by
// identity are never equal, except nulls, and keep their insertion order,
// as Java's order of them is arbitrary.
class JavaValueMap {
 public:
  JavaValueMap(const Type& keyType, std::string_view function)
      : keyType_(keyType),
        function_(function),
        byIdentity_(comparesByIdentity(keyType)),
        keys_(keyType, /*values=*/{}),
        map_(keys_) {}

  // HashMap.put.
  void put(const ValueRef& key, const ValueRef& value) {
    if (byIdentity_) {
      if (const auto it = findNullKey(key); it != identityEntries_.end()) {
        it->value = value;
      } else {
        identityEntries_.push_back({key, value});
      }
      return;
    }
    const auto [node, inserted] = map_.put(addKey(key));
    if (inserted) {
      values_.push_back(value);
    } else {
      // The node keeps its key, as Java's HashMap.put keeps the old key.
      keys_.removeLast();
      values_[node] = value;
    }
  }

  // HashMap.remove.
  void remove(const ValueRef& key) {
    if (byIdentity_) {
      if (const auto it = findNullKey(key); it != identityEntries_.end()) {
        identityEntries_.erase(it);
      }
      return;
    }
    map_.remove(addKey(key));
    keys_.removeLast();
  }

  // HashMap.containsKey.
  bool contains(const ValueRef& key) {
    if (byIdentity_) {
      return findNullKey(key) != identityEntries_.end();
    }
    const auto node = map_.get(addKey(key));
    keys_.removeLast();
    return node != PaimonHashMap::kNoNode;
  }

  // HashMap.get: the value of 'key', or nullopt if 'key' has none. Java
  // returns null for both a missing key and a null value.
  std::optional<ValueRef> get(const ValueRef& key) {
    if (byIdentity_) {
      const auto it = findNullKey(key);
      return it == identityEntries_.end() ? std::nullopt
                                          : std::optional(it->value);
    }
    const auto node = map_.get(addKey(key));
    keys_.removeLast();
    return node == PaimonHashMap::kNoNode ? std::nullopt
                                          : std::optional(values_[node]);
  }

  // Returns the entries in Java's iteration order.
  std::vector<MapEntry> entries() const {
    if (byIdentity_) {
      return identityEntries_;
    }
    std::vector<MapEntry> entries;
    for (const auto node : map_.nodes()) {
      entries.push_back({keys_.valueOf(map_.keyOf(node)), values_[node]});
    }
    return entries;
  }

 private:
  // Adds 'key' to the keys of the map, which refers to keys by index, and
  // fails for a key that Java cannot hash. A lookup removes the key it adds.
  int32_t addKey(const ValueRef& key) {
    if (!key.isNull() && !isHashable(keyType_)) {
      VELOX_USER_FAIL(
          "Paimon aggregate function {} cannot hash map keys of type {}, as "
          "Paimon Java cannot",
          function_,
          keyType_.toString());
    }
    return keys_.add(key);
  }

  std::vector<MapEntry>::iterator findNullKey(const ValueRef& key) {
    if (!key.isNull()) {
      return identityEntries_.end();
    }
    return std::find_if(
        identityEntries_.begin(),
        identityEntries_.end(),
        [](const MapEntry& entry) { return entry.key.isNull(); });
  }

  const Type& keyType_;
  const std::string_view function_;
  const bool byIdentity_;
  // Keys of the nodes of the map.
  ValueKeys keys_;
  PaimonHashMap map_;
  // Values by node.
  std::vector<ValueRef> values_;
  // Entries of keys that compare by identity, in insertion order.
  std::vector<MapEntry> identityEntries_;
};

// Keys that are the nested keys of rows, which Paimon Java projects to
// BinaryRows: equal when their bytes are, and not Comparable.
class BinaryRowKeys final : public PaimonHashMap::Keys {
 public:
  // Adds the key of BinaryRow 'row' and returns its index.
  int32_t add(std::string row) {
    rows_.push_back(std::move(row));
    return static_cast<int32_t>(rows_.size()) - 1;
  }

  // Removes the last key, which no node of a map may hold, such as a key that
  // only looked a row up.
  void removeLast() {
    VELOX_CHECK(!rows_.empty());
    rows_.pop_back();
  }

  bool isNull(int32_t /*key*/) const override {
    return false;
  }

  // BinaryRow.hashCode, which hashes its bytes as words.
  int32_t hashCode(int32_t key) const override {
    return hashBytes(rowOf(key));
  }

  bool equals(int32_t left, int32_t right) const override {
    return rowOf(left) == rowOf(right);
  }

  bool comparable() const override {
    return false;
  }

  int32_t compareTo(int32_t /*left*/, int32_t /*right*/) const override {
    VELOX_UNREACHABLE();
  }

 private:
  // Returns the BinaryRow of key 'key'.
  const std::string& rowOf(int32_t key) const {
    return rows_[key];
  }

  // BinaryRows of the keys by index.
  std::vector<std::string> rows_;
};

// The type of a nested key field, with its decimal kind resolved once for the
// rows of a column, as Type::isDecimal() costs a dynamic_cast.
struct NestedKeyType {
  explicit NestedKeyType(TypePtr type)
      : type(std::move(type)),
        shortDecimal(this->type->isShortDecimal()),
        longDecimal(this->type->isLongDecimal()) {}

  const TypePtr type;
  const bool shortDecimal;
  const bool longDecimal;
};

// Writes 'fields' of types 'types' as the BinaryRow that Paimon Java's
// generated projection writes for a nested key: a header byte and null bits,
// an 8-byte slot of each field, and after the slots, padded to 8 bytes, the
// strings and binaries longer than 7 bytes and the decimals wider than 18
// digits.
std::string writeBinaryRow(
    const std::vector<NestedKeyType>& types,
    const std::vector<ValueRef>& fields) {
  auto writer = PaimonBinaryWriter::row(static_cast<int32_t>(fields.size()));
  for (size_t i = 0; i < fields.size(); ++i) {
    const auto pos = static_cast<int32_t>(i);
    const auto& keyType = types[i];
    const auto& type = *keyType.type;
    const auto& field = fields[i];
    if (field.isNull()) {
      writer.setNullField(pos, type, /*timestampPrecision=*/0);
      continue;
    }
    if (keyType.longDecimal) {
      writer.writeDecimal(
          pos, valueAt<int128_t>(field), getDecimalPrecisionScale(type).first);
      continue;
    }
    if (keyType.shortDecimal) {
      writer.writeDecimal(
          pos, valueAt<int64_t>(field), getDecimalPrecisionScale(type).first);
      continue;
    }
    switch (type.kind()) {
      case TypeKind::BOOLEAN:
        writer.writeBoolean(pos, valueAt<bool>(field));
        break;
      case TypeKind::TINYINT:
        writer.writeByte(pos, valueAt<int8_t>(field));
        break;
      case TypeKind::SMALLINT:
        writer.writeShort(pos, valueAt<int16_t>(field));
        break;
      case TypeKind::INTEGER:
        writer.writeInt(pos, valueAt<int32_t>(field));
        break;
      case TypeKind::BIGINT:
        writer.writeLong(pos, valueAt<int64_t>(field));
        break;
      case TypeKind::REAL:
        writer.writeFloat(pos, valueAt<float>(field));
        break;
      case TypeKind::DOUBLE:
        writer.writeDouble(pos, valueAt<double>(field));
        break;
      case TypeKind::VARCHAR:
      case TypeKind::VARBINARY: {
        const auto value = valueAt<StringView>(field);
        writer.writeBinary(pos, std::string_view(value.data(), value.size()));
        break;
      }
      case TypeKind::TIMESTAMP:
      case TypeKind::HUGEINT:
      case TypeKind::ARRAY:
      case TypeKind::MAP:
      case TypeKind::ROW:
      case TypeKind::UNKNOWN:
      case TypeKind::FUNCTION:
      case TypeKind::OPAQUE:
      case TypeKind::INVALID:
        // nestedKeyFields() rejects these types, and long decimals, the only
        // HUGEINT values, return above.
        VELOX_UNREACHABLE(
            "Unexpected type of a nested key: {}", type.toString());
      default:
        VELOX_FAIL("Unknown TypeKind: {}", static_cast<int>(type.kind()));
    }
  }
  return std::string(writer.complete());
}

// Java HashMaps from the nested keys of rows, which Paimon Java's nested
// functions build, in Java's order. The nested key of a row of a nested table
// is the values of its nested key fields, which Java projects to a BinaryRow:
// for the nested key 'store,product', the row (s1, milk, 2) has the key
// (s1, milk). Rows of equal keys are the same row of the nested table.
class NestedKeyMap {
 public:
  explicit NestedKeyMap(const std::vector<NestedKeyType>& keyTypes)
      : keyTypes_(keyTypes), map_(keys_) {}

  // HashMap.put. Returns the node of 'key' and whether 'key' is new.
  std::pair<int32_t, bool> put(const std::vector<ValueRef>& key) {
    const auto result = map_.put(addKey(key));
    if (!result.second) {
      keys_.removeLast();
    }
    return result;
  }

  // HashMap.computeIfAbsent. Returns the node of 'key' and whether 'key' is
  // new.
  std::pair<int32_t, bool> computeIfAbsent(const std::vector<ValueRef>& key) {
    const auto result = map_.computeIfAbsent(addKey(key));
    if (!result.second) {
      keys_.removeLast();
    }
    return result;
  }

  // HashMap.remove.
  void remove(const std::vector<ValueRef>& key) {
    map_.remove(addKey(key));
    keys_.removeLast();
  }

  // Returns the nodes in Java's iteration order. Nodes are numbered in the
  // order of the keys that put() and computeIfAbsent() add.
  std::vector<int32_t> nodes() const {
    return map_.nodes();
  }

 private:
  // Adds the BinaryRow of the nested key 'key' to the keys of the map, which
  // refers to keys by index, and returns its index.
  int32_t addKey(const std::vector<ValueRef>& key) {
    return keys_.add(writeBinaryRow(keyTypes_, key));
  }

  // Types of the nested key fields, which the BinaryRows of keys follow.
  const std::vector<NestedKeyType>& keyTypes_;
  // BinaryRows of the keys of the nodes, which the map hashes and compares as
  // Java does BinaryRows.
  BinaryRowKeys keys_;
  PaimonHashMap map_;
};

// Returns the array at row 'row' of 'input', or nullopt for a null.
std::optional<std::vector<ValueRef>> readArray(
    const BaseVector& input,
    vector_size_t row) {
  if (isNullAt(input, row)) {
    return std::nullopt;
  }
  return arrayElements({&input, row});
}

// Returns the non-null values of 'values'.
std::vector<ValueRef> nonNullValues(const std::vector<ValueRef>& values) {
  std::vector<ValueRef> nonNull;
  std::copy_if(
      values.begin(),
      values.end(),
      std::back_inserter(nonNull),
      [](const ValueRef& value) { return !value.isNull(); });
  return nonNull;
}

// FieldListaggAgg: joins strings with the delimiter, skipping empty strings.
// With distinct, it appends only the tokens of the input, split at the
// delimiter or at spaces if the delimiter is empty, that it has not met.
class ListAggAggregator final : public PaimonFieldAggregator {
 public:
  ListAggAggregator(std::string column, std::string delimiter, bool distinct)
      : column_(std::move(column)),
        delimiter_(std::move(delimiter)),
        distinct_(distinct) {}

  void reset() override {
    hasValue_ = false;
  }

  void add(const BaseVector& input, vector_size_t row) override {
    if (isNullAt(input, row)) {
      return;
    }
    const auto text = valueAt<StringView>(input, row);
    if (!hasValue_) {
      setValue(text);
      return;
    }
    merge(value_, text);
  }

  void addReversed(const BaseVector& input, vector_size_t row) override {
    if (isNullAt(input, row)) {
      return;
    }
    const auto text = valueAt<StringView>(input, row);
    if (!hasValue_) {
      setValue(text);
      return;
    }
    // An empty input keeps the accumulator, so it needs no copy.
    if (text.empty()) {
      return;
    }
    std::string result(text);
    merge(result, value_);
    value_ = std::move(result);
  }

  void retract(const BaseVector& /*input*/, vector_size_t /*row*/) override {
    failRetract(PaimonAggregateFunction::kListAgg, column_);
  }

  void set(const BaseVector& input, vector_size_t row) override {
    if (isNullAt(input, row)) {
      hasValue_ = false;
      return;
    }
    const auto text = valueAt<StringView>(input, row);
    setValue(text);
  }

  void write(vector_size_t row, BaseVector& output) const override {
    auto* flatOutput = output.asUnchecked<FlatVector<StringView>>();
    if (!hasValue_) {
      flatOutput->setNull(row, true);
      return;
    }
    flatOutput->set(row, StringView(value_));
  }

 private:
  void setValue(std::string_view text) {
    value_.assign(text);
    hasValue_ = true;
  }

  // FieldListaggAgg.agg of 'accumulator' and 'input', which are not null, in
  // place of 'accumulator'.
  void merge(std::string& accumulator, std::string_view input) const {
    if (input.empty()) {
      return;
    }
    if (accumulator.empty()) {
      accumulator.assign(input);
      return;
    }
    if (!distinct_) {
      accumulator.append(delimiter_).append(input);
      return;
    }
    // BinaryStringUtils.splitByWholeSeparatorPreserveAllTokens splits at a
    // space for an empty delimiter, and keeps empty tokens as folly::split
    // does. It returns no token for an empty string, which neither string is
    // here.
    const auto separator = delimiter_.empty() ? folly::StringPiece(" ")
                                              : folly::StringPiece(delimiter_);
    std::vector<std::string_view> accumulatorTokens;
    folly::split(separator, accumulator, accumulatorTokens);
    std::vector<std::string_view> inputTokens;
    folly::split(separator, input, inputTokens);
    folly::F14FastSet<std::string_view> tokens(
        accumulatorTokens.begin(), accumulatorTokens.end());
    // Appending moves the tokens of 'accumulator' that 'tokens' refers to, so
    // the new tokens are appended after the lookups.
    std::vector<std::string_view> newTokens;
    for (const auto token : inputTokens) {
      if (!token.empty() && tokens.insert(token).second) {
        newTokens.push_back(token);
      }
    }
    for (const auto token : newTokens) {
      accumulator.append(delimiter_).append(token);
    }
  }

  const std::string column_;
  const std::string delimiter_;
  const bool distinct_;
  // The accumulator unless it is null. Keeps its memory across keys.
  std::string value_;
  bool hasValue_{false};
};

// FieldCollectAgg: collects the elements of arrays. With distinct, it keeps
// one of equal elements: for arrays, maps and rows, the first, compared as
// Paimon Java's generated RecordEqualiser does, and else in the order of
// Java's HashSet.
class CollectAggregator final : public PaimonFieldAggregator {
 public:
  CollectAggregator(
      std::string column,
      TypePtr elementType,
      bool distinct,
      bool reverseSwapsInputs)
      : column_(std::move(column)),
        elementType_(std::move(elementType)),
        distinct_(distinct),
        reverseSwapsInputs_(reverseSwapsInputs),
        constructed_(
            elementType_->kind() == TypeKind::ARRAY ||
            elementType_->kind() == TypeKind::MAP ||
            elementType_->kind() == TypeKind::ROW) {}

  void reset() override {
    setNull();
  }

  void add(const BaseVector& input, vector_size_t row) override {
    if (!distinct_) {
      appendArray(input, row, /*front=*/false);
      return;
    }
    const auto array = readArray(input, row);
    assign(mergeDistinct(accumulator(), array.has_value() ? &*array : nullptr));
  }

  void addReversed(const BaseVector& input, vector_size_t row) override {
    if (!distinct_) {
      appendArray(input, row, /*front=*/reverseSwapsInputs_);
      return;
    }
    const auto array = readArray(input, row);
    const auto* inputElements = array.has_value() ? &*array : nullptr;
    if (reverseSwapsInputs_) {
      assign(mergeDistinct(inputElements, accumulator()));
    } else {
      assign(mergeDistinct(accumulator(), inputElements));
    }
  }

  // FieldCollectAgg.retract: each retracted element removes the first equal
  // element.
  void retract(const BaseVector& input, vector_size_t row) override {
    const auto retracted = readArray(input, row);
    if (!hasElements_ || !retracted.has_value() || retracted->empty()) {
      return;
    }
    auto remaining = *retracted;
    std::vector<ValueRef> elements;
    for (const auto& element : elements_) {
      const auto it = std::find_if(
          remaining.begin(), remaining.end(), [&](const ValueRef& value) {
            return retractEquals(value, element);
          });
      if (it == remaining.end()) {
        elements.push_back(element);
      } else {
        // Java removes the retracted element that matches from its list, so
        // that each retracted element removes one element: [1, 1, 2] minus
        // [1] is [1, 2].
        remaining.erase(it);
      }
    }
    elements_ = std::move(elements);
  }

  void set(const BaseVector& input, vector_size_t row) override {
    assign(readArray(input, row));
  }

  void write(vector_size_t row, BaseVector& output) const override {
    if (!hasElements_) {
      output.setNull(row, true);
      return;
    }
    writeArray(elements_, row, output);
  }

 private:
  // Returns the elements of the accumulator, or nullptr for a null
  // accumulator.
  const std::vector<ValueRef>* accumulator() const {
    return hasElements_ ? &elements_ : nullptr;
  }

  void setNull() {
    elements_.clear();
    hasElements_ = false;
  }

  // Makes 'elements' the accumulator, or a null accumulator for nullopt.
  void assign(std::optional<std::vector<ValueRef>> elements) {
    if (!elements.has_value()) {
      setNull();
      return;
    }
    elements_ = std::move(*elements);
    hasElements_ = true;
  }

  // FieldCollectAgg.agg without distinct, in place: appends the elements of
  // the array at row 'row' of 'input' to the accumulator, or puts them first
  // if 'front'. A null array leaves the accumulator as it is.
  void appendArray(const BaseVector& input, vector_size_t row, bool front) {
    if (isNullAt(input, row)) {
      return;
    }
    const auto* array = input.wrappedVector()->asUnchecked<ArrayVector>();
    const auto index = input.wrappedIndex(row);
    const auto offset = array->offsetAt(index);
    const auto size = array->sizeAt(index);
    const auto* elements = array->elements().get();
    const auto position = front ? 0 : elements_.size();
    elements_.insert(
        elements_.begin() + static_cast<std::ptrdiff_t>(position),
        size,
        ValueRef{});
    for (vector_size_t i = 0; i < size; ++i) {
      elements_[position + i] = {elements, offset + i};
    }
    hasElements_ = true;
  }

  // FieldCollectAgg.agg with distinct of 'accumulator' and 'input', where
  // nullptr stands for a null array.
  std::optional<std::vector<ValueRef>> mergeDistinct(
      const std::vector<ValueRef>* accumulator,
      const std::vector<ValueRef>* input) const {
    if (accumulator == nullptr && input == nullptr) {
      return std::nullopt;
    }
    std::vector<ValueRef> elements;
    if (accumulator != nullptr) {
      elements = *accumulator;
    }
    if (constructed_) {
      // Keeps every element of the accumulator.
      if (input != nullptr) {
        for (const auto& element : *input) {
          if (!containsEqual(elements, element)) {
            elements.push_back(element);
          }
        }
      }
      return elements;
    }
    if (input != nullptr) {
      elements.insert(elements.end(), input->begin(), input->end());
    }
    return distinctElements(elements);
  }

  // Returns one of the equal values of 'values', in the order of Java's
  // HashSet.
  std::vector<ValueRef> distinctElements(
      const std::vector<ValueRef>& values) const {
    if (comparesByIdentity(*elementType_)) {
      // Only nulls are equal.
      std::vector<ValueRef> distinct;
      bool hasNull{false};
      for (const auto& value : values) {
        if (value.isNull()) {
          if (hasNull) {
            continue;
          }
          hasNull = true;
        }
        distinct.push_back(value);
      }
      return distinct;
    }
    const ValueKeys keys(*elementType_, values);
    PaimonHashMap set(keys);
    for (int32_t i = 0; i < static_cast<int32_t>(values.size()); ++i) {
      set.put(i);
    }
    std::vector<ValueRef> distinct;
    for (const auto node : set.nodes()) {
      distinct.push_back(keys.valueOf(set.keyOf(node)));
    }
    return distinct;
  }

  // FieldCollectAgg.contains: whether 'values' has an element that the
  // generated RecordEqualiser finds equal to 'element'.
  bool containsEqual(
      const std::vector<ValueRef>& values,
      const ValueRef& element) const {
    if (element.isNull()) {
      return std::any_of(values.begin(), values.end(), [](const auto& value) {
        return value.isNull();
      });
    }
    for (const auto& value : values) {
      if (value.isNull()) {
        // Java fails to compare a null row, which unlike other elements it
        // does not wrap in a row.
        VELOX_USER_CHECK_NE(
            elementType_->kind(),
            TypeKind::ROW,
            "Paimon aggregate function collect cannot compare a null row of "
            "column {} with a row, as Paimon Java cannot",
            column_);
        continue;
      }
      if (generatedEquals(*elementType_, value, element)) {
        return true;
      }
    }
    return false;
  }

  // FieldCollectAgg.equals of a retracted element and an element.
  bool retractEquals(const ValueRef& left, const ValueRef& right) const {
    const bool leftNull = left.isNull();
    const bool rightNull = right.isNull();
    if (leftNull || rightNull) {
      return leftNull && rightNull;
    }
    if (constructed_) {
      // Without distinct, Java calls equals of ColumnarArray, ColumnarMap or
      // ColumnarRow, which throws.
      VELOX_USER_CHECK(
          distinct_,
          "Paimon aggregate function collect cannot retract arrays, maps or "
          "rows of column {} unless 'fields.{}.distinct' is true, as Paimon "
          "Java cannot",
          column_,
          column_);
      return generatedEquals(*elementType_, left, right);
    }
    // Binaries, the only other elements that Java compares by identity: a
    // retracted binary, which Java reads from the retracted row as a new
    // byte[], is never the object of an element of the accumulator.
    if (comparesByIdentity(*elementType_)) {
      return false;
    }
    return javaEquals(*elementType_, left, right);
  }

  const std::string column_;
  const TypePtr elementType_;
  const bool distinct_;
  // Whether addReversed() swaps the accumulator and the input, as it does for
  // other functions, rather than merging them in order as
  // FieldCollectAgg.aggReversed does. Java's FieldIgnoreRetractAgg does not
  // forward aggReversed, so it swaps them with ignore-retract.
  const bool reverseSwapsInputs_;
  // Whether the elements are arrays, maps or rows, which distinct compares
  // with the generated RecordEqualiser.
  const bool constructed_;
  // Elements of the accumulator unless it is null. Keeps its memory across
  // keys.
  std::vector<ValueRef> elements_;
  bool hasElements_{false};
};

// Returns the map at row 'row' of 'input', or nullopt for a null.
std::optional<std::vector<MapEntry>> readMap(
    const BaseVector& input,
    vector_size_t row) {
  if (isNullAt(input, row)) {
    return std::nullopt;
  }
  return mapEntries({&input, row});
}

// Base of FieldMergeMapAgg and FieldMergeMapWithKeyTimeAgg, whose accumulator
// is a map.
class MapAggregator : public PaimonFieldAggregator {
 public:
  MapAggregator(std::string function, std::string column, const TypePtr& type)
      : function_(std::move(function)),
        column_(std::move(column)),
        keyType_(type->childAt(0)) {}

  void reset() override {
    entries_.reset();
  }

  void add(const BaseVector& input, vector_size_t row) override {
    entries_ = merge(entries_, readMap(input, row));
  }

  void addReversed(const BaseVector& input, vector_size_t row) override {
    entries_ = merge(readMap(input, row), entries_);
  }

  void retract(const BaseVector& /*input*/, vector_size_t /*row*/) override {
    failRetract(function_, column_);
  }

  void set(const BaseVector& input, vector_size_t row) override {
    entries_ = readMap(input, row);
  }

  void write(vector_size_t row, BaseVector& output) const override {
    if (!entries_.has_value()) {
      output.setNull(row, true);
      return;
    }
    writeMap(*entries_, row, output);
  }

 protected:
  // FieldAggregator.agg of the function.
  virtual std::optional<std::vector<MapEntry>> merge(
      const std::optional<std::vector<MapEntry>>& accumulator,
      const std::optional<std::vector<MapEntry>>& input) const = 0;

  const std::string function_;
  const std::string column_;
  const TypePtr keyType_;
  // Entries of the accumulator, or nullopt for a null accumulator.
  std::optional<std::vector<MapEntry>> entries_;
};

// FieldMergeMapAgg: merges maps, a later value replacing the value of its
// key, in the order of Java's HashMap. Retracting removes the keys of the
// retracted map.
class MergeMapAggregator final : public MapAggregator {
 public:
  MergeMapAggregator(std::string column, const TypePtr& type)
      : MapAggregator(
            PaimonAggregateFunction::kMergeMap,
            std::move(column),
            type) {}

  void retract(const BaseVector& input, vector_size_t row) override {
    const auto retracted = readMap(input, row);
    if (!entries_.has_value() || !retracted.has_value() || retracted->empty()) {
      return;
    }
    JavaValueMap retractedKeys(*keyType_, function_);
    for (const auto& entry : *retracted) {
      retractedKeys.put(entry.key, {});
    }
    JavaValueMap map(*keyType_, function_);
    for (const auto& entry : *entries_) {
      if (!retractedKeys.contains(entry.key)) {
        map.put(entry.key, entry.value);
      }
    }
    entries_ = map.entries();
  }

 private:
  std::optional<std::vector<MapEntry>> merge(
      const std::optional<std::vector<MapEntry>>& accumulator,
      const std::optional<std::vector<MapEntry>>& input) const override {
    if (!accumulator.has_value() || !input.has_value()) {
      return accumulator.has_value() ? accumulator : input;
    }
    JavaValueMap map(*keyType_, function_);
    for (const auto* entries : {&*accumulator, &*input}) {
      for (const auto& entry : *entries) {
        map.put(entry.key, entry.value);
      }
    }
    return map.entries();
  }
};

// Decodes the UTF-8 character at 'position' of 'text' and moves 'position'
// past it, as Java's new String(bytes, UTF_8) does, which Paimon Java's
// BinaryString.toString falls back to for malformed UTF-8. Java replaces with
// one U+FFFD the longest prefix of a character that is cut short, a byte that
// starts no character, and a 3-byte character that encodes a surrogate.
char32_t nextCodePoint(std::string_view text, size_t& position) {
  int32_t codePoint;
  position += functions::decodeUtf8CodePointOrReplacement(
      text.data() + position, text.size() - position, codePoint);
  return codePoint;
}

// Compares UTF-8 strings as Java's String.compareTo compares the strings that
// Paimon Java's BinaryString.toString decodes from them: by UTF-16 code
// units, which order the characters U+E000 to U+FFFF after supplementary
// characters, whose code units are surrogates.
int32_t compareAsJavaStrings(std::string_view left, std::string_view right) {
  const auto utf16Order = [](char32_t codePoint) -> uint32_t {
    return codePoint >= 0xE000 && codePoint <= 0xFFFF ? codePoint + 0x110000
                                                      : codePoint;
  };
  size_t leftPosition{0};
  size_t rightPosition{0};
  while (leftPosition < left.size() && rightPosition < right.size()) {
    const auto leftOrder = utf16Order(nextCodePoint(left, leftPosition));
    const auto rightOrder = utf16Order(nextCodePoint(right, rightPosition));
    if (leftOrder != rightOrder) {
      return leftOrder < rightOrder ? -1 : 1;
    }
  }
  if (leftPosition < left.size()) {
    return 1;
  }
  return rightPosition < right.size() ? -1 : 0;
}

// FieldMergeMapWithKeyTimeAgg: merges maps of rows, a later row replacing the
// row of its key if its timestamp field, compared as a string, is larger, in
// the order of Java's HashMap. A null row removes its key, and a row with a
// null timestamp is skipped.
class MergeMapWithKeyTimeAggregator final : public MapAggregator {
 public:
  MergeMapWithKeyTimeAggregator(
      std::string column,
      const TypePtr& type,
      column_index_t timestampField)
      : MapAggregator(
            PaimonAggregateFunction::kMergeMapWithKeyTime,
            std::move(column),
            type),
        timestampField_(timestampField),
        timestampType_(type->childAt(1)->childAt(timestampField)) {}

 private:
  std::optional<std::vector<MapEntry>> merge(
      const std::optional<std::vector<MapEntry>>& accumulator,
      const std::optional<std::vector<MapEntry>>& input) const override {
    if (!accumulator.has_value()) {
      return input;
    }
    if (!input.has_value()) {
      return accumulator;
    }
    JavaValueMap map(*keyType_, function_);
    for (const auto& entry : *accumulator) {
      map.put(entry.key, entry.value);
    }
    for (const auto& entry : *input) {
      if (entry.value.isNull()) {
        map.remove(entry.key);
        continue;
      }
      const auto timestamp = rowField(entry.value, timestampField_);
      if (timestamp.isNull()) {
        continue;
      }
      const auto existing = map.get(entry.key);
      if (!existing.has_value() || existing->isNull()) {
        map.put(entry.key, entry.value);
        continue;
      }
      const auto existingTimestamp = rowField(*existing, timestampField_);
      if (existingTimestamp.isNull()) {
        map.put(entry.key, entry.value);
        continue;
      }
      const auto text = timestampString(timestamp);
      const auto existingText = timestampString(existingTimestamp);
      if (compareAsJavaStrings(text, existingText) > 0) {
        map.put(entry.key, entry.value);
      }
    }
    return map.entries();
  }

  // Returns the timestamp 'timestamp'. Java reads it with getString, which
  // fails for other types.
  StringView timestampString(const ValueRef& timestamp) const {
    VELOX_USER_CHECK_EQ(
        timestampType_->kind(),
        TypeKind::VARCHAR,
        "Paimon aggregate function merge_map_with_keytime cannot compare the "
        "timestamp fields of column {} unless they are strings, as Paimon Java "
        "cannot",
        column_);
    return valueAt<StringView>(timestamp);
  }

  const column_index_t timestampField_;
  const TypePtr timestampType_;
};

// FieldNestedUpdateAgg: merges arrays of rows, a nested table, taking no more
// rows once it has count-limit. With a nested key, a later row replaces the
// row of its key, in the order of Java's HashMap: for the nested key 'name',
// [(apple, 2), (milk, 1)] merged with [(milk, 5), (bread, 1)] has the rows
// (apple, 2), (milk, 5) and (bread, 1). Without a nested key, it appends the
// rows. Retracting removes the rows of the keys of the retracted rows, or
// without a nested key, the rows equal to them.
class NestedUpdateAggregator final : public PaimonFieldAggregator {
 public:
  NestedUpdateAggregator(
      RowTypePtr rowType,
      std::vector<column_index_t> keyFields,
      std::vector<NestedKeyType> keyTypes,
      int32_t countLimit)
      : rowType_(std::move(rowType)),
        keyFields_(std::move(keyFields)),
        keyTypes_(std::move(keyTypes)),
        countLimit_(countLimit) {}

  void reset() override {
    rows_.reset();
  }

  void add(const BaseVector& input, vector_size_t row) override {
    rows_ = merge(rows_, readArray(input, row));
  }

  void addReversed(const BaseVector& input, vector_size_t row) override {
    rows_ = merge(readArray(input, row), rows_);
  }

  void retract(const BaseVector& input, vector_size_t row) override {
    const auto retracted = readArray(input, row);
    if (!rows_.has_value() || !retracted.has_value()) {
      return;
    }
    if (keyFields_.empty()) {
      auto rows = nonNullValues(*rows_);
      for (const auto& retractedRow : nonNullValues(*retracted)) {
        std::erase_if(rows, [&](const ValueRef& value) {
          return generatedRowEquals(*rowType_, value, retractedRow);
        });
      }
      rows_ = std::move(rows);
      return;
    }
    NestedKeyMap map(keyTypes_);
    std::vector<ValueRef> rows;
    std::vector<ValueRef> key;
    for (const auto& value : nonNullValues(*rows_)) {
      keyOf(value, key);
      const auto [node, inserted] = map.put(key);
      if (inserted) {
        rows.push_back(value);
      } else {
        rows[node] = value;
      }
    }
    for (const auto& retractedRow : nonNullValues(*retracted)) {
      keyOf(retractedRow, key);
      map.remove(key);
    }
    rows_ = inOrder(map, rows);
  }

  void set(const BaseVector& input, vector_size_t row) override {
    rows_ = readArray(input, row);
  }

  void write(vector_size_t row, BaseVector& output) const override {
    if (!rows_.has_value()) {
      output.setNull(row, true);
      return;
    }
    writeArray(*rows_, row, output);
  }

 private:
  // Sets 'key' to the nested key of the row 'row' of the nested table: the
  // values of its nested key fields.
  void keyOf(const ValueRef& row, std::vector<ValueRef>& key) const {
    key.clear();
    for (const auto field : keyFields_) {
      key.push_back(rowField(row, field));
    }
  }

  // Returns 'rows', the row of each node of 'map', in Java's order of 'map'.
  static std::vector<ValueRef> inOrder(
      const NestedKeyMap& map,
      const std::vector<ValueRef>& rows) {
    std::vector<ValueRef> ordered;
    for (const auto node : map.nodes()) {
      ordered.push_back(rows[node]);
    }
    return ordered;
  }

  // FieldNestedUpdateAgg.agg: takes the rows of 'accumulator', then those of
  // 'input' until the nested table has count-limit rows. With a nested key,
  // keeps the last row of each key.
  std::optional<std::vector<ValueRef>> merge(
      const std::optional<std::vector<ValueRef>>& accumulator,
      const std::optional<std::vector<ValueRef>>& input) const {
    if (!accumulator.has_value() || !input.has_value()) {
      return accumulator.has_value() ? accumulator : input;
    }
    // Counts the null rows of the accumulator, unlike the rows it takes.
    const auto size = static_cast<int64_t>(accumulator->size());
    if (size >= countLimit_) {
      return accumulator;
    }
    auto rows = nonNullValues(*accumulator);
    auto remaining = countLimit_ - size;
    for (const auto& value : *input) {
      if (remaining == 0) {
        break;
      }
      if (!value.isNull()) {
        rows.push_back(value);
        --remaining;
      }
    }
    if (keyFields_.empty()) {
      return rows;
    }
    NestedKeyMap map(keyTypes_);
    std::vector<ValueRef> latest;
    std::vector<ValueRef> key;
    for (const auto& value : rows) {
      keyOf(value, key);
      const auto [node, inserted] = map.put(key);
      if (inserted) {
        latest.push_back(value);
      } else {
        latest[node] = value;
      }
    }
    return inOrder(map, latest);
  }

  // Type of the rows of the nested table.
  const RowTypePtr rowType_;
  // Indices of the nested key fields in 'rowType_', or empty without a nested
  // key.
  const std::vector<column_index_t> keyFields_;
  // Types of the nested key fields.
  const std::vector<NestedKeyType> keyTypes_;
  // Number of rows of the nested table from which merging takes no more.
  const int64_t countLimit_;
  // Rows of the accumulator, or nullopt for a null accumulator.
  std::optional<std::vector<ValueRef>> rows_;
};

// FieldNestedPartialUpdateAgg: merges arrays of rows by nested key, each
// field of the row of a key taking the last non-null value of the field in
// the rows of the key, in the order of Java's HashMap: for the nested key
// 'name', [(milk, 1, a)] merged with [(milk, null, b)] has the row
// (milk, 1, b).
class NestedPartialUpdateAggregator final : public PaimonFieldAggregator {
 public:
  NestedPartialUpdateAggregator(
      std::string column,
      std::vector<column_index_t> keyFields,
      std::vector<NestedKeyType> keyTypes)
      : column_(std::move(column)),
        keyFields_(std::move(keyFields)),
        keyTypes_(std::move(keyTypes)) {}

  void reset() override {
    rows_.reset();
  }

  void add(const BaseVector& input, vector_size_t row) override {
    rows_ = merge(rows_, read(input, row));
  }

  void addReversed(const BaseVector& input, vector_size_t row) override {
    rows_ = merge(read(input, row), rows_);
  }

  void retract(const BaseVector& /*input*/, vector_size_t /*row*/) override {
    failRetract(PaimonAggregateFunction::kNestedPartialUpdate, column_);
  }

  void set(const BaseVector& input, vector_size_t row) override {
    rows_ = read(input, row);
  }

  void write(vector_size_t row, BaseVector& output) const override {
    if (!rows_.has_value()) {
      output.setNull(row, true);
      return;
    }
    auto* array = output.asUnchecked<ArrayVector>();
    auto* elements = array->elements()->asUnchecked<RowVector>();
    const auto offset = elements->size();
    const auto& rows = *rows_;
    const auto numRows = static_cast<vector_size_t>(rows.size());
    elements->resize(offset + numRows);
    for (vector_size_t i = 0; i < numRows; ++i) {
      elements->setNull(offset + i, !rows[i].has_value());
    }
    // Copies each field of the rows. The fields of a null row are null.
    for (column_index_t field = 0; field < elements->childrenSize(); ++field) {
      copyValues(
          numRows,
          [&](vector_size_t i) -> ValueRef {
            return rows[i].has_value() ? (*rows[i])[field] : ValueRef{};
          },
          offset,
          *elements->childAt(field));
    }
    array->setOffsetAndSize(row, offset, numRows);
    array->setNull(row, false);
  }

 private:
  // A row of the accumulator: nullopt for a null, or else its fields, which
  // can come from different input rows.
  using NestedRow = std::optional<std::vector<ValueRef>>;

  // Returns the rows of the nested table at row 'row' of 'input', or nullopt
  // for a null array.
  static std::optional<std::vector<NestedRow>> read(
      const BaseVector& input,
      vector_size_t row) {
    const auto elements = readArray(input, row);
    if (!elements.has_value()) {
      return std::nullopt;
    }
    std::vector<NestedRow> rows;
    for (const auto& element : *elements) {
      if (element.isNull()) {
        rows.emplace_back(std::nullopt);
      } else {
        rows.emplace_back(rowFields(element));
      }
    }
    return rows;
  }

  // FieldNestedPartialUpdateAgg.agg: starts a row of null fields for each new
  // nested key, then sets on it the non-null fields of the rows of the key,
  // first of 'accumulator', then of 'input'. Skips null rows.
  std::optional<std::vector<NestedRow>> merge(
      const std::optional<std::vector<NestedRow>>& accumulator,
      const std::optional<std::vector<NestedRow>>& input) const {
    if (!accumulator.has_value() || !input.has_value()) {
      return accumulator.has_value() ? accumulator : input;
    }
    NestedKeyMap map(keyTypes_);
    // Merged rows by node.
    std::vector<std::vector<ValueRef>> merged;
    std::vector<ValueRef> key;
    for (const auto* rows : {&*accumulator, &*input}) {
      for (const auto& nestedRow : *rows) {
        if (!nestedRow.has_value()) {
          continue;
        }
        key.clear();
        for (const auto field : keyFields_) {
          key.push_back((*nestedRow)[field]);
        }
        const auto [node, inserted] = map.computeIfAbsent(key);
        if (inserted) {
          merged.emplace_back(nestedRow->size());
        }
        for (size_t field = 0; field < nestedRow->size(); ++field) {
          if (!(*nestedRow)[field].isNull()) {
            merged[node][field] = (*nestedRow)[field];
          }
        }
      }
    }
    std::vector<NestedRow> rows;
    for (const auto node : map.nodes()) {
      rows.emplace_back(std::move(merged[node]));
    }
    return rows;
  }

  // Name of the column, for errors.
  const std::string column_;
  // Indices of the nested key fields in the rows of the nested table.
  const std::vector<column_index_t> keyFields_;
  // Types of the nested key fields.
  const std::vector<NestedKeyType> keyTypes_;
  // Rows of the accumulator, or nullopt for a null accumulator.
  std::optional<std::vector<NestedRow>> rows_;
};

// Returns the indices of the fields that 'nestedKey' names in 'rowType', the
// type of the rows of the nested table in 'column', and fails for a field
// that is missing or whose BinaryRow layout Velox cannot write. A name is a
// direct field of 'rowType', which Paimon Java finds with indexOf, so a path
// such as 'info.sku' is a missing field.
std::vector<column_index_t> nestedKeyFields(
    const std::string& function,
    const std::string& column,
    const RowType& rowType,
    const std::vector<std::string>& nestedKey) {
  std::vector<column_index_t> fields;
  for (const auto& name : nestedKey) {
    const auto field = rowType.getChildIdxIfExists(name);
    VELOX_USER_CHECK(
        field.has_value(),
        "Paimon aggregate function {} names an unknown nested key field of "
        "column {}: {}",
        function,
        column,
        name);
    const auto& type = *rowType.childAt(*field);
    switch (type.kind()) {
      case TypeKind::BOOLEAN:
      case TypeKind::TINYINT:
      case TypeKind::SMALLINT:
      case TypeKind::INTEGER:
      case TypeKind::BIGINT:
      case TypeKind::HUGEINT:
      case TypeKind::REAL:
      case TypeKind::DOUBLE:
      case TypeKind::VARCHAR:
      case TypeKind::VARBINARY:
        break;
      case TypeKind::TIMESTAMP:
      case TypeKind::ARRAY:
      case TypeKind::MAP:
      case TypeKind::ROW:
        // Java writes timestamps by their precision, which Velox types do
        // not have, and nested values in layouts writeBinaryRow() lacks.
        VELOX_NYI(
            "Paimon merge-on-read does not support nested key fields of type "
            "{} for aggregate function {}: {}",
            type.toString(),
            function,
            name);
      case TypeKind::UNKNOWN:
      case TypeKind::FUNCTION:
      case TypeKind::OPAQUE:
      case TypeKind::INVALID:
        // No Paimon type maps to these types.
        VELOX_UNREACHABLE(
            "Unexpected type of a nested key field: {}", type.toString());
      default:
        VELOX_FAIL("Unknown TypeKind: {}", static_cast<int>(type.kind()));
    }
    fields.push_back(*field);
  }
  return fields;
}

std::vector<NestedKeyType> fieldTypes(
    const RowType& rowType,
    const std::vector<column_index_t>& fields) {
  std::vector<NestedKeyType> types;
  types.reserve(fields.size());
  for (const auto field : fields) {
    types.emplace_back(rowType.childAt(field));
  }
  return types;
}

} // namespace

std::unique_ptr<PaimonFieldAggregator> createCollectionAggregator(
    const PaimonTableHandle::MergeOptions::FieldAggregation& aggregation,
    const std::string& column,
    const TypePtr& type) {
  const auto& function = aggregation.function;
  // Java also rejects CHAR and VARCHAR(n), which Velox types cannot tell
  // apart.
  if (function == PaimonAggregateFunction::kListAgg) {
    VELOX_USER_CHECK_EQ(
        type->kind(),
        TypeKind::VARCHAR,
        "Paimon aggregate function {} does not support the type of column "
        "{}: {}",
        function,
        column,
        type->toString());
    return std::make_unique<ListAggAggregator>(
        column, aggregation.listAggDelimiter, aggregation.distinct);
  }
  if (function == PaimonAggregateFunction::kCollect) {
    VELOX_USER_CHECK_EQ(
        type->kind(),
        TypeKind::ARRAY,
        "Paimon aggregate function {} does not support the type of column "
        "{}: {}",
        function,
        column,
        type->toString());
    return std::make_unique<CollectAggregator>(
        column,
        type->childAt(0),
        aggregation.distinct,
        /*reverseSwapsInputs=*/aggregation.ignoreRetract);
  }
  if (function == PaimonAggregateFunction::kMergeMap) {
    VELOX_USER_CHECK_EQ(
        type->kind(),
        TypeKind::MAP,
        "Paimon aggregate function {} does not support the type of column "
        "{}: {}",
        function,
        column,
        type->toString());
    return std::make_unique<MergeMapAggregator>(column, type);
  }
  if (function == PaimonAggregateFunction::kMergeMapWithKeyTime) {
    VELOX_USER_CHECK_EQ(
        type->kind(),
        TypeKind::MAP,
        "Paimon aggregate function {} does not support the type of column "
        "{}: {}",
        function,
        column,
        type->toString());
    VELOX_USER_CHECK_EQ(
        type->childAt(1)->kind(),
        TypeKind::ROW,
        "Paimon aggregate function {} does not support the type of column "
        "{}: {}",
        function,
        column,
        type->toString());
    VELOX_USER_CHECK_GE(
        type->childAt(1)->size(),
        2u,
        "Paimon aggregate function {} does not support the type of column "
        "{}: {}",
        function,
        column,
        type->toString());
    const auto& valueType = type->childAt(1)->asRow();
    // The last field, unless 'ts-field' names one.
    auto timestampField = static_cast<column_index_t>(valueType.size() - 1);
    if (aggregation.tsField.has_value()) {
      const auto field = valueType.getChildIdxIfExists(*aggregation.tsField);
      VELOX_USER_CHECK(
          field.has_value(),
          "Paimon aggregate function merge_map_with_keytime names an unknown "
          "timestamp field of column {}: {}",
          column,
          *aggregation.tsField);
      timestampField = *field;
    }
    return std::make_unique<MergeMapWithKeyTimeAggregator>(
        column, type, timestampField);
  }
  if (function == PaimonAggregateFunction::kNestedUpdate ||
      function == PaimonAggregateFunction::kNestedPartialUpdate) {
    if (function == PaimonAggregateFunction::kNestedPartialUpdate) {
      VELOX_USER_CHECK(
          !aggregation.nestedKey.empty(),
          "Paimon aggregate function nested_partial_update needs the option "
          "'{}'",
          PaimonTableOptions::fieldNestedKey(column));
    }
    // The column is a nested table, an array of rows, and the nested key
    // names fields of these rows.
    VELOX_USER_CHECK_EQ(
        type->kind(),
        TypeKind::ARRAY,
        "Paimon aggregate function {} does not support the type of column "
        "{}: {}",
        function,
        column,
        type->toString());
    VELOX_USER_CHECK_EQ(
        type->childAt(0)->kind(),
        TypeKind::ROW,
        "Paimon aggregate function {} does not support the type of column "
        "{}: {}",
        function,
        column,
        type->toString());
    const auto rowType = asRowType(type->childAt(0));
    auto keyFields =
        nestedKeyFields(function, column, *rowType, aggregation.nestedKey);
    auto keyTypes = fieldTypes(*rowType, keyFields);
    if (function == PaimonAggregateFunction::kNestedUpdate) {
      return std::make_unique<NestedUpdateAggregator>(
          rowType,
          std::move(keyFields),
          std::move(keyTypes),
          aggregation.countLimit);
    }
    return std::make_unique<NestedPartialUpdateAggregator>(
        column, std::move(keyFields), std::move(keyTypes));
  }
  // Not a collection function. PaimonFieldAggregator::create tries the other
  // families, and fails for a function that none of them has.
  return nullptr;
}

} // namespace facebook::velox::connector::paimon::aggregate
