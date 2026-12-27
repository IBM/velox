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
#include "velox/connectors/paimon/PaimonChars.h"

#include <algorithm>
#include <string>
#include <string_view>

#include "velox/common/base/Exceptions.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/SelectivityVector.h"

namespace facebook::velox::connector::paimon {
namespace {

// Returns the number of characters of 'text', as Paimon Java's
// BinaryString.numChars() counts them: UTF-8 code points, not bytes.
int32_t numChars(std::string_view text) {
  int32_t count{0};
  for (const auto byte : text) {
    // Counts the first byte of each character and skips its continuation
    // bytes, which UTF-8 marks as 10xxxxxx.
    if ((static_cast<uint8_t>(byte) & 0xC0) != 0x80) {
      ++count;
    }
  }
  return count;
}

} // namespace

VectorPtr padPaimonChars(
    const VectorPtr& values,
    int32_t charLength,
    memory::MemoryPool* pool) {
  VELOX_CHECK_GT(charLength, 0, "Length of a Paimon CHAR must be positive");
  VELOX_CHECK_EQ(
      values->typeKind(),
      TypeKind::VARCHAR,
      "Paimon CHAR values must be VARCHAR");
  const auto numRows = values->size();
  const SelectivityVector rows(numRows);
  const DecodedVector decoded(*values, rows);
  const auto length = [&](vector_size_t row) {
    const auto value = decoded.valueAt<StringView>(row);
    return numChars(std::string_view(value.data(), value.size()));
  };
  bool needsPadding{false};
  for (vector_size_t row = 0; row < numRows && !needsPadding; ++row) {
    needsPadding = !decoded.isNullAt(row) && length(row) < charLength;
  }
  if (!needsPadding) {
    return values;
  }
  auto padded =
      BaseVector::create<FlatVector<StringView>>(VARCHAR(), numRows, pool);
  std::string value;
  for (vector_size_t row = 0; row < numRows; ++row) {
    if (decoded.isNullAt(row)) {
      padded->setNull(row, true);
      continue;
    }
    const auto text = decoded.valueAt<StringView>(row);
    value.assign(text.data(), text.size());
    value.append(std::max(charLength - length(row), 0), ' ');
    padded->set(row, StringView(value));
  }
  return padded;
}

} // namespace facebook::velox::connector::paimon
