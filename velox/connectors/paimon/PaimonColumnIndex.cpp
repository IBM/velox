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
#include "velox/connectors/paimon/PaimonColumnIndex.h"

#include <algorithm>

namespace facebook::velox::connector::paimon {

// static
int64_t PaimonColumnIndex::timestampValue(
    const Timestamp& timestamp,
    int32_t precision) {
  return precision <= 3 ? timestamp.toMillis() : timestamp.toMicros();
}

// static
template <typename T>
void PaimonColumnIndex::reserveValues(
    size_t numValues,
    memory::MemoryPool* pool,
    BufferPtr& buffer) {
  const auto size = buffer == nullptr ? 0 : buffer->size() / sizeof(T);
  if (numValues <= size) {
    return;
  }
  const auto newSize = std::max<size_t>(numValues, 2 * size);
  if (buffer == nullptr) {
    buffer = AlignedBuffer::allocate<T>(newSize, pool);
  } else {
    AlignedBuffer::reallocate<T>(&buffer, newSize);
  }
}

template void PaimonColumnIndex::reserveValues<uint32_t>(
    size_t numValues,
    memory::MemoryPool* pool,
    BufferPtr& buffer);
template void PaimonColumnIndex::reserveValues<int64_t>(
    size_t numValues,
    memory::MemoryPool* pool,
    BufferPtr& buffer);

} // namespace facebook::velox::connector::paimon
