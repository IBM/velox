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
#include "velox/exec/sort/NormalizedKeyBuffer.h"

namespace facebook::velox::exec {

NormalizedKeyBuffer::NormalizedKeyBuffer(
    const NormalizedKeyLayout& layout,
    size_t numRows,
    memory::MemoryPool* pool)
    : layout_(layout), numRows_(numRows) {
  // No rows need no entries, and the pool cannot allocate 0 pages.
  if (numRows_ == 0) {
    return;
  }

  // Allocate the entries in one piece.
  pool->allocateContiguous(
      memory::AllocationTraits::numPages(numRows_ * layout_.entrySize),
      allocation_);
  entries_ = allocation_.data<char>();
}

// static
uint64_t NormalizedKeyBuffer::requiredBytes(
    const NormalizedKeyLayout& layout,
    size_t numRows) {
  return memory::AllocationTraits::pageBytes(
      memory::AllocationTraits::numPages(numRows * layout.entrySize));
}

} // namespace facebook::velox::exec
