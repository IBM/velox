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
#include "velox/exec/sort/PrefixSort.h"

#include "velox/exec/sort/RowSorter.h"

namespace facebook::velox::exec {

// static.
void PrefixSort::sort(
    const RowContainer* rowContainer,
    const std::vector<CompareFlags>& compareFlags,
    const velox::common::PrefixSortConfig& config,
    memory::MemoryPool* pool,
    std::span<char*> rows,
    const folly::CancellationToken& cancellationToken) {
  RowSorter(
      rowContainer,
      {.compareFlags = compareFlags, .prefixSortConfig = config},
      pool)
      .sort(rows, cancellationToken);
}

// static.
uint64_t PrefixSort::maxRequiredBytes(
    const RowContainer* rowContainer,
    const std::vector<CompareFlags>& compareFlags,
    const velox::common::PrefixSortConfig& config,
    memory::MemoryPool* pool) {
  return RowSorter(
             rowContainer,
             {.compareFlags = compareFlags, .prefixSortConfig = config},
             pool)
      .maxRequiredBytes();
}

} // namespace facebook::velox::exec
