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

#include <folly/CancellationToken.h>

#include <optional>
#include <span>

#include "velox/common/base/PrefixSortConfig.h"
#include "velox/exec/RowContainer.h"

namespace facebook::velox::exec {

/// Sorts rows of a RowContainer with RowSorter and the given prefix sort
/// config. Kept for the callers that do not use RowSorter yet.
class PrefixSort {
 public:
  /// Same as RowSorter::sort() with 'config'.
  static void sort(
      const RowContainer* rowContainer,
      const std::vector<CompareFlags>& compareFlags,
      const velox::common::PrefixSortConfig& config,
      memory::MemoryPool* pool,
      std::span<char*> rows,
      const folly::CancellationToken& cancellationToken = {});

  /// Same as RowSorter::maxRequiredBytes() with 'config'.
  static uint64_t maxRequiredBytes(
      const RowContainer* rowContainer,
      const std::vector<CompareFlags>& compareFlags,
      const velox::common::PrefixSortConfig& config,
      memory::MemoryPool* pool);
};
} // namespace facebook::velox::exec
