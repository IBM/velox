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

#include <vector>

#include "velox/connectors/paimon/compact/Levels.h"

namespace facebook::velox::connector::paimon::compact {

/// Data files that a compaction removes from and adds to the levels of a
/// bucket, as Paimon Java's CompactResult holds them.
struct CompactionResult {
  /// Files that the compaction removes.
  std::vector<DataFilePtr> filesToRemove;

  /// Files that the compaction adds. A file that the compaction moves to
  /// another level is in 'filesToRemove' at its old level and here at its new
  /// one.
  std::vector<DataFilePtr> filesToAdd;

  /// Changelog files that the compaction writes.
  std::vector<DataFilePtr> changelog{};

  /// Appends the files of 'other'.
  void merge(const CompactionResult& other);
};

} // namespace facebook::velox::connector::paimon::compact
