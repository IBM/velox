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

#include <cstdint>
#include <vector>

#include "velox/connectors/paimon/compact/CompactionResult.h"
#include "velox/connectors/paimon/compact/Levels.h"

namespace facebook::velox::connector::paimon::compact {

/// Returns 'file' at level 'level', as Paimon Java's DataFileMeta.upgrade()
/// returns it.
DataFilePtr upgradeFile(const DataFilePtr& file, int32_t level);

/// Writes the files of compactions, as Paimon Java's CompactRewriter.
class CompactRewriter {
 public:
  virtual ~CompactRewriter() = default;

  /// Merges the sorted runs of 'sections' into files of level 'outputLevel'.
  /// The key ranges of the sections do not overlap, and the sections are in
  /// key order. Drops DELETE and UPDATE_BEFORE rows if 'dropDelete'.
  virtual CompactionResult rewrite(
      int32_t outputLevel,
      bool dropDelete,
      const std::vector<std::vector<SortedRun>>& sections) = 0;

  /// Moves 'file' to level 'outputLevel' without rewriting it.
  virtual CompactionResult upgrade(
      int32_t outputLevel,
      const DataFilePtr& file);
};

} // namespace facebook::velox::connector::paimon::compact
