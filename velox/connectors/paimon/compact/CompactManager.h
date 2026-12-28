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
#include <memory>
#include <optional>

#include "velox/connectors/paimon/compact/CompactRewriter.h"
#include "velox/connectors/paimon/compact/CompactStrategy.h"
#include "velox/connectors/paimon/compact/CompactionResult.h"
#include "velox/connectors/paimon/compact/KeyComparator.h"
#include "velox/connectors/paimon/compact/Levels.h"

namespace facebook::velox::connector::paimon::compact {

/// Keeps the levels of a bucket of a primary-key table and compacts them, as
/// Paimon Java's MergeTreeCompactManager does, but in the calling thread
/// rather than on an executor.
class CompactManager {
 public:
  /// Settings of the compactions, from the table options.
  struct Options {
    /// Size in bytes below which a file of a section of one sorted run merges
    /// with the files next to it rather than moves to the output level. Zero
    /// moves files of any size.
    int64_t compactionFileSize{0};

    /// Rewrites every file that a compaction picks, and lets a full compaction
    /// rewrite the files of the highest level alone.
    bool forceRewriteAllFiles{false};

    /// Keeps DELETE and UPDATE_BEFORE rows in every level. By default, a
    /// compaction drops them once its output is the oldest data of the bucket,
    /// as no older row is left for them to delete. That does not hold for a
    /// chain table ('chain-table.enabled'), whose reads merge the bucket with
    /// the same bucket of earlier partitions: dropping a delete would bring
    /// back the row that it deletes in an earlier partition.
    bool forceKeepDelete{false};
  };

  /// 'strategy' picks the files of 'levels' to compact, 'comparator' orders
  /// their keys, and 'rewriter' writes the files of the compactions.
  CompactManager(
      Levels levels,
      std::unique_ptr<CompactStrategy> strategy,
      KeyComparator comparator,
      std::unique_ptr<CompactRewriter> rewriter,
      const Options& options);

  /// Adds 'file' to level 'file->level', which may be any level. A file that a
  /// write flushes is in level 0. A file of another commit may be in a higher
  /// level: an overwrite of an empty partition commits as an append, and may
  /// have compacted its files before it commits, so a writer that follows the
  /// appends of a table, as Paimon Java's dedicated compaction does, adds them
  /// in the levels that they are in.
  void addNewFile(const DataFilePtr& file);

  /// Picks files to compact, or all files if 'fullCompaction', compacts them
  /// and updates the levels. Returns the files that the compaction removed
  /// and added, or nullopt if it picked no files.
  std::optional<CompactionResult> compact(bool fullCompaction);

  const Levels& levels() const {
    return levels_;
  }

 private:
  const Options options_;
  // Picks the files of the compactions that are not full.
  const std::unique_ptr<CompactStrategy> strategy_;
  // Orders the keys of the files, to split them into sections that overlap.
  const KeyComparator comparator_;
  // Writes the files of the compactions.
  const std::unique_ptr<CompactRewriter> rewriter_;
  // Files of the bucket, with the results of the compactions so far.
  Levels levels_;
};

} // namespace facebook::velox::connector::paimon::compact
