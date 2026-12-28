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

#include "velox/connectors/paimon/compact/CompactStrategy.h"
#include "velox/connectors/paimon/compact/CompactionResult.h"
#include "velox/connectors/paimon/compact/KeyComparator.h"
#include "velox/connectors/paimon/compact/Levels.h"

namespace facebook::velox::connector::paimon::compact {

class CompactRewriter;

/// Compacts the files of one unit, as Paimon Java's MergeTreeCompactTask and
/// FileRewriteCompactTask do. Decides how to compact each file, and leaves the
/// writes to a CompactRewriter.
class CompactTask {
 public:
  /// Settings of the compaction of a unit.
  struct Options {
    /// Drops DELETE and UPDATE_BEFORE rows from the files that it rewrites.
    bool dropDelete{false};

    /// Size in bytes below which a file that overlaps no other file merges with
    /// the small files and sections next to it rather than moves to the output
    /// level. Zero moves files of any size.
    int64_t minFileSize{0};

    /// Rewrites every file, also those that could move to the output level.
    bool forceRewriteAllFiles{false};
  };

  /// Compacts the files of 'unit' and returns those that it removed and added.
  /// 'maxLevel' is the highest level of the bucket, 'comparator' orders the
  /// keys of the files, and 'rewriter' writes and moves the files.
  ///
  /// Rewrites each file on its own if the unit asks for file rewrites.
  /// Otherwise, splits the files into sections of overlapping key ranges, and
  /// merges the sorted runs of each section that has more than one. Moves each
  /// file of a section of one sorted run to the output level without rewriting
  /// it, except for the small files of Options::minFileSize. With
  /// Options::dropDelete, rewrites a file that would move to the highest level
  /// if it may hold DELETE or UPDATE_BEFORE rows.
  static CompactionResult run(
      const CompactUnit& unit,
      int32_t maxLevel,
      const KeyComparator& comparator,
      CompactRewriter& rewriter,
      const Options& options);

 private:
  CompactTask(
      const CompactUnit& unit,
      int32_t maxLevel,
      const KeyComparator& comparator,
      CompactRewriter& rewriter,
      const Options& options);

  // Compacts the files of the unit into 'result_'.
  void compact();

  // Merges the files of the sections that overlap or are small, and upgrades
  // the others to the output level.
  void mergeOrUpgrade(const std::vector<std::vector<SortedRun>>& sections);

  // Moves 'file' to the output level. Rewrites it instead if it moves to the
  // highest level and may hold deletes to drop, or if all files are rewritten.
  void upgrade(const DataFilePtr& file);

  // Compacts the candidates collected so far and clears them. Merges them, but
  // upgrades the files of a single section of one sorted run, which have
  // nothing to merge with.
  void flushCandidates();

  // Writes the rows of 'sections' to new files of the output level with one
  // call of the rewriter, and adds the files removed and added to 'result_'.
  void rewrite(const std::vector<std::vector<SortedRun>>& sections);

  const Options options_;
  // Files to compact and the level to output to.
  const CompactUnit& unit_;
  // Highest level of the bucket. Files that move there must hold no deletes,
  // unless deletes stay in every level.
  const int32_t maxLevel_;
  // Orders the keys of the files, to split them into sections.
  const KeyComparator& comparator_;
  // Writes and moves the files.
  CompactRewriter& rewriter_;
  // Sections collected for the next flushCandidates().
  std::vector<std::vector<SortedRun>> candidates_;
  // Files removed and added so far.
  CompactionResult result_;
};

} // namespace facebook::velox::connector::paimon::compact
