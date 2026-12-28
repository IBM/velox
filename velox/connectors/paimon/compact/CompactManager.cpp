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
#include "velox/connectors/paimon/compact/CompactManager.h"

#include "velox/common/base/Exceptions.h"
#include "velox/connectors/paimon/compact/CompactTask.h"

namespace facebook::velox::connector::paimon::compact {

CompactManager::CompactManager(
    Levels levels,
    std::unique_ptr<CompactStrategy> strategy,
    KeyComparator comparator,
    std::unique_ptr<CompactRewriter> rewriter,
    const Options& options)
    : options_(options),
      strategy_(std::move(strategy)),
      comparator_(std::move(comparator)),
      rewriter_(std::move(rewriter)),
      levels_(std::move(levels)) {
  VELOX_CHECK_NOT_NULL(strategy_);
  VELOX_CHECK_NOT_NULL(rewriter_);
}

void CompactManager::addNewFile(const DataFilePtr& file) {
  levels_.update({}, {file});
}

std::optional<CompactionResult> CompactManager::compact(bool fullCompaction) {
  const auto runs = levels_.levelSortedRuns();
  auto unit = fullCompaction
      ? CompactStrategy::pickFullCompaction(
            levels_.numLevels(), runs, options_.forceRewriteAllFiles)
      : strategy_->pick(levels_.numLevels(), runs);
  // A pick of no files, or of a single file that is in the output level
  // already, needs no compaction.
  if (!fullCompaction && unit.has_value() &&
      (unit->files.empty() ||
       (unit->files.size() == 1 &&
        unit->files[0]->level == unit->outputLevel))) {
    unit.reset();
  }
  if (!unit.has_value()) {
    return std::nullopt;
  }
  // A delete can go once no older row of its key is left outside the
  // compaction. Higher levels hold older data, and a strategy picks runs from
  // the newest on, so the runs that it leaves out are above the output level.
  // Compare the output level with the highest level that has files before the
  // compaction:
  // - lower: an older run is left out and may hold the deleted rows. Keep the
  //   deletes.
  // - equal: the run of the output level is picked too, so no run is left out.
  // - higher: no run is left out either. For example, when only level 0 has
  //   files, a compaction picks them all and outputs to the highest level.
  // An output to level 0 always keeps deletes, as level 0 may hold older files
  // that the compaction does not read.
  const bool dropDelete = !options_.forceKeepDelete && unit->outputLevel != 0 &&
      unit->outputLevel >= levels_.nonEmptyHighestLevel();

  // TODO: Add runtime stats of compactions, so that their cost shows in the
  // stats of the table write: the number of compactions and of full ones, the
  // files and bytes that they rewrite, the files that they move without a
  // rewrite, and the time that they take.
  const auto result = CompactTask::run(
      *unit,
      levels_.maxLevel(),
      comparator_,
      *rewriter_,
      {
          .dropDelete = dropDelete,
          .minFileSize = options_.compactionFileSize,
          .forceRewriteAllFiles = options_.forceRewriteAllFiles,
      });
  levels_.update(result.filesToRemove, result.filesToAdd);
  return result;
}

} // namespace facebook::velox::connector::paimon::compact
