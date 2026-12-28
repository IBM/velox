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
#include "velox/connectors/paimon/compact/CompactTask.h"

#include <utility>

#include "velox/common/base/Exceptions.h"
#include "velox/connectors/paimon/compact/CompactRewriter.h"
#include "velox/connectors/paimon/compact/IntervalPartition.h"

namespace facebook::velox::connector::paimon::compact {

// static
CompactionResult CompactTask::run(
    const CompactUnit& unit,
    int32_t maxLevel,
    const KeyComparator& comparator,
    CompactRewriter& rewriter,
    const Options& options) {
  CompactTask task(unit, maxLevel, comparator, rewriter, options);
  task.compact();
  return std::move(task.result_);
}

CompactTask::CompactTask(
    const CompactUnit& unit,
    int32_t maxLevel,
    const KeyComparator& comparator,
    CompactRewriter& rewriter,
    const Options& options)
    : options_(options),
      unit_(unit),
      maxLevel_(maxLevel),
      comparator_(comparator),
      rewriter_(rewriter) {
  VELOX_CHECK_GE(
      unit_.outputLevel, 0, "Paimon compaction output level is negative");
  VELOX_CHECK_LE(
      unit_.outputLevel,
      maxLevel_,
      "Paimon compaction outputs above the highest level");
  VELOX_CHECK_GE(
      options_.minFileSize, 0, "Paimon compaction file size is negative");
}

void CompactTask::compact() {
  if (!unit_.fileRewrite) {
    mergeOrUpgrade(partitionIntervals(unit_.files, comparator_));
    return;
  }
  for (const auto& file : unit_.files) {
    rewrite({{SortedRun::fromSorted({file})}});
  }
}

void CompactTask::mergeOrUpgrade(
    const std::vector<std::vector<SortedRun>>& sections) {
  for (const auto& section : sections) {
    if (section.size() > 1) {
      // Several sorted runs: every file overlaps another file of the section.
      // Files of the output level must not overlap, so all of them must merge.
      // Their sizes do not matter, as even a large file cannot just move.
      candidates_.emplace_back(section);
      continue;
    }
    // One sorted run: its files overlap no other file, so each could move
    // without a rewrite. The size decides whether to merge it anyway: a small
    // file merges with the candidates next to it, to leave fewer small files,
    // and a large file is not worth a rewrite.
    for (const auto& file : section[0].files()) {
      if (file->fileSize < options_.minFileSize) {
        candidates_.push_back({SortedRun::fromSorted({file})});
        continue;
      }
      // Compact the small files and sections collected so far before this
      // file. Merging them with later ones would write files whose key range
      // spans this file, and files of a level above 0 must not overlap.
      flushCandidates();
      upgrade(file);
    }
  }
  flushCandidates();
}

void CompactTask::upgrade(const DataFilePtr& file) {
  // A file without a known number of deletes may hold some.
  const bool mayHaveDeletes =
      !file->deleteRowCount.has_value() || *file->deleteRowCount > 0;
  // Paimon Java also rewrites the file if deletes stay, which writes the same
  // rows again.
  const bool rewriteDeletes =
      options_.dropDelete && unit_.outputLevel == maxLevel_ && mayHaveDeletes;
  if (rewriteDeletes || options_.forceRewriteAllFiles) {
    rewrite({{SortedRun::fromSorted({file})}});
    return;
  }
  if (file->level != unit_.outputLevel) {
    result_.merge(rewriter_.upgrade(unit_.outputLevel, file));
  }
}

void CompactTask::flushCandidates() {
  if (candidates_.empty()) {
    return;
  }
  if (candidates_.size() == 1 && candidates_[0].size() == 1) {
    const auto files = candidates_[0][0].files();
    candidates_.clear();
    for (const auto& file : files) {
      upgrade(file);
    }
    return;
  }
  rewrite(candidates_);
  candidates_.clear();
}

void CompactTask::rewrite(const std::vector<std::vector<SortedRun>>& sections) {
  result_.merge(
      rewriter_.rewrite(unit_.outputLevel, options_.dropDelete, sections));
}

} // namespace facebook::velox::connector::paimon::compact
