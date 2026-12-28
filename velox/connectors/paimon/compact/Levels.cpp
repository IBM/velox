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
#include "velox/connectors/paimon/compact/Levels.h"

#include <algorithm>
#include <tuple>

#include "velox/common/base/Exceptions.h"

namespace facebook::velox::connector::paimon::compact {

namespace {

// Sums the on-disk sizes of a run's files.
int64_t totalFileSize(const std::vector<DataFilePtr>& files) {
  int64_t totalSize{0};
  for (const auto& file : files) {
    totalSize += file->fileSize;
  }
  return totalSize;
}

} // namespace

SortedRun::SortedRun(std::vector<DataFilePtr> files)
    : files_(std::move(files)), totalSize_(totalFileSize(files_)) {}

SortedRun SortedRun::fromSorted(std::vector<DataFilePtr> files) {
  return SortedRun(std::move(files));
}

SortedRun SortedRun::fromUnsorted(
    std::vector<DataFilePtr> files,
    const KeyComparator& comparator) {
  std::stable_sort(
      files.begin(), files.end(), [&](const auto& left, const auto& right) {
        return comparator.compare(left->minKey, right->minKey) < 0;
      });
  SortedRun run(std::move(files));
  run.validate(comparator);
  return run;
}

void SortedRun::validate(const KeyComparator& comparator) const {
  for (size_t i = 1; i < files_.size(); ++i) {
    VELOX_CHECK_GT(
        comparator.compare(files_[i]->minKey, files_[i - 1]->maxKey),
        0,
        "Key ranges of Paimon data files of a sorted run overlap: {}, {}",
        files_[i - 1]->fileName,
        files_[i]->fileName);
  }
}

namespace {

// Returns 'files' grouped by level, for levels 0 to 'numLevels' - 1.
std::vector<std::vector<DataFilePtr>> groupByLevel(
    const std::vector<DataFilePtr>& files,
    int32_t numLevels) {
  std::vector<std::vector<DataFilePtr>> filesByLevel(numLevels);
  for (const auto& file : files) {
    VELOX_CHECK_GE(file->level, 0);
    VELOX_CHECK_LT(
        file->level,
        numLevels,
        "Level of a Paimon data file is above the highest level: {}",
        file->fileName);
    filesByLevel[file->level].emplace_back(file);
  }
  return filesByLevel;
}

} // namespace

bool Levels::Level0Order::operator()(
    const DataFilePtr& left,
    const DataFilePtr& right) const {
  if (left->maxSequenceNumber != right->maxSequenceNumber) {
    return left->maxSequenceNumber > right->maxSequenceNumber;
  }
  // Keep distinct L0 files even when their sequence bounds and timestamps
  // match. The file name breaks ties in the set, not between rows.
  return std::tie(
             left->minSequenceNumber, left->creationTimeMs, left->fileName) <
      std::tie(
             right->minSequenceNumber, right->creationTimeMs, right->fileName);
}

Levels::Levels(
    const std::vector<DataFilePtr>& files,
    int32_t numLevels,
    KeyComparator comparator)
    : comparator_(std::move(comparator)) {
  int32_t restoredNumLevels{numLevels};
  for (const auto& file : files) {
    restoredNumLevels = std::max(restoredNumLevels, file->level + 1);
  }
  VELOX_CHECK_GT(
      restoredNumLevels, 1, "Paimon tables must have at least 2 levels");
  levels_.resize(restoredNumLevels - 1);
  const auto filesByLevel = groupByLevel(files, restoredNumLevels);
  for (int32_t level = 0; level < restoredNumLevels; ++level) {
    updateLevel(level, {}, filesByLevel[level]);
  }
}

void Levels::addLevel0File(const DataFilePtr& file) {
  VELOX_CHECK_EQ(file->level, 0);
  const bool inserted = level0_.insert(file).second;
  VELOX_CHECK(
      inserted, "Paimon data file is in level 0 twice: {}", file->fileName);
}

const SortedRun& Levels::runOfLevel(int32_t level) const {
  VELOX_CHECK_GT(level, 0, "Level 0 has no single sorted run");
  VELOX_CHECK_LE(level, maxLevel());
  return levels_[level - 1];
}

int32_t Levels::numSortedRuns() const {
  auto numRuns = static_cast<int32_t>(level0_.size());
  for (const auto& run : levels_) {
    if (!run.empty()) {
      ++numRuns;
    }
  }
  return numRuns;
}

int32_t Levels::nonEmptyHighestLevel() const {
  for (auto level = maxLevel(); level > 0; --level) {
    if (!levels_[level - 1].empty()) {
      return level;
    }
  }
  return level0_.empty() ? -1 : 0;
}

int64_t Levels::totalFileSize() const {
  int64_t totalSize{0};
  for (const auto& file : level0_) {
    totalSize += file->fileSize;
  }
  for (const auto& run : levels_) {
    totalSize += run.totalSize();
  }
  return totalSize;
}

std::vector<DataFilePtr> Levels::allFiles() const {
  std::vector<DataFilePtr> files;
  for (const auto& run : levelSortedRuns()) {
    files.insert(files.end(), run.run.files().begin(), run.run.files().end());
  }
  return files;
}

std::vector<LevelSortedRun> Levels::levelSortedRuns() const {
  std::vector<LevelSortedRun> runs;
  runs.reserve(level0_.size() + levels_.size());
  for (const auto& file : level0_) {
    runs.push_back({.level = 0, .run = SortedRun::fromSorted({file})});
  }
  for (int32_t level = 1; level <= maxLevel(); ++level) {
    if (!levels_[level - 1].empty()) {
      runs.push_back({.level = level, .run = levels_[level - 1]});
    }
  }
  return runs;
}

void Levels::update(
    const std::vector<DataFilePtr>& filesToRemove,
    const std::vector<DataFilePtr>& filesToAdd) {
  const auto removedByLevel = groupByLevel(filesToRemove, numLevels());
  const auto addedByLevel = groupByLevel(filesToAdd, numLevels());
  for (int32_t level = 0; level < numLevels(); ++level) {
    updateLevel(level, removedByLevel[level], addedByLevel[level]);
  }
}

void Levels::updateLevel(
    int32_t level,
    const std::vector<DataFilePtr>& filesToRemove,
    const std::vector<DataFilePtr>& filesToAdd) {
  if (filesToRemove.empty() && filesToAdd.empty()) {
    return;
  }
  if (level == 0) {
    for (const auto& file : filesToRemove) {
      level0_.erase(file);
    }
    for (const auto& file : filesToAdd) {
      addLevel0File(file);
    }
    return;
  }
  std::vector<DataFilePtr> files;
  for (const auto& file : levels_[level - 1].files()) {
    const bool removed = std::any_of(
        filesToRemove.begin(),
        filesToRemove.end(),
        [&](const auto& removedFile) { return *removedFile == *file; });
    if (!removed) {
      files.emplace_back(file);
    }
  }
  files.insert(files.end(), filesToAdd.begin(), filesToAdd.end());
  levels_[level - 1] = SortedRun::fromUnsorted(std::move(files), comparator_);
}

} // namespace facebook::velox::connector::paimon::compact
