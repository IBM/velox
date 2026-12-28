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
#include <set>
#include <vector>

#include "velox/connectors/paimon/PaimonCommitMessage.h"
#include "velox/connectors/paimon/compact/KeyComparator.h"

namespace facebook::velox::connector::paimon::compact {

/// Metadata of a data file of a bucket, which the levels of the bucket and the
/// compactions that read the file share.
using DataFilePtr = std::shared_ptr<const PaimonCommitMessage::DataFile>;

/// Data files whose key ranges do not overlap, sorted by key, as Paimon Java's
/// SortedRun holds them.
class SortedRun {
 public:
  /// Returns a run of no files.
  SortedRun() = default;

  /// Returns the run of 'files', which are sorted by key and do not overlap.
  static SortedRun fromSorted(std::vector<DataFilePtr> files);

  /// Returns the run of 'files' sorted by min key. Throws if their key ranges
  /// overlap.
  static SortedRun fromUnsorted(
      std::vector<DataFilePtr> files,
      const KeyComparator& comparator);

  const std::vector<DataFilePtr>& files() const {
    return files_;
  }

  bool empty() const {
    return files_.empty();
  }

  /// Returns the total size of the files in bytes.
  int64_t totalSize() const {
    return totalSize_;
  }

  /// Throws unless each file starts after the key range of the previous file
  /// ends.
  void validate(const KeyComparator& comparator) const;

 private:
  explicit SortedRun(std::vector<DataFilePtr> files);

  std::vector<DataFilePtr> files_;
  int64_t totalSize_{0};
};

/// A sorted run and the level it belongs to.
struct LevelSortedRun {
  int32_t level{0};
  SortedRun run;
};

/// The data files of a bucket of a primary-key table in the levels of an LSM
/// tree, as Paimon Java's Levels keeps them. Level 0 holds the files that
/// writes flush, whose key ranges may overlap, so each is a sorted run of its
/// own. Each higher level holds one sorted run. Higher levels hold older data.
class Levels {
 public:
  /// Restores a bucket from its data files. `numLevels` is the configured
  /// minimum number of levels, including level 0. If a file is in a higher
  /// level, the restored count grows to include it. Throws if key ranges in
  /// the same level above 0 overlap.
  Levels(
      const std::vector<DataFilePtr>& files,
      int32_t numLevels,
      KeyComparator comparator);

  /// Adds 'file', which a write flushed, to level 0.
  void addLevel0File(const DataFilePtr& file);

  /// Returns the sorted run of 'level', which is above 0.
  const SortedRun& runOfLevel(int32_t level) const;

  int32_t numLevels() const {
    return static_cast<int32_t>(levels_.size()) + 1;
  }

  int32_t maxLevel() const {
    return static_cast<int32_t>(levels_.size());
  }

  /// Returns the number of files of level 0 plus the number of higher levels
  /// that have files.
  int32_t numSortedRuns() const;

  /// Returns the highest level that has files, 0 if only level 0 has files, or
  /// -1 if no level has.
  int32_t nonEmptyHighestLevel() const;

  /// Returns the total size of the files in bytes.
  int64_t totalFileSize() const;

  /// Returns the files of levelSortedRuns() in order.
  std::vector<DataFilePtr> allFiles() const;

  /// Returns the sorted runs from the newest data to the oldest: each file of
  /// level 0 as a run of its own, newest first, then the run of each higher
  /// level that has files.
  std::vector<LevelSortedRun> levelSortedRuns() const;

  /// Removes the compaction's input files and adds its output files. A file
  /// moved to another level without being rewritten is in both lists.
  void update(
      const std::vector<DataFilePtr>& filesToRemove,
      const std::vector<DataFilePtr>& filesToAdd);

 private:
  // Orders the files of level 0 from the newest to the oldest: by max sequence
  // number, descending, then by min sequence number, creation time and file
  // name.
  struct Level0Order {
    bool operator()(const DataFilePtr& left, const DataFilePtr& right) const;
  };

  void updateLevel(
      int32_t level,
      const std::vector<DataFilePtr>& filesToRemove,
      const std::vector<DataFilePtr>& filesToAdd);

  const KeyComparator comparator_;
  std::set<DataFilePtr, Level0Order> level0_;
  // Sorted runs of levels 1 to maxLevel().
  std::vector<SortedRun> levels_;
};

} // namespace facebook::velox::connector::paimon::compact
