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
#include <functional>
#include <memory>
#include <optional>
#include <vector>

#include "velox/connectors/paimon/compact/Levels.h"

namespace facebook::velox::connector::paimon::compact {

/// Data files that a compaction merges into files of 'outputLevel', as Paimon
/// Java's CompactUnit holds them.
struct CompactUnit {
  int32_t outputLevel{0};
  std::vector<DataFilePtr> files{};
  /// True if the compaction rewrites each file on its own instead of merging
  /// the files, as a full compaction of the files of the highest level does.
  bool fileRewrite{false};
};

/// The time window in which universal compaction adjusts its limit on the
/// size of the next sorted run, as in Paimon Java's OffPeakHours.
class OffPeakHours {
 public:
  /// Returns the off-peak window from 'startHour' (inclusive) to 'endHour'
  /// (exclusive). The window wraps around midnight if 'startHour' is larger.
  /// 'sizeRatioAdjustment' is applied in percentage points during the window.
  /// Returns nullopt if either hour is -1 or if the hours are equal.
  static std::optional<OffPeakHours>
  create(int32_t startHour, int32_t endHour, int32_t sizeRatioAdjustment);

  /// Returns the adjustment, in percentage points, to the compaction limit
  /// on the next run's size relative to the total size of the selected runs.
  /// Returns zero outside off-peak hours.
  int32_t nextRunCompactionSizeRatioAdjustment(int32_t hour) const;

 private:
  OffPeakHours(int32_t startHour, int32_t endHour, int32_t sizeRatioAdjustment);

  const int32_t startHour_;
  const int32_t endHour_;
  const int32_t sizeRatioAdjustment_;
};

/// Picks a compaction of all runs into the highest level before the rules of
/// universal compaction would, as Paimon Java's EarlyFullCompaction: when the
/// last full compaction is older than an interval, when the runs are smaller
/// than a total size, or when the runs below the highest level are larger than
/// an incremental size.
class EarlyFullCompaction {
 public:
  /// Each optional argument enables a separate early full-compaction trigger:
  /// - 'fullCompactionIntervalMs': more than this many milliseconds have
  ///   elapsed since the last full compaction, or none has happened yet.
  /// - 'totalSizeThreshold': the total size of all runs is below this many
  ///   bytes.
  /// - 'incrementalSizeThreshold': runs below the highest level total more
  ///   than this many bytes.
  /// Pass nullopt to disable a trigger. 'nowMs' reads a steady clock in
  /// milliseconds for the interval check.
  EarlyFullCompaction(
      std::optional<int64_t> fullCompactionIntervalMs,
      std::optional<int64_t> totalSizeThreshold,
      std::optional<int64_t> incrementalSizeThreshold,
      std::function<int64_t()> nowMs);

  /// Returns a compaction of all 'runs' into the highest of 'numLevels' levels
  /// if a threshold calls for it, or nullopt.
  std::optional<CompactUnit> tryFullCompact(
      int32_t numLevels,
      const std::vector<LevelSortedRun>& runs);

  /// Records a full compaction now, which restarts the interval.
  void updateLastFullCompaction();

 private:
  const std::optional<int64_t> fullCompactionIntervalMs_;
  const std::optional<int64_t> totalSizeThreshold_;
  const std::optional<int64_t> incrementalSizeThreshold_;
  const std::function<int64_t()> nowMs_;
  std::optional<int64_t> lastFullCompactionMs_;
};

/// Picks the data files of a bucket to compact, as Paimon Java's
/// CompactStrategy.
class CompactStrategy {
 public:
  virtual ~CompactStrategy() = default;

  /// Returns the files of 'runs' to compact, or nullopt if they need no
  /// compaction. 'numLevels' is the number of levels of the bucket and 'runs'
  /// are its sorted runs, as Levels returns them.
  virtual std::optional<CompactUnit> pick(
      int32_t numLevels,
      const std::vector<LevelSortedRun>& runs) = 0;
};

/// Returns a compaction of all 'runs' into the highest of 'numLevels' levels,
/// as Paimon Java's CompactStrategy.pickFullCompaction.
/// Set 'forceRewriteAllFiles' for maintenance that must physically rewrite
/// existing files, for example to apply new compression settings. A bucket
/// with a single run already at the highest level would otherwise be skipped.
/// Returns nullopt if no run needs a compaction.
std::optional<CompactUnit> pickFullCompaction(
    int32_t numLevels,
    const std::vector<LevelSortedRun>& runs,
    bool forceRewriteAllFiles);

/// Universal compaction, as Paimon Java's UniversalCompaction. Picks the first
/// of:
/// - an early full compaction;
/// - all runs, if the runs above the oldest run take more than
///   'maxSizeAmplificationPercent' percent of its size;
/// - the newest runs, while each next run is at most 'sizeRatio' percent, plus
///   the off-peak ratio, larger than the runs picked before it;
/// - the newest runs down to 'numRunCompactionTrigger' runs.
/// Picks nothing from fewer runs than 'numRunCompactionTrigger' but an early
/// full compaction. Outputs to the level below the first run it does not pick,
/// and picks more runs rather than output to level 0.
class UniversalCompaction : public CompactStrategy {
 public:
  /// 'currentHour' returns the hour of the day in the local time zone.
  UniversalCompaction(
      int32_t maxSizeAmplificationPercent,
      int32_t sizeRatio,
      int32_t numRunCompactionTrigger,
      std::optional<EarlyFullCompaction> earlyFullCompaction,
      std::optional<OffPeakHours> offPeakHours,
      std::function<int32_t()> currentHour);

  std::optional<CompactUnit> pick(
      int32_t numLevels,
      const std::vector<LevelSortedRun>& runs) override;

  /// Returns a compaction of the runs of level 0, and of the runs after them
  /// that the size ratio allows, or nullopt if level 0 has no files.
  std::optional<CompactUnit> forcePickLevel0(
      int32_t numLevels,
      const std::vector<LevelSortedRun>& runs);

 private:
  std::optional<CompactUnit> pickForSizeAmplification(
      int32_t maxLevel,
      const std::vector<LevelSortedRun>& runs);

  // Picks the first 'numCandidates' runs and each next run that is at most the
  // size ratio larger than the runs picked before it. Returns nullopt if it
  // picks a single run, unless 'forcePick'.
  std::optional<CompactUnit> pickForSizeRatio(
      int32_t maxLevel,
      const std::vector<LevelSortedRun>& runs,
      size_t numCandidates,
      bool forcePick);

  // Returns the compaction of the first 'numRuns' runs into the level below
  // the next run. Picks more runs rather than output to level 0, and outputs
  // all runs to 'maxLevel'.
  CompactUnit createUnit(
      const std::vector<LevelSortedRun>& runs,
      int32_t maxLevel,
      size_t numRuns);

  // Picks all runs when the combined size of the newer runs exceeds this
  // percentage of the oldest run's size.
  const int32_t maxSizeAmplificationPercent_;

  // How much larger, in percent, the next run may be than the combined size
  // of the selected runs, before any off-peak adjustment.
  const int32_t sizeRatio_;

  // Minimum number of sorted runs before considering size-based compaction.
  const int32_t numRunCompactionTrigger_;

  // Optional window and percentage-point adjustment to the next-run limit.
  const std::optional<OffPeakHours> offPeakHours_;

  // Clock for the off-peak check. Returns the local hour of day (0 to 23).
  const std::function<int32_t()> currentHour_;

  // Optional early full-compaction triggers. Tracks when a full compaction
  // was last picked so the interval trigger can restart.
  std::optional<EarlyFullCompaction> earlyFullCompaction_;
};

/// Compacts the files of level 0 when universal compaction picks nothing, as
/// Paimon Java's ForceUpLevel0Compaction, so that lookups find each key in a
/// level above 0.
class ForceUpLevel0Compaction : public CompactStrategy {
 public:
  /// With 'maxCompactInterval', compacts level 0 only every
  /// 'maxCompactInterval' picks that universal compaction picks nothing for.
  ForceUpLevel0Compaction(
      std::unique_ptr<UniversalCompaction> universal,
      std::optional<int32_t> maxCompactInterval);

  std::optional<CompactUnit> pick(
      int32_t numLevels,
      const std::vector<LevelSortedRun>& runs) override;

 private:
  const std::unique_ptr<UniversalCompaction> universal_;
  const std::optional<int32_t> maxCompactInterval_;
  // Picks that universal compaction picked nothing for since level 0 was last
  // compacted, with 'maxCompactInterval_'.
  int32_t numSkippedPicks_{0};
};

} // namespace facebook::velox::connector::paimon::compact
