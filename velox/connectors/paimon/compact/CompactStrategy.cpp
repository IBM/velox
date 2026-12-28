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
#include "velox/connectors/paimon/compact/CompactStrategy.h"

#include <algorithm>

#include "velox/common/base/Exceptions.h"

namespace facebook::velox::connector::paimon::compact {
namespace {

// Returns the compaction of the files of the first 'numRuns' of 'runs' into
// 'outputLevel'.
CompactUnit makeUnit(
    int32_t outputLevel,
    const std::vector<LevelSortedRun>& runs,
    size_t numRuns) {
  size_t numFiles{0};
  for (size_t i = 0; i < numRuns; ++i) {
    numFiles += runs[i].run.files().size();
  }
  CompactUnit unit{.outputLevel = outputLevel};
  unit.files.reserve(numFiles);
  for (size_t i = 0; i < numRuns; ++i) {
    const auto& files = runs[i].run.files();
    unit.files.insert(unit.files.end(), files.begin(), files.end());
  }
  return unit;
}

// Returns the highest of 'numLevels' levels, which compactions of all of 'runs'
// output to. Checks that it is above level 0 and that no run is above it.
int32_t checkedMaxLevel(
    int32_t numLevels,
    const std::vector<LevelSortedRun>& runs) {
  VELOX_CHECK_GT(numLevels, 1, "Paimon tables must have at least 2 levels");
  const auto maxLevel = numLevels - 1;
  if (!runs.empty()) {
    // The runs are in the order of their levels.
    VELOX_CHECK_LE(
        runs.back().level,
        maxLevel,
        "Paimon sorted run is above the highest level");
  }
  return maxLevel;
}

} // namespace

std::optional<OffPeakHours> OffPeakHours::create(
    int32_t startHour,
    int32_t endHour,
    int32_t sizeRatioAdjustment) {
  if (startHour == -1 || endHour == -1 || startHour == endHour) {
    return std::nullopt;
  }
  return OffPeakHours(startHour, endHour, sizeRatioAdjustment);
}

OffPeakHours::OffPeakHours(
    int32_t startHour,
    int32_t endHour,
    int32_t sizeRatioAdjustment)
    : startHour_(startHour),
      endHour_(endHour),
      sizeRatioAdjustment_(sizeRatioAdjustment) {}

int32_t OffPeakHours::nextRunCompactionSizeRatioAdjustment(int32_t hour) const {
  const bool offPeak = startHour_ <= endHour_
      ? startHour_ <= hour && hour < endHour_
      : hour < endHour_ || startHour_ <= hour;
  return offPeak ? sizeRatioAdjustment_ : 0;
}

EarlyFullCompaction::EarlyFullCompaction(
    std::optional<int64_t> fullCompactionIntervalMs,
    std::optional<int64_t> totalSizeThreshold,
    std::optional<int64_t> incrementalSizeThreshold,
    std::function<int64_t()> nowMs)
    : fullCompactionIntervalMs_(fullCompactionIntervalMs),
      totalSizeThreshold_(totalSizeThreshold),
      incrementalSizeThreshold_(incrementalSizeThreshold),
      nowMs_(std::move(nowMs)) {}

std::optional<CompactUnit> EarlyFullCompaction::tryFullCompact(
    int32_t numLevels,
    const std::vector<LevelSortedRun>& runs) {
  if (runs.size() < 2) {
    return std::nullopt;
  }
  const auto maxLevel = checkedMaxLevel(numLevels, runs);
  if (fullCompactionIntervalMs_.has_value() &&
      (!lastFullCompactionMs_.has_value() ||
       nowMs_() - *lastFullCompactionMs_ > *fullCompactionIntervalMs_)) {
    updateLastFullCompaction();
    return makeUnit(maxLevel, runs, runs.size());
  }
  if (totalSizeThreshold_.has_value()) {
    int64_t totalSize{0};
    for (const auto& run : runs) {
      totalSize += run.run.totalSize();
    }
    // Cap the work of an early full compaction by requiring a small bucket.
    if (totalSize < *totalSizeThreshold_) {
      updateLastFullCompaction();
      return makeUnit(maxLevel, runs, runs.size());
    }
  }
  if (incrementalSizeThreshold_.has_value()) {
    int64_t incrementalSize{0};
    for (const auto& run : runs) {
      if (run.level != maxLevel) {
        incrementalSize += run.run.totalSize();
      }
    }
    // Enough new data below the highest level can justify a full compaction
    // even when the whole bucket is large.
    if (incrementalSize > *incrementalSizeThreshold_) {
      updateLastFullCompaction();
      return makeUnit(maxLevel, runs, runs.size());
    }
  }
  return std::nullopt;
}

void EarlyFullCompaction::updateLastFullCompaction() {
  lastFullCompactionMs_ = nowMs_();
}

std::optional<CompactUnit> CompactStrategy::pickFullCompaction(
    int32_t numLevels,
    const std::vector<LevelSortedRun>& runs,
    bool forceRewriteAllFiles) {
  if (runs.empty()) {
    return std::nullopt;
  }
  const auto maxLevel = checkedMaxLevel(numLevels, runs);
  if (runs.size() == 1 && runs[0].level == maxLevel) {
    if (!forceRewriteAllFiles) {
      return std::nullopt;
    }
    // The files already have disjoint key ranges. Rewrite each file with the
    // current writer settings without merging it with its neighbors. The
    // commit replaces the old file references with the new ones at this level.
    return CompactUnit{
        .outputLevel = maxLevel,
        .files = runs[0].run.files(),
        .fileRewrite = true};
  }
  return makeUnit(maxLevel, runs, runs.size());
}

UniversalCompaction::UniversalCompaction(
    int32_t maxSizeAmplificationPercent,
    int32_t sizeRatio,
    int32_t numRunCompactionTrigger,
    std::optional<EarlyFullCompaction> earlyFullCompaction,
    std::optional<OffPeakHours> offPeakHours,
    std::function<int32_t()> currentHour)
    : maxSizeAmplificationPercent_(maxSizeAmplificationPercent),
      sizeRatio_(sizeRatio),
      numRunCompactionTrigger_(numRunCompactionTrigger),
      offPeakHours_(offPeakHours),
      currentHour_(std::move(currentHour)),
      earlyFullCompaction_(std::move(earlyFullCompaction)) {
  VELOX_CHECK_GT(numRunCompactionTrigger_, 0);
}

std::optional<CompactUnit> UniversalCompaction::pick(
    int32_t numLevels,
    const std::vector<LevelSortedRun>& runs) {
  const auto maxLevel = checkedMaxLevel(numLevels, runs);
  if (earlyFullCompaction_.has_value()) {
    if (auto unit = earlyFullCompaction_->tryFullCompact(numLevels, runs)) {
      return unit;
    }
  }
  if (auto unit = pickForSizeAmplification(maxLevel, runs)) {
    return unit;
  }
  const auto trigger = static_cast<size_t>(numRunCompactionTrigger_);
  if (runs.size() >= trigger) {
    if (auto unit = pickForSizeRatio(maxLevel, runs, 1, /*forcePick=*/false)) {
      return unit;
    }
  }
  if (runs.size() > trigger) {
    // Compacts the newest runs down to the trigger.
    return pickForSizeRatio(
        maxLevel, runs, runs.size() - trigger + 1, /*forcePick=*/false);
  }
  return std::nullopt;
}

std::optional<CompactUnit> UniversalCompaction::forcePickLevel0(
    int32_t numLevels,
    const std::vector<LevelSortedRun>& runs) {
  size_t numCandidates{0};
  while (numCandidates < runs.size() && runs[numCandidates].level == 0) {
    ++numCandidates;
  }
  if (numCandidates == 0) {
    return std::nullopt;
  }
  return pickForSizeRatio(
      checkedMaxLevel(numLevels, runs),
      runs,
      numCandidates,
      /*forcePick=*/true);
}

std::optional<CompactUnit> UniversalCompaction::pickForSizeAmplification(
    int32_t maxLevel,
    const std::vector<LevelSortedRun>& runs) {
  if (runs.size() < static_cast<size_t>(numRunCompactionTrigger_)) {
    return std::nullopt;
  }
  int64_t candidateSize{0};
  for (size_t i = 0; i + 1 < runs.size(); ++i) {
    candidateSize += runs[i].run.totalSize();
  }
  const auto earliestRunSize = runs.back().run.totalSize();
  // The size amplification is the percentage of size above the oldest run.
  if (candidateSize * 100 >
      int64_t{maxSizeAmplificationPercent_} * earliestRunSize) {
    if (earlyFullCompaction_.has_value()) {
      earlyFullCompaction_->updateLastFullCompaction();
    }
    return makeUnit(maxLevel, runs, runs.size());
  }
  return std::nullopt;
}

std::optional<CompactUnit> UniversalCompaction::pickForSizeRatio(
    int32_t maxLevel,
    const std::vector<LevelSortedRun>& runs,
    size_t numCandidates,
    bool forcePick) {
  int64_t candidateSize{0};
  for (size_t i = 0; i < numCandidates; ++i) {
    candidateSize += runs[i].run.totalSize();
  }
  const auto offPeakAdjustment = offPeakHours_.has_value()
      ? offPeakHours_->nextRunCompactionSizeRatioAdjustment(currentHour_())
      : 0;
  for (size_t i = numCandidates; i < runs.size(); ++i) {
    const auto nextSize = runs[i].run.totalSize();
    // Computes in doubles as Paimon Java does.
    if (static_cast<double>(candidateSize) *
            (100.0 + sizeRatio_ + offPeakAdjustment) / 100.0 <
        static_cast<double>(nextSize)) {
      break;
    }
    candidateSize += nextSize;
    ++numCandidates;
  }
  if (forcePick || numCandidates > 1) {
    return createUnit(runs, maxLevel, numCandidates);
  }
  return std::nullopt;
}

CompactUnit UniversalCompaction::createUnit(
    const std::vector<LevelSortedRun>& runs,
    int32_t maxLevel,
    size_t numRuns) {
  auto outputLevel =
      numRuns == runs.size() ? maxLevel : std::max(0, runs[numRuns].level - 1);
  if (outputLevel == 0) {
    for (size_t i = numRuns; i < runs.size(); ++i) {
      ++numRuns;
      if (runs[i].level != 0) {
        outputLevel = runs[i].level;
        break;
      }
    }
  }
  if (numRuns == runs.size()) {
    if (earlyFullCompaction_.has_value()) {
      earlyFullCompaction_->updateLastFullCompaction();
    }
    outputLevel = maxLevel;
  }
  return makeUnit(outputLevel, runs, numRuns);
}

ForceUpLevel0Compaction::ForceUpLevel0Compaction(
    std::unique_ptr<UniversalCompaction> universal,
    std::optional<int32_t> maxCompactInterval)
    : universal_(std::move(universal)),
      maxCompactInterval_(maxCompactInterval) {
  VELOX_CHECK_NOT_NULL(universal_);
}

std::optional<CompactUnit> ForceUpLevel0Compaction::pick(
    int32_t numLevels,
    const std::vector<LevelSortedRun>& runs) {
  if (auto unit = universal_->pick(numLevels, runs)) {
    return unit;
  }
  if (!maxCompactInterval_.has_value()) {
    return universal_->forcePickLevel0(numLevels, runs);
  }
  if (++numSkippedPicks_ != *maxCompactInterval_) {
    return std::nullopt;
  }
  numSkippedPicks_ = 0;
  return universal_->forcePickLevel0(numLevels, runs);
}

} // namespace facebook::velox::connector::paimon::compact
