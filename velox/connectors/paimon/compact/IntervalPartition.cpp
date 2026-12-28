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
#include "velox/connectors/paimon/compact/IntervalPartition.h"

#include <algorithm>
#include <queue>
#include <string>

namespace facebook::velox::connector::paimon::compact {
namespace {

// Splits 'files', sorted by key range, into the fewest sorted runs: adds each
// file to the run that ends first if the file starts after that run ends, and
// starts a new run otherwise.
std::vector<SortedRun> partitionRuns(
    const std::vector<DataFilePtr>& files,
    const KeyComparator& comparator) {
  std::vector<std::vector<DataFilePtr>> runs;
  const auto endsLater = [&](size_t left, size_t right) {
    return comparator.compare(
               runs[left].back()->maxKey, runs[right].back()->maxKey) > 0;
  };
  // Indices of 'runs', the run that ends first on top.
  std::priority_queue<size_t, std::vector<size_t>, decltype(endsLater)> queue(
      endsLater);
  for (const auto& file : files) {
    if (!queue.empty()) {
      const auto first = queue.top();
      if (comparator.compare(file->minKey, runs[first].back()->maxKey) > 0) {
        queue.pop();
        runs[first].emplace_back(file);
        queue.push(first);
        continue;
      }
    }
    runs.push_back({file});
    queue.push(runs.size() - 1);
  }
  std::vector<SortedRun> sortedRuns;
  sortedRuns.reserve(runs.size());
  for (auto& run : runs) {
    sortedRuns.emplace_back(SortedRun::fromSorted(std::move(run)));
  }
  return sortedRuns;
}

} // namespace

std::vector<std::vector<SortedRun>> partitionIntervals(
    std::vector<DataFilePtr> files,
    const KeyComparator& comparator) {
  std::stable_sort(
      files.begin(), files.end(), [&](const auto& left, const auto& right) {
        const auto result = comparator.compare(left->minKey, right->minKey);
        return (result != 0
                    ? result
                    : comparator.compare(left->maxKey, right->maxKey)) < 0;
      });
  std::vector<std::vector<SortedRun>> partitions;
  std::vector<DataFilePtr> partition;
  // Largest max key of the files in the current partition.
  const std::string* partitionEnd{nullptr};
  for (const auto& file : files) {
    if (!partition.empty() &&
        comparator.compare(file->minKey, *partitionEnd) > 0) {
      partitions.emplace_back(partitionRuns(partition, comparator));
      partition.clear();
      partitionEnd = nullptr;
    }
    partition.emplace_back(file);
    if (partitionEnd == nullptr ||
        comparator.compare(file->maxKey, *partitionEnd) > 0) {
      partitionEnd = &file->maxKey;
    }
  }
  if (!partition.empty()) {
    partitions.emplace_back(partitionRuns(partition, comparator));
  }
  return partitions;
}

} // namespace facebook::velox::connector::paimon::compact
