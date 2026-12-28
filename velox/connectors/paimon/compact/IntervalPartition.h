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

#include <vector>

#include "velox/connectors/paimon/compact/KeyComparator.h"
#include "velox/connectors/paimon/compact/Levels.h"

namespace facebook::velox::connector::paimon::compact {

/// Partitions the input files of one bucket by key range, regardless of their
/// LSM levels. The partitions are in key order and have disjoint key ranges.
/// Each partition contains the fewest possible runs of non-overlapping files,
/// as in Paimon Java's IntervalPartition. A run can mix files from different
/// levels. Compaction merges each partition independently; run order within a
/// partition is unspecified.
std::vector<std::vector<SortedRun>> partitionIntervals(
    std::vector<DataFilePtr> files,
    const KeyComparator& comparator);

} // namespace facebook::velox::connector::paimon::compact
