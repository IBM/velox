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

#include "velox/exec/sort/benchmarks/SortBenchmarkCase.h"

/// Runs SortBenchmarkCases as folly benchmarks, grouped in sections, for the
/// sort benchmarks. Each case sorts vectors with a Sorter and reports the time
/// per row of each phase: loading the input, sorting, copying the sorted rows
/// out, and freeing them.
namespace facebook::velox::exec::sort_benchmark {

/// Sizes of the data caches of one core.
struct CacheSizes {
  uint64_t l1{32 << 10};
  uint64_t l2{1 << 20};
  uint64_t l3{32 << 20};
};

/// Returns the data cache sizes of CPU 0, read from sysfs. Keeps the defaults
/// for levels that sysfs does not list.
const CacheSizes& cacheSizes();

/// Initializes the memory manager. Call once, after folly::Init.
void initialize();

/// Prints the machine and settings that the results depend on, then 'lines'.
void printSettings(const std::vector<std::string>& lines);

/// Frees the inputs of all cases. Call after folly::runBenchmarks().
void releaseInputs();

/// A group of cases: the first is the reference that the others are shown
/// relative to.
using SortCaseGroup = std::vector<SortBenchmarkCase>;

/// Registers a section of cases. Its title heads the section in the output;
/// 'tag' prefixes the names of its cases, so that --bm_regex can select the
/// section. A line separates groups.
void addSection(
    const std::string& title,
    const std::string& tag,
    const std::vector<SortCaseGroup>& groups);

/// Registers a section with a sort that Velox changes do not affect, to
/// compare runs.
void addControlSection();

/// Returns the baseline case: one BIGINT key with random values in ascending
/// order, 5% nulls, no payload, flat input, one thread, the default prefix sort
/// config, and as many rows as fit half the L3 cache in prefix sort entries.
SortBenchmarkCase baseline(std::string name);

/// Returns the baseline with 'change' applied.
template <typename Change>
SortBenchmarkCase variant(std::string name, Change&& change) {
  auto testCase = baseline(std::move(name));
  change(testCase);
  return testCase;
}

/// Returns a name for a working-set size: its cache level and bytes.
std::string sizeName(std::string_view level, uint64_t bytes);
} // namespace facebook::velox::exec::sort_benchmark
