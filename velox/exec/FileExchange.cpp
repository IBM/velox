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

#include "velox/exec/FileExchange.h"

#include <fmt/format.h>
#include <folly/dynamic.h>
#include <folly/json.h>

#include "velox/common/base/Exceptions.h"
#include "velox/common/file/FileSystems.h"
#include "velox/exec/FileExchangeFormat.h"

namespace facebook::velox::exec {
namespace {

// The most files finish() puts in one split of an exchange that isn't sorted.
constexpr size_t kMaxFilesPerSplit{2};

// Returns the path whose existence marks 'directory' a live exchange.
std::string liveMarker(const std::string& directory) {
  return fmt::format("{}/.live", directory);
}

} // namespace

FileExchange::FileExchange(
    std::string directory,
    int32_t numPartitions,
    bool sorted)
    : directory_{std::move(directory)},
      numPartitions_{numPartitions},
      sorted_{sorted},
      outputOptions_{
          folly::toJson(folly::dynamic::object("rootDir", directory_))} {
  VELOX_CHECK(
      !isLive(directory_), "File exchange must have one owner: {}", directory_);
  auto fileSystem = filesystems::getFileSystem(directory_, nullptr);
  fileSystem->mkdir(directory_);
  fileSystem->mkdir(liveMarker(directory_));
}

std::vector<std::vector<std::string>> FileExchange::finish(
    const std::vector<CommittedExchangeOutput>& commits) {
  VELOX_CHECK(
      isLive(directory_),
      "File exchange must be live to finish: {}",
      directory_);
  std::vector<std::vector<file_exchange::ExchangeOutputFile>> files(
      numPartitions_);
  for (const auto& commit : commits) {
    for (const auto& [partition, record] : commit.locations) {
      VELOX_CHECK_GE(partition, 0);
      VELOX_CHECK_LT(partition, numPartitions_);
      files[partition].push_back(
          file_exchange::ExchangeOutputFile::deserialize(record));
    }
  }
  filesystems::getFileSystem(directory_, nullptr)
      ->rmdir(liveMarker(directory_));
  const size_t maxFilesPerSplit = sorted_ ? 1 : kMaxFilesPerSplit;
  std::vector<std::vector<std::string>> splits(numPartitions_);
  for (int32_t partition = 0; partition < numPartitions_; ++partition) {
    file_exchange::ExchangeSplit split;
    for (auto& file : files[partition]) {
      split.files.push_back(std::move(file));
      if (split.files.size() == maxFilesPerSplit) {
        splits[partition].push_back(split.serialize());
        split.files.clear();
      }
    }
    if (!split.files.empty()) {
      splits[partition].push_back(split.serialize());
    }
  }
  return splits;
}

void FileExchange::close() {
  filesystems::getFileSystem(directory_, nullptr)->rmdir(directory_);
}

// static
bool FileExchange::isLive(const std::string& directory) {
  return filesystems::getFileSystem(directory, nullptr)
      ->exists(liveMarker(directory));
}

} // namespace facebook::velox::exec
