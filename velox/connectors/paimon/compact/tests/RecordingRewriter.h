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

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <fmt/format.h>
#include <folly/json.h>

#include "velox/connectors/paimon/PaimonBinaryRow.h"
#include "velox/connectors/paimon/PaimonCommitMessage.h"
#include "velox/connectors/paimon/compact/CompactRewriter.h"
#include "velox/connectors/paimon/compact/CompactionResult.h"
#include "velox/connectors/paimon/compact/Levels.h"
#include "velox/connectors/paimon/compact/tests/CompactionTestData.h"

namespace facebook::velox::connector::paimon::compact::compaction_test {

// Returns the INT key of 'key', in the serialized form of the keys of data
// files.
inline int32_t intKeyValue(std::string_view key) {
  return PaimonBinaryReader::row(PaimonBinaryRow::deserialize(key, 1), 1)
      .getInt(0);
}

// Returns 'file' as the fixtures hold it.
inline folly::dynamic toJson(const DataFilePtr& file) {
  return folly::dynamic::object("name", file->fileName)("level", file->level)(
      "size", file->fileSize)("minKey", intKeyValue(file->minKey))(
      "maxKey", intKeyValue(file->maxKey))(
      "minSequenceNumber", file->minSequenceNumber)(
      "maxSequenceNumber", file->maxSequenceNumber)(
      "creationTimeMs", file->creationTimeMs)(
      "deleteRowCount",
      file->deleteRowCount.has_value() ? folly::dynamic(*file->deleteRowCount)
                                       : folly::dynamic(nullptr));
}

// Returns 'result' as the fixtures hold it: the names of the files before,
// sorted as the order of the runs of a section is unspecified, the files after
// and the names of the changelog files.
inline folly::dynamic toJson(const CompactionResult& result) {
  std::vector<std::string> before;
  for (const auto& file : result.filesToRemove) {
    before.emplace_back(file->fileName);
  }
  std::sort(before.begin(), before.end());
  folly::dynamic after = folly::dynamic::array;
  for (const auto& file : result.filesToAdd) {
    after.push_back(toJson(file));
  }
  return folly::dynamic::object(
      "before", folly::dynamic::array_range(before.begin(), before.end()))(
      "after", after)("changelog", fileNames(result.changelog));
}

// Records its calls as the fixtures hold them. Rewrites the files of each call
// into one file named 'rewrite-<call>', after the number of calls before it,
// of the key range, sequence numbers and total size of the files, as the
// rewriter of the fixtures does. Records the runs of each section sorted by
// the name of their first file.
class RecordingRewriter : public CompactRewriter {
 public:
  CompactionResult rewrite(
      int32_t outputLevel,
      bool dropDelete,
      const std::vector<std::vector<SortedRun>>& sections) override {
    CompactionResult result;
    folly::dynamic sectionsJson = folly::dynamic::array;
    for (const auto& section : sections) {
      std::vector<folly::dynamic> runs;
      for (const auto& run : section) {
        result.filesToRemove.insert(
            result.filesToRemove.end(), run.files().begin(), run.files().end());
        runs.emplace_back(fileNames(run.files()));
      }
      std::sort(
          runs.begin(), runs.end(), [](const auto& left, const auto& right) {
            return left[0].asString() < right[0].asString();
          });
      sectionsJson.push_back(
          folly::dynamic::array_range(runs.begin(), runs.end()));
    }
    result.filesToAdd.emplace_back(rewritten(
        fmt::format("rewrite-{}", calls_.size()),
        outputLevel,
        dropDelete,
        result.filesToRemove));
    calls_.push_back(
        folly::dynamic::object("call", "rewrite")("outputLevel", outputLevel)(
            "dropDelete", dropDelete)("sections", sectionsJson));
    return result;
  }

  CompactionResult upgrade(int32_t outputLevel, const DataFilePtr& file)
      override {
    calls_.push_back(
        folly::dynamic::object("call", "upgrade")("outputLevel", outputLevel)(
            "file", file->fileName));
    return CompactRewriter::upgrade(outputLevel, file);
  }

  const folly::dynamic& calls() const {
    return calls_;
  }

 private:
  // Returns the file 'name' that a rewrite of 'files' into 'level' writes. It
  // holds no deletes if 'dropDelete', an unknown number if a file does, and
  // else the deletes of the files.
  static DataFilePtr rewritten(
      std::string_view name,
      int32_t level,
      bool dropDelete,
      const std::vector<DataFilePtr>& files) {
    auto file = std::make_shared<PaimonCommitMessage::DataFile>();
    file->fileName = name;
    file->level = level;
    auto minKey = std::numeric_limits<int32_t>::max();
    auto maxKey = std::numeric_limits<int32_t>::min();
    file->minSequenceNumber = std::numeric_limits<int64_t>::max();
    file->maxSequenceNumber = std::numeric_limits<int64_t>::min();
    std::optional<int64_t> deleteRowCount{0};
    for (const auto& input : files) {
      file->fileSize += input->fileSize;
      minKey = std::min(minKey, intKeyValue(input->minKey));
      maxKey = std::max(maxKey, intKeyValue(input->maxKey));
      file->minSequenceNumber =
          std::min(file->minSequenceNumber, input->minSequenceNumber);
      file->maxSequenceNumber =
          std::max(file->maxSequenceNumber, input->maxSequenceNumber);
      if (deleteRowCount.has_value()) {
        deleteRowCount = input->deleteRowCount.has_value()
            ? std::optional<int64_t>(*deleteRowCount + *input->deleteRowCount)
            : std::nullopt;
      }
    }
    file->minKey = intKey(minKey);
    file->maxKey = intKey(maxKey);
    file->deleteRowCount = dropDelete ? 0 : deleteRowCount;
    return file;
  }

  folly::dynamic calls_ = folly::dynamic::array;
};

} // namespace facebook::velox::connector::paimon::compact::compaction_test
