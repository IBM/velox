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

#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#include <folly/json.h>

#include "velox/connectors/paimon/PaimonBinaryRow.h"
#include "velox/connectors/paimon/PaimonCommitMessage.h"
#include "velox/connectors/paimon/compact/Levels.h"
#include "velox/dwio/common/tests/utils/DataFiles.h"

namespace facebook::velox::connector::paimon::compact::compaction_test {

// Returns what Paimon Java computed for the cases of 'section' of
// examples/compactions.json.
inline const folly::dynamic& fixtures(const std::string& section) {
  static const folly::dynamic fixtures = [] {
    std::ifstream file(
        facebook::velox::test::getDataFilePath(
            "velox/connectors/paimon/compact/tests",
            "examples/compactions.json"));
    std::stringstream contents;
    contents << file.rdbuf();
    return folly::parseJson(contents.str());
  }();
  return fixtures.at(section);
}

// Compares the INT keys of the files of the fixtures.
inline KeyComparator intKeyComparator() {
  return KeyComparator(ROW("k", INTEGER()), {0});
}

// Returns the INT key 'key' in the serialized form of the keys of data files.
inline std::string intKey(int32_t key) {
  auto writer = PaimonBinaryWriter::row(1);
  writer.writeInt(0, key);
  return PaimonBinaryRow::serialize(1, writer.complete());
}

// Returns the data file that 'json' describes, of INT keys.
inline DataFilePtr makeFile(const folly::dynamic& json) {
  auto file = std::make_shared<PaimonCommitMessage::DataFile>();
  file->fileName = json["name"].asString();
  file->level = static_cast<int32_t>(json["level"].asInt());
  file->fileSize = json["size"].asInt();
  file->minKey = intKey(static_cast<int32_t>(json["minKey"].asInt()));
  file->maxKey = intKey(static_cast<int32_t>(json["maxKey"].asInt()));
  file->minSequenceNumber = json["minSequenceNumber"].asInt();
  file->maxSequenceNumber = json["maxSequenceNumber"].asInt();
  file->creationTimeMs = json["creationTimeMs"].asInt();
  return file;
}

// Returns the data file 'name' of 'level' and the INT keys from 'minKey' to
// 'maxKey', whose rows have sequence number 'sequenceNumber'.
inline DataFilePtr makeFile(
    const std::string& name,
    int32_t level,
    int64_t size,
    int32_t minKey,
    int32_t maxKey,
    int64_t sequenceNumber) {
  return makeFile(
      folly::dynamic::object("name", name)("level", level)("size", size)(
          "minKey", minKey)("maxKey", maxKey)(
          "minSequenceNumber", sequenceNumber)(
          "maxSequenceNumber", sequenceNumber)("creationTimeMs", 0));
}

inline std::vector<DataFilePtr> makeFiles(const folly::dynamic& json) {
  std::vector<DataFilePtr> files;
  for (const auto& file : json) {
    files.emplace_back(makeFile(file));
  }
  return files;
}

inline folly::dynamic fileNames(const std::vector<DataFilePtr>& files) {
  folly::dynamic names = folly::dynamic::array;
  for (const auto& file : files) {
    names.push_back(file->fileName);
  }
  return names;
}

// Returns 'runs' as the fixtures hold them.
inline folly::dynamic toJson(const std::vector<LevelSortedRun>& runs) {
  folly::dynamic json = folly::dynamic::array;
  for (const auto& run : runs) {
    json.push_back(
        folly::dynamic::object("level", run.level)(
            "files", fileNames(run.run.files())));
  }
  return json;
}

} // namespace facebook::velox::connector::paimon::compact::compaction_test
