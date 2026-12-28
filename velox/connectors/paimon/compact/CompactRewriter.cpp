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
#include "velox/connectors/paimon/compact/CompactRewriter.h"

#include <memory>

namespace facebook::velox::connector::paimon::compact {

DataFilePtr upgradeFile(const DataFilePtr& file, int32_t level) {
  auto upgraded = std::make_shared<PaimonCommitMessage::DataFile>(*file);
  upgraded->level = level;
  return upgraded;
}

CompactionResult CompactRewriter::upgrade(
    int32_t outputLevel,
    const DataFilePtr& file) {
  return {
      .filesToRemove = {file}, .filesToAdd = {upgradeFile(file, outputLevel)}};
}

} // namespace facebook::velox::connector::paimon::compact
