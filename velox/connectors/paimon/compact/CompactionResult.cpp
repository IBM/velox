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
#include "velox/connectors/paimon/compact/CompactionResult.h"

namespace facebook::velox::connector::paimon::compact {

void CompactionResult::merge(const CompactionResult& other) {
  filesToRemove.insert(
      filesToRemove.end(),
      other.filesToRemove.begin(),
      other.filesToRemove.end());
  filesToAdd.insert(
      filesToAdd.end(), other.filesToAdd.begin(), other.filesToAdd.end());
  changelog.insert(
      changelog.end(), other.changelog.begin(), other.changelog.end());
}

} // namespace facebook::velox::connector::paimon::compact
