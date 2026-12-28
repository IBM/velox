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
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "velox/common/caching/FileHandle.h"
#include "velox/connectors/common/FileConfig.h"
#include "velox/connectors/paimon/PaimonConnectorSplit.h"
#include "velox/connectors/paimon/PaimonRowKind.h"
#include "velox/connectors/paimon/PaimonTableHandle.h"
#include "velox/exec/tests/utils/HiveConnectorTestBase.h"

namespace facebook::velox::connector::paimon {

/// Writes the data files of primary-key tables and holds what the readers that
/// merge them take, so that tests can create the readers without a query.
class PaimonMergeReaderTestBase : public exec::test::HiveConnectorTestBase {
 protected:
  void SetUp() override;

  void TearDown() override;

  // Returns the handle of a table of the columns 'rowType' with the primary
  // keys 'primaryKeys', or of its audit_log table if 'auditLog', whose reads
  // keep DELETE and UPDATE_BEFORE rows.
  static std::shared_ptr<const PaimonTableHandle> makeTableHandle(
      const RowTypePtr& rowType,
      std::unordered_map<std::string, std::string> options,
      std::vector<std::string> primaryKeys = {"id"},
      std::vector<std::string> partitionKeys = {},
      bool auditLog = false);

  // Writes 'rows' of a table keyed by 'id' to a DWRF file in the layout of
  // Paimon primary-key files, [_KEY_id, _SEQUENCE_NUMBER, _VALUE_KIND, table
  // columns], and returns its data file at level 'level'. The rows must be in
  // key order, and are inserts unless 'rowKinds' says otherwise.
  PaimonDataFile writeDataFile(
      const RowVectorPtr& rows,
      const std::vector<int64_t>& sequenceNumbers,
      int32_t level = 0,
      const std::vector<PaimonRowKind>& rowKinds = {});

  // Returns rows of the BIGINT columns 'id' and 'value' followed by
  // _SEQUENCE_NUMBER and _VALUE_KIND.
  RowVectorPtr makeMergedRows(
      const std::vector<int64_t>& ids,
      const std::vector<int64_t>& values,
      const std::vector<int64_t>& sequenceNumbers,
      const std::vector<PaimonRowKind>& rowKinds);

  const std::shared_ptr<const connector::FileConfig> fileConfig_{
      makeFileConfig()};

  FileHandleFactory fileHandleFactory_{
      std::make_unique<SimpleLRUCache<FileHandleKey, FileHandle>>(0),
      std::make_unique<FileHandleGenerator>()};
  std::unique_ptr<ConnectorQueryCtx> connectorQueryCtx_;

 private:
  static std::shared_ptr<const connector::FileConfig> makeFileConfig();

  const std::shared_ptr<config::ConfigBase> sessionProperties_{
      std::make_shared<config::ConfigBase>(
          std::unordered_map<std::string, std::string>{})};

  // Data files, which must outlive the readers.
  std::vector<std::shared_ptr<exec::test::TempFilePath>> files_;
};

} // namespace facebook::velox::connector::paimon
