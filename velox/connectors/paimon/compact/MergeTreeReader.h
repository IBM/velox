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

#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "velox/connectors/common/FileConfig.h"
#include "velox/connectors/common/FileSplitReader.h"
#include "velox/connectors/paimon/PaimonConnectorSplit.h"
#include "velox/connectors/paimon/PaimonTableHandle.h"
#include "velox/connectors/paimon/compact/KeyComparator.h"
#include "velox/dwio/common/Statistics.h"

namespace facebook::velox::connector::paimon::compact {

/// Reads the rows of the data files that a compaction of a bucket rewrites, as
/// Paimon Java's MergeTreeReaders reads them for its compaction rewriters.
///
/// Takes the files as sections, the partitions of IntervalPartition, which
/// Paimon Java calls sections. A section is a range of keys rather than a level
/// of the bucket: it holds the files whose key ranges overlap, whatever their
/// levels. No key is in two sections, and the sections are in key order.
///
/// Merges the rows of each key of a section into one row with the merge engine
/// of the table, in key order, as PaimonFieldMergeSplitReader merges the rows
/// of a split. Returns the rows of each section after those of the sections
/// before it, so all rows are in key order. The rows keep the sequence numbers
/// and kinds that the merges give them, and DELETE and UPDATE_BEFORE rows stay
/// unless 'dropDelete', as Paimon Java's DropDeleteReader drops them.
///
/// Reads one section at a time, and the files of a section all at once.
class MergeTreeReader {
 public:
  /// 'tableHandle' is the handle of a primary-key table, without filters or
  /// sampling. 'sections' must have files, be in ascending key order and share
  /// no keys, as partitionIntervals() returns them. The files of a section may
  /// be in any order. 'keyComparator' compares the min and max keys of the
  /// files, as it did to split them into sections. If there are several
  /// sections, checks their order by these keys, which every file must then
  /// have. Does not check tables with REAL or DOUBLE keys, whose NaNs have no
  /// order.
  MergeTreeReader(
      const PaimonTableHandle& tableHandle,
      const KeyComparator& keyComparator,
      std::vector<std::vector<PaimonDataFile>> sections,
      bool dropDelete,
      const ConnectorQueryCtx* connectorQueryCtx,
      std::shared_ptr<const connector::FileConfig> fileConfig,
      FileHandleFactory* fileHandleFactory,
      folly::Executor* executor);

  /// Returns the columns of the rows that next() returns for the table of
  /// 'tableHandle': the columns of the table, then _SEQUENCE_NUMBER and
  /// _VALUE_KIND.
  static RowTypePtr outputType(const PaimonTableHandle& tableHandle);

  /// Returns up to 'size' rows, or nullptr after the last row.
  RowVectorPtr next(uint64_t size);

 private:
  // Opens the reader of the next section. Returns false after the last
  // section.
  bool openSection();

  // Handle of the table that the reads scan: the table, or its audit_log
  // table to keep DELETE and UPDATE_BEFORE rows.
  const std::shared_ptr<const PaimonTableHandle> tableHandle_;
  const std::vector<std::vector<PaimonDataFile>> sections_;
  const ConnectorQueryCtx* const connectorQueryCtx_;
  const std::shared_ptr<const connector::FileConfig> fileConfig_;
  FileHandleFactory* const fileHandleFactory_;
  folly::Executor* const executor_;
  const RowTypePtr outputType_;
  // Handles of the partition columns of the reads, which have none: the files
  // store the values of partition columns.
  const std::unordered_map<std::string, connector::FileColumnHandlePtr>
      partitionKeys_;
  const std::shared_ptr<io::IoStatistics> dataIoStats_;
  const std::shared_ptr<io::IoStatistics> metadataIoStats_;
  const std::shared_ptr<IoStats> ioStats_;

  dwio::common::RuntimeStats runtimeStats_;
  // Index of the next section to open.
  size_t nextSection_{0};
  // Reader of the current section. Null between sections.
  std::unique_ptr<connector::FileSplitReader> reader_;
};

} // namespace facebook::velox::connector::paimon::compact
