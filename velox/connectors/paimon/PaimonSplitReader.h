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

#include <functional>

#include "velox/connectors/common/FileSplitReader.h"
#include "velox/connectors/paimon/PaimonConnectorSplit.h"
#include "velox/connectors/paimon/PaimonDeletionVectorReader.h"
#include "velox/connectors/paimon/PaimonMergeStream.h"
#include "velox/connectors/paimon/PaimonTableHandle.h"

namespace facebook::velox::connector::paimon {

class PaimonColumnsCaster;

/// Reads a Paimon data file. Binds the columns of the file to the columns of
/// the table by their field IDs, and reads as null the rows that Paimon Java
/// reads as null in it: rows that lack every field the scan reads from them.
/// Every Paimon data file opens through prepareFile(). A merge reads every
/// file of a split together, each with its own reader, and prepareSplit()
/// opens the file of each. PaimonSplitReader reads the files of a split one
/// after another with one reader. It opens each file when the previous one
/// ends, and sets up the row kinds of the file once it is open. Both return
/// the columns of a file of another schema in the types of the table.
/// prepareFileColumns() plans the casts of the columns whose types changed,
/// and the reads cast them.
class PaimonFileReader : public connector::FileSplitReader {
 public:
  /// @param fileColumns Columns to read from the file, which the reader binds
  ///        to the columns of the file by their field IDs.
  /// @param fieldIds Field IDs of 'fileColumns', one per column.
  PaimonFileReader(
      const std::shared_ptr<const connector::FileConnectorSplit>& fileSplit,
      const connector::FileTableHandlePtr& tableHandle,
      RowTypePtr fileColumns,
      std::vector<PaimonFieldId> fieldIds,
      const std::unordered_map<std::string, connector::FileColumnHandlePtr>*
          partitionKeys,
      const ConnectorQueryCtx* connectorQueryCtx,
      const std::shared_ptr<const connector::FileConfig>& fileConfig,
      const RowTypePtr& readerOutputType,
      const std::shared_ptr<io::IoStatistics>& dataIoStats,
      const std::shared_ptr<io::IoStatistics>& metadataIoStats,
      const std::shared_ptr<IoStats>& ioStats,
      FileHandleFactory* fileHandleFactory,
      folly::Executor* executor,
      const std::shared_ptr<common::ScanSpec>& scanSpec);

  ~PaimonFileReader() override;

  /// Prepares the read of 'dataFile' of 'table' in the types of the table.
  /// Checks that readers can read the columns of the scan from the file, gives
  /// the readers the types in which they read its columns, and plans the casts
  /// of the columns whose types readers do not convert. Also plans the cast of
  /// rowkind, which a primary-key file stores as its TINYINT _VALUE_KIND
  /// column. Call it before the file opens.
  void prepareFileColumns(
      const PaimonTableHandle& table,
      const PaimonDataFile& dataFile);

  /// Opens the file of the split as FileSplitReader::prepareSplit() does, and
  /// reads as null the rows that Paimon Java reads as null in it.
  void prepareSplit(
      std::shared_ptr<common::MetadataFilter> metadataFilter,
      dwio::common::RuntimeStats& runtimeStats,
      const folly::F14FastMap<std::string, std::string>& fileReadOps = {})
      override;

  /// Reads the next batch as FileSplitReader::next() does, and casts the
  /// columns whose types changed to the types of the table.
  uint64_t next(uint64_t size, VectorPtr& output) override;

  /// Returns the kinds of the first 'numRows' rows of 'valueKinds', values of
  /// the _VALUE_KIND column of primary-key files, as the strings that the
  /// rowkind column of Paimon Java's audit_log table returns.
  static VectorPtr rowKindStrings(
      const BaseVector& valueKinds,
      vector_size_t numRows,
      memory::MemoryPool* pool);

 protected:
  // Paimon TIMESTAMP values have no time zone, in partition values as in data
  // files, so partition values are never shifted by the session time zone.
  bool readTimestampPartitionValueAsLocalTime() const override {
    return false;
  }

  // Binds the columns of the file to 'fileColumns_' by their field IDs.
  void configureBaseReaderOptions() override;

  // Opens the file of the split and its row reader, which reads the columns of
  // the scan, the cast ones in the types that prepareFileColumns() planned.
  // Reads as null the rows that Paimon Java reads as null in the file. Calls
  // 'afterOpen', if set, once the file is open and the ScanSpec is adapted to
  // it, before the filters test the file. Opens no row reader and returns
  // false if the file is missing and ignored, has no rows, or its statistics
  // rule out every row.
  bool prepareFile(
      std::shared_ptr<common::MetadataFilter> metadataFilter,
      dwio::common::RuntimeStats& runtimeStats,
      const folly::F14FastMap<std::string, std::string>& fileReadOps,
      const std::function<void()>& afterOpen);

  // Clears the constants of the row fields that the previous file read as null.
  // FileSplitReader sets and resets only the constants of top-level columns,
  // and the ScanSpec outlives the file: PaimonSplitReader reads every file of
  // a split with it, and the data source passes it on to the next split. A
  // stale constant would read as null a row that a later file has.
  void clearNullRowFields();

  // Reads up to 'size' rows into 'output' with 'mutation' as RowReader::next()
  // does, and casts the columns of columnsCaster_. Returns the rows read.
  uint64_t readBatch(
      uint64_t size,
      VectorPtr& output,
      const dwio::common::Mutation* mutation);

  // Columns to read from the file.
  const RowTypePtr fileColumns_;

  // Field IDs of 'fileColumns_', one tree per column, by which the reader binds
  // them to the columns of the file.
  const std::vector<PaimonFieldId> fieldIds_;

  // Casts the columns of the current file that read in other types, or null if
  // there are none. The row reader reads them in those types.
  std::unique_ptr<PaimonColumnsCaster> columnsCaster_;

  // Batch of type columnsCaster_->inputType() that the row reader reads the
  // current file into, set while columnsCaster_ is.
  VectorPtr castInput_;

 private:
  // Specs of the row fields that the current file reads as null.
  std::vector<common::ScanSpec*> nullRowFieldSpecs_;
};

/// Sequential multi-file reader for rawConvertible Paimon splits. Opens one
/// file at a time with PaimonFileReader::prepareFile() and reads it with
/// FileSplitReader, advancing past exhausted, empty or skipped files. The same
/// ScanSpec is reused across files. A file's deletion vector is loaded when the
/// file is opened and applied in next() via Mutation.deletedRows, the same
/// contract as IcebergSplitReader.
class PaimonSplitReader : public PaimonFileReader {
 public:
  /// @param paimonSplit Complete logical split of data files.
  /// @param partitionKeys Borrowed partition-column handles for the scan,
  ///        distinct from the partition values in paimonSplit.
  PaimonSplitReader(
      std::shared_ptr<const PaimonConnectorSplit> paimonSplit,
      const std::shared_ptr<const PaimonTableHandle>& tableHandle,
      const std::unordered_map<std::string, connector::FileColumnHandlePtr>*
          partitionKeys,
      const ConnectorQueryCtx* connectorQueryCtx,
      const std::shared_ptr<const connector::FileConfig>& fileConfig,
      const RowTypePtr& readerOutputType,
      const std::shared_ptr<io::IoStatistics>& dataIoStats,
      const std::shared_ptr<io::IoStatistics>& metadataIoStats,
      const std::shared_ptr<IoStats>& ioStats,
      FileHandleFactory* fileHandleFactory,
      folly::Executor* executor,
      const std::shared_ptr<common::ScanSpec>& scanSpec);

  ~PaimonSplitReader() override = default;

  /// Saves the metadata filter and borrows runtime stats for lazy per-file
  /// preparation. Files are opened by next(), not by this method.
  void prepareSplit(
      std::shared_ptr<common::MetadataFilter> metadataFilter,
      dwio::common::RuntimeStats& runtimeStats,
      const folly::F14FastMap<std::string, std::string>& fileReadOps = {})
      override;

  /// Reads from the current file. When a file is exhausted, transparently
  /// advances to the next file in the split. Returns 0 only when all files
  /// are exhausted.
  uint64_t next(uint64_t size, VectorPtr& output) override;

  /// Rebinds the borrowed counters when the reader moves to another data
  /// source.
  void setRuntimeStats(dwio::common::RuntimeStats& runtimeStats) {
    runtimeStats_ = &runtimeStats;
  }

  /// Builds the FileConnectorSplit that reads 'dataFile' of 'paimonSplit'.
  /// Reader options come from the split of the first file, so every split of
  /// a Paimon file must come from here.
  static std::shared_ptr<connector::FileConnectorSplit> makeFileConnectorSplit(
      const PaimonConnectorSplit& paimonSplit,
      const PaimonDataFile& dataFile);

 protected:
  size_t currentDataFileIndex() const {
    return currentFileIndex_;
  }

  // Returns the row selection of the current file, a bitmap with one bit per
  // row of the file, set for the rows to return. A file with a row selection
  // gets no deletion vector reader, so the selection must leave out the rows
  // its deletion vector deletes. Returns nullptr to return every row the
  // deletion vector does not delete.
  virtual const uint64_t* rowSelection() const {
    return nullptr;
  }

  // Opens a merge stream of each data file, in file order, which reads the
  // merge columns of 'tableHandle' and then 'valueColumns' 'batchSize' rows at
  // a time with no filters.
  std::vector<std::unique_ptr<PaimonMergeStream>> openMergeStreams(
      const PaimonTableHandle& tableHandle,
      const RowTypePtr& valueColumns,
      uint64_t batchSize);

  // Returns whether the scan reads rowkind or _SEQUENCE_NUMBER, the columns of
  // Paimon Java's audit_log table, which keeps the DELETE and UPDATE_BEFORE
  // rows that merges pick and that keys with a single row have.
  bool keepDeletes() const {
    return keepDeletes_;
  }

  // Table whose columns the reader binds to the columns of each data file by
  // field ID.
  const std::shared_ptr<const PaimonTableHandle> paimonTableHandle_;

 private:
  // Reuses the current reader or lazily prepares the next non-empty file.
  // Returns false when no files remain.
  bool ensureFileSplitReader();

  // Opens the current file and its row reader, with the columns that schema
  // changes changed and the row kinds of the file. Returns false if the file
  // is empty or the filters skip it.
  bool prepareCurrentFile();

  // Creates the deletion-vector reader of the current file if the file has a
  // deletion vector and no row selection.
  void maybeCreateDeletionVectorReader();

  // Returns the deleted-row bitmap for the next 'numRows' rows of the current
  // file, or nullptr if rowSelection() is null and the file has no deletion
  // vector or no deleted row at or after the next row.
  const uint64_t* deletedRows(uint64_t numRows);

  // Adds the stats of the current file reader to runtimeStats_, cleans it up
  // after it is exhausted and advances currentFileIndex_ so
  // ensureFileSplitReader() opens the next file.
  void finishFileSplitReader();

  // Whether the table has a primary key, so that its files store the kind of
  // each row in their _VALUE_KIND column. Append-only files store no kind.
  const bool isPrimaryKey_;

  const std::shared_ptr<const PaimonConnectorSplit> paimonSplit_;

  // Value of keepDeletes().
  const bool keepDeletes_;

  // FileConnectorSplits built from paimonSplit_->dataFiles(), one per file.
  // Used to switch the base reader between files during iteration.
  std::vector<std::shared_ptr<connector::FileConnectorSplit>> fileSplits_;

  // Index of the current file, or the next file to prepare between readers.
  size_t currentFileIndex_{0};

  // Saved from prepareSplit() for re-use when advancing to subsequent files.
  std::shared_ptr<common::MetadataFilter> metadataFilter_;
  // Borrowed from the data source; rebound with setRuntimeStats() on takeover.
  dwio::common::RuntimeStats* runtimeStats_{nullptr};

  // Deletion-vector reader for the currently open data file, if present.
  std::unique_ptr<PaimonDeletionVectorReader> deletionVectorReader_;

  // Deleted rows of the current batch, passed to the row reader as
  // Mutation::deletedRows: a set bit i skips row i of the batch. Allocated on
  // the first batch with deletes and reused for later batches and files.
  BufferPtr deleteBitmap_;
};

} // namespace facebook::velox::connector::paimon
