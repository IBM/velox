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
#include <functional>
#include <memory>
#include <optional>
#include <vector>

#include "velox/common/base/PrefixSortConfig.h"
#include "velox/connectors/paimon/PaimonCommitMessage.h"
#include "velox/connectors/paimon/PaimonInsertTableHandle.h"
#include "velox/connectors/paimon/PaimonMergeFunction.h"
#include "velox/dwio/common/Writer.h"
#include "velox/exec/sort/ExternalSorter.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::connector::paimon {

/// Writes the rows of a bucket of a primary-key table to level-0 data files,
/// as Paimon Java's MergeTreeWriter does. Buffers the rows with their row
/// kinds and sequence numbers. When the buffered rows reach the size of the
/// 'write-buffer-size' table option, and at finish(), sorts them by key,
/// merges the rows of each key into one with the merge engine of the table,
/// and writes the merged rows to new data files, sorted by key. A data file
/// rolls over at the 'target-file-size' table option.
///
/// The rows of a key merge only if they meet in the buffer, so a key may have
/// a row in each of several data files. A key with one row in the buffer
/// keeps the row as it is, DELETE and UPDATE_BEFORE rows included, as in
/// Paimon Java. The rows of a key merge in the order of their sequence fields
/// and then of their sequence numbers, all ascending: Paimon Java's writers
/// ignore the 'sequence.field.sort-order' option. Unlike Paimon Java, whose
/// comparator finds a NaN key equal to every other key, NaN keys equal only
/// each other.
///
/// The 'rowkind.field' table option names the column of the row kinds of the
/// rows. Without the option, all rows are inserts. The 'ignore-delete' option
/// drops DELETE and UPDATE_BEFORE rows, and 'ignore-update-before' drops
/// UPDATE_BEFORE rows, which then take no sequence number.
class PaimonMergeTreeWriter : public dwio::common::Writer {
 public:
  /// Returns the columns of the data files of the primary-key table of
  /// 'handle', as Paimon Java's KeyValue files have them: _KEY_<column> for
  /// each key column unless the 'data-file.thin-mode' table option is true,
  /// _SEQUENCE_NUMBER, _VALUE_KIND, and the columns of the table.
  static RowTypePtr keyValueType(const PaimonInsertTableHandle& handle);

  /// Returns the field IDs of the columns of keyValueType(), as Paimon Java's
  /// SpecialFields gives them.
  static std::vector<PaimonFieldId> keyValueFieldIds(
      const PaimonInsertTableHandle& handle);

  /// Takes the metadata of a data file once its writer closes it.
  using DataFileCallback = std::function<void(PaimonCommitMessage::DataFile)>;

  /// @param handle The primary-key table to write to.
  /// @param firstSequenceNumber Sequence number of the first row, after those
  /// of the existing files of the bucket.
  /// @param sortPool Memory pool of the buffered rows, whose used bytes
  /// trigger writes at 'write-buffer-size'.
  /// @param pool Memory pool of the merged rows.
  /// @param nonReclaimableSection Tells whether memory may be reclaimed from
  /// the buffer.
  /// @param prefixSortConfig How the buffer sorts the rows.
  /// @param newDataFileWriter Returns the writer of the next data file, which
  /// takes rows of the columns of keyValueType(). Closing the writer completes
  /// the file and calls the callback that the function takes with the metadata
  /// of the file, as a level-0 file of new rows.
  /// @param dataFileBytes Returns the number of bytes written to the current
  /// data file.
  PaimonMergeTreeWriter(
      std::shared_ptr<const PaimonInsertTableHandle> handle,
      int64_t firstSequenceNumber,
      memory::MemoryPool* sortPool,
      memory::MemoryPool* pool,
      tsan_atomic<bool>* nonReclaimableSection,
      const common::PrefixSortConfig& prefixSortConfig,
      std::function<std::unique_ptr<dwio::common::Writer>(DataFileCallback)>
          newDataFileWriter,
      std::function<uint64_t()> dataFileBytes);

  ~PaimonMergeTreeWriter() override;

  /// Buffers 'data', which has the columns of the table. Fails as Paimon Java
  /// does for a null in a primary key column, and for a value of the
  /// 'rowkind.field' column that is null or not a row kind.
  void write(const VectorPtr& data) override;

  /// Writes the buffered rows to new data files, as write() does when they
  /// reach 'write-buffer-size'. Unlike a SortingWriter, whose file must be
  /// sorted as a whole, so that its flush() leaves the sort buffer alone, the
  /// writer may write its buffer at any time, as Paimon Java's MergeTreeWriter
  /// does: each write of the buffer goes to new level-0 data files, and
  /// readers merge the rows of a key across the files.
  void flush() override;

  /// Writes the buffered rows to new data files. Returns true.
  bool finish() override;

  /// Returns nullptr: each data file has its own writer.
  std::unique_ptr<dwio::common::FileMetadata> close() override;

  void abort() override;

  /// Returns the runtime statistics of the writers of the data files.
  folly::F14FastMap<std::string, RuntimeMetric> runtimeStats() const override;

  /// Returns the metadata of the data files of new rows that the writer closed,
  /// in order.
  const std::vector<PaimonCommitMessage::DataFile>& dataFiles() const {
    return dataFiles_;
  }

 private:
  // Number of merged rows that the writer writes to a data file at a time. A
  // data file rolls over after such a batch.
  static constexpr vector_size_t kBatchSize{1'024};

  // A buffered row of the current key.
  struct KeyRow {
    // A batch of the sorted rows of the buffer.
    RowVectorPtr batch;
    vector_size_t row{0};
  };

  // Returns the buffer, which it creates after a write of the buffered rows.
  exec::ExternalSorter& ensureSortBuffer();

  // Sorts and merges the buffered rows, and writes them to new data files.
  void writeBuffer();

  // Returns whether the key of 'keyRow' equals that of row 'row' of 'batch'.
  bool sameKey(const KeyRow& keyRow, const RowVector& batch, vector_size_t row)
      const;

  // Merges the rows of the current key into a row of 'output_'.
  void finishKey();

  // Copies 'keyRow' to the next row of 'output_'.
  void copyRow(const KeyRow& keyRow);

  // Writes 'output_' to the current data file, which it creates if there is
  // none and closes once the file reaches 'target-file-size'.
  void writeOutput();

  // Returns the writer of the current data file, which it opens with
  // 'newDataFileWriter_' if no data file is open.
  dwio::common::Writer& ensureDataFile();

  // Closes the current data file, if any.
  void closeDataFile();

  const std::shared_ptr<const PaimonInsertTableHandle> handle_;
  // Write settings of the primary-key table of 'handle_'.
  const PaimonInsertTableHandle::WriteOptions::PrimaryKeyOptions&
      primaryKeyOptions_;
  // Columns of the data files, as keyValueType() gives them.
  const RowTypePtr keyValueType_;
  // Columns of the buffered rows: the columns of the table, _SEQUENCE_NUMBER
  // and _VALUE_KIND.
  const RowTypePtr bufferType_;
  // Channels of _SEQUENCE_NUMBER and _VALUE_KIND in 'bufferType_'.
  const column_index_t sequenceNumberChannel_;
  const column_index_t valueKindChannel_;
  // Channels of the columns of the table that are primary key columns, in
  // the order of the primary key, partition columns included.
  const std::vector<column_index_t> primaryKeyChannels_;
  // Channels of 'primaryKeyOptions_.keys'.
  const std::vector<column_index_t> keyChannels_;
  // Channel of the 'rowkind.field' column, if the table has the option.
  const std::optional<column_index_t> rowKindChannel_;
  // Channels that the buffer sorts by: 'keyChannels_', the sequence fields
  // and _SEQUENCE_NUMBER.
  const std::vector<column_index_t> sortChannels_;
  // The 'target-file-size' table option: the bytes at which a data file rolls
  // over.
  const uint64_t targetFileSize_;
  memory::MemoryPool* const sortPool_;
  memory::MemoryPool* const pool_;
  tsan_atomic<bool>* const nonReclaimableSection_;
  const common::PrefixSortConfig prefixSortConfig_;
  const std::function<std::unique_ptr<dwio::common::Writer>(DataFileCallback)>
      newDataFileWriter_;
  const std::function<uint64_t()> dataFileBytes_;
  // Merges the rows of a key of a partial-update or aggregation table. Null
  // for the other merge engines.
  const std::unique_ptr<PaimonMergeFunction> mergeFunction_;

  // Sequence number of the next row that write() buffers.
  int64_t nextSequenceNumber_;
  // Null until the next write of rows after a write of the buffered rows.
  std::unique_ptr<exec::ExternalSorter> sortBuffer_;
  // Sorted rows of the key that the rows so far end with.
  std::vector<KeyRow> keyRows_;
  // Merged rows, of the columns of 'bufferType_'.
  RowVectorPtr output_;
  // Number of the merged rows in 'output_' that are not written yet.
  vector_size_t numOutputRows_{0};
  // Writer of the data file that the merged rows go to, or null between
  // files. The writer writes a bucket to several data files, one at a time:
  // each write of the buffered rows goes to data files of its own, and a data
  // file rolls over at the 'target-file-size' table option.
  std::unique_ptr<dwio::common::Writer> dataFileWriter_;
  // Value of dataFiles().
  std::vector<PaimonCommitMessage::DataFile> dataFiles_;
  // Runtime statistics of the writers of the closed data files, which
  // runtimeStats() merges with those of 'dataFileWriter_'.
  folly::F14FastMap<std::string, RuntimeMetric> closedFileStats_;
  // Scratch state of write(), which decodes the primary key columns to check
  // for nulls and the 'rowkind.field' column to read the row kinds.
  DecodedVector decoded_;
  // Scratch state of write(): the rows of the input that the table keeps with
  // 'ignore-delete' or 'ignore-update-before'. The sort buffer copies the rows
  // that it takes, so the next write() reuses the buffer.
  BufferPtr keptRows_;
};

} // namespace facebook::velox::connector::paimon
