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
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "velox/connectors/hive/FileDataSink.h"
#include "velox/connectors/paimon/PaimonCommitMessage.h"
#include "velox/connectors/paimon/PaimonConfig.h"
#include "velox/connectors/paimon/PaimonInsertTableHandle.h"
#include "velox/connectors/paimon/PaimonMergeTreeWriter.h"
#include "velox/connectors/paimon/PaimonPartitionComputer.h"
#include "velox/type/Timestamp.h"

namespace facebook::velox::connector::paimon {

/// Writes rows to the data files of a Paimon table as Paimon Java's writers
/// do, and returns a commit message for each bucket of a partition that it
/// wrote files to. The engine commits the messages in a snapshot of the table.
///
/// A data file goes straight to the directory of its bucket with the name that
/// Paimon Java gives it, for example
/// '<table>/dt=2024-01-01/bucket-0/data-<uuid>-0.parquet'. Readers see the
/// file only once the engine commits its message, so the write needs no task
/// commit. A file rolls over to the next at the 'target-file-size' table
/// option. Each file holds all columns of the table, partition columns
/// included, with their Paimon field IDs.
///
/// The rows of a primary-key table go to level-0 data files through a
/// PaimonMergeTreeWriter for each bucket, which merges the rows of each key.
/// Those files also have the key columns, sequence numbers and row kinds of
/// the rows, and their metadata the range and statistics of the keys.
///
/// The metadata of a file holds the statistics of the values of its columns
/// that the 'metadata.stats-mode' table options ask for, as Paimon Java's
/// writers collect them: of a Parquet file as Paimon Java takes them from the
/// footer of the file, and of a Nimble file as it collects them from the rows
/// of a file of a format without statistics in the footer, such as Avro.
///
/// The file indexes that the 'file-index.*' table options ask for go in the
/// metadata of the file too, unless they take more bytes than the
/// 'file-index.in-manifest-threshold' table option. Then they go in a file
/// next to the data file, named after it with '.index' appended, which the
/// metadata lists as an extra file, as Paimon Java's DataFileIndexWriter does.
///
/// close() returns each commit message as the version of Paimon Java's
/// CommitMessageSerializer, a big-endian int, followed by the message that it
/// serialized.
class PaimonDataSink : public hive::FileDataSink {
 public:
  /// @param inputType The columns of the rows to write, which must be the
  /// columns of the table: PaimonInsertTableHandle::rowType().
  /// @param insertTableHandle The table to write to.
  /// @param connectorQueryCtx Query context with session properties and memory
  /// pools.
  /// @param commitStrategy Must be CommitStrategy::kNoCommit.
  /// @param paimonConfig Paimon connector configuration.
  PaimonDataSink(
      RowTypePtr inputType,
      std::shared_ptr<const PaimonInsertTableHandle> insertTableHandle,
      const ConnectorQueryCtx* connectorQueryCtx,
      CommitStrategy commitStrategy,
      std::shared_ptr<const PaimonConfig> paimonConfig);

  /// Pads the values of the CHAR columns of the table with spaces as Paimon
  /// Java stores them (padPaimonChars()), then writes the rows. Partitions,
  /// buckets, data files and their statistics all see the padded values.
  void appendData(RowVectorPtr input) override;

 protected:
  // Returns a commit message for each writer that wrote files.
  std::vector<std::string> commitMessage() const override;

  void computePartitionAndBucketIds(const RowVectorPtr& input) override;

  // Restores the bucket of a new writer from the PaimonWriteRestore before the
  // writer writes its first file, as Paimon Java's writers do.
  uint32_t ensureWriter(const hive::WriterId& id) override;

  std::unique_ptr<dwio::common::Writer> createWriterForIndex(
      size_t writerIndex) override;

  std::shared_ptr<dwio::common::WriterOptions> createWriterOptions()
      const override;

  std::shared_ptr<dwio::common::WriterOptions> createWriterOptions(
      size_t writerIndex) const override;

  // Returns the path of the partition relative to the table, for example
  // 'dt=2024-01-01/hr=10/'.
  std::string getPartitionName(uint32_t partitionId) const override;

  // Returns the directory of the bucket. A writer names its data files from
  // its UUID.
  hive::WriterParameters getWriterParameters(
      const std::optional<std::string>& partition,
      std::optional<uint32_t> bucketId) const override;

  // Returns true for an append-only table: Paimon Java's writers roll the
  // files of fixed buckets over too. The writer of a bucket of a primary-key
  // table rolls its files over itself.
  bool canRotate() const override;

 private:
  // What the metadata of a data file holds about the rows of the file.
  struct FileMeta {
    // What the metadata of a data file of a primary-key table holds about the
    // keys, sequence numbers and row kinds of its rows.
    struct PrimaryKey {
      // Copies what this holds to the fields of 'dataFile'.
      void copyTo(PaimonCommitMessage::DataFile& dataFile) const;

      // Keys of the first and last rows, which are sorted by key, as
      // serialized BinaryRows.
      std::string minKey{};
      std::string maxKey{};
      // Statistics of the values of the key columns.
      PaimonCommitMessage::Stats keyStats{};
      int64_t minSequenceNumber{0};
      int64_t maxSequenceNumber{0};
      // Number of DELETE and UPDATE_BEFORE rows.
      int64_t numDeletes{0};
    };

    int64_t numRows{0};
    // Statistics of the values of the columns.
    PaimonCommitMessage::Stats valueStats{};
    // Columns that 'valueStats' are of with the 'metadata.stats-dense-store'
    // option, unless they are all the columns of the table.
    std::optional<std::vector<std::string>> valueStatsColumns{};
    // File indexes of the rows in Paimon Java's FileIndexFormat, unless the
    // table has none or 'extraFiles' has a file of them.
    std::optional<std::string> embeddedIndex{};
    // Names of the files that belong to the data file: the file of its file
    // indexes, if they are too large to embed.
    std::vector<std::string> extraFiles{};
    // Unset for an append-only table.
    std::optional<PrimaryKey> primaryKey{};
  };

  // Collects what the metadata of a data file of a primary-key table holds
  // about the keys, sequence numbers and row kinds of its rows.
  class KeyStatsCollector;

  // Wraps the writer of the format of a data file: writes the rows with it, and
  // collects what the metadata of the file holds about them.
  class FileMetaWriter;

  // What a writer of a bucket of a partition puts in the names and the
  // metadata of its data files.
  struct BucketWriter {
    // Values of the partition columns as a BinaryRow, of no fields for an
    // unpartitioned table.
    std::string partition;

    int32_t bucket{0};

    // UUID in the names of the data files, one per writer as Paimon Java's
    // DataFilePathFactory has.
    std::string uuid;

    // Sequence number of the first row the writer writes, after those of the
    // existing files of the bucket.
    int64_t firstSequenceNumber{0};

    // Metadata of the data files of an append-only table that the writer
    // closed, in order. The PaimonMergeTreeWriter of a bucket of a primary-key
    // table keeps those of its files itself.
    std::vector<PaimonCommitMessage::DataFile> dataFiles;
  };

  // Fails as Paimon Java does if the existing files of the bucket of writer
  // 'id' were written with 'restoredBuckets' buckets, which are not the
  // buckets of the table.
  void checkRestoredBuckets(const hive::WriterId& id, int32_t restoredBuckets)
      const;

  // Writes 'bytes', the file indexes of the data file 'fileName' of writer
  // 'writerIndex', to a file next to the data file, named after it with
  // '.index' appended. Returns the name of the file.
  std::string writeIndexFile(
      size_t writerIndex,
      std::string_view fileName,
      std::string_view bytes);

  // Returns the metadata of the data or changelog file 'fileName' of
  // 'fileSize' bytes, of whose rows its writer collected 'fileMeta', as a
  // level-0 file of new rows created now. The sequence numbers of a file of an
  // append-only table stay unset.
  PaimonCommitMessage::DataFile makeDataFile(
      const std::string& fileName,
      uint64_t fileSize,
      const FileMeta& fileMeta) const;

  // Adds 'file', which writer 'writerIndex' of a bucket of an append-only table
  // closed, to its new files with the sequence numbers of its rows.
  void addAppendDataFile(
      size_t writerIndex,
      PaimonCommitMessage::DataFile file);

  // Returns the writer of the next data file of writer 'writerIndex'. Closing
  // the file calls 'onClose' with its metadata, as makeDataFile() returns it.
  std::unique_ptr<dwio::common::Writer> createDataFileWriter(
      size_t writerIndex,
      PaimonMergeTreeWriter::DataFileCallback onClose);

  const std::shared_ptr<const PaimonInsertTableHandle> insertTableHandle_;
  const std::shared_ptr<const PaimonConfig> paimonConfig_;

  // Computes the paths and BinaryRows of partitions. Null for an unpartitioned
  // table.
  const std::unique_ptr<PaimonPartitionComputer> partitionComputer_;

  // Columns of the data files: the columns of the table, or for a primary-key
  // table those of PaimonMergeTreeWriter::keyValueType().
  const RowTypePtr fileType_;

  // Paimon field IDs of the columns of 'fileType_', as a tree that mirrors
  // the file schema. The Parquet writer takes them in this form and stores
  // them in the schema of the file.
  const std::vector<dwio::common::FieldId> fieldIdTree_;

  // The same field IDs as 'fieldIdTree_', one for each node of the file schema
  // in pre-order. The Nimble writer takes them in this form and stores them as
  // node attributes.
  const std::vector<int32_t> preorderFieldIds_;

  // Unit of the TIMESTAMP columns of Parquet files, which store them as INT64,
  // or nullopt to store them as INT96.
  const std::optional<TimestampPrecision> parquetTimestampUnit_;

  // Channel and length 'n' of each CHAR(n) column of the table.
  const std::vector<std::pair<column_index_t, int32_t>> charColumns_;

  // Writers in the order of 'writers_'. ensureWriter() adds a writer here
  // before the base class creates its file writer.
  std::vector<BucketWriter> bucketWriters_;
};

} // namespace facebook::velox::connector::paimon
