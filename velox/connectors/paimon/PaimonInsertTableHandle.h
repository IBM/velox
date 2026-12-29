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
#include <unordered_map>
#include <vector>

#include "velox/common/compression/Compression.h"
#include "velox/connectors/Connector.h"
#include "velox/connectors/paimon/PaimonBucketFunction.h"
#include "velox/connectors/paimon/PaimonConstants.h"
#include "velox/connectors/paimon/PaimonSpecialFields.h"
#include "velox/connectors/paimon/PaimonTableHandle.h"
#include "velox/connectors/paimon/PaimonTableOptions.h"
#include "velox/dwio/common/Options.h"

namespace facebook::velox::connector::paimon {

/// Tells a Paimon write about the existing files of the buckets it writes, as
/// Paimon Java's WriteRestore does. The engine implements it from the latest
/// snapshot of the table, as Flink's write coordinator does for Paimon Java's
/// writers, and passes it in the PaimonInsertTableHandle. An implementation
/// registers a deserializer under the "name" that its serialize() returns.
class PaimonWriteRestore : public ISerializable {
 public:
  /// What a write needs to know about the existing files of a bucket.
  struct Bucket {
    /// Number of buckets that the existing files of the bucket were written
    /// with, or nullopt if the bucket has none. A bucket has no files when no
    /// commit has written to it yet, e.g. the first write to a new partition,
    /// or a bucket that no row of earlier writes hashed to, or when an
    /// overwrite or a partition drop removed all its files.
    std::optional<int32_t> totalBuckets;

    /// Largest sequence number of the existing files of the bucket, or -1 if
    /// the bucket has none. New files take the next sequence numbers.
    int64_t maxSequenceNumber{-1};
  };

  virtual ~PaimonWriteRestore() = default;

  /// Returns what a write needs to know about bucket 'bucket' of the partition
  /// whose BinaryRow is 'partition', as PaimonPartitionComputer::partitionRow()
  /// returns it, or a BinaryRow of no fields for an unpartitioned table. A
  /// write calls it once for each bucket that it writes, before it writes the
  /// first file of the bucket. The writes of a query call it concurrently.
  virtual Bucket restore(std::string_view partition, int32_t bucket) const = 0;

  virtual std::string toString() const = 0;
};

/// Insert table handle for writes to a Paimon table. Holds the schema of the
/// table and its options, which it parses with Paimon Java's defaults and
/// checks. Writes support append-only tables with unaware or fixed buckets,
/// and primary-key tables with fixed buckets, in Parquet and Nimble files.
///
/// The engine checks NOT NULL columns, which core::InsertTableHandle takes, and
/// replaces nulls with the default values of columns, as Paimon Java's
/// TableWriteImpl does.
class PaimonInsertTableHandle final : public ConnectorInsertTableHandle {
 public:
  /// Write settings, parsed from the table options as Paimon Java's
  /// CoreOptions does.
  struct WriteOptions {
    /// The 'bucket' option: -1 for unaware buckets, where all files of a
    /// partition are in bucket 0, or the number of fixed buckets, which rows
    /// go to by their bucket key.
    int32_t numBuckets{-1};

    /// Columns of the bucket key of fixed buckets, as paimonBucketKeys()
    /// resolves them. Empty for unaware buckets.
    std::vector<std::string> bucketKeys;

    /// The 'bucket-function.type' option.
    PaimonBucketFunctionType bucketFunctionType{
        PaimonBucketFunctionType::kDefault};

    /// Format of the data files, from the 'file.format' option: PARQUET or
    /// NIMBLE.
    dwio::common::FileFormat fileFormat{dwio::common::FileFormat::PARQUET};

    /// Compression of Parquet files, from the 'parquet.compression' option, or
    /// else the 'file.compression' option. Nimble files pick their own.
    common::CompressionKind compressionKind{kDefaultCompressionKind};

    /// The 'data-file.prefix' option, which starts the name of a data file.
    std::string dataFilePrefix{kDefaultDataFilePrefix};

    /// End of the name of a data file, as Paimon Java's DataFilePathFactory
    /// makes it: '.' and the format, e.g. '.parquet', or with the
    /// 'file.suffix.include.compression' option the extension of the
    /// 'file.compression' option first, e.g. '.zst.parquet'.
    std::string dataFileExtension{".parquet"};

    /// The 'data-file.path-directory' option, if set: a subdirectory of the
    /// table path that holds the partition and bucket directories of the data
    /// files, e.g. 'data' puts them at '<tablePath>/data/dt=1/bucket-0/'
    /// instead of '<tablePath>/dt=1/bucket-0/'. The table path also holds the
    /// 'snapshot', 'manifest', 'schema' and 'index' directories, which
    /// this option does not move.
    std::optional<std::string> dataFilePathDirectory;

    /// Size in bytes at which a data file rolls over to the next, from the
    /// 'target-file-size' option, which defaults to 256 MB for append-only
    /// tables and 128 MB for primary-key tables.
    int64_t targetFileSize{kDefaultTargetFileSize};

    /// The 'partition.default-name' option: the partition value of a path for
    /// a null or blank value.
    std::string partitionDefaultName{kDefaultPartitionName};

    /// The 'partition.legacy-name' option. See PaimonPartitionComputer.
    bool partitionLegacyName{true};

    /// The 'metadata.stats-dense-store' option: whether the metadata of a data
    /// file leaves out the statistics of columns it collects none for, rather
    /// than holding nulls for them.
    bool statsDenseStore{true};

    /// How the metadata of a data file holds the statistics of the values of
    /// a column, as a value of the 'metadata.stats-mode' option names it.
    struct ColumnStatsMode {
      enum class Kind {
        /// 'none': no statistics.
        kNone,
        /// 'counts': the number of nulls.
        kCounts,
        /// 'truncate(<length>)': the number of nulls, and the minimum and
        /// maximum, of strings at most 'truncateLength' characters long.
        kTruncate,
        /// 'full': the number of nulls, and the minimum and maximum.
        kFull,
      };

      Kind kind{Kind::kTruncate};

      /// Maximum number of characters of a minimum or maximum string. Only
      /// kTruncate uses it.
      int32_t truncateLength{16};

      bool operator==(const ColumnStatsMode& other) const = default;
    };

    /// Stats mode of each column of the table, in order, as Paimon Java's
    /// StatsCollectorFactories picks them: the 'fields.<column>.stats-mode'
    /// option of the column if set, or else 'none' for each column after the
    /// first 'metadata.stats-keep-first-n-columns' columns unless that option
    /// is -1, or else the 'metadata.stats-mode' option, which defaults to
    /// 'truncate(16)'. The data files of a primary-key table have other
    /// columns before those of the table, which
    /// PrimaryKeyOptions::keyStatsModes tells about.
    std::vector<ColumnStatsMode> statsModes;

    /// Write settings of a primary-key table, parsed from the table options
    /// as Paimon Java's CoreOptions does.
    struct PrimaryKeyOptions {
      /// The primary key columns but the partition columns, in the order of
      /// the primary key. They are columns of the table, never the
      /// _SEQUENCE_NUMBER and _VALUE_KIND columns that data files add. The
      /// rows of a data file are sorted by them, and the file copies them to
      /// _KEY_<column> columns unless 'thinMode'.
      std::vector<std::string> keys;

      /// How the rows of a key merge, as merge-on-read merges them.
      PaimonTableHandle::MergeOptions mergeOptions;

      /// The 'rowkind.field' option: the VARCHAR column whose values, '+I',
      /// '-U', '+U' or '-D' in any capitalization, are the row kinds of the
      /// rows. A table needs it to take a changelog that tells the change of
      /// each row in a column, such as the rows of a CDC source, whose
      /// UPDATE_BEFORE and DELETE rows retract the rows of their keys.
      /// Without it, Paimon Java takes the row kind that each row of the
      /// engine carries, as a Flink row does. Velox rows carry none, so every
      /// row is an INSERT, which merges with the other rows of its key by
      /// 'mergeOptions', e.g. replaces them in a deduplicate table.
      std::optional<std::string> rowKindField;

      /// The 'ignore-update-before' option: whether writes drop UPDATE_BEFORE
      /// rows. MergeOptions::ignoreDelete drops DELETE rows too. A changelog
      /// writes an update as an UPDATE_BEFORE row with the old values and an
      /// UPDATE_AFTER row with the new values. Dropping the first loses
      /// nothing when the second alone gives the merged row, as in a
      /// deduplicate table, where it replaces the row. It also lets a
      /// changelog into partial-update and first-row tables, which fail on
      /// UPDATE_BEFORE rows by default, and into aggregation tables whose
      /// functions cannot retract values.
      bool ignoreUpdateBefore{false};

      /// The 'data-file.thin-mode' option: whether data files leave out the
      /// _KEY_<column> columns. A data file otherwise has each key column
      /// twice, as _KEY_<column> and as the column of the table. Paimon Java
      /// and Velox readers read the keys from the columns of the table either
      /// way, matched by field ID, so thin mode only saves the bytes of the
      /// copies and needs no index of the keys.
      bool thinMode{false};

      /// The 'write-buffer-size' option: the bytes of rows that a writer
      /// buffers before it merges them and writes them to data files. The
      /// rows of a key in the buffer merge into one row, whose row kind the
      /// merge engine gives, e.g. a deduplicate table keeps the last row with
      /// its row kind. A merged DELETE row stays in the data file, to delete
      /// the rows of its key in older files when readers merge the files.
      /// The rows of a key in different flushes of the buffer stay in
      /// different files.
      int64_t writeBufferSize{int64_t{256} << 20};

      /// Stats mode of each column of 'keys', in order, as Paimon Java's
      /// StatsCollectorFactories picks them for the key statistics of a data
      /// file. A data file has the columns _KEY_<column>... unless
      /// 'thinMode', _SEQUENCE_NUMBER, _VALUE_KIND and the columns of the
      /// table. Its metadata has key statistics, of the _KEY_ columns or with
      /// 'thinMode' of the key columns of the table, and value statistics of
      /// the columns of the table, which take 'statsModes'. So a key column
      /// has both. Without 'thinMode', the file collects them from the two
      /// copies of the column, whose modes may differ, e.g. 'truncate(128)'
      /// for the _KEY_ copy and 'statsModes' for the column of the table.
      /// _SEQUENCE_NUMBER and _VALUE_KIND have no statistics: the metadata has
      /// the range of the sequence numbers and the number of DELETE and
      /// UPDATE_BEFORE rows instead.
      ///
      /// The _KEY_ columns take 'truncate(128)', and with 'thinMode' so do
      /// the key columns of the table unless their
      /// 'fields.<column>.stats-mode' option is set, without counting towards
      /// 'metadata.stats-keep-first-n-columns', as Paimon Java picks them for
      /// files of every format but Avro, which Paimon writes do not support.
      std::vector<ColumnStatsMode> keyStatsModes;

      /// Settings of the compactions of the buckets of a primary-key table,
      /// parsed from the table options as Paimon Java's CoreOptions does.
      struct Compaction {
        /// The 'num-sorted-run.compaction-trigger' option: the number of
        /// sorted runs of a bucket from which universal compaction compacts
        /// the bucket.
        int32_t numSortedRunCompactionTrigger{5};

        /// The 'num-levels' option: the number of levels of a bucket. Defaults
        /// to one more than 'numSortedRunCompactionTrigger', so that
        /// compactions output above level 0.
        int32_t numLevels{6};

        /// The 'compaction.max-size-amplification-percent' option: the total
        /// size of the sorted runs above the oldest one, in percent of the
        /// size of the oldest one, above which universal compaction compacts
        /// them all.
        int32_t maxSizeAmplificationPercent{200};

        /// The 'compaction.size-ratio' option: how much larger, in percent,
        /// a sorted run may be than the newer runs that universal compaction
        /// picks, for universal compaction to pick it too.
        int32_t sizeRatio{1};

        /// The 'compaction.force-up-level-0' option: whether a compaction
        /// compacts the files of level 0 when universal compaction picks no
        /// files.
        bool forceUpLevel0{false};

        /// The 'compaction.offpeak.start.hour' and
        /// 'compaction.offpeak.end.hour' options: the off-peak hours of the
        /// day, from the start hour to the end hour, or -1 if unset.
        int32_t offPeakStartHour{-1};
        int32_t offPeakEndHour{-1};

        /// The 'compaction.offpeak-ratio' option: the ratio that adds to
        /// 'sizeRatio' in the off-peak hours.
        int32_t offPeakRatio{0};

        /// The 'compaction.optimization-interval' option, in milliseconds:
        /// the time after a full compaction from which the next compaction
        /// is full.
        std::optional<int64_t> optimizationIntervalMs{};

        /// The 'compaction.total-size-threshold' option: the total bytes of
        /// the files of a bucket below which a compaction is full.
        std::optional<int64_t> totalSizeThreshold{};

        /// The 'compaction.incremental-size-threshold' option: the bytes of
        /// the files of a bucket below the highest level above which a
        /// compaction is full.
        std::optional<int64_t> incrementalSizeThreshold{};

        /// The 'compaction.force-rewrite-all-files' option: whether a
        /// compaction rewrites every file it picks, and a full compaction
        /// rewrites the files of the highest level alone.
        bool forceRewriteAllFiles{false};

        bool operator==(const Compaction& other) const = default;
      };

      /// Settings of compactions.
      Compaction compaction;
    };

    /// Write settings of a primary-key table, unset for an append-only table.
    std::optional<PrimaryKeyOptions> primaryKeyOptions;

    /// An index of the values of a column of a data file, which a
    /// 'file-index.<type>.columns' option asks for, and the
    /// 'file-index.<type>.<column>.<option>' options of the index.
    struct FileIndex {
      /// Type of the index.
      using Kind = PaimonTableOptions::FileIndexKind;

      Kind kind{Kind::kBloomFilter};

      /// The column of the values.
      std::string column{};

      /// The key of the entries of the map column 'column' whose values the
      /// index is of, which the option names as 'column[key]'. For example,
      /// 'file-index.bloom-filter.columns' = 'attrs[color]' asks for a bloom
      /// filter of the values of key 'color' in the maps of column 'attrs':
      /// 'column' is 'attrs' and 'mapKey' is 'color'. Unset for an index of
      /// the values of 'column'.
      std::optional<std::string> mapKey{};

      /// The 'items' option of a bloom filter: the number of values it is
      /// sized for.
      int32_t bloomFilterItems{1'000'000};

      /// The 'fpp' option of a bloom filter: its false positive probability.
      double bloomFilterFpp{0.1};

      /// The 'version' option of a bitmap index: 1 or 2.
      int32_t bitmapVersion{2};

      /// The 'index-block-size' option of a bitmap index of version 2: the
      /// most bytes of a block of its entries.
      int64_t bitmapIndexBlockSize{16 << 10};

      /// The 'chunk-size' option of a range-bitmap index: the most bytes of
      /// the values that a chunk of its dictionary holds after its first
      /// value. Paimon Java casts the option to an int, which keeps its low 32
      /// bits. By default 0 for BOOLEAN, TINYINT and SMALLINT values, whose
      /// chunks hold one value each, and 16 KB for others.
      int32_t rangeBitmapChunkSize{16 << 10};

      bool operator==(const FileIndex& other) const = default;

      /// Returns the number of bits of a bloom filter, as Paimon Java's
      /// BloomFilter64 sizes it from 'bloomFilterItems' and 'bloomFilterFpp'.
      int32_t bloomFilterBits() const;

      /// Returns the number of hash functions of a bloom filter, as Paimon
      /// Java's BloomFilter64 picks it.
      int32_t bloomFilterHashFunctions() const;
    };

    /// File indexes of the data files, sorted by column, map key and kind. A
    /// column, or a key of a map column, has at most one index of each kind,
    /// as Paimon Java keeps them.
    std::vector<FileIndex> fileIndexes;

    /// The 'file-index.in-manifest-threshold' option, 500 bytes by default as
    /// in Paimon Java: the most bytes of file indexes that the metadata of a
    /// data file holds. A data file with more has its indexes in a file named
    /// after it with '.index' appended.
    int64_t fileIndexInManifestThreshold{500};

    /// The 'data-evolution.enabled' option: whether the sequence numbers of
    /// the rows of each data file start from 0. With data evolution, a later
    /// commit can write new columns of existing rows to files of their own,
    /// and readers stitch the columns of a row together by its row ID rather
    /// than merge the files by sequence number, so Paimon Java's
    /// AppendOnlyWriter does not continue the sequence numbers of the bucket:
    /// each file numbers its rows from 0. The commit then sets the sequence
    /// numbers of each new file to the snapshot ID and assigns its first row
    /// ID, as Paimon Java's RowTrackingCommitUtils does.
    bool dataEvolution{false};

    /// Whether a write asks the PaimonWriteRestore about the buckets it
    /// writes, as Paimon Java's writers restore them. Each fixed bucket of a
    /// primary-key table, and with the 'bucket-append-ordered' option true,
    /// the default, each fixed bucket of an append-only table, is an ordered
    /// log whose new files continue the sequence numbers of its existing
    /// files, so writes to these buckets restore them unless they overwrite.
    /// With the option false, the order of the files of a bucket of an
    /// append-only table does not matter, and writes restore them unless the
    /// 'write-only' option is true, overwrites included.
    bool restoreBuckets{false};
  };

  /// @param tablePath The root directory of the table, e.g.
  /// 'file:/warehouse/db.db/table'.
  /// @param schemaId ID of the schema of the table that the data files are
  /// written with.
  /// @param rowType The columns of the table, which are the columns that the
  /// write takes, in order. Data files store them all, partition columns
  /// included.
  /// @param fieldIds Field IDs of the columns of 'rowType', in order.
  /// @param timestampPrecisions Paimon precision of each TIMESTAMP column of
  /// 'rowType', from 0 to 9, by column name. Velox's TIMESTAMP type does not
  /// have one.
  /// @param charLengths Length 'n' of each CHAR(n) column of 'rowType', by
  /// column name: every CHAR column, data columns as well as partition and
  /// bucket key columns, since data files store the padded values. Velox reads
  /// CHAR as VARCHAR, without the padding to 'n' characters that Paimon Java
  /// stores, so a write pads the values of these columns with padPaimonChars()
  /// before it computes their buckets, partitions, keys and statistics and
  /// writes them.
  /// @param partitionKeys The partition columns, in order.
  /// @param primaryKeys The primary key columns of a primary-key table.
  /// @param options The table options.
  /// @param overwrite Whether the write overwrites partitions, which Paimon
  /// Java's writers learn from withIgnorePreviousFiles(). The engine commits
  /// the overwrite.
  /// @param restore Tells the write about the existing files of the buckets
  /// it writes. Must be set if WriteOptions::restoreBuckets is true.
  /// @param schemas The table schemas by ID that compactions need to read the
  /// existing data files, some of which may have been written before the table
  /// changed its schema. Empty if all files have the current schema,
  /// 'schemaId'. Otherwise has the schema of every file, and the current one,
  /// whose columns are 'rowType' with 'fieldIds'.
  PaimonInsertTableHandle(
      std::string tablePath,
      int64_t schemaId,
      RowTypePtr rowType,
      std::vector<PaimonFieldId> fieldIds,
      std::unordered_map<std::string, int32_t> timestampPrecisions,
      std::unordered_map<std::string, int32_t> charLengths,
      std::vector<std::string> partitionKeys,
      std::vector<std::string> primaryKeys,
      std::unordered_map<std::string, std::string> options,
      bool overwrite,
      std::shared_ptr<const PaimonWriteRestore> restore,
      std::unordered_map<int64_t, PaimonTableHandle::Schema> schemas);

  const std::string& tablePath() const {
    return tablePath_;
  }

  int64_t schemaId() const {
    return schemaId_;
  }

  const RowTypePtr& rowType() const {
    return rowType_;
  }

  const std::vector<PaimonFieldId>& fieldIds() const {
    return fieldIds_;
  }

  /// Returns the Paimon precision of the TIMESTAMP column 'name'.
  int32_t timestampPrecision(const std::string& name) const;

  /// Returns the length 'n' of the CHAR(n) column 'name', or 0 if the column
  /// is not a CHAR column.
  int32_t charLength(const std::string& name) const;

  const std::vector<std::string>& partitionKeys() const {
    return partitionKeys_;
  }

  const std::vector<std::string>& primaryKeys() const {
    return primaryKeys_;
  }

  const std::unordered_map<std::string, std::string>& options() const {
    return options_;
  }

  bool overwrite() const {
    return overwrite_;
  }

  /// Returns the PaimonWriteRestore, or nullptr if there is none.
  const std::shared_ptr<const PaimonWriteRestore>& restore() const {
    return restore_;
  }

  /// Table schemas by ID that the existing data files were written with, and
  /// the current one. Empty if all files have schema schemaId().
  const std::unordered_map<int64_t, PaimonTableHandle::Schema>& schemas()
      const {
    return schemas_;
  }

  const WriteOptions& writeOptions() const {
    return writeOptions_;
  }

  /// Returns true: each writer of a query writes its own data files. The
  /// writers of a table with fixed buckets must get the rows of a bucket of a
  /// partition all in one writer, which an exchange with a
  /// PaimonPartitionFunctionSpec does, so that the sequence numbers of the
  /// files of the bucket do not overlap.
  bool supportsMultiThreading() const override {
    return true;
  }

  std::string toString() const override;

  folly::dynamic serialize() const override;

  static std::shared_ptr<const PaimonInsertTableHandle> create(
      const folly::dynamic& obj,
      void* context);

  static void registerSerDe();

 private:
  // Root directory of the table, which holds its data files and metadata.
  const std::string tablePath_;
  // ID of the schema that the data files are written with, which their
  // metadata records.
  const int64_t schemaId_;
  // Columns that the write takes and the data files store, in order.
  const RowTypePtr rowType_;
  // Paimon field IDs of the columns of 'rowType_', which data files carry.
  const std::vector<PaimonFieldId> fieldIds_;
  // Paimon precision of each TIMESTAMP column, by column name.
  const std::unordered_map<std::string, int32_t> timestampPrecisions_;
  // Length of each CHAR column, by column name.
  const std::unordered_map<std::string, int32_t> charLengths_;
  // Partition columns, in the order of the partition path.
  const std::vector<std::string> partitionKeys_;
  // Primary key columns. Empty for an append-only table.
  const std::vector<std::string> primaryKeys_;
  // Table options as the engine passes them, which 'writeOptions_' parses.
  const std::unordered_map<std::string, std::string> options_;
  // Whether the write overwrites the partitions it writes.
  const bool overwrite_;
  // Existing state of the buckets the write writes, or nullptr.
  const std::shared_ptr<const PaimonWriteRestore> restore_;
  // Value of schemas().
  const std::unordered_map<int64_t, PaimonTableHandle::Schema> schemas_;
  // Write settings parsed from 'options_'.
  const WriteOptions writeOptions_;
};

} // namespace facebook::velox::connector::paimon
