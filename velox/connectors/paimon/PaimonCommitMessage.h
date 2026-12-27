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
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "velox/connectors/paimon/PaimonDataFileMeta.h"

namespace facebook::velox::connector::paimon {

/// Files that a writer adds to and removes from a bucket of a partition of a
/// Paimon table, which a committer commits in a snapshot. Serializes as Paimon
/// Java's CommitMessageSerializer of version 11 does, so that Paimon Java's
/// committers read the messages of Velox writers.
///
/// A message holds BinaryRows, such as partition values and the min and max
/// keys of a file, in their schemaless serialized form, which
/// PaimonBinaryRow::serialize() returns: the number of fields of the row as a
/// big-endian int, then the BinaryRow.
struct PaimonCommitMessage {
  /// Version of Paimon Java's CommitMessageSerializer that serialize() writes.
  static constexpr int32_t kVersion{11};

  /// Statistics of columns of a data file, as Paimon Java's SimpleStats holds
  /// them.
  struct Stats {
    /// Minimum values of the columns as a serialized BinaryRow, with a null
    /// field for a column without a minimum.
    std::string minValues;
    /// Maximum values of the columns as a serialized BinaryRow.
    std::string maxValues;
    /// Number of nulls of each column, or nullopt if unknown.
    std::vector<std::optional<int64_t>> nullCounts;

    /// Returns the statistics of no columns, as Paimon Java's
    /// SimpleStats.EMPTY_STATS: minimum and maximum values that are serialized
    /// BinaryRows of no fields, and no null counts. A data file of an
    /// append-only table, which has no key, takes them as its key statistics,
    /// and a file of a write that collects no value statistics as its value
    /// statistics, as Paimon Java's writers do.
    static Stats empty();

    bool operator==(const Stats& other) const = default;
  };

  /// Metadata of a data file, as Paimon Java's DataFileMeta holds it in the
  /// 20 fields of DataFileMeta.SCHEMA.
  struct DataFile {
    /// Name of the file in its bucket directory.
    std::string fileName;
    /// Size of the file in bytes.
    int64_t fileSize{0};
    /// Number of rows, including deleted rows.
    int64_t rowCount{0};
    /// Smallest and largest primary key of a primary-key file as serialized
    /// BinaryRows. Rows of no fields for an append-only file.
    std::string minKey;
    std::string maxKey;
    /// Statistics of the primary keys and of the values.
    Stats keyStats;
    Stats valueStats;
    /// Range of the sequence numbers of the rows.
    int64_t minSequenceNumber{0};
    int64_t maxSequenceNumber{0};
    /// ID of the schema the file was written with.
    int64_t schemaId{0};
    /// LSM level of the file, from 0 to the number of levels - 1. The
    /// 'num-levels' table option sets the number of levels, which defaults to
    /// 'num-sorted-run.compaction-trigger' + 1, so levels 0 to 5 by default.
    /// Level 0 holds the files that writers flush, any number of them, whose
    /// key ranges may overlap, so each is its own sorted run. Each higher
    /// level is a single sorted run, which may span many files with disjoint
    /// key ranges. Full compaction writes the highest level. For example, a
    /// bucket of a primary-key table may hold:
    ///
    ///   level 0: f1 [a, m], f2 [c, z]   two runs, overlapping
    ///   level 3: f3 [a, h], f4 [i, z]   one run of two files
    ///   level 5: f5 [a, z]              one run of one file
    ///
    /// which are 4 sorted runs that a read merges. Files of append-only tables
    /// are all level 0.
    int32_t level{0};
    /// Names of files that belong to the file, such as file indexes.
    std::vector<std::string> extraFiles;
    /// Creation time, in epoch milliseconds.
    int64_t creationTimeMs{0};
    /// Number of rows with row kind DELETE or UPDATE_BEFORE, or nullopt if
    /// unknown.
    std::optional<int64_t> deleteRowCount;
    /// File index of the file, in Paimon Java's FileIndexFormat: the bloom
    /// filter, bitmap, bsi and range-bitmap indexes of the columns that the
    /// 'file-index.<kind>.columns' table options name, which readers use to
    /// skip the file by the filters of a scan. Writers embed an index of up to
    /// 'file-index.in-manifest-threshold' bytes (500 by default) here, in the
    /// manifest, and write a larger one to its own file, which 'extraFiles'
    /// names, leaving this nullopt. Nullopt too if the table has no file
    /// indexes.
    std::optional<std::string> embeddedIndex;
    /// Whether a write or a compaction produced the file.
    std::optional<PaimonDataFile::Source> fileSource;
    /// Columns that 'valueStats' has statistics of, in order, or nullopt for
    /// every column of schema 'schemaId', in schema order. A column has no
    /// statistics if its statistics mode is 'none', which the
    /// 'fields.<column>.stats-mode' option sets, or else 'metadata.stats-mode'
    /// ('truncate(16)' by default), and which the columns after the first
    /// 'metadata.stats-keep-first-n-columns' take. The ARRAY, MAP and ROW
    /// columns of Parquet files have none either. With the
    /// 'metadata.stats-dense-store' option true, the default, writers leave
    /// out the columns without statistics and list the others here, or write
    /// nullopt if every column has statistics, as with the default options.
    /// An empty list means that no column has statistics. With the option
    /// false, writers keep a null entry for each column without statistics
    /// and always write nullopt. Readers map the statistics to columns with
    /// it, as Paimon Java's SimpleStatsEvolution does. It is file metadata in
    /// the manifests, not a table option.
    std::optional<std::vector<std::string>> valueStatsCols;
    /// Path of the file outside the table directory.
    std::optional<std::string> externalPath;
    /// Row ID of the first row of a file of a row-tracking table.
    std::optional<int64_t> firstRowId;
    /// Columns the file has, or nullopt for all columns of the schema.
    std::optional<std::vector<std::string>> writeCols;

    bool operator==(const DataFile& other) const = default;
  };

  /// Metadata of an index file, as Paimon Java's IndexFileMeta holds it.
  struct IndexFile {
    /// Deletion vector of a data file in a deletion vector index file.
    struct DeletionVectorRange {
      std::string dataFileName;
      /// Position and size of the deletion vector in the index file.
      int32_t offset{0};
      int32_t length{0};
      /// Number of deleted rows, or nullopt if unknown.
      std::optional<int64_t> cardinality;

      bool operator==(const DeletionVectorRange& other) const = default;
    };

    /// Rows and fields of a global index file.
    struct GlobalIndex {
      /// Row IDs from 'startRow' to 'endRow', both inclusive, as Paimon Java's
      /// Range holds them. Velox's dwio::common::RowRange does not fit: its
      /// rows are 32-bit and its end is exclusive.
      struct RowRange {
        int64_t startRow{0};
        int64_t endRow{0};

        bool operator==(const RowRange& other) const = default;
      };

      /// Row IDs that the index covers.
      RowRange rowRange;
      /// ID of the indexed field.
      int32_t indexFieldId{0};
      /// IDs of fields other than 'indexFieldId' that the index also holds, or
      /// nullopt. Paimon Java 1.4.1 reserves the field in the manifest schema
      /// ('_EXTRA_FIELD_IDS') but writes null for every global index it
      /// builds and reads it nowhere, so it is nullopt in practice; messages
      /// keep it only to round-trip what Java writes.
      std::optional<std::vector<int32_t>> extraFieldIds;
      /// Bytes that only the index type reads, or nullopt. They do not say
      /// their type: IndexFile::indexType, the identifier of the global index
      /// such as 'btree', tells readers which Paimon Java GlobalIndexerFactory
      /// reads them. A 'btree' index stores its smallest key, its largest key
      /// and whether it has nulls, as Paimon Java's BTreeIndexMeta serializes
      /// them: the 4-byte length and the bytes of each key, 0 and none for an
      /// index of only nulls, then a byte 1 if it has nulls. Readers skip the
      /// file by the filters of a scan with them, as by the min and max of a
      /// data file. A 'bitmap' index stores none.
      std::optional<std::string> indexMeta;

      bool operator==(const GlobalIndex& other) const = default;
    };

    /// Type of the index, e.g. "DELETION_VECTORS" or "HASH".
    std::string indexType;
    /// Name of the index file, in the index directory of the table unless
    /// 'externalPath' is set.
    std::string fileName;
    /// Size of the index file itself, in bytes.
    int64_t fileSize{0};
    /// Number of entries in the index file itself, not rows of data files:
    /// - DELETION_VECTORS: the deletion vectors, one per data file, as many as
    ///   'deletionVectorRanges' has. The deleted rows of each are its
    ///   DeletionVectorRange::cardinality.
    /// - HASH: the 4-byte hashes of the primary keys of a bucket with dynamic
    ///   buckets, one per key.
    /// - a global index: the rows that the file indexes.
    int64_t rowCount{0};
    /// Deletion vectors of a deletion vector index file, in file order.
    std::optional<std::vector<DeletionVectorRange>> deletionVectorRanges;
    /// Path of the file outside the table directory.
    std::optional<std::string> externalPath;
    /// Rows and fields of a global index file, or nullopt for other index
    /// files.
    std::optional<GlobalIndex> globalIndex;

    bool operator==(const IndexFile& other) const = default;
  };

  /// Files that a write adds and removes, as Paimon Java's DataIncrement.
  struct DataIncrement {
    std::vector<DataFile> newFiles;
    std::vector<DataFile> deletedFiles;
    std::vector<DataFile> changelogFiles;
    std::vector<IndexFile> newIndexFiles;
    std::vector<IndexFile> deletedIndexFiles;

    bool operator==(const DataIncrement& other) const = default;
  };

  /// Files that a compaction replaces and produces, as Paimon Java's
  /// CompactIncrement.
  struct CompactIncrement {
    std::vector<DataFile> compactBefore;
    std::vector<DataFile> compactAfter;
    std::vector<DataFile> changelogFiles;
    std::vector<IndexFile> newIndexFiles;
    std::vector<IndexFile> deletedIndexFiles;

    bool operator==(const CompactIncrement& other) const = default;
  };

  /// Values of the partition columns as a serialized BinaryRow.
  std::string partition;
  /// Bucket of the partition that the files of the message belong to.
  int32_t bucket{0};
  /// Number of buckets of the table when the files were written, or nullopt
  /// if unknown.
  std::optional<int32_t> totalBuckets;
  DataIncrement dataIncrement;
  CompactIncrement compactIncrement;

  bool operator==(const PaimonCommitMessage& other) const = default;

  /// Returns the message as CommitMessageSerializer of version 11 serializes
  /// it.
  std::string serialize() const;

  /// Parses 'bytes' that CommitMessageSerializer of version 11 serialized.
  /// Throws if 'bytes' are not such a message.
  static PaimonCommitMessage deserialize(std::string_view bytes);
};

} // namespace facebook::velox::connector::paimon
