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

namespace facebook::velox::connector::paimon {

/// Names of the Paimon table options that Velox parses, as Paimon Java's
/// CoreOptions names them, and parsers of their values, as Paimon Java's
/// Options parses them. Each parser throws a user error that names the option
/// when Paimon Java rejects the value.
class PaimonTableOptions {
 public:
  /// Merge engine of a primary-key table, one of the PaimonMergeEngine values.
  static constexpr const char* kMergeEngine = "merge-engine";

  /// Whether merge-on-read skips DELETE and UPDATE_BEFORE rows. When it is not
  /// set, the first of the three fallback names below that is set applies,
  /// whatever the merge engine.
  static constexpr const char* kIgnoreDelete = "ignore-delete";

  /// First fallback name of kIgnoreDelete.
  static constexpr const char* kFirstRowIgnoreDelete =
      "first-row.ignore-delete";

  /// Second fallback name of kIgnoreDelete.
  static constexpr const char* kDeduplicateIgnoreDelete =
      "deduplicate.ignore-delete";

  /// Third fallback name of kIgnoreDelete.
  static constexpr const char* kPartialUpdateIgnoreDelete =
      "partial-update.ignore-delete";

  /// Comma-separated columns that order the rows of a key before their
  /// sequence numbers do.
  static constexpr const char* kSequenceField = "sequence.field";

  /// Order of the sequence fields, 'ascending' or 'descending'.
  static constexpr const char* kSequenceFieldSortOrder =
      "sequence.field.sort-order";

  /// Whether the rows of a key are ordered by the snapshot that committed them.
  static constexpr const char* kSequenceSnapshotOrdering =
      "sequence.snapshot-ordering";

  /// How a primary-key table writes changelog files, one of the
  /// PaimonChangelogProducer values.
  static constexpr const char* kChangelogProducer = "changelog-producer";

  /// Whether writes mark replaced rows in deletion vectors.
  static constexpr const char* kDeletionVectorsEnabled =
      "deletion-vectors.enabled";

  /// Whether each row of an append-only table has a row ID and a sequence
  /// number, which its _ROW_ID and _SEQUENCE_NUMBER columns read.
  static constexpr const char* kRowTrackingEnabled = "row-tracking.enabled";

  /// Whether the audit_log and binlog tables of a primary-key table have the
  /// _SEQUENCE_NUMBER column.
  static constexpr const char* kTableReadSequenceNumberEnabled =
      "table-read.sequence-number.enabled";

  /// Whether compaction looks up keys in higher levels even if no other option
  /// asks for it.
  static constexpr const char* kForceLookup = "force-lookup";

  /// Aggregate function of the columns of an aggregation table that do not set
  /// one with fieldAggregateFunction(), one of the PaimonAggregateFunction
  /// values.
  static constexpr const char* kFieldsDefaultAggregateFunction =
      "fields.default-aggregate-function";

  /// Whether a DELETE row of an aggregation table replaces the merged row of
  /// its key.
  static constexpr const char* kAggregationRemoveRecordOnDelete =
      "aggregation.remove-record-on-delete";

  /// Whether a DELETE row of a partial-update table without sequence groups
  /// replaces the merged row of its key.
  static constexpr const char* kPartialUpdateRemoveRecordOnDelete =
      "partial-update.remove-record-on-delete";

  /// Comma-separated sequence fields of a partial-update table whose sequence
  /// groups let a DELETE row replace the merged row of its key.
  static constexpr const char* kPartialUpdateRemoveRecordOnSequenceGroup =
      "partial-update.remove-record-on-sequence-group";

  /// VARCHAR column whose values give the row kinds of the rows that writes
  /// take.
  static constexpr const char* kRowKindField = "rowkind.field";

  /// Whether writes skip UPDATE_BEFORE rows.
  static constexpr const char* kIgnoreUpdateBefore = "ignore-update-before";

  /// Number of buckets of each partition: greater than 0 for fixed buckets, or
  /// -1 for dynamic buckets of a primary-key table and unaware buckets of an
  /// append-only table. Primary-key tables also take -2, the postpone bucket.
  static constexpr const char* kBucket = "bucket";

  /// Comma-separated columns whose hash picks the bucket of a row.
  static constexpr const char* kBucketKey = "bucket-key";

  /// Function that maps the bucket key of a row to its bucket. See
  /// PaimonBucketFunctionType.
  static constexpr const char* kBucketFunctionType = "bucket-function.type";

  /// Whether the files of a bucket of an append-only table keep the order of
  /// their rows. True unless set.
  static constexpr const char* kBucketAppendOrdered = "bucket-append-ordered";

  /// Whether files of an append-only table may write some of the columns of
  /// rows that other files hold.
  static constexpr const char* kDataEvolutionEnabled = "data-evolution.enabled";

  /// Whether writes skip compactions and snapshot expiration, which a
  /// dedicated compaction job then runs. False unless set.
  static constexpr const char* kWriteOnly = "write-only";

  /// Older name of kWriteOnly, which Paimon Java reads when kWriteOnly is not
  /// set.
  static constexpr const char* kWriteCompactionSkip = "write.compaction-skip";

  /// Whether the data files of a primary-key table leave out the _KEY_
  /// columns, which copy columns of the table.
  static constexpr const char* kDataFileThinMode = "data-file.thin-mode";

  /// Stats mode of the columns that do not set one with fieldStatsMode():
  /// 'none', 'counts', 'full' or 'truncate(<length>)'. 'truncate(16)' unless
  /// set.
  static constexpr const char* kMetadataStatsMode = "metadata.stats-mode";

  /// Number of first columns of data files that collect stats. All unless
  /// set.
  static constexpr const char* kMetadataStatsKeepFirstNColumns =
      "metadata.stats-keep-first-n-columns";

  /// Size of the memory that buffers the rows of a primary-key table that
  /// writes take, a memory size.
  static constexpr const char* kWriteBufferSize = "write-buffer-size";

  /// Size of data files at which writes start new files, a memory size.
  static constexpr const char* kTargetFileSize = "target-file-size";

  /// Number of sorted runs of a bucket from which universal compaction compacts
  /// the bucket. 5 unless set.
  static constexpr const char* kNumSortedRunCompactionTrigger =
      "num-sorted-run.compaction-trigger";

  /// Number of levels of a bucket. One more than kNumSortedRunCompactionTrigger
  /// unless set.
  static constexpr const char* kNumLevels = "num-levels";

  /// Total size of the sorted runs above the oldest one, in percent of the size
  /// of the oldest one, above which universal compaction compacts them all. 200
  /// unless set.
  static constexpr const char* kCompactionMaxSizeAmplificationPercent =
      "compaction.max-size-amplification-percent";

  /// How much larger, in percent, a sorted run may be than the newer runs that
  /// universal compaction picks, for it to pick the run too. 1 unless set.
  static constexpr const char* kCompactionSizeRatio = "compaction.size-ratio";

  /// Whether a compaction compacts the files of level 0 when universal
  /// compaction picks no files.
  static constexpr const char* kCompactionForceUpLevel0 =
      "compaction.force-up-level-0";

  /// First off-peak hour of the day, from 0 to 23, or -1 for no off-peak hours.
  /// -1 unless set.
  static constexpr const char* kCompactionOffPeakStartHour =
      "compaction.offpeak.start.hour";

  /// Hour of the day at which the off-peak hours end, from 0 to 23, or -1 for
  /// no off-peak hours. -1 unless set.
  static constexpr const char* kCompactionOffPeakEndHour =
      "compaction.offpeak.end.hour";

  /// Percentage points that add to kCompactionSizeRatio in the off-peak hours.
  /// 0 unless set.
  static constexpr const char* kCompactionOffPeakRatio =
      "compaction.offpeak-ratio";

  /// Time after a full compaction from which the next compaction is full, a
  /// duration. No limit unless set.
  static constexpr const char* kCompactionOptimizationInterval =
      "compaction.optimization-interval";

  /// Total size of the files of a bucket below which a compaction is full, a
  /// memory size.
  static constexpr const char* kCompactionTotalSizeThreshold =
      "compaction.total-size-threshold";

  /// Size of the files of a bucket below the highest level above which a
  /// compaction is full, a memory size.
  static constexpr const char* kCompactionIncrementalSizeThreshold =
      "compaction.incremental-size-threshold";

  /// Whether a compaction rewrites every file that it picks, and a full
  /// compaction rewrites the files of the highest level alone.
  static constexpr const char* kCompactionForceRewriteAllFiles =
      "compaction.force-rewrite-all-files";

  /// Returns the name of the option that sets the aggregate function of
  /// 'column' in an aggregation table, 'fields.<column>.aggregate-function'.
  /// Its value is one of the PaimonAggregateFunction values.
  static std::string fieldAggregateFunction(std::string_view column);

  /// Returns the name of the option that makes the aggregate function of
  /// 'column' in an aggregation table keep its value on DELETE and
  /// UPDATE_BEFORE rows, 'fields.<column>.ignore-retract'.
  static std::string fieldIgnoreRetract(std::string_view column);

  /// Returns the name of the option that makes 'collect' and 'listagg' skip
  /// the values of 'column' they already have, 'fields.<column>.distinct'.
  static std::string fieldDistinct(std::string_view column);

  /// Returns the name of the option that sets the delimiter 'listagg' joins
  /// the strings of 'column' with, 'fields.<column>.list-agg-delimiter'.
  static std::string fieldListAggDelimiter(std::string_view column);

  /// Returns the name of the option that sets the comma-separated fields that
  /// identify a row of the nested table in 'column' for 'nested_update' and
  /// 'nested_partial_update', 'fields.<column>.nested-key'. See
  /// PaimonTableHandle::MergeOptions::FieldAggregation::nestedKey.
  static std::string fieldNestedKey(std::string_view column);

  /// Returns the name of the option that sets the number of rows of the
  /// nested table in 'column' from which 'nested_update' takes no more,
  /// 'fields.<column>.count-limit'.
  static std::string fieldCountLimit(std::string_view column);

  /// Returns the name of the option that sets the field of the map values of
  /// 'column' that orders them for 'merge_map_with_keytime',
  /// 'fields.<column>.ts-field'.
  static std::string fieldTsField(std::string_view column);

  /// Returns the name of the option that sets the stats mode of 'column',
  /// 'fields.<column>.stats-mode'. Its value is as of kMetadataStatsMode.
  static std::string fieldStatsMode(std::string_view column);

  /// Parses 'value' of the boolean option 'key': 'true' or 'false' in any
  /// capitalization.
  static bool parseBoolean(std::string_view key, std::string_view value);

  /// Parses 'value' of the int option 'key' as Java's Integer.parseInt does:
  /// an optional sign, then decimal digits.
  static int32_t parseInteger(std::string_view key, std::string_view value);

  /// Parses 'value' of the double option 'key' as Java's Double.parseDouble
  /// does: a decimal number with an optional sign, fraction, exponent and 'f',
  /// 'F', 'd' or 'D' suffix, or 'NaN' or 'Infinity' with an optional sign,
  /// without the characters up to ' ' around it. Hexadecimal numbers, which
  /// Java also takes, fail.
  static double parseDouble(std::string_view key, std::string_view value);

  /// Parses 'value' of the memory size option 'key' as Paimon Java's
  /// MemorySize.parse does, and returns it in bytes. The value is decimal
  /// digits, then a unit, with optional whitespace around and between them.
  /// The units are 'b' or 'bytes', 'k', 'kb' or 'kibibytes', 'm', 'mb' or
  /// 'mebibytes', 'g', 'gb' or 'gibibytes', and 't', 'tb' or 'tebibytes', in
  /// any capitalization. A value without a unit is in bytes. For example,
  /// '256 mb' is 268,435,456 bytes.
  static int64_t parseMemorySize(std::string_view key, std::string_view value);

  /// Parses 'value' of the duration option 'key' as Paimon Java's
  /// TimeUtils.parseDuration does, and returns it in milliseconds, as Java's
  /// Duration.toMillis() does: rounded down. The value is decimal digits, then
  /// a unit, with optional whitespace around and between them. The units are
  /// 'd', 'day' or 'days', 'h', 'hour' or 'hours', 'min', 'm', 'minute' or
  /// 'minutes', 's', 'sec', 'secs', 'second' or 'seconds', 'ms', 'milli',
  /// 'millis', 'millisecond' or 'milliseconds', 'µs', 'micro', 'micros',
  /// 'microsecond' or 'microseconds', and 'ns', 'nano', 'nanos', 'nanosecond'
  /// or 'nanoseconds', in any capitalization. A value without a unit is in
  /// milliseconds. For example, '30 min' is 1,800,000 milliseconds.
  static int64_t parseDuration(std::string_view key, std::string_view value);

  /// Splits 'value' of a list option at commas as Java's String.split(",")
  /// does: drops trailing empty fields, and returns a value without commas
  /// whole, even an empty one.
  static std::vector<std::string> splitList(std::string_view value);

  /// Splits 'value' at 'delimiter' as Java's String.split() does with a
  /// pattern of only 'delimiter': drops trailing empty fields, and returns a
  /// value without 'delimiter' whole, even an empty one.
  static std::vector<std::string_view> split(
      std::string_view value,
      char delimiter);

  /// Returns 'value' without the characters up to ' ' around it, as Java's
  /// String.trim() removes them.
  static std::string_view trim(std::string_view value);

  /// Returns whether 'value' is empty or holds only the ASCII characters that
  /// Java's Character.isWhitespace() takes: ' ', '\t' to '\r', and '\x1c' to
  /// '\x1f'.
  static bool isBlank(std::string_view value);

  /// Column of a file index, as a 'file-index.<type>.columns' option names
  /// it: 'column', or 'column[key]' for an index of the values of key 'key'
  /// in the maps of map column 'column'. For example, 'attrs[color]' indexes
  /// the value of 'color' in the map of 'attrs' of each row, or a null for a
  /// null map or a map without 'color'.
  struct IndexColumn {
    /// The column, a map column for an index of a map key.
    std::string column{};

    /// The key of the map entries whose values the index is of. Unset for an
    /// index of the values of 'column'.
    std::optional<std::string> mapKey{};

    auto operator<=>(const IndexColumn& other) const = default;
  };

  /// Parses 'name', a column of a 'file-index.<type>.columns' option, as
  /// Paimon Java's FileIndexOptions does: a name with a '[' that ends with ']'
  /// names the map key between its first '[' and the last ']', of the column
  /// before that '['. Any other name names a column.
  static IndexColumn parseIndexColumn(std::string_view name);

  /// Type of a file index, as the 'file-index.<type>.columns' option names it.
  enum class FileIndexKind {
    /// 'bloom-filter': a bloom filter of the hashes of the values.
    kBloomFilter,
    /// 'bitmap': the rows of each value.
    kBitmap,
    /// 'bsi': the rows of each bit of the integer values, a bit-sliced index.
    kBsi,
    /// 'range-bitmap': the sorted values in a dictionary, and a bit-sliced
    /// index of the position of the value of each row in it.
    kRangeBitmap,
  };

  /// Returns the kind of file index that 'type' of a
  /// 'file-index.<type>.columns' option names. Throws a user error for a type
  /// that Paimon Java does not have.
  static FileIndexKind fileIndexKind(std::string_view type);
};

/// Returns whether 'character' is a decimal digit, '0' to '9'.
inline bool isDigit(char character) {
  return character >= '0' && character <= '9';
}

} // namespace facebook::velox::connector::paimon
