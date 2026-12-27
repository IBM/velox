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
#include <string_view>

#include "velox/common/compression/Compression.h"

namespace facebook::velox::connector::paimon {

/// Highest precision of a DECIMAL that a BinaryRow holds in the 8-byte slot of
/// its field, as Paimon Java's Decimal.isCompact() decides. A DECIMAL of
/// higher precision takes 16 bytes of the variable-length part.
inline constexpr int32_t kMaxCompactDecimalPrecision{18};

/// Highest precision of a TIMESTAMP that a BinaryRow holds in the 8-byte slot
/// of its field, as its epoch milliseconds, as Paimon Java's
/// Timestamp.isCompact() decides. A TIMESTAMP of higher precision takes 8 bytes
/// of the variable-length part for its epoch milliseconds, and its slot holds
/// the nanoseconds of the millisecond.
inline constexpr int32_t kMaxCompactTimestampPrecision{3};

/// Highest precision of a Paimon TIMESTAMP: nanoseconds.
/// Highest precision of a Paimon TIMESTAMP in milliseconds. Paimon Java reads
/// an INT64 Parquet timestamp of a column up to this precision as
/// milliseconds.
inline constexpr int32_t kMaxMillisecondTimestampPrecision{3};

/// Highest precision of a Paimon TIMESTAMP in microseconds. Paimon Java reads
/// an INT64 Parquet timestamp of a column up to this precision, and above
/// kMaxMillisecondTimestampPrecision, as microseconds.
inline constexpr int32_t kMaxMicrosecondTimestampPrecision{6};

inline constexpr int32_t kMaxTimestampPrecision{9};

/// Default of the 'file.format' table option, as in Paimon Java's CoreOptions.
inline constexpr std::string_view kDefaultFileFormat{"parquet"};

/// Default of the 'file.compression' table option.
inline constexpr std::string_view kDefaultFileCompression{"zstd"};

/// Compression of Parquet files for the default 'file.compression' option.
inline constexpr common::CompressionKind kDefaultCompressionKind{
    common::CompressionKind_ZSTD};

/// Default of the 'data-file.prefix' table option, which starts the name of
/// a data file.
inline constexpr std::string_view kDefaultDataFilePrefix{"data-"};

/// Default of the 'target-file-size' table option of append-only tables, in
/// bytes, as Paimon Java's CoreOptions.targetFileSize() picks it.
inline constexpr int64_t kDefaultTargetFileSize{int64_t{256} << 20};

/// Default of the 'target-file-size' table option of primary-key tables, in
/// bytes, as Paimon Java's CoreOptions.targetFileSize() picks it.
inline constexpr int64_t kDefaultPrimaryKeyTargetFileSize{int64_t{128} << 20};

/// Default of the 'metadata.stats-mode' table option: the statistics that data
/// files keep of each column.
inline constexpr std::string_view kDefaultMetadataStatsMode{"truncate(16)"};

/// Length to which Paimon Java's StatsCollectorFactories truncates the
/// statistics of the system columns of the data files of primary-key tables,
/// and in thin mode of their key columns, unless the
/// 'fields.<column>.stats-mode' option of the column is set.
inline constexpr int32_t kSystemOrKeyStatsTruncateLength{128};

/// Default of the 'partition.default-name' table option: the partition value
/// of a path for a null or blank value.
inline constexpr std::string_view kDefaultPartitionName{
    "__DEFAULT_PARTITION__"};

} // namespace facebook::velox::connector::paimon
