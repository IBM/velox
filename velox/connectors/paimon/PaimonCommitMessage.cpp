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

#include "velox/connectors/paimon/PaimonCommitMessage.h"

#include <cstring>

#include <folly/lang/Bits.h>

#include "velox/common/base/Exceptions.h"
#include "velox/connectors/paimon/PaimonBinaryRow.h"
#include "velox/connectors/paimon/PaimonJava.h"

namespace facebook::velox::connector::paimon {
namespace {

using DataFile = PaimonCommitMessage::DataFile;
using IndexFile = PaimonCommitMessage::IndexFile;
using Stats = PaimonCommitMessage::Stats;

// Number of fields of DataFileMeta.SCHEMA, SimpleStats.SCHEMA,
// IndexFileMeta.SCHEMA, DeletionVectorMeta.SCHEMA and GlobalIndexMeta.SCHEMA.
constexpr int32_t kNumDataFileFields{20};
constexpr int32_t kNumStatsFields{3};
constexpr int32_t kNumIndexFileFields{7};
constexpr int32_t kNumDeletionVectorFields{4};
constexpr int32_t kNumGlobalIndexFields{5};

// Precision of DataFileMeta's _CREATION_TIME.
constexpr int32_t kCreationTimePrecision{3};

// Appends 'value' as Java's DataOutputStream.writeBoolean does.
void appendBoolean(bool value, std::string& out) {
  out.push_back(value ? 1 : 0);
}

// Appends 'bytes' with their size first, as Paimon Java's BinaryRowSerializer
// writes a BinaryRow and SerializationUtils.serializeBinaryRow writes a
// serialized one.
void appendSized(std::string_view bytes, std::string& out) {
  PaimonJava::appendBigEndian(static_cast<int32_t>(bytes.size()), out);
  out.append(bytes);
}

// Reads what Java's DataOutputStream writes.
class DataInput {
 public:
  explicit DataInput(std::string_view bytes) : bytes_{bytes} {}

  int32_t readInt() {
    int32_t bigEndian;
    std::memcpy(&bigEndian, read(sizeof(bigEndian)).data(), sizeof(bigEndian));
    return folly::Endian::big(bigEndian);
  }

  bool readBoolean() {
    return read(1)[0] != 0;
  }

  // Reads bytes that appendSized() wrote.
  std::string_view readSized() {
    const auto size = readInt();
    VELOX_USER_CHECK_GE(size, 0, "Paimon commit message has a negative size");
    return read(size);
  }

  size_t remaining() const {
    return bytes_.size();
  }

 private:
  std::string_view read(size_t size) {
    VELOX_USER_CHECK_LE(
        size, bytes_.size(), "Paimon commit message is truncated");
    const auto result = bytes_.substr(0, size);
    bytes_.remove_prefix(size);
    return result;
  }

  // Bytes that are left to read.
  std::string_view bytes_;
};

std::string writeStringArray(const std::vector<std::string>& values) {
  auto writer = PaimonBinaryWriter::array(
      static_cast<int32_t>(values.size()), *VARCHAR());
  for (size_t i = 0; i < values.size(); ++i) {
    writer.writeBinary(static_cast<int32_t>(i), values[i]);
  }
  return std::string(writer.complete());
}

std::vector<std::string> readStringArray(std::string_view bytes) {
  const auto reader = PaimonBinaryReader::array(bytes);
  std::vector<std::string> values;
  values.reserve(reader.size());
  for (int32_t i = 0; i < reader.size(); ++i) {
    values.emplace_back(reader.getBinary(i));
  }
  return values;
}

// Writes the optional array of strings 'values' to field 'pos'.
void writeStringArray(
    const std::optional<std::vector<std::string>>& values,
    int32_t pos,
    PaimonBinaryWriter& writer) {
  if (values.has_value()) {
    writer.writeNested(pos, writeStringArray(*values));
  } else {
    writer.setNullAt(pos);
  }
}

std::optional<std::vector<std::string>> readOptionalStringArray(
    const PaimonBinaryReader& reader,
    int32_t pos) {
  if (reader.isNullAt(pos)) {
    return std::nullopt;
  }
  return readStringArray(reader.getNested(pos));
}

// Writes 'value' to field 'pos', or null if it is not set.
void writeOptionalLong(
    const std::optional<int64_t>& value,
    int32_t pos,
    PaimonBinaryWriter& writer) {
  if (value.has_value()) {
    writer.writeLong(pos, *value);
  } else {
    writer.setNullAt(pos);
  }
}

std::optional<int64_t> readOptionalLong(
    const PaimonBinaryReader& reader,
    int32_t pos) {
  if (reader.isNullAt(pos)) {
    return std::nullopt;
  }
  return reader.getLong(pos);
}

// Writes the string or binary 'value' to field 'pos', or null if it is not
// set.
void writeOptionalBinary(
    const std::optional<std::string>& value,
    int32_t pos,
    PaimonBinaryWriter& writer) {
  if (value.has_value()) {
    writer.writeBinary(pos, *value);
  } else {
    writer.setNullAt(pos);
  }
}

std::optional<std::string> readOptionalBinary(
    const PaimonBinaryReader& reader,
    int32_t pos) {
  if (reader.isNullAt(pos)) {
    return std::nullopt;
  }
  return std::string(reader.getBinary(pos));
}

// Returns the row of SimpleStats.SCHEMA that SimpleStats.toRow returns.
std::string writeStats(const Stats& stats) {
  auto nullCounts = PaimonBinaryWriter::array(
      static_cast<int32_t>(stats.nullCounts.size()), *BIGINT());
  for (size_t i = 0; i < stats.nullCounts.size(); ++i) {
    const auto pos = static_cast<int32_t>(i);
    if (stats.nullCounts[i].has_value()) {
      nullCounts.writeLong(pos, *stats.nullCounts[i]);
    } else {
      nullCounts.setNullAt(pos);
    }
  }
  auto writer = PaimonBinaryWriter::row(kNumStatsFields);
  writer.writeBinary(0, stats.minValues);
  writer.writeBinary(1, stats.maxValues);
  writer.writeNested(2, nullCounts.complete());
  return std::string(writer.complete());
}

Stats readStats(std::string_view bytes) {
  const auto reader = PaimonBinaryReader::row(bytes, kNumStatsFields);
  Stats stats;
  stats.minValues = reader.getBinary(0);
  stats.maxValues = reader.getBinary(1);
  const auto nullCounts = PaimonBinaryReader::array(reader.getNested(2));
  stats.nullCounts.reserve(nullCounts.size());
  for (int32_t i = 0; i < nullCounts.size(); ++i) {
    stats.nullCounts.push_back(
        nullCounts.isNullAt(i) ? std::nullopt
                               : std::optional<int64_t>(nullCounts.getLong(i)));
  }
  return stats;
}

// Returns the value of _FILE_SOURCE, as FileSource.toByteValue returns it.
int8_t fileSourceValue(PaimonDataFile::Source source) {
  switch (source) {
    case PaimonDataFile::Source::kAppend:
      return 0;
    case PaimonDataFile::Source::kCompact:
      return 1;
    default:
      VELOX_FAIL(
          "Unknown PaimonDataFile::Source: {}", static_cast<int>(source));
  }
}

PaimonDataFile::Source fileSourceFromValue(int8_t value) {
  switch (value) {
    case 0:
      return PaimonDataFile::Source::kAppend;
    case 1:
      return PaimonDataFile::Source::kCompact;
    default:
      VELOX_USER_FAIL("Unknown Paimon file source: {}", value);
  }
}

// Returns the row of DataFileMeta.SCHEMA that DataFileMetaSerializer.toRow
// returns.
std::string writeDataFile(const DataFile& file) {
  auto writer = PaimonBinaryWriter::row(kNumDataFileFields);
  writer.writeBinary(0, file.fileName);
  writer.writeLong(1, file.fileSize);
  writer.writeLong(2, file.rowCount);
  writer.writeBinary(3, file.minKey);
  writer.writeBinary(4, file.maxKey);
  writer.writeNested(5, writeStats(file.keyStats));
  writer.writeNested(6, writeStats(file.valueStats));
  writer.writeLong(7, file.minSequenceNumber);
  writer.writeLong(8, file.maxSequenceNumber);
  writer.writeLong(9, file.schemaId);
  writer.writeInt(10, file.level);
  writer.writeNested(11, writeStringArray(file.extraFiles));
  writer.writeTimestamp(
      12, Timestamp::fromMillis(file.creationTimeMs), kCreationTimePrecision);
  writeOptionalLong(file.deleteRowCount, 13, writer);
  writeOptionalBinary(file.embeddedIndex, 14, writer);
  if (file.fileSource.has_value()) {
    writer.writeByte(15, fileSourceValue(*file.fileSource));
  } else {
    writer.setNullAt(15);
  }
  writeStringArray(file.valueStatsCols, 16, writer);
  writeOptionalBinary(file.externalPath, 17, writer);
  writeOptionalLong(file.firstRowId, 18, writer);
  writeStringArray(file.writeCols, 19, writer);
  return std::string(writer.complete());
}

DataFile readDataFile(std::string_view bytes) {
  const auto reader = PaimonBinaryReader::row(bytes, kNumDataFileFields);
  DataFile file;
  file.fileName = reader.getBinary(0);
  file.fileSize = reader.getLong(1);
  file.rowCount = reader.getLong(2);
  file.minKey = reader.getBinary(3);
  file.maxKey = reader.getBinary(4);
  file.keyStats = readStats(reader.getNested(5));
  file.valueStats = readStats(reader.getNested(6));
  file.minSequenceNumber = reader.getLong(7);
  file.maxSequenceNumber = reader.getLong(8);
  file.schemaId = reader.getLong(9);
  file.level = reader.getInt(10);
  file.extraFiles = readStringArray(reader.getNested(11));
  file.creationTimeMs =
      reader.getTimestamp(12, kCreationTimePrecision).toMillis();
  file.deleteRowCount = readOptionalLong(reader, 13);
  file.embeddedIndex = readOptionalBinary(reader, 14);
  if (!reader.isNullAt(15)) {
    file.fileSource = fileSourceFromValue(reader.getByte(15));
  }
  file.valueStatsCols = readOptionalStringArray(reader, 16);
  file.externalPath = readOptionalBinary(reader, 17);
  file.firstRowId = readOptionalLong(reader, 18);
  file.writeCols = readOptionalStringArray(reader, 19);
  return file;
}

// Returns the array of DeletionVectorMeta.SCHEMA rows that
// IndexFileMetaSerializer.dvMetasToRowArrayData returns.
std::string writeDeletionVectorRanges(
    const std::vector<IndexFile::DeletionVectorRange>& ranges) {
  static const auto kRangeType = ROW({
      {"f0", VARCHAR()},
      {"f1", INTEGER()},
      {"f2", INTEGER()},
      {"_CARDINALITY", BIGINT()},
  });
  auto writer = PaimonBinaryWriter::array(
      static_cast<int32_t>(ranges.size()), *kRangeType);
  for (size_t i = 0; i < ranges.size(); ++i) {
    auto rangeWriter = PaimonBinaryWriter::row(kNumDeletionVectorFields);
    rangeWriter.writeBinary(0, ranges[i].dataFileName);
    rangeWriter.writeInt(1, ranges[i].offset);
    rangeWriter.writeInt(2, ranges[i].length);
    writeOptionalLong(ranges[i].cardinality, 3, rangeWriter);
    writer.writeNested(static_cast<int32_t>(i), rangeWriter.complete());
  }
  return std::string(writer.complete());
}

std::vector<IndexFile::DeletionVectorRange> readDeletionVectorRanges(
    std::string_view bytes) {
  const auto reader = PaimonBinaryReader::array(bytes);
  std::vector<IndexFile::DeletionVectorRange> ranges;
  ranges.reserve(reader.size());
  for (int32_t i = 0; i < reader.size(); ++i) {
    const auto rangeReader =
        PaimonBinaryReader::row(reader.getNested(i), kNumDeletionVectorFields);
    ranges.push_back(
        {std::string(rangeReader.getBinary(0)),
         rangeReader.getInt(1),
         rangeReader.getInt(2),
         readOptionalLong(rangeReader, 3)});
  }
  return ranges;
}

// Returns the row of GlobalIndexMeta.SCHEMA that IndexFileMetaSerializer
// writes.
std::string writeGlobalIndex(const IndexFile::GlobalIndex& index) {
  auto writer = PaimonBinaryWriter::row(kNumGlobalIndexFields);
  writer.writeLong(0, index.rowRange.startRow);
  writer.writeLong(1, index.rowRange.endRow);
  writer.writeInt(2, index.indexFieldId);
  if (index.extraFieldIds.has_value()) {
    const auto& fieldIds = *index.extraFieldIds;
    auto fieldIdsWriter = PaimonBinaryWriter::array(
        static_cast<int32_t>(fieldIds.size()), *INTEGER());
    for (size_t i = 0; i < fieldIds.size(); ++i) {
      fieldIdsWriter.writeInt(static_cast<int32_t>(i), fieldIds[i]);
    }
    writer.writeNested(3, fieldIdsWriter.complete());
  } else {
    writer.setNullAt(3);
  }
  writeOptionalBinary(index.indexMeta, 4, writer);
  return std::string(writer.complete());
}

IndexFile::GlobalIndex readGlobalIndex(std::string_view bytes) {
  const auto reader = PaimonBinaryReader::row(bytes, kNumGlobalIndexFields);
  IndexFile::GlobalIndex index;
  index.rowRange.startRow = reader.getLong(0);
  index.rowRange.endRow = reader.getLong(1);
  index.indexFieldId = reader.getInt(2);
  if (!reader.isNullAt(3)) {
    const auto fieldIds = PaimonBinaryReader::array(reader.getNested(3));
    auto& extraFieldIds = index.extraFieldIds.emplace();
    extraFieldIds.reserve(fieldIds.size());
    for (int32_t i = 0; i < fieldIds.size(); ++i) {
      extraFieldIds.push_back(fieldIds.getInt(i));
    }
  }
  index.indexMeta = readOptionalBinary(reader, 4);
  return index;
}

// Returns the row of IndexFileMeta.SCHEMA that IndexFileMetaSerializer.toRow
// returns.
std::string writeIndexFile(const IndexFile& file) {
  auto writer = PaimonBinaryWriter::row(kNumIndexFileFields);
  writer.writeBinary(0, file.indexType);
  writer.writeBinary(1, file.fileName);
  writer.writeLong(2, file.fileSize);
  writer.writeLong(3, file.rowCount);
  if (file.deletionVectorRanges.has_value()) {
    writer.writeNested(
        4, writeDeletionVectorRanges(*file.deletionVectorRanges));
  } else {
    writer.setNullAt(4);
  }
  writeOptionalBinary(file.externalPath, 5, writer);
  if (file.globalIndex.has_value()) {
    writer.writeNested(6, writeGlobalIndex(*file.globalIndex));
  } else {
    writer.setNullAt(6);
  }
  return std::string(writer.complete());
}

IndexFile readIndexFile(std::string_view bytes) {
  const auto reader = PaimonBinaryReader::row(bytes, kNumIndexFileFields);
  IndexFile file;
  file.indexType = reader.getBinary(0);
  file.fileName = reader.getBinary(1);
  file.fileSize = reader.getLong(2);
  file.rowCount = reader.getLong(3);
  if (!reader.isNullAt(4)) {
    file.deletionVectorRanges = readDeletionVectorRanges(reader.getNested(4));
  }
  file.externalPath = readOptionalBinary(reader, 5);
  if (!reader.isNullAt(6)) {
    file.globalIndex = readGlobalIndex(reader.getNested(6));
  }
  return file;
}

// Appends 'files' as ObjectSerializer.serializeList does: the number of files,
// then each file as a BinaryRow with its size first.
void appendDataFiles(const std::vector<DataFile>& files, std::string& out) {
  PaimonJava::appendBigEndian(static_cast<int32_t>(files.size()), out);
  for (const auto& file : files) {
    appendSized(writeDataFile(file), out);
  }
}

// Reads the number of files of a list that appendDataFiles() or
// appendIndexFiles() wrote. Each file takes at least the 4-byte size before
// it, so a count that the bytes left cannot hold fails as a truncated message
// before the list allocates its files.
int32_t readNumFiles(DataInput& input) {
  const auto numFiles = input.readInt();
  VELOX_USER_CHECK_GE(
      numFiles, 0, "Paimon commit message has a negative number of files");
  VELOX_USER_CHECK_LE(
      static_cast<size_t>(numFiles),
      input.remaining() / sizeof(int32_t),
      "Paimon commit message is truncated");
  return numFiles;
}

std::vector<DataFile> readDataFiles(DataInput& input) {
  const auto numFiles = readNumFiles(input);
  std::vector<DataFile> files;
  files.reserve(numFiles);
  for (int32_t i = 0; i < numFiles; ++i) {
    files.push_back(readDataFile(input.readSized()));
  }
  return files;
}

void appendIndexFiles(const std::vector<IndexFile>& files, std::string& out) {
  PaimonJava::appendBigEndian(static_cast<int32_t>(files.size()), out);
  for (const auto& file : files) {
    appendSized(writeIndexFile(file), out);
  }
}

std::vector<IndexFile> readIndexFiles(DataInput& input) {
  const auto numFiles = readNumFiles(input);
  std::vector<IndexFile> files;
  files.reserve(numFiles);
  for (int32_t i = 0; i < numFiles; ++i) {
    files.push_back(readIndexFile(input.readSized()));
  }
  return files;
}

} // namespace

PaimonCommitMessage::Stats PaimonCommitMessage::Stats::empty() {
  const auto emptyRow =
      PaimonBinaryRow::serialize(0, PaimonBinaryWriter::row(0).complete());
  return {emptyRow, emptyRow, {}};
}

std::string PaimonCommitMessage::serialize() const {
  std::string out;
  appendSized(partition, out);
  PaimonJava::appendBigEndian(bucket, out);
  appendBoolean(totalBuckets.has_value(), out);
  if (totalBuckets.has_value()) {
    PaimonJava::appendBigEndian(*totalBuckets, out);
  }
  appendDataFiles(dataIncrement.newFiles, out);
  appendDataFiles(dataIncrement.deletedFiles, out);
  appendDataFiles(dataIncrement.changelogFiles, out);
  appendIndexFiles(dataIncrement.newIndexFiles, out);
  appendIndexFiles(dataIncrement.deletedIndexFiles, out);
  appendDataFiles(compactIncrement.compactBefore, out);
  appendDataFiles(compactIncrement.compactAfter, out);
  appendDataFiles(compactIncrement.changelogFiles, out);
  appendIndexFiles(compactIncrement.newIndexFiles, out);
  appendIndexFiles(compactIncrement.deletedIndexFiles, out);
  return out;
}

PaimonCommitMessage PaimonCommitMessage::deserialize(std::string_view bytes) {
  DataInput input(bytes);
  PaimonCommitMessage message;
  message.partition = input.readSized();
  message.bucket = input.readInt();
  if (input.readBoolean()) {
    message.totalBuckets = input.readInt();
  }
  message.dataIncrement.newFiles = readDataFiles(input);
  message.dataIncrement.deletedFiles = readDataFiles(input);
  message.dataIncrement.changelogFiles = readDataFiles(input);
  message.dataIncrement.newIndexFiles = readIndexFiles(input);
  message.dataIncrement.deletedIndexFiles = readIndexFiles(input);
  message.compactIncrement.compactBefore = readDataFiles(input);
  message.compactIncrement.compactAfter = readDataFiles(input);
  message.compactIncrement.changelogFiles = readDataFiles(input);
  message.compactIncrement.newIndexFiles = readIndexFiles(input);
  message.compactIncrement.deletedIndexFiles = readIndexFiles(input);
  VELOX_USER_CHECK_EQ(
      input.remaining(), 0, "Paimon commit message has bytes after its end");
  return message;
}

} // namespace facebook::velox::connector::paimon
