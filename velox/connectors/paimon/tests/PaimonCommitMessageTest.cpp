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

#include <fstream>
#include <functional>
#include <sstream>

#include <folly/String.h>
#include <folly/json.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/connectors/paimon/PaimonBinaryRow.h"
#include "velox/dwio/common/tests/utils/DataFiles.h"

namespace facebook::velox::connector::paimon {
namespace {

using DataFile = PaimonCommitMessage::DataFile;
using IndexFile = PaimonCommitMessage::IndexFile;
using Stats = PaimonCommitMessage::Stats;

// Returns the bytes that Paimon Java's CommitMessageSerializer wrote for case
// 'name', which examples/commit_messages.json holds as hex.
std::string fixture(std::string_view name) {
  static const folly::dynamic fixtures = [] {
    std::ifstream file(
        test::getDataFilePath(
            "velox/connectors/paimon/tests", "examples/commit_messages.json"));
    std::stringstream contents;
    contents << file.rdbuf();
    return folly::parseJson(contents.str());
  }();
  return folly::unhexlify(fixtures.at(name).asString());
}

// Returns the serialized BinaryRow of 'numFields' fields that 'write' writes.
std::string makeRow(
    int32_t numFields,
    const std::function<void(PaimonBinaryWriter&)>& write) {
  auto writer = PaimonBinaryWriter::row(numFields);
  write(writer);
  return PaimonBinaryRow::serialize(numFields, writer.complete());
}

std::string emptyRow() {
  return makeRow(0, [](auto&) {});
}

// Returns the serialized key row (INTEGER, VARCHAR) of 'id' and 'name'.
std::string keyRow(int32_t id, std::string_view name) {
  return makeRow(2, [&](auto& writer) {
    writer.writeInt(0, id);
    writer.writeBinary(1, name);
  });
}

// Serializes 'message' as Velox and compares the bytes with those of case
// 'name', and parses the bytes of the case back into 'message'.
void assertMessage(const PaimonCommitMessage& message, std::string_view name) {
  SCOPED_TRACE(name);
  const auto bytes = fixture(name);
  // Compares as hex, so that a mismatch shows the bytes.
  EXPECT_EQ(folly::hexlify(message.serialize()), folly::hexlify(bytes));
  EXPECT_EQ(PaimonCommitMessage::deserialize(bytes), message);
}

TEST(PaimonCommitMessageTest, empty) {
  PaimonCommitMessage message;
  message.partition = emptyRow();
  assertMessage(message, "empty");
}

TEST(PaimonCommitMessageTest, append) {
  DataFile file;
  file.fileName = "data-5b2c0e7a-0000-4c1e-8a6e-3f1d2c4b5a69-0.orc";
  file.fileSize = 1'234;
  file.rowCount = 10;
  file.minKey = emptyRow();
  file.maxKey = emptyRow();
  file.keyStats = Stats::empty();
  file.valueStats = {
      makeRow(
          2,
          [](auto& writer) {
            writer.writeLong(0, 1);
            writer.writeBinary(1, "a");
          }),
      makeRow(
          2,
          [](auto& writer) {
            writer.writeLong(0, 10);
            writer.writeBinary(1, "a string longer than seven");
          }),
      {0, 3},
  };
  file.minSequenceNumber = 0;
  file.maxSequenceNumber = 9;
  file.schemaId = 1;
  file.level = 0;
  file.creationTimeMs = 1'700'000'000'123;
  file.deleteRowCount = 0;
  file.fileSource = PaimonDataFile::Source::kAppend;

  PaimonCommitMessage message;
  message.partition =
      makeRow(1, [](auto& writer) { writer.writeBinary(0, "2026-11-26"); });
  message.bucket = 3;
  message.totalBuckets = 4;
  message.dataIncrement.newFiles = {file};
  assertMessage(message, "append");
}

TEST(PaimonCommitMessageTest, full) {
  // Every field and list of the message is set, and a stats row and a null
  // count are null.
  DataFile compactedFile;
  compactedFile.fileName = "data-compacted-1.parquet";
  compactedFile.fileSize = int64_t{1} << 33;
  compactedFile.rowCount = 1'000'000;
  compactedFile.minKey = keyRow(1, "a");
  compactedFile.maxKey = keyRow(99, "zz");
  compactedFile.keyStats = {keyRow(1, "a"), keyRow(99, "zz"), {0, 0}};
  compactedFile.valueStats = {
      makeRow(
          2,
          [](auto& writer) {
            writer.setNullAt(0);
            writer.writeBinary(1, std::string("\x01\x02", 2));
          }),
      makeRow(
          2,
          [](auto& writer) {
            writer.setNullAt(0);
            writer.writeBinary(1, "\x03");
          }),
      {7, std::nullopt},
  };
  compactedFile.minSequenceNumber = 100;
  compactedFile.maxSequenceNumber = 200;
  compactedFile.schemaId = 2;
  compactedFile.level = 5;
  compactedFile.extraFiles = {"data-compacted-1.parquet.index", "extra"};
  compactedFile.creationTimeMs = -1;
  compactedFile.deleteRowCount = 2;
  compactedFile.embeddedIndex = "\x09\x08\x07";
  compactedFile.fileSource = PaimonDataFile::Source::kCompact;
  compactedFile.valueStatsCols = std::vector<std::string>{"score", "payload"};
  compactedFile.externalPath =
      "s3://bucket/table/bucket-1/data-compacted-1.parquet";
  compactedFile.firstRowId = 100;
  compactedFile.writeCols =
      std::vector<std::string>{"id", "name", "score", "payload"};

  DataFile deletedFile;
  deletedFile.fileName = "data-old-0.parquet";
  deletedFile.fileSize = 512;
  deletedFile.rowCount = 3;
  deletedFile.minKey = keyRow(1, "a");
  deletedFile.maxKey = keyRow(2, "b");
  deletedFile.keyStats = Stats::empty();
  deletedFile.valueStats = Stats::empty();
  deletedFile.minSequenceNumber = 1;
  deletedFile.maxSequenceNumber = 3;
  deletedFile.schemaId = 0;
  deletedFile.level = 0;
  deletedFile.creationTimeMs = 0;

  DataFile changelogFile;
  changelogFile.fileName = "changelog-0.parquet";
  changelogFile.fileSize = 256;
  changelogFile.rowCount = 2;
  changelogFile.minKey = keyRow(1, "a");
  changelogFile.maxKey = keyRow(1, "a");
  changelogFile.keyStats = Stats::empty();
  changelogFile.valueStats = Stats::empty();
  changelogFile.minSequenceNumber = 4;
  changelogFile.maxSequenceNumber = 5;
  changelogFile.schemaId = 2;
  changelogFile.level = 0;
  changelogFile.creationTimeMs = 1;
  changelogFile.deleteRowCount = 1;
  changelogFile.fileSource = PaimonDataFile::Source::kAppend;
  changelogFile.valueStatsCols = std::vector<std::string>{};
  changelogFile.writeCols = std::vector<std::string>{};

  IndexFile deletionVectorIndex;
  deletionVectorIndex.indexType = "DELETION_VECTORS";
  deletionVectorIndex.fileName = "index-dv-0";
  deletionVectorIndex.fileSize = 63;
  deletionVectorIndex.rowCount = 2;
  deletionVectorIndex.deletionVectorRanges =
      std::vector<IndexFile::DeletionVectorRange>{
          {"data-old-0.parquet", 1, 22, std::nullopt},
          {"data-compacted-1.parquet", 23, 40, 5},
      };

  IndexFile globalIndex;
  globalIndex.indexType = "BTREE";
  globalIndex.fileName = "index-global-0";
  globalIndex.fileSize = 4'096;
  globalIndex.rowCount = 1'000;
  globalIndex.externalPath = "s3://bucket/table/index/index-global-0";
  globalIndex.globalIndex =
      IndexFile::GlobalIndex{{0, 999}, 3, std::vector<int32_t>{4, 5}, "\x06"};

  IndexFile hashIndex;
  hashIndex.indexType = "HASH";
  hashIndex.fileName = "index-hash-0";
  hashIndex.fileSize = 40;
  hashIndex.rowCount = 10;
  hashIndex.globalIndex =
      IndexFile::GlobalIndex{{10, 20}, 1, std::nullopt, std::nullopt};

  PaimonCommitMessage message;
  message.partition = makeRow(2, [](auto& writer) {
    writer.writeInt(0, -7);
    writer.writeBinary(1, "a partition value longer than seven");
  });
  message.bucket = 1;
  message.dataIncrement = {
      {compactedFile, deletedFile},
      {deletedFile},
      {changelogFile},
      {deletionVectorIndex, globalIndex},
      {hashIndex},
  };
  message.compactIncrement = {
      {deletedFile},
      {compactedFile},
      {changelogFile},
      {hashIndex},
      {deletionVectorIndex},
  };
  assertMessage(message, "full");
}

TEST(PaimonCommitMessageTest, truncated) {
  const auto bytes = fixture("append");
  VELOX_ASSERT_THROW(
      PaimonCommitMessage::deserialize(
          std::string_view(bytes).substr(0, bytes.size() - 1)),
      "Paimon commit message is truncated");
  VELOX_ASSERT_THROW(
      PaimonCommitMessage::deserialize(bytes + "x"),
      "(1 vs. 0) Paimon commit message has bytes after its end");

  // A corrupt count of data files or index files fails as truncated rather
  // than allocating its files. An empty message holds its partition with its
  // size, the bucket and the flag of its total buckets, then the counts of
  // its 3 lists of data files and of its 2 lists of index files.
  PaimonCommitMessage message;
  message.partition = emptyRow();
  const auto empty = message.serialize();
  const auto dataFilesOffset = 4 + message.partition.size() + 4 + 1;
  const auto indexFilesOffset = dataFilesOffset + 3 * 4;
  for (const auto offset : {dataFilesOffset, indexFilesOffset}) {
    SCOPED_TRACE(fmt::format("count at byte {}", offset));
    auto corrupt = empty;
    corrupt.replace(offset, 4, "\x7f\xff\xff\xff");
    VELOX_ASSERT_THROW(
        PaimonCommitMessage::deserialize(corrupt),
        "Paimon commit message is truncated");
    corrupt.replace(offset, 4, "\xff\xff\xff\xff");
    VELOX_ASSERT_THROW(
        PaimonCommitMessage::deserialize(corrupt),
        "Paimon commit message has a negative number of files");
  }

  // A negative size of the partition.
  auto negativeSize = empty;
  negativeSize.replace(0, 4, "\xff\xff\xff\xff");
  VELOX_ASSERT_THROW(
      PaimonCommitMessage::deserialize(negativeSize),
      "Paimon commit message has a negative size");
}

TEST(PaimonCommitMessageTest, invalidFileSource) {
  DataFile file;
  file.fileName = "data-0.orc";
  file.minKey = emptyRow();
  file.maxKey = emptyRow();
  file.keyStats = Stats::empty();
  file.valueStats = Stats::empty();
  file.fileSource = static_cast<PaimonDataFile::Source>(99);
  PaimonCommitMessage message;
  message.partition = emptyRow();
  message.dataIncrement.newFiles = {file};
  VELOX_ASSERT_THROW(message.serialize(), "Unknown PaimonDataFile::Source: 99");

  // _FILE_SOURCE is field 15 of the 20 fields of a data file: its 8-byte slot
  // follows the 8 bytes of the row kind and the null bits of the row, which
  // follows the count of the new files and its own size in the message.
  message.dataIncrement.newFiles[0].fileSource =
      PaimonDataFile::Source::kCompact;
  auto bytes = message.serialize();
  const auto fileOffset = 4 + message.partition.size() + 4 + 1 + 4 + 4;
  const auto fileSourceOffset = fileOffset + 8 + 8 * 15;
  ASSERT_EQ(bytes[fileSourceOffset], 1);
  bytes[fileSourceOffset] = 7;
  VELOX_ASSERT_THROW(
      PaimonCommitMessage::deserialize(bytes), "Unknown Paimon file source: 7");
}

} // namespace
} // namespace facebook::velox::connector::paimon
