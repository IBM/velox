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

#include "velox/connectors/paimon/PaimonDataSink.h"

#include <algorithm>
#include <bit>
#include <chrono>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <functional>
#include <limits>
#include <map>
#include <sstream>
#include <thread>

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <folly/String.h>
#include <folly/Synchronized.h>
#include <folly/init/Init.h>
#include <folly/json.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <re2/re2.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/file/File.h"
#include "velox/common/testutil/OptionalEmpty.h"
#include "velox/common/testutil/TempDirectoryPath.h"
#include "velox/connectors/ConnectorRegistry.h"
#include "velox/connectors/paimon/PaimonBinaryRow.h"
#include "velox/connectors/paimon/PaimonColumnHandle.h"
#include "velox/connectors/paimon/PaimonCommitMessage.h"
#include "velox/connectors/paimon/PaimonConnector.h"
#include "velox/connectors/paimon/PaimonConnectorSplit.h"
#include "velox/connectors/paimon/PaimonRowKind.h"
#include "velox/connectors/paimon/PaimonTableHandle.h"
#include "velox/dwio/common/BufferedInput.h"
#include "velox/dwio/common/tests/utils/DataFiles.h"
#include "velox/exec/tests/utils/AssertQueryBuilder.h"
#include "velox/exec/tests/utils/HiveConnectorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"

#ifdef VELOX_ENABLE_NIMBLE
#include "velox/dwio/nimble/selective/ReaderBase.h"
#include "velox/dwio/nimble/selective/SelectiveNimbleReader.h"
#include "velox/dwio/nimble/writer/WriterFactory.h"
#endif

#ifdef VELOX_ENABLE_PARQUET
#include "velox/dwio/parquet/RegisterParquetReader.h"
#include "velox/dwio/parquet/RegisterParquetWriter.h"
#include "velox/dwio/parquet/reader/ParquetReader.h"
#include "velox/dwio/parquet/reader/ParquetTypeWithId.h"
#endif

namespace facebook::velox::connector::paimon {
namespace {

const std::string kPaimonConnectorId{"test-paimon-sink"};

// Returns the bucket directory, the names of the first two data files with
// their UUID replaced by '<uuid>', and the value statistics that Paimon Java's
// append writers give the data files of case 'name', which
// examples/data_files.json holds.
const folly::dynamic& fixture(const std::string& name) {
  static const folly::dynamic fixtures = [] {
    std::ifstream file(
        test::getDataFilePath(
            "velox/connectors/paimon/tests", "examples/data_files.json"));
    std::stringstream contents;
    contents << file.rdbuf();
    return folly::parseJson(contents.str());
  }();
  return fixtures.at(name);
}

// Returns the bytes of the file 'path'.
std::string readFileBytes(const std::string& path) {
  std::ifstream file(path, std::ios::binary);
  std::stringstream contents;
  contents << file.rdbuf();
  return contents.str();
}

// Returns the hex of the bytes of each file index in 'bytes', which Paimon
// Java's FileIndexFormat lays out, by type and column, and checks the layout:
// the head and its size, then the indexes up to the end of 'bytes'.
std::map<std::string, std::map<std::string, std::string>> parseFileIndex(
    std::string_view bytes) {
  size_t position{0};
  const auto read = [&](uint64_t size) {
    VELOX_CHECK_LE(position + size, bytes.size());
    const auto value = bytes.substr(position, size);
    position += size;
    return value;
  };
  const auto readBigEndian = [&](uint64_t size) {
    uint64_t value{0};
    for (const auto byte : read(size)) {
      value = (value << 8) | static_cast<uint8_t>(byte);
    }
    return value;
  };
  EXPECT_EQ(readBigEndian(8), uint64_t{1'493'475'289'347'502});
  EXPECT_EQ(readBigEndian(4), uint64_t{1});
  const auto headSize = readBigEndian(4);
  const auto numColumns = readBigEndian(4);
  std::map<std::string, std::map<std::string, std::string>> indexes;
  uint64_t end{headSize};
  for (uint64_t i = 0; i < numColumns; ++i) {
    const std::string column(read(readBigEndian(2)));
    const auto numIndexes = readBigEndian(4);
    for (uint64_t j = 0; j < numIndexes; ++j) {
      const std::string type(read(readBigEndian(2)));
      const auto start = readBigEndian(4);
      const auto size = readBigEndian(4);
      VELOX_CHECK_LE(start + size, bytes.size());
      indexes[column][type] = folly::hexlify(bytes.substr(start, size));
      end = std::max(end, start + size);
    }
  }
  EXPECT_EQ(readBigEndian(4), uint64_t{0});
  EXPECT_EQ(position, headSize);
  EXPECT_EQ(end, bytes.size());
  return indexes;
}

// Returns 'fileName' with its UUID replaced by '<uuid>'.
std::string maskUuid(std::string fileName) {
  static const re2::RE2 kUuid(
      "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
  re2::RE2::GlobalReplace(&fileName, kUuid, "<uuid>");
  return fileName;
}

// Returns the UUID in 'fileName'.
std::string uuidOf(const std::string& fileName) {
  static const re2::RE2 kUuid(
      "([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})");
  std::string uuid;
  EXPECT_TRUE(re2::RE2::PartialMatch(fileName, kUuid, &uuid)) << fileName;
  return uuid;
}

// Returns the BinaryRow of no fields in its serialized form, which append-only
// data files have as their min and max keys.
std::string emptyRow() {
  return PaimonBinaryRow::serialize(0, PaimonBinaryWriter::row(0).complete());
}

// Returns the local date-time now as milliseconds since the epoch.
int64_t localTimeNowMs() {
  const auto nowMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                         std::chrono::system_clock::now().time_since_epoch())
                         .count();
  const std::time_t nowS = nowMs / 1'000;
  std::tm local{};
  localtime_r(&nowS, &local);
  return nowMs + int64_t{local.tm_gmtoff} * 1'000;
}

// Returns field IDs for the columns of 'rowType': 1, 2 and so on for the
// fields of rows in pre-order, and -1 for the elements of arrays and the keys
// and values of maps.
std::vector<PaimonFieldId> makeFieldIds(const RowType& rowType) {
  int32_t nextId{1};
  std::function<PaimonFieldId(const Type&, int32_t)> makeFieldId =
      [&](const Type& type, int32_t id) {
        PaimonFieldId fieldId{id, {}};
        for (uint32_t i = 0; i < type.size(); ++i) {
          const auto childId = type.kind() == TypeKind::ROW ? nextId++ : -1;
          fieldId.children.emplace_back(makeFieldId(*type.childAt(i), childId));
        }
        return fieldId;
      };
  std::vector<PaimonFieldId> fieldIds;
  for (uint32_t i = 0; i < rowType.size(); ++i) {
    const auto id = nextId++;
    fieldIds.emplace_back(makeFieldId(*rowType.childAt(i), id));
  }
  return fieldIds;
}

// Returns the same existing files for every bucket, and records the buckets
// that writes ask about.
class RecordingWriteRestore : public PaimonWriteRestore {
 public:
  struct Request {
    std::string partition;
    int32_t bucket{0};

    bool operator==(const Request& other) const = default;
  };

  explicit RecordingWriteRestore(Bucket bucket) : bucket_(bucket) {}

  Bucket restore(std::string_view partition, int32_t bucket) const override {
    requests_.wlock()->push_back({std::string(partition), bucket});
    return bucket_;
  }

  std::vector<Request> requests() const {
    return *requests_.rlock();
  }

  std::string toString() const override {
    return "RecordingWriteRestore";
  }

  folly::dynamic serialize() const override {
    folly::dynamic obj = folly::dynamic::object;
    obj["name"] = "RecordingWriteRestore";
    return obj;
  }

 private:
  const Bucket bucket_;
  mutable folly::Synchronized<std::vector<Request>> requests_;
};

// Returns columns with nested fields and collections.
RowTypePtr nestedRowType() {
  return ROW({
      {"id", BIGINT()},
      {"tags", ARRAY(VARCHAR())},
      {"attrs", MAP(VARCHAR(), ROW("x", INTEGER()))},
  });
}

// Returns the field IDs of the columns of nestedRowType().
std::vector<PaimonFieldId> nestedFieldIds() {
  return {
      {1, {}},
      {2, {{-1, {}}}},
      {3, {{-1, {}}, {-1, {{5, {}}}}}},
  };
}

// Returns the field ID of each node of nestedRowType() but the root in
// pre-order. The children of collections take Paimon Java's SpecialFields IDs:
// an element or value is Integer.MAX_VALUE / 4 + 1024 * <field ID> + <depth>,
// and a key is Integer.MAX_VALUE / 4 - 1024 * <field ID> - <depth>.
std::vector<std::string> nestedPreorderFieldIds() {
  return {"1", "2", "536872960", "3", "536867838", "536873984", "5"};
}

class PaimonDataSinkTest : public exec::test::HiveConnectorTestBase {
 protected:
  // Arguments of makeHandle(). Empty ones take the defaults of the table of
  // the fixtures.
  struct HandleArgs {
    RowTypePtr rowType{};
    std::vector<PaimonFieldId> fieldIds{};
    std::unordered_map<std::string, int32_t> timestampPrecisions{};
    std::unordered_map<std::string, int32_t> charLengths{};
    std::vector<std::string> partitionKeys{};
    std::vector<std::string> primaryKeys{};
    std::unordered_map<std::string, std::string> options{};
    bool overwrite{false};
    std::shared_ptr<const PaimonWriteRestore> restore{};
  };

  // A written table and its commit messages.
  struct Written {
    std::shared_ptr<const PaimonInsertTableHandle> handle;
    std::vector<PaimonCommitMessage> messages;
    // Path of each data file by its name.
    std::unordered_map<std::string, std::string> paths;
  };

  void SetUp() override {
    HiveConnectorTestBase::SetUp();
    Type::registerSerDe();
    PaimonConnector::registerSerDe();
    connector_ = PaimonConnectorFactory().newConnector(
        kPaimonConnectorId,
        std::make_shared<config::ConfigBase>(
            std::unordered_map<std::string, std::string>{}));
    ConnectorRegistry::global().insert(connector_->connectorId(), connector_);
#ifdef VELOX_ENABLE_NIMBLE
    velox::nimble::registerNimbleWriterFactory();
    facebook::nimble::registerSelectiveNimbleReaderFactory();
#endif
#ifdef VELOX_ENABLE_PARQUET
    parquet::registerParquetWriterFactory();
    parquet::registerParquetReaderFactory();
#endif
    root_ = memory::memoryManager()->addRootPool("PaimonDataSinkTest");
    operatorPool_ = root_->addLeafChild("operator");
    connectorPool_ = root_->addAggregateChild("connector");
    connectorQueryCtx_ = ConnectorQueryCtx::Builder()
                             .operatorPool(operatorPool_.get())
                             .connectorPool(connectorPool_.get())
                             .sessionProperties(sessionProperties_.get())
                             .queryId("query.PaimonDataSinkTest")
                             .taskId("task.PaimonDataSinkTest")
                             .planNodeId("planNodeId.PaimonDataSinkTest")
                             .build();
    tableDirectory_ = common::testutil::TempDirectoryPath::create();
  }

  void TearDown() override {
    connectorQueryCtx_.reset();
    connectorPool_.reset();
    operatorPool_.reset();
    root_.reset();
#ifdef VELOX_ENABLE_NIMBLE
    velox::nimble::unregisterNimbleWriterFactory();
    facebook::nimble::unregisterSelectiveNimbleReaderFactory();
#endif
#ifdef VELOX_ENABLE_PARQUET
    parquet::unregisterParquetWriterFactory();
    parquet::unregisterParquetReaderFactory();
#endif
    ConnectorRegistry::global().erase(kPaimonConnectorId);
    HiveConnectorTestBase::TearDown();
  }

  // Returns the columns of the table of the fixtures, which have decimals and
  // timestamps of both of their BinaryRow forms.
  static RowTypePtr tableType() {
    return ROW({
        {"id", BIGINT()},
        {"dt", VARCHAR()},
        {"hr", INTEGER()},
        {"dec", DECIMAL(10, 2)},
        {"ldec", DECIMAL(38, 10)},
        {"ts", TIMESTAMP()},
        {"ts6", TIMESTAMP()},
        {"tags", ARRAY(VARCHAR())},
    });
  }

  // Returns the table directory of the current test.
  std::string tablePath() const {
    return tableDirectory_->getPath() + "/table";
  }

  std::shared_ptr<const PaimonInsertTableHandle> makeHandle(
      const HandleArgs& args) const {
    auto rowType = args.rowType;
    auto timestampPrecisions = args.timestampPrecisions;
    if (rowType == nullptr) {
      rowType = tableType();
      timestampPrecisions = {{"ts", 3}, {"ts6", 6}};
    }
    auto fieldIds = args.fieldIds;
    if (fieldIds.empty()) {
      fieldIds = makeFieldIds(*rowType);
    }
    return std::make_shared<PaimonInsertTableHandle>(
        tablePath(),
        /*schemaId=*/3,
        rowType,
        std::move(fieldIds),
        std::move(timestampPrecisions),
        args.charLengths,
        args.partitionKeys,
        args.primaryKeys,
        args.options,
        args.overwrite,
        args.restore,
        /*schemas=*/std::unordered_map<int64_t, PaimonTableHandle::Schema>{});
  }

  // Returns 'numRows' rows of the table of the fixtures with ids from
  // 'firstId', in partition 'dt', 'hr'. Timestamps have the precisions of
  // their columns.
  RowVectorPtr makeRows(
      int64_t firstId,
      vector_size_t numRows,
      const std::optional<std::string>& dt,
      int32_t hr) {
    return makeRowVector(
        tableType()->names(),
        {
            makeFlatVector<int64_t>(
                numRows, [&](auto row) { return firstId + row; }),
            makeNullableFlatVector<std::string>(
                std::vector<std::optional<std::string>>(numRows, dt)),
            makeConstant<int32_t>(hr, numRows),
            makeFlatVector<int64_t>(
                numRows,
                [&](auto row) { return (firstId + row) * 101; },
                nullptr,
                DECIMAL(10, 2)),
            makeFlatVector<int128_t>(
                numRows,
                [&](auto row) {
                  return HugeInt::build(firstId + row, 7) * (row % 2 ? -1 : 1);
                },
                nullptr,
                DECIMAL(38, 10)),
            makeFlatVector<Timestamp>(
                numRows,
                [&](auto row) {
                  return Timestamp(1'700'000'000 + firstId + row, 123'000'000);
                }),
            makeFlatVector<Timestamp>(
                numRows,
                [&](auto row) {
                  return Timestamp(1'700'000'000 - firstId - row, 456'789'000);
                }),
            makeArrayVector<StringView>(
                numRows,
                [](auto row) { return row % 3; },
                [](auto index) {
                  return StringView(index % 2 ? "short" : "a longer string");
                }),
        });
  }

  // Returns the columns of the tables of the statistics cases of the
  // fixtures: one of each type that the sink writes, with decimals and
  // timestamps of both of their BinaryRow forms, and a column of only nulls.
  static RowTypePtr statsTableType() {
    return ROW({
        {"b", BOOLEAN()},
        {"ti", TINYINT()},
        {"si", SMALLINT()},
        {"i", INTEGER()},
        {"l", BIGINT()},
        {"f", REAL()},
        {"d", DOUBLE()},
        {"s", VARCHAR()},
        {"dec", DECIMAL(10, 2)},
        {"ldec", DECIMAL(38, 10)},
        {"dt", DATE()},
        {"ts", TIMESTAMP()},
        {"ts6", TIMESTAMP()},
        {"ts9", TIMESTAMP()},
        {"bin", VARBINARY()},
        {"arr", ARRAY(INTEGER())},
        {"m", MAP(VARCHAR(), INTEGER())},
        {"r", ROW({{"x", INTEGER()}, {"y", VARCHAR()}})},
        {"n", INTEGER()},
    });
  }

  // Returns the rows of the two data files of each statistics case of the
  // fixtures, of statsTableType(): values that sort differently by type, such
  // as negative numbers, NaN, -0.0 and strings of more than 16 characters of
  // 1, 2 and 4 bytes, and nulls.
  std::vector<RowVectorPtr> makeStatsRows() {
    const auto repeat = [](std::string_view value, int32_t count) {
      std::string repeated;
      for (int32_t i = 0; i < count; ++i) {
        repeated.append(value);
      }
      return repeated;
    };
    const auto names = statsTableType()->names();
    return {
        makeRowVector(
            names,
            {
                makeNullableFlatVector<bool>({true, false, std::nullopt}),
                makeNullableFlatVector<int8_t>({-5, 7, std::nullopt}),
                makeNullableFlatVector<int16_t>({300, -300, std::nullopt}),
                makeNullableFlatVector<int32_t>({-7, 42, std::nullopt}),
                makeNullableFlatVector<int64_t>(
                    {10'000'000'000, -1, std::nullopt}),
                makeNullableFlatVector<float>(
                    {1.5f,
                     std::numeric_limits<float>::quiet_NaN(),
                     std::nullopt}),
                makeNullableFlatVector<double>({-0.0, 0.0, std::nullopt}),
                makeNullableFlatVector<std::string>(
                    {"apple", std::string(20, 'z'), std::nullopt}),
                makeNullableFlatVector<int64_t>(
                    {1'234, -50, std::nullopt}, DECIMAL(10, 2)),
                makeNullableFlatVector<int128_t>(
                    {HugeInt::parse("123456789012345678900123456789"),
                     -10'000'000'000,
                     std::nullopt},
                    DECIMAL(38, 10)),
                makeNullableFlatVector<int32_t>(
                    {19'723, -1, std::nullopt}, DATE()),
                makeNullableFlatVector<Timestamp>(
                    {Timestamp(1'704'067'200, 123'000'000),
                     Timestamp(-1, 999'000'000),
                     std::nullopt}),
                makeNullableFlatVector<Timestamp>(
                    {Timestamp(1'704'067'200, 123'456'789),
                     Timestamp(-1, 999'999'000),
                     std::nullopt}),
                makeNullableFlatVector<Timestamp>(
                    {Timestamp(1'704'067'200, 123'456'789),
                     Timestamp(-1, 999'999'999),
                     std::nullopt}),
                makeNullableFlatVector<std::string>(
                    {std::string("\x01\x02"),
                     std::string("\xff"),
                     std::nullopt},
                    VARBINARY()),
                makeArrayVectorFromJson<int32_t>({"[1, 2]", "[]", "null"}),
                makeNullableMapVector<StringView, int32_t>(
                    {{{{"a", 1}}},
                     common::testutil::optionalEmpty,
                     std::nullopt}),
                makeRowVector(
                    {"x", "y"},
                    {
                        makeNullableFlatVector<int32_t>({1, std::nullopt, 0}),
                        makeFlatVector<std::string>({"x", "y", ""}),
                    },
                    [](auto row) { return row == 2; }),
                makeNullableFlatVector<int32_t>(
                    {std::nullopt, std::nullopt, std::nullopt}),
            }),
        makeRowVector(
            names,
            {
                makeFlatVector<bool>({true, true}),
                makeFlatVector<int8_t>({0, 127}),
                makeFlatVector<int16_t>({0, -32'768}),
                makeFlatVector<int32_t>(
                    {0, std::numeric_limits<int32_t>::min()}),
                makeFlatVector<int64_t>(
                    {0, std::numeric_limits<int64_t>::max()}),
                makeFlatVector<float>(
                    {-std::numeric_limits<float>::infinity(), -0.0f}),
                makeFlatVector<double>(
                    {1e300, std::numeric_limits<double>::quiet_NaN()}),
                makeFlatVector<std::string>(
                    {repeat("\xc3\xa9", 17), repeat("\xf0\x9f\x98\x80", 17)}),
                makeFlatVector<int64_t>({1, 9'999'999'999}, DECIMAL(10, 2)),
                makeFlatVector<int128_t>({0, -1}, DECIMAL(38, 10)),
                makeFlatVector<int32_t>({0, 2'932'896}, DATE()),
                makeFlatVector<Timestamp>(
                    {Timestamp(0, 0), Timestamp(7'258'118'400, 999'000'000)}),
                makeFlatVector<Timestamp>(
                    {Timestamp(0, 0), Timestamp(7'258'118'400, 999'999'000)}),
                makeFlatVector<Timestamp>(
                    {Timestamp(0, 0), Timestamp(7'258'118'400, 999'999'999)}),
                makeFlatVector<std::string>(
                    {std::string(), std::string(2, '\0')}, VARBINARY()),
                makeArrayVectorFromJson<int32_t>({"[3]", "[null]"}),
                makeNullableMapVector<StringView, int32_t>(
                    {{{{"b", 2}}}, {{{"c", std::nullopt}}}}),
                makeRowVector(
                    {"x", "y"},
                    {
                        makeFlatVector<int32_t>({3, 4}),
                        makeNullableFlatVector<std::string>(
                            {"z", std::nullopt}),
                    }),
                makeNullableFlatVector<int32_t>({std::nullopt, std::nullopt}),
            }),
    };
  }

  // Compares 'stats' with the statistics of a fixture: the hex of the
  // serialized minimum and maximum BinaryRows, and the null counts.
  static void assertStats(
      const PaimonCommitMessage::Stats& stats,
      const folly::dynamic& expected) {
    EXPECT_EQ(
        folly::hexlify(stats.minValues), expected.at("minValues").asString());
    EXPECT_EQ(
        folly::hexlify(stats.maxValues), expected.at("maxValues").asString());
    std::vector<std::optional<int64_t>> nullCounts;
    for (const auto& nullCount : expected.at("nullCounts")) {
      nullCounts.emplace_back(
          nullCount.isNull() ? std::nullopt
                             : std::optional<int64_t>(nullCount.asInt()));
    }
    EXPECT_EQ(stats.nullCounts, nullCounts);
  }

  // Compares the value statistics of 'file' with those of a fixture: the hex
  // of the serialized minimum and maximum BinaryRows, the null counts and the
  // columns.
  static void assertValueStats(
      const PaimonCommitMessage::DataFile& file,
      const folly::dynamic& expected) {
    assertStats(file.valueStats, expected);
    std::optional<std::vector<std::string>> columns;
    if (!expected.at("valueStatsCols").isNull()) {
      columns.emplace();
      for (const auto& column : expected.at("valueStatsCols")) {
        columns->emplace_back(column.asString());
      }
    }
    EXPECT_EQ(file.valueStatsCols, columns);
  }

  // Returns the columns of the table of the file index cases of the fixtures
  // but 'index_bitmap_containers' and 'index_bitmap_resize': one of each type
  // that a file index takes, a map, and 'bin0', whose values fall in the first
  // bin of a Java HashMap of up to 64 bins.
  static RowTypePtr indexTableType() {
    return ROW({
        {"b", BOOLEAN()},
        {"ti", TINYINT()},
        {"si", SMALLINT()},
        {"i", INTEGER()},
        {"l", BIGINT()},
        {"f", REAL()},
        {"d", DOUBLE()},
        {"s", VARCHAR()},
        {"dt", DATE()},
        {"ts", TIMESTAMP()},
        {"ts6", TIMESTAMP()},
        {"bin", VARBINARY()},
        {"m", MAP(VARCHAR(), INTEGER())},
        {"bin0", INTEGER()},
        {"dec", DECIMAL(10, 2)},
    });
  }

  // Returns rows 'firstRow' to 'firstRow' + 'numRows' - 1 of the 30 rows of
  // the data file of the file index cases of indexTableType(), as the fixture
  // generator makes them: columns without nulls, with one null and with many,
  // values that occur once and values that repeat, negative values, NaNs of
  // two bit patterns, -0.0 and 0.0, strings of characters of 1, 2 and 4 bytes,
  // map keys that some rows lack, and 12 values of 'bin0' that a Java HashMap
  // of 64 bins keeps in a tree in its first bin.
  RowVectorPtr makeIndexRows(int32_t firstRow, vector_size_t numRows) {
    // NaNs other than Java's canonical ones, which its floatToIntBits and
    // doubleToLongBits make canonical. Rows from 20 have the canonical ones.
    // A range-bitmap index keeps the bits of the first NaN.
    static const std::vector<float> kFloats{
        std::bit_cast<float>(uint32_t{0x7fc0'0001}),
        -0.0f,
        0.0f,
        1.5f,
        -std::numeric_limits<float>::infinity(),
    };
    static const std::vector<double> kDoubles{
        std::bit_cast<double>(uint64_t{0x7ff8'0000'0000'0001}),
        -0.0,
        0.0,
        1e300,
    };
    static const std::vector<std::string> kStrings{
        "apple",
        "\xc3\xa9",
        "\xf0\x9f\x98\x80x",
        "",
        "apple pie",
    };
    std::vector<std::optional<
        std::vector<std::pair<StringView, std::optional<int32_t>>>>>
        maps;
    for (vector_size_t row = 0; row < numRows; ++row) {
      const auto r = firstRow + row;
      if (r % 5 == 0) {
        maps.emplace_back(std::nullopt);
        continue;
      }
      std::vector<std::pair<StringView, std::optional<int32_t>>> entries;
      entries.emplace_back(
          "a", r % 7 == 1 ? std::nullopt : std::optional<int32_t>(r % 3));
      if (r % 2 == 0) {
        entries.emplace_back("b", r);
      }
      if (r % 3 == 0) {
        entries.emplace_back("c", 5);
      }
      if (r % 4 == 1) {
        entries.emplace_back("d", 0);
      }
      maps.emplace_back(std::move(entries));
    }
    return makeRowVector(
        indexTableType()->names(),
        {
            makeFlatVector<bool>(
                numRows,
                [&](auto row) { return (firstRow + row) % 2 == 0; },
                [&](auto row) { return (firstRow + row) % 3 == 0; }),
            makeFlatVector<int8_t>(
                numRows,
                [&](auto row) {
                  return static_cast<int8_t>((firstRow + row) % 5 - 2);
                }),
            makeFlatVector<int16_t>(
                numRows,
                [&](auto row) {
                  return static_cast<int16_t>(
                      (firstRow + row) % 4 * 1'000 - 1'500);
                },
                [&](auto row) { return firstRow + row == 7; }),
            makeFlatVector<int32_t>(
                numRows,
                [&](auto row) {
                  const auto r = firstRow + row;
                  return r == 11 ? std::numeric_limits<int32_t>::min()
                                 : r * 7 % 5;
                },
                [&](auto row) { return (firstRow + row) % 6 == 0; }),
            makeFlatVector<int64_t>(
                numRows,
                [&](auto row) {
                  const int64_t r = firstRow + row;
                  return r % 2 == 0 ? r * 10'000'000'000 : -1;
                }),
            makeFlatVector<float>(
                numRows,
                [&](auto row) {
                  const auto r = firstRow + row;
                  return r >= 20 && r % 5 == 0
                      ? std::bit_cast<float>(uint32_t{0x7fc0'0000})
                      : kFloats[r % 5];
                },
                [&](auto row) { return (firstRow + row) % 6 == 5; }),
            makeFlatVector<double>(
                numRows,
                [&](auto row) {
                  const auto r = firstRow + row;
                  return r >= 20 && r % 4 == 0
                      ? std::bit_cast<double>(uint64_t{0x7ff8'0000'0000'0000})
                      : kDoubles[r % 4];
                },
                [&](auto row) { return (firstRow + row) % 9 == 8; }),
            makeFlatVector<std::string>(
                numRows,
                [&](auto row) { return kStrings[(firstRow + row) % 5]; },
                [&](auto row) { return (firstRow + row) % 8 == 4; }),
            makeFlatVector<int32_t>(
                numRows,
                [&](auto row) { return 19'723 + (firstRow + row) % 3; },
                [&](auto row) { return (firstRow + row) % 4 == 0; },
                DATE()),
            makeFlatVector<Timestamp>(
                numRows,
                [&](auto row) {
                  const auto r = firstRow + row;
                  return Timestamp(1'704'067'200 + r % 4, r % 2 * 1'000'000);
                }),
            makeFlatVector<Timestamp>(
                numRows,
                [&](auto row) {
                  const auto r = firstRow + row;
                  return Timestamp(
                      1'704'067'200, r % 3 * 1'000'000 + r % 2 * 456'789);
                }),
            makeFlatVector<std::string>(
                numRows,
                [&](auto row) {
                  return std::string(
                      {static_cast<char>((firstRow + row) % 3), '\x01'});
                },
                [&](auto row) { return (firstRow + row) % 5 == 0; },
                VARBINARY()),
            makeNullableMapVector<StringView, int32_t>(maps),
            makeFlatVector<int32_t>(
                numRows, [&](auto row) { return (firstRow + row) % 12 * 64; }),
            makeFlatVector<int64_t>(
                numRows,
                [&](auto row) { return (firstRow + row) * 37 - 500; },
                [&](auto row) { return (firstRow + row) % 7 == 3; },
                DECIMAL(10, 2)),
        });
  }

  // Returns the columns of the table of the 'index_bitmap_containers' case of
  // the fixtures.
  static RowTypePtr containerTableType() {
    return ROW({"spaced", "runs", "sparse"}, INTEGER());
  }

  // Returns rows 'firstRow' to 'firstRow' + 'numRows' - 1 of the 8,193 rows
  // of the data file of the 'index_bitmap_containers' case, whose bitmaps take
  // each kind of Roaring container: 'spaced' has a value on every other row,
  // 4,097 times, and another 4,096 times, 'runs' has runs of 1,000 rows, and
  // 'sparse' has a value every 1,000 rows and nulls in between.
  RowVectorPtr makeContainerRows(int32_t firstRow, vector_size_t numRows) {
    return makeRowVector(
        containerTableType()->names(),
        {
            makeFlatVector<int32_t>(
                numRows, [&](auto row) { return (firstRow + row) % 2; }),
            makeFlatVector<int32_t>(
                numRows, [&](auto row) { return (firstRow + row) / 1'000; }),
            makeFlatVector<int32_t>(
                numRows,
                [](auto /*row*/) { return 7; },
                [&](auto row) { return (firstRow + row) % 1'000 != 0; }),
        });
  }

  // Returns the columns of the table of the 'index_bitmap_resize' case of the
  // fixtures.
  static RowTypePtr resizeTableType() {
    return ROW({"resized", "unresized"}, INTEGER());
  }

  // Returns rows 'firstRow' to 'firstRow' + 'numRows' - 1 of the 14 rows of
  // the data file of the 'index_bitmap_resize' case, whose bitmap indexes of
  // version 1 list their values in the order of Java's HashMap of them: 13
  // values, the last of which fills a HashMap of 16 bins past its threshold of
  // 12, then in 'resized' a value that comes again, which resizes the map, and
  // in 'unresized' a null.
  RowVectorPtr makeResizeRows(int32_t firstRow, vector_size_t numRows) {
    const auto valueAt = [&](vector_size_t row) {
      const auto r = firstRow + row;
      return r < 12 ? r + 1 : (r == 12 ? 17 : 1);
    };
    return makeRowVector(
        resizeTableType()->names(),
        {
            makeFlatVector<int32_t>(numRows, valueAt),
            makeFlatVector<int32_t>(
                numRows,
                valueAt,
                [&](auto row) { return firstRow + row == 13; }),
        });
  }

  // Returns the columns of the tables of the primary-key cases of the
  // fixtures, whose primary key is (name, id).
  static RowTypePtr primaryKeyTableType() {
    return ROW({
        {"id", BIGINT()},
        {"name", VARCHAR()},
        {"seq", BIGINT()},
        {"v", INTEGER()},
        {"price", DOUBLE()},
        {"tag", VARCHAR()},
        {"kind", VARCHAR()},
    });
  }

  // Returns column 'column' of 'rows' of a fixture, JSON arrays of numbers,
  // strings and nulls, as a vector of 'type'.
  template <typename T>
  VectorPtr makeFixtureColumn(
      const folly::dynamic& rows,
      column_index_t column,
      const TypePtr& type) {
    std::vector<std::optional<T>> values;
    for (const auto& row : rows) {
      const auto& value = row[column];
      if (value.isNull()) {
        values.emplace_back(std::nullopt);
      } else if constexpr (std::is_same_v<T, std::string>) {
        values.emplace_back(value.asString());
      } else if constexpr (std::is_floating_point_v<T>) {
        values.emplace_back(value.asDouble());
      } else {
        values.emplace_back(static_cast<T>(value.asInt()));
      }
    }
    return makeNullableFlatVector<T>(values, type);
  }

  // Returns 'rows' of a fixture, JSON arrays of the values of the columns
  // 'rowType' in order, which are TINYINT, INTEGER, BIGINT, DOUBLE and
  // VARCHAR columns.
  RowVectorPtr makeFixtureRows(
      const RowTypePtr& rowType,
      const folly::dynamic& rows) {
    std::vector<VectorPtr> columns;
    for (column_index_t i = 0; i < rowType->size(); ++i) {
      const auto& type = rowType->childAt(i);
      switch (type->kind()) {
        case TypeKind::TINYINT:
          columns.emplace_back(makeFixtureColumn<int8_t>(rows, i, type));
          break;
        case TypeKind::INTEGER:
          columns.emplace_back(makeFixtureColumn<int32_t>(rows, i, type));
          break;
        case TypeKind::BIGINT:
          columns.emplace_back(makeFixtureColumn<int64_t>(rows, i, type));
          break;
        case TypeKind::DOUBLE:
          columns.emplace_back(makeFixtureColumn<double>(rows, i, type));
          break;
        case TypeKind::VARCHAR:
          columns.emplace_back(makeFixtureColumn<std::string>(rows, i, type));
          break;
        default:
          VELOX_UNREACHABLE("Fixtures have no values of: {}", type->toString());
      }
    }
    return makeRowVector(rowType->names(), columns);
  }

  // Reads the rows of the data file 'path' of 'format' as the columns
  // 'rowType', which the reader matches with the columns of the file by their
  // field IDs 'fieldIds'.
  RowVectorPtr readDataFile(
      const std::string& path,
      dwio::common::FileFormat format,
      const RowTypePtr& rowType,
      const std::vector<PaimonFieldId>& fieldIds) {
    const auto split =
        PaimonConnectorSplitBuilder(
            kPaimonConnectorId,
            /*snapshotId=*/1,
            PaimonTableType::kAppendOnly)
            .addFile(path, format, std::filesystem::file_size(path))
            .build();
    return exec::test::AssertQueryBuilder(
               scanPlan(/*schemaId=*/3, rowType, fieldIds))
        .split(split)
        .copyResults(pool());
  }

  // Writes 'batches' with a sink of the connector and returns the commit
  // messages with the paths of the data files.
  Written write(
      const std::shared_ptr<const PaimonInsertTableHandle>& handle,
      const std::vector<RowVectorPtr>& batches) {
    auto sink = connector_->createDataSink(
        handle->rowType(),
        handle,
        connectorQueryCtx_.get(),
        CommitStrategy::kNoCommit);
    for (const auto& batch : batches) {
      sink->appendData(batch);
    }
    EXPECT_TRUE(sink->finish());
    return decode(handle, sink->close());
  }

  // Decodes the commit messages 'fragments', and finds the data files and their
  // extra files in the table directory, which must have no other files.
  Written decode(
      const std::shared_ptr<const PaimonInsertTableHandle>& handle,
      const std::vector<std::string>& fragments) const {
    Written written{handle, {}, {}};
    for (const auto& fragment : fragments) {
      EXPECT_EQ(folly::hexlify(fragment.substr(0, 4)), "0000000b");
      written.messages.emplace_back(
          PaimonCommitMessage::deserialize(
              std::string_view(fragment).substr(4)));
    }
    size_t numFiles{0};
    for (const auto& message : written.messages) {
      for (const auto& file : message.dataIncrement.newFiles) {
        numFiles += 1 + file.extraFiles.size();
      }
    }
    if (std::filesystem::exists(tablePath())) {
      for (const auto& entry :
           std::filesystem::recursive_directory_iterator(tablePath())) {
        if (entry.is_regular_file()) {
          written.paths.emplace(
              entry.path().filename().string(), entry.path().string());
        }
      }
    }
    EXPECT_EQ(written.paths.size(), numFiles);
    return written;
  }

  // Returns a plan that scans the columns 'rowType' of an append-only table
  // with the field IDs 'fieldIds' through the Paimon connector. Paimon schemas
  // reject the name _SEQUENCE_NUMBER, so a _SEQUENCE_NUMBER column of
  // 'rowType' is a column of the scan but not of the table, and reads the
  // sequence numbers that primary-key files store.
  static core::PlanNodePtr scanPlan(
      int64_t schemaId,
      const RowTypePtr& rowType,
      const std::vector<PaimonFieldId>& fieldIds) {
    connector::ColumnHandleMap assignments;
    std::vector<std::string> tableNames;
    std::vector<TypePtr> tableTypes;
    std::vector<PaimonFieldId> tableFieldIds;
    for (column_index_t i = 0; i < rowType->size(); ++i) {
      const auto& name = rowType->nameOf(i);
      assignments[name] = std::make_shared<PaimonColumnHandle>(
          name,
          fieldIds[i].id,
          connector::FileColumnHandle::ColumnType::kRegular,
          rowType->childAt(i));
      if (name == PaimonSpecialFields::kSequenceNumberColumn) {
        continue;
      }
      tableNames.push_back(name);
      tableTypes.push_back(rowType->childAt(i));
      tableFieldIds.push_back(fieldIds[i]);
    }
    const auto tableHandle = std::make_shared<PaimonTableHandle>(
        kPaimonConnectorId,
        "paimon_table",
        schemaId,
        ROW(std::move(tableNames), std::move(tableTypes)),
        std::move(tableFieldIds),
        PaimonTableType::kAppendOnly,
        /*partitionNames=*/std::vector<std::string>{},
        /*options=*/std::unordered_map<std::string, std::string>{},
        /*subfieldFilters=*/common::SubfieldFilters{},
        /*remainingFilter=*/nullptr,
        /*filterColumns=*/std::vector<connector::FileColumnHandlePtr>{},
        /*sampleRate=*/1.0,
        /*dbName=*/"",
        /*primaryKeys=*/std::vector<std::string>{});
    return exec::test::PlanBuilder()
        .startTableScan()
        .connectorId(kPaimonConnectorId)
        .outputType(rowType)
        .tableHandle(tableHandle)
        .assignments(assignments)
        .endTableScan()
        .planNode();
  }

  // Reads the data files of 'written' back through the Paimon connector and
  // compares them with 'expected'.
  void assertReadBack(
      const Written& written,
      const std::vector<RowVectorPtr>& expected) {
    const auto& handle = *written.handle;
    const auto plan =
        scanPlan(handle.schemaId(), handle.rowType(), handle.fieldIds());
    std::vector<std::shared_ptr<connector::ConnectorSplit>> splits;
    for (const auto& message : written.messages) {
      for (const auto& file : message.dataIncrement.newFiles) {
        splits.emplace_back(PaimonConnectorSplitBuilder(
                                kPaimonConnectorId,
                                /*snapshotId=*/1,
                                PaimonTableType::kAppendOnly)
                                .addFile(
                                    written.paths.at(file.fileName),
                                    handle.writeOptions().fileFormat,
                                    file.fileSize)
                                .build());
      }
    }
    // Reads timestamps in nanoseconds rather than the default milliseconds.
    exec::test::AssertQueryBuilder(plan)
        .connectorSessionProperty(
            kPaimonConnectorId, PaimonConfig::kReadTimestampUnitSession, "9")
        .splits(splits)
        .assertResults(expected);
  }

  // Reads the data files of 'written', of a primary-key table with the table
  // options 'options', back through the Paimon connector, which merges the
  // rows of each key, and compares them with 'expected'.
  void assertPrimaryKeyReadBack(
      const Written& written,
      const std::unordered_map<std::string, std::string>& options,
      const std::vector<RowVectorPtr>& expected) {
    const auto& handle = *written.handle;
    const auto& rowType = handle.rowType();
    connector::ColumnHandleMap assignments;
    for (column_index_t i = 0; i < rowType->size(); ++i) {
      const auto& name = rowType->nameOf(i);
      assignments[name] = std::make_shared<PaimonColumnHandle>(
          name,
          handle.fieldIds()[i].id,
          connector::FileColumnHandle::ColumnType::kRegular,
          rowType->childAt(i));
    }
    const auto tableHandle = std::make_shared<PaimonTableHandle>(
        kPaimonConnectorId,
        "paimon_table",
        handle.schemaId(),
        rowType,
        handle.fieldIds(),
        PaimonTableType::kPrimaryKey,
        /*partitionNames=*/std::vector<std::string>{},
        options,
        /*subfieldFilters=*/common::SubfieldFilters{},
        /*remainingFilter=*/nullptr,
        /*filterColumns=*/std::vector<connector::FileColumnHandlePtr>{},
        /*sampleRate=*/1.0,
        /*dbName=*/"",
        handle.primaryKeys());
    const auto plan = exec::test::PlanBuilder()
                          .startTableScan()
                          .connectorId(kPaimonConnectorId)
                          .outputType(rowType)
                          .tableHandle(tableHandle)
                          .assignments(assignments)
                          .endTableScan()
                          .planNode();
    std::vector<std::shared_ptr<connector::ConnectorSplit>> splits;
    for (const auto& message : written.messages) {
      // Merge reads check the row counts of the files.
      std::vector<PaimonDataFile> dataFiles;
      for (const auto& file : message.dataIncrement.newFiles) {
        PaimonDataFile dataFile;
        dataFile.path = written.paths.at(file.fileName);
        dataFile.fileFormat = handle.writeOptions().fileFormat;
        dataFile.size = static_cast<uint64_t>(file.fileSize);
        dataFile.rowCount = static_cast<uint64_t>(file.rowCount);
        dataFile.level = file.level;
        dataFile.minSequenceNumber = file.minSequenceNumber;
        dataFile.maxSequenceNumber = file.maxSequenceNumber;
        dataFiles.emplace_back(std::move(dataFile));
      }
      splits.emplace_back(
          std::make_shared<PaimonConnectorSplit>(
              kPaimonConnectorId,
              /*snapshotId=*/1,
              PaimonTableType::kPrimaryKey,
              dataFiles,
              /*partitionKeys=*/
              std::unordered_map<std::string, std::optional<std::string>>{},
              message.bucket,
              /*rawConvertible=*/false));
    }
    exec::test::AssertQueryBuilder(plan).splits(splits).assertResults(expected);
  }

  // Checks the fields of the data file metadata of 'file' that Paimon Java's
  // append writers set the same for every file.
  void assertAppendFile(
      const Written& written,
      const PaimonCommitMessage::DataFile& file,
      int64_t creationTimeMs) const {
    SCOPED_TRACE(file.fileName);
    EXPECT_EQ(
        file.fileSize,
        std::filesystem::file_size(written.paths.at(file.fileName)));
    EXPECT_EQ(file.minKey, emptyRow());
    EXPECT_EQ(file.maxKey, emptyRow());
    EXPECT_EQ(file.keyStats, PaimonCommitMessage::Stats::empty());
    EXPECT_EQ(file.schemaId, 3);
    EXPECT_EQ(file.level, 0);
    EXPECT_THAT(file.extraFiles, testing::IsEmpty());
    // The creation time is the local date-time when the file closed.
    EXPECT_GE(file.creationTimeMs, creationTimeMs);
    EXPECT_LE(file.creationTimeMs, localTimeNowMs());
    EXPECT_EQ(file.deleteRowCount, 0);
    EXPECT_EQ(file.embeddedIndex, std::nullopt);
    EXPECT_EQ(file.fileSource, PaimonDataFile::Source::kAppend);
    EXPECT_EQ(file.externalPath, std::nullopt);
    EXPECT_EQ(file.firstRowId, std::nullopt);
    EXPECT_EQ(file.writeCols, std::nullopt);
  }

  // Returns rows of nestedRowType().
  RowVectorPtr makeNestedRows() {
    return makeRowVector(
        nestedRowType()->names(),
        {
            makeFlatVector<int64_t>({1, 2}),
            makeArrayVector<StringView>({{"a", "b"}, {}}),
            makeMapVector(
                {0, 1},
                makeFlatVector<StringView>({"k", "l"}),
                makeRowVector({"x"}, {makeFlatVector<int32_t>({7, 8})})),
        });
  }

  // Returns the minimum and maximum sequence numbers of each data file of
  // 'message', in order.
  static std::vector<std::pair<int64_t, int64_t>> sequenceNumbers(
      const PaimonCommitMessage& message) {
    std::vector<std::pair<int64_t, int64_t>> sequenceNumbers;
    sequenceNumbers.reserve(message.dataIncrement.newFiles.size());
    for (const auto& file : message.dataIncrement.newFiles) {
      sequenceNumbers.emplace_back(
          file.minSequenceNumber, file.maxSequenceNumber);
    }
    return sequenceNumbers;
  }

#ifdef VELOX_ENABLE_PARQUET
  // Returns a reader of the Parquet file 'path' that names nodes by their
  // field IDs.
  std::unique_ptr<parquet::ParquetReader> parquetReader(
      const std::string& path) {
    dwio::common::ReaderOptions options(pool(), /*scanSpec=*/nullptr);
    options.setColumnMappingMode(
        dwio::common::ColumnMappingMode::kParquetFieldId);
    return std::make_unique<parquet::ParquetReader>(
        std::make_unique<dwio::common::BufferedInput>(
            std::make_shared<LocalReadFile>(path),
            FileIoContext{.pool = pool()}),
        options);
  }
#endif

  std::shared_ptr<config::ConfigBase> sessionProperties_ =
      std::make_shared<config::ConfigBase>(
          std::unordered_map<std::string, std::string>{},
          /*mutable=*/true);
  std::shared_ptr<Connector> connector_;
  std::shared_ptr<memory::MemoryPool> root_;
  std::shared_ptr<memory::MemoryPool> operatorPool_;
  std::shared_ptr<memory::MemoryPool> connectorPool_;
  std::unique_ptr<ConnectorQueryCtx> connectorQueryCtx_;
  std::shared_ptr<common::testutil::TempDirectoryPath> tableDirectory_;
};

// Returns 'rowType' without the column 'name'.
RowTypePtr dropColumn(const RowTypePtr& rowType, std::string_view name) {
  auto names = rowType->names();
  auto types = rowType->children();
  const auto index = rowType->getChildIdx(name);
  names.erase(names.begin() + index);
  types.erase(types.begin() + index);
  return ROW(std::move(names), std::move(types));
}

TEST_F(PaimonDataSinkTest, dataFiles) {
  struct TestParam {
    std::string name;
    std::unordered_map<std::string, std::string> options;
    std::vector<std::string> partitionKeys;
    std::optional<std::string> dt;
    int32_t hr{0};
    // Bucket of the rows: the bucket function of fixed buckets takes the id
    // modulo the number of buckets.
    int32_t bucket{0};
    // Number of files to write, one per batch.
    int32_t numFiles{0};
    // Whether the table has the DECIMAL(38, 10) column 'ldec', which Nimble
    // files do not support.
    bool longDecimal{true};

    std::string debugString() const {
      return fmt::format("name {}", name);
    }
  };
  // Nimble writers write no bytes before they close, so they never roll files
  // over at 'target-file-size'.
  const std::vector<TestParam> testSettings = {
      {"unpartitioned", {}, {}, "2024-01-01", 1, 0, 2, true},
      {"names",
       {{"file.compression", "GZIP"},
        {"file.suffix.include.compression", "true"},
        {"data-file.prefix", "part-"},
        {"bucket", "2"},
        {"bucket-key", "id"},
        {"bucket-function.type", "mod"}},
       {},
       "2024-01-01",
       1,
       1,
       2,
       true},
#ifdef VELOX_ENABLE_NIMBLE
      {"nimble",
       {{"file.format", "Nimble"}, {"file.suffix.include.compression", "true"}},
       {},
       "2024-01-01",
       1,
       0,
       1,
       false},
#endif
      {"partitioned",
       {{"data-file.path-directory", "data"},
        {"metadata.stats-dense-store", "false"},
        {"bucket", "4"},
        {"bucket-key", "id"},
        {"bucket-function.type", "mod"}},
       {"dt", "hr"},
       "2024-01-01",
       10,
       3,
       2,
       true},
      {"null_partition", {}, {"dt", "hr"}, std::nullopt, 7, 0, 2, true},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    tableDirectory_ = common::testutil::TempDirectoryPath::create();
    auto options = testData.options;
    options["target-file-size"] = "1 b";
    // The fixtures hold the value statistics of data files without column
    // statistics.
    options["metadata.stats-mode"] = "none";
    const auto restore =
        std::make_shared<RecordingWriteRestore>(PaimonWriteRestore::Bucket{});
    const auto rowType =
        testData.longDecimal ? tableType() : dropColumn(tableType(), "ldec");
    const auto handle = makeHandle({
        .rowType = rowType,
        .timestampPrecisions = {{"ts", 3}, {"ts6", 6}},
        .partitionKeys = testData.partitionKeys,
        .options = options,
        .restore = restore,
    });
    const auto numBuckets = handle->writeOptions().numBuckets;
    // Each batch has one row of the bucket of the case.
    std::vector<RowVectorPtr> batches;
    for (int32_t i = 0; i < testData.numFiles; ++i) {
      const auto rows = makeRows(
          testData.bucket + i * std::max(numBuckets, 1),
          1,
          testData.dt,
          testData.hr);
      std::vector<VectorPtr> columns;
      for (const auto& name : rowType->names()) {
        columns.emplace_back(rows->childAt(name));
      }
      batches.emplace_back(makeRowVector(rowType->names(), columns));
    }
    const auto creationTimeMs = localTimeNowMs();
    const auto written = write(handle, batches);

    const auto& expected = fixture(testData.name);
    ASSERT_EQ(written.messages.size(), 1);
    const auto& message = written.messages[0];
    const auto& files = message.dataIncrement.newFiles;
    ASSERT_EQ(files.size(), testData.numFiles);
    for (int32_t i = 0; i < testData.numFiles; ++i) {
      const auto& file = files[i];
      EXPECT_EQ(
          maskUuid(file.fileName), expected.at("fileNames")[i].asString());
      EXPECT_EQ(
          written.paths.at(file.fileName),
          fmt::format(
              "{}/{}/{}",
              tablePath(),
              expected.at("bucketPath").asString(),
              file.fileName));
      EXPECT_EQ(file.rowCount, 1);
      assertValueStats(file, expected);
      assertAppendFile(written, file, creationTimeMs);
    }
    // All files of a writer have one UUID.
    EXPECT_EQ(uuidOf(files[0].fileName), uuidOf(files.back().fileName));
    EXPECT_EQ(message.bucket, testData.bucket);
    EXPECT_EQ(message.totalBuckets, numBuckets);
    EXPECT_THAT(
        sequenceNumbers(message),
        testing::ElementsAreArray(
            testData.numFiles == 1
                ? std::vector<std::pair<int64_t, int64_t>>{{0, 0}}
                : std::vector<std::pair<int64_t, int64_t>>{{0, 0}, {1, 1}}));
    assertReadBack(written, batches);
  }
}

TEST_F(PaimonDataSinkTest, valueStats) {
  struct TestParam {
    // Name of the fixture. Paimon Java takes the statistics of Parquet files
    // from their footers, and collects those of Avro files from their rows,
    // as the sink does for Nimble files.
    std::string name;
    std::unordered_map<std::string, std::string> options;

    std::string debugString() const {
      return fmt::format("name {}", name);
    }
  };
  const std::vector<TestParam> testSettings = {
      {"stats_parquet", {}},
      {"stats_parquet_full",
       {{"metadata.stats-mode", "full"},
        {"metadata.stats-dense-store", "false"}}},
      {"stats_parquet_fields",
       {{"metadata.stats-mode", "NONE"},
        {"fields.l.stats-mode", "full"},
        {"fields.f.stats-mode", "full"},
        {"fields.s.stats-mode", "truncate(4)"},
        {"fields.ts9.stats-mode", "full"},
        {"fields.bin.stats-mode", "counts"},
        {"fields.arr.stats-mode", "Counts"}}},
      {"stats_parquet_first_columns",
       {{"metadata.stats-keep-first-n-columns", "3"},
        {"fields.ti.stats-mode", "full"},
        {"fields.d.stats-mode", "counts"}}},
#ifdef VELOX_ENABLE_NIMBLE
      {"stats_avro", {{"file.format", "nimble"}}},
      {"stats_avro_full",
       {{"file.format", "nimble"},
        {"metadata.stats-mode", "full"},
        {"metadata.stats-dense-store", "false"}}},
      {"stats_avro_fields",
       {{"file.format", "nimble"},
        {"metadata.stats-mode", "NONE"},
        {"fields.l.stats-mode", "full"},
        {"fields.f.stats-mode", "full"},
        {"fields.s.stats-mode", "truncate(4)"},
        {"fields.bin.stats-mode", "counts"},
        {"fields.arr.stats-mode", "Counts"}}},
#endif
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    auto options = testData.options;
    // Rolls over to the next data file after each batch.
    options["target-file-size"] = "1 b";
    const bool nimble = options.contains("file.format");
    auto rowType = statsTableType();
    std::unordered_map<std::string, int32_t> timestampPrecisions{
        {"ts", 3}, {"ts6", 6}, {"ts9", 9}};
    // Nimble files hold no decimal of a precision over 18, and the Avro files
    // whose statistics they take no TIMESTAMP(9).
    if (nimble) {
      rowType = dropColumn(dropColumn(rowType, "ldec"), "ts9");
      timestampPrecisions.erase("ts9");
    }
    std::vector<RowVectorPtr> batches;
    for (const auto& rows : makeStatsRows()) {
      std::vector<VectorPtr> columns;
      for (const auto& name : rowType->names()) {
        columns.emplace_back(rows->childAt(name));
      }
      batches.emplace_back(makeRowVector(rowType->names(), columns));
    }
    // Nimble writers write no bytes before they close, so they never roll
    // files over at 'target-file-size', and each file takes a write of its
    // own.
    std::vector<std::vector<RowVectorPtr>> writes{batches};
    if (nimble) {
      writes = {{batches[0]}, {batches[1]}};
    }
    std::vector<PaimonCommitMessage::DataFile> files;
    for (const auto& writeBatches : writes) {
      tableDirectory_ = common::testutil::TempDirectoryPath::create();
      const auto written = write(
          makeHandle({
              .rowType = rowType,
              .timestampPrecisions = timestampPrecisions,
              .options = options,
          }),
          writeBatches);
      ASSERT_EQ(written.messages.size(), 1);
      for (const auto& file : written.messages[0].dataIncrement.newFiles) {
        files.emplace_back(file);
      }
      assertReadBack(written, writeBatches);
    }

    const auto& expected = fixture(testData.name).at("files");
    ASSERT_EQ(files.size(), expected.size());
    for (size_t i = 0; i < files.size(); ++i) {
      SCOPED_TRACE(fmt::format("file {}", i));
      EXPECT_EQ(files[i].rowCount, batches[i]->size());
      assertValueStats(files[i], expected[i]);
    }
  }
}

TEST_F(PaimonDataSinkTest, truncatedStringStats) {
  // Truncated maximums that are upper bounds where those of Paimon Java are
  // not: after U+D7FF Paimon Java takes U+D800, which its UTF-8 encoder writes
  // as '?', and it decodes invalid UTF-8 with replacement characters.
  struct TestParam {
    std::string value;
    std::optional<std::string> min;
    std::optional<std::string> max;

    std::string debugString() const {
      return fmt::format("value {}", folly::hexlify(value));
    }
  };
  const std::vector<TestParam> testSettings = {
      {"a\xed\x9f\xbf"
       "b",
       "a\xed\x9f\xbf",
       "a\xee\x80\x80"},
      // No character before the truncation has a next code point.
      {"\xf4\x8f\xbf\xbf\xf4\x8f\xbf\xbf"
       "c",
       std::nullopt,
       std::nullopt},
      {"\xff\xfe\xfd", std::nullopt, std::nullopt},
      // A string of no more characters than the truncation keeps is its own
      // bound, as in Paimon Java.
      {"\xff\xfe", "\xff\xfe", "\xff\xfe"},
  };
  const auto rowType = ROW("s", VARCHAR());
  const auto statsRow = [](const std::optional<std::string>& value) {
    auto writer = PaimonBinaryWriter::row(1);
    if (value.has_value()) {
      writer.writeBinary(0, *value);
    } else {
      writer.setNullAt(0);
    }
    return PaimonBinaryRow::serialize(1, writer.complete());
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    tableDirectory_ = common::testutil::TempDirectoryPath::create();
    const auto written = write(
        makeHandle({
            .rowType = rowType,
            .options = {{"metadata.stats-mode", "truncate(2)"}},
        }),
        {makeRowVector({makeFlatVector<std::string>({testData.value})})});
    ASSERT_EQ(written.messages.size(), 1);
    const auto& files = written.messages[0].dataIncrement.newFiles;
    ASSERT_EQ(files.size(), 1);
    EXPECT_EQ(files[0].valueStats.minValues, statsRow(testData.min));
    EXPECT_EQ(files[0].valueStats.maxValues, statsRow(testData.max));
    EXPECT_THAT(files[0].valueStats.nullCounts, testing::ElementsAre(0));
  }
}

TEST_F(PaimonDataSinkTest, fileIndexes) {
  // A table of file index cases: its columns, the rows of its data file, and
  // the number of rows of each write.
  struct IndexTable {
    RowTypePtr rowType;
    std::unordered_map<std::string, int32_t> timestampPrecisions;
    vector_size_t numRows;
    vector_size_t batchSize;
    std::function<RowVectorPtr(int32_t, vector_size_t)> makeRows;
  };
  const IndexTable indexTable{
      indexTableType(),
      {{"ts", 3}, {"ts6", 6}},
      30,
      10,
      [&](int32_t firstRow, vector_size_t numRows) {
        return makeIndexRows(firstRow, numRows);
      },
  };
  const IndexTable containerTable{
      containerTableType(),
      {},
      8'193,
      3'000,
      [&](int32_t firstRow, vector_size_t numRows) {
        return makeContainerRows(firstRow, numRows);
      },
  };
  const IndexTable resizeTable{
      resizeTableType(),
      {},
      14,
      7,
      [&](int32_t firstRow, vector_size_t numRows) {
        return makeResizeRows(firstRow, numRows);
      },
  };
  struct TestParam {
    // Name of the fixture, which holds the file index that the metadata of the
    // data file that Paimon Java writes embeds, or else that the index file
    // next to it holds.
    std::string name;
    IndexTable table;
    std::unordered_map<std::string, std::string> options;

    std::string debugString() const {
      return fmt::format("name {}", name);
    }
  };
  const auto bloomOptions = [](std::string_view items) {
    const std::vector<std::string> columns{
        "ti", "si", "i", "l", "f", "d", "s", "dt", "ts", "ts6", "bin"};
    std::unordered_map<std::string, std::string> options{
        {"file-index.bloom-filter.columns", folly::join(",", columns)},
    };
    for (const auto& column : columns) {
      options.emplace(
          fmt::format("file-index.bloom-filter.{}.items", column), items);
    }
    return options;
  };
  auto bloomFileOptions = bloomOptions("100");
  bloomFileOptions.emplace("file-index.bloom-filter.s.fpp", "0.01");
  const std::vector<TestParam> testSettings = {
      {"index_bloom_embedded", indexTable, bloomOptions("5")},
      {"index_bloom_file", indexTable, bloomFileOptions},
      {"index_bitmap",
       indexTable,
       {{"file-index.bitmap.columns", "b,ti,si,i,l,f,d,s,dt,ts,ts6,bin0"},
        {"file-index.bitmap.i.version", "1"},
        {"file-index.bitmap.l.index-block-size", "64 b"}}},
      {"index_map",
       indexTable,
       {{"file-index.bloom-filter.columns", "m[a], m[b] ,s"},
        {"file-index.bloom-filter.m.items", "10"},
        {"file-index.bloom-filter.m[b].items", "20"},
        {"file-index.bloom-filter.s.items", "10"},
        {"file-index.bitmap.columns", "m[a],m[c],s"},
        {"file-index.in-manifest-threshold", "2 kb"}}},
      {"index_single",
       indexTable,
       {{"file-index.bloom-filter.columns", "i"},
        {"file-index.bloom-filter.i.items", "5"},
        {"file-index.in-manifest-threshold", "0 b"}}},
      {"index_bitmap_containers",
       containerTable,
       {{"file-index.bitmap.columns", "spaced,runs,sparse"}}},
      {"index_bitmap_resize",
       resizeTable,
       {{"file-index.bitmap.columns", "resized,unresized"},
        {"file-index.bitmap.resized.version", "1"},
        {"file-index.bitmap.unresized.version", "1"}}},
      // 'm[d]' has only zeros, which take no bits, and 'm[z]' has no values:
      // the map has no key 'z'.
      {"index_bsi",
       indexTable,
       {{"file-index.bsi.columns", "ti,si,i,l,dt,ts,ts6,dec,m[b],m[d],m[z]"}}},
      // The chunks of the dictionaries of 'ti' and 'i' hold three values each,
      // those of 's' hold up to 20 bytes of values after their first, and
      // those of 'l' hold one value each, as Java's int cast makes 4 GB 0
      // bytes.
      // The positions of the one value of 'm[c]' take one bit, and those of the
      // no values of 'm[z]' take 64.
      {"index_range_bitmap",
       indexTable,
       {{"file-index.range-bitmap.columns",
         "b,ti,si,i,l,f,d,s,dt,ts,ts6,dec,m[a],m[c],m[z]"},
        {"file-index.range-bitmap.ti.chunk-size", "2 b"},
        {"file-index.range-bitmap.i.chunk-size", "8 b"},
        {"file-index.range-bitmap.s.chunk-size", "20 b"},
        {"file-index.range-bitmap.l.chunk-size", "4 gb"}}},
  };
  std::vector<std::string> formats{"parquet"};
#ifdef VELOX_ENABLE_NIMBLE
  formats.emplace_back("nimble");
#endif
  for (const auto& testData : testSettings) {
    for (const auto& format : formats) {
      SCOPED_TRACE(
          fmt::format("{}, format {}", testData.debugString(), format));
      tableDirectory_ = common::testutil::TempDirectoryPath::create();
      auto options = testData.options;
      options["file.format"] = format;
      // Writes the rows of the data file in batches, which the indexes take
      // one after another.
      const auto& table = testData.table;
      std::vector<RowVectorPtr> batches;
      for (vector_size_t firstRow = 0; firstRow < table.numRows;
           firstRow += table.batchSize) {
        batches.emplace_back(table.makeRows(
            firstRow, std::min(table.batchSize, table.numRows - firstRow)));
      }
      const auto written = write(
          makeHandle({
              .rowType = table.rowType,
              .timestampPrecisions = table.timestampPrecisions,
              .options = options,
          }),
          batches);
      ASSERT_EQ(written.messages.size(), 1);
      ASSERT_EQ(written.messages[0].dataIncrement.newFiles.size(), 1);
      const auto& file = written.messages[0].dataIncrement.newFiles[0];

      const auto& expected = fixture(testData.name);
      std::string index;
      std::string expectedIndex;
      if (expected.count("embeddedIndex") > 0) {
        ASSERT_TRUE(file.embeddedIndex.has_value());
        EXPECT_THAT(file.extraFiles, testing::IsEmpty());
        index = *file.embeddedIndex;
        expectedIndex =
            folly::unhexlify(expected.at("embeddedIndex").asString());
      } else {
        EXPECT_EQ(file.embeddedIndex, std::nullopt);
        const auto indexFileName = file.fileName + ".index";
        EXPECT_THAT(file.extraFiles, testing::ElementsAre(indexFileName));
        index = readFileBytes(written.paths.at(indexFileName));
        expectedIndex = folly::unhexlify(expected.at("indexFile").asString());
      }
      // The format lists the indexes in another order than Paimon Java, which
      // lists them in the order of its hash maps, but each has the same bytes.
      const auto indexes = parseFileIndex(index);
      EXPECT_EQ(indexes, parseFileIndex(expectedIndex));
      EXPECT_EQ(index.size(), expectedIndex.size());
      if (indexes.size() == 1 && indexes.begin()->second.size() == 1) {
        EXPECT_EQ(folly::hexlify(index), folly::hexlify(expectedIndex));
      }
      // The data file has the size of what the writer wrote to it.
      EXPECT_EQ(
          file.fileSize,
          std::filesystem::file_size(written.paths.at(file.fileName)));
    }
  }
}

TEST_F(PaimonDataSinkTest, fileIndexThreshold) {
  struct TestParam {
    std::string threshold;
    bool embedded;

    std::string debugString() const {
      return fmt::format("threshold {}, embedded {}", threshold, embedded);
    }
  };
  // The metadata embeds the 60 bytes of the index of case 'index_single'
  // unless they are more than 'file-index.in-manifest-threshold'.
  const auto expected =
      folly::unhexlify(fixture("index_single").at("indexFile").asString());
  ASSERT_EQ(expected.size(), 60);
  const std::vector<TestParam> testSettings = {{"60 b", true}, {"59 b", false}};
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    tableDirectory_ = common::testutil::TempDirectoryPath::create();
    const auto written = write(
        makeHandle({
            .rowType = indexTableType(),
            .timestampPrecisions = {{"ts", 3}, {"ts6", 6}},
            .options =
                {
                    {"file-index.bloom-filter.columns", "i"},
                    {"file-index.bloom-filter.i.items", "5"},
                    {"file-index.in-manifest-threshold", testData.threshold},
                },
        }),
        {makeIndexRows(0, 30)});
    ASSERT_EQ(written.messages.size(), 1);
    ASSERT_EQ(written.messages[0].dataIncrement.newFiles.size(), 1);
    const auto& file = written.messages[0].dataIncrement.newFiles[0];
    if (testData.embedded) {
      EXPECT_EQ(file.embeddedIndex, expected);
      EXPECT_THAT(file.extraFiles, testing::IsEmpty());
    } else {
      EXPECT_EQ(file.embeddedIndex, std::nullopt);
      const auto indexFileName = file.fileName + ".index";
      EXPECT_THAT(file.extraFiles, testing::ElementsAre(indexFileName));
      EXPECT_EQ(readFileBytes(written.paths.at(indexFileName)), expected);
    }
  }
}

TEST_F(PaimonDataSinkTest, bsiIndexValues) {
  // Paimon Java's bsi index takes the unscaled long of a DECIMAL value, which
  // a DECIMAL of a precision above 18 has when it fits in a long. Parquet
  // files take such decimals, and Nimble files do not.
  const auto rowType = ROW({{"l", BIGINT()}, {"dec", DECIMAL(20, 2)}});
  const auto makeRows =
      [&](const std::vector<std::optional<int64_t>>& longs,
          const std::vector<std::optional<int128_t>>& decimals) {
        return makeRowVector(
            rowType->names(),
            {makeNullableFlatVector<int64_t>(longs),
             makeNullableFlatVector<int128_t>(decimals, DECIMAL(20, 2))});
      };
  const auto makeIndexHandle = [&]() {
    return makeHandle({
        .rowType = rowType,
        .options =
            {{"file-index.bsi.columns", "l,dec"},
             {"file-index.in-manifest-threshold", "1 mb"}},
    });
  };
  constexpr auto kMaxLong = std::numeric_limits<int64_t>::max();
  constexpr auto kMinLong = std::numeric_limits<int64_t>::min();
  {
    tableDirectory_ = common::testutil::TempDirectoryPath::create();
    const std::vector<std::optional<int64_t>> values{
        0, -1, kMaxLong, std::nullopt, kMinLong + 1, 12'345};
    const auto written = write(
        makeIndexHandle(),
        {makeRows(
            values,
            std::vector<std::optional<int128_t>>(
                values.begin(), values.end()))});
    ASSERT_EQ(written.messages.size(), 1);
    ASSERT_EQ(written.messages[0].dataIncrement.newFiles.size(), 1);
    const auto& file = written.messages[0].dataIncrement.newFiles[0];
    ASSERT_TRUE(file.embeddedIndex.has_value());
    const auto indexes = parseFileIndex(*file.embeddedIndex);
    ASSERT_EQ(indexes.size(), 2);
    EXPECT_EQ(indexes.at("dec").at("bsi"), indexes.at("l").at("bsi"));
  }
  // Java fails to make a long of a larger decimal, and to negate the smallest
  // long.
  {
    tableDirectory_ = common::testutil::TempDirectoryPath::create();
    VELOX_ASSERT_THROW(
        write(
            makeIndexHandle(),
            {makeRows({1, 2}, {1, static_cast<int128_t>(kMaxLong) + 1})}),
        "Paimon bsi index must have DECIMAL values whose unscaled values fit "
        "in a BIGINT: dec");
  }
  {
    tableDirectory_ = common::testutil::TempDirectoryPath::create();
    VELOX_ASSERT_THROW(
        write(makeIndexHandle(), {makeRows({1, kMinLong}, {1, 2})}),
        "Paimon bsi index must not have the smallest BIGINT value: l");
  }
}

TEST_F(PaimonDataSinkTest, partitions) {
  // Rows of two partitions and of four buckets go to a writer per bucket of a
  // partition, and the messages hold the partitions as BinaryRows.
  const auto handle = makeHandle({
      .partitionKeys = {"dt", "hr"},
      .options = {{"bucket", "4"}, {"bucket-key", "id"}},
      .overwrite = true,
  });
  const std::vector<RowVectorPtr> batches = {
      makeRows(0, 100, "2024-01-01", 10),
      makeRows(100, 100, std::nullopt, 11),
      makeRows(200, 100, "2024-01-01", 10),
  };
  const auto written = write(handle, batches);
  ASSERT_EQ(written.messages.size(), 8);
  std::set<std::pair<std::string, int32_t>> buckets;
  for (const auto& message : written.messages) {
    buckets.emplace(folly::hexlify(message.partition), message.bucket);
    EXPECT_EQ(message.totalBuckets, 4);
    ASSERT_EQ(message.dataIncrement.newFiles.size(), 1);
    const auto& file = message.dataIncrement.newFiles[0];
    EXPECT_THAT(
        written.paths.at(file.fileName),
        testing::EndsWith(
            fmt::format("/bucket-{}/{}", message.bucket, file.fileName)));
  }
  auto writer = PaimonBinaryWriter::row(2);
  writer.writeBinary(0, "2024-01-01");
  writer.writeInt(1, 10);
  const auto firstPartition =
      folly::hexlify(PaimonBinaryRow::serialize(2, writer.complete()));
  writer.reset();
  writer.setNullAt(0);
  writer.writeInt(1, 11);
  const auto secondPartition =
      folly::hexlify(PaimonBinaryRow::serialize(2, writer.complete()));
  std::set<std::pair<std::string, int32_t>> expectedBuckets;
  for (int32_t bucket = 0; bucket < 4; ++bucket) {
    expectedBuckets.emplace(firstPartition, bucket);
    expectedBuckets.emplace(secondPartition, bucket);
  }
  EXPECT_EQ(buckets, expectedBuckets);
  assertReadBack(written, batches);
}

TEST_F(PaimonDataSinkTest, charColumns) {
  // Paimon Java stores CHAR(n) values padded with spaces to n characters. The
  // sink pads a CHAR partition column 'c', a CHAR bucket key 'k' and a CHAR
  // column 'v' before it computes partitions and buckets and writes files.
  const auto rowType = ROW({
      {"id", BIGINT()},
      {"c", VARCHAR()},
      {"k", VARCHAR()},
      {"v", VARCHAR()},
  });
  const auto handle = makeHandle({
      .rowType = rowType,
      .charLengths = {{"c", 4}, {"k", 3}, {"v", 5}},
      .partitionKeys = {"c"},
      .options = {{"bucket", "4"}, {"bucket-key", "k"}},
      .overwrite = true,
  });
  const auto rows = makeRowVector(
      rowType->names(),
      {
          makeFlatVector<int64_t>({1, 2}),
          makeFlatVector<std::string>({"ab", "abcd"}),
          makeFlatVector<std::string>({"x", "xyz"}),
          makeNullableFlatVector<std::string>({"hi", std::nullopt}),
      });
  const auto padded = makeRowVector(
      rowType->names(),
      {
          makeFlatVector<int64_t>({1, 2}),
          makeFlatVector<std::string>({"ab  ", "abcd"}),
          makeFlatVector<std::string>({"x  ", "xyz"}),
          makeNullableFlatVector<std::string>({"hi   ", std::nullopt}),
      });
  const auto written = write(handle, {rows});
  assertReadBack(written, {padded});

  // The partitions and the buckets are those of the padded values.
  PaimonBucketFunction bucketFunction(
      PaimonBucketFunctionType::kDefault, 4, {{2, VARCHAR()}}, {});
  std::vector<uint32_t> paddedBuckets;
  bucketFunction.partition(*padded, paddedBuckets);
  std::set<std::pair<std::string, int32_t>> expected;
  const std::vector<std::string> partitions = {"ab  ", "abcd"};
  for (vector_size_t row = 0; row < 2; ++row) {
    auto writer = PaimonBinaryWriter::row(1);
    writer.writeBinary(0, partitions[row]);
    expected.emplace(
        folly::hexlify(PaimonBinaryRow::serialize(1, writer.complete())),
        static_cast<int32_t>(paddedBuckets[row]));
  }
  std::set<std::pair<std::string, int32_t>> actual;
  for (const auto& message : written.messages) {
    actual.emplace(folly::hexlify(message.partition), message.bucket);
  }
  EXPECT_EQ(actual, expected);
}

TEST_F(PaimonDataSinkTest, sequenceNumbers) {
  struct TestParam {
    std::string name;
    std::unordered_map<std::string, std::string> options;
    bool overwrite{false};
    bool restored{false};
    std::vector<std::pair<int64_t, int64_t>> sequenceNumbers;

    std::string debugString() const {
      return fmt::format("name {}", name);
    }
  };
  // Files of a restored bucket number their rows after the largest existing
  // sequence number, 41. Writes to unaware buckets and overwrites restore
  // nothing, and each file of a data-evolution table numbers its rows from 0.
  const std::vector<TestParam> testSettings = {
      {"fixed",
       {{"bucket", "1"}, {"bucket-key", "id"}},
       false,
       true,
       {{42, 44}, {45, 47}}},
      {"overwrite",
       {{"bucket", "1"}, {"bucket-key", "id"}},
       true,
       false,
       {{0, 2}, {3, 5}}},
      {"writeOnly",
       {{"bucket", "1"},
        {"bucket-key", "id"},
        {"bucket-append-ordered", "false"},
        {"write-only", "true"}},
       false,
       false,
       {{0, 2}, {3, 5}}},
      {"unaware", {}, false, false, {{0, 2}, {3, 5}}},
      {"dataEvolution",
       {{"bucket", "1"},
        {"bucket-key", "id"},
        {"data-evolution.enabled", "true"}},
       false,
       true,
       {{0, 2}, {0, 2}}},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    tableDirectory_ = common::testutil::TempDirectoryPath::create();
    auto options = testData.options;
    options["target-file-size"] = "1 b";
    const auto restore = std::make_shared<RecordingWriteRestore>(
        PaimonWriteRestore::Bucket{.totalBuckets = 1, .maxSequenceNumber = 41});
    const auto handle = makeHandle({
        .partitionKeys = {"dt"},
        .options = options,
        .overwrite = testData.overwrite,
        .restore = restore,
    });
    const std::vector<RowVectorPtr> batches = {
        makeRows(0, 3, "a", 0),
        makeRows(3, 3, "a", 0),
    };
    const auto written = write(handle, batches);
    ASSERT_EQ(written.messages.size(), 1);
    EXPECT_THAT(
        sequenceNumbers(written.messages[0]),
        testing::ElementsAreArray(testData.sequenceNumbers));
    auto partition = PaimonBinaryWriter::row(1);
    partition.writeBinary(0, "a");
    if (testData.restored) {
      EXPECT_THAT(
          restore->requests(),
          testing::ElementsAre(
              RecordingWriteRestore::Request{
                  std::string(partition.complete()), 0}));
    } else {
      EXPECT_THAT(restore->requests(), testing::IsEmpty());
    }
  }
}

TEST_F(PaimonDataSinkTest, bucketMismatch) {
  // The existing files of a bucket were written with 2 buckets, and the table
  // has 4. Paimon Java names the partition with the default
  // 'partition.default-name' and without escaping.
  const auto restore = std::make_shared<RecordingWriteRestore>(
      PaimonWriteRestore::Bucket{.totalBuckets = 2, .maxSequenceNumber = 7});
  {
    const auto handle = makeHandle({
        .options = {{"bucket", "4"}, {"bucket-key", "id"}},
        .restore = restore,
    });
    VELOX_ASSERT_THROW(
        write(handle, {makeRows(0, 1, "a", 0)}),
        "Try to write table with a new bucket num 4, but the previous bucket "
        "num is 2. Please switch to batch mode, and perform INSERT OVERWRITE "
        "to rescale current data layout first.");
  }
  {
    const auto handle = makeHandle({
        .partitionKeys = {"dt", "hr"},
        .options =
            {{"bucket", "4"},
             {"bucket-key", "id"},
             {"partition.default-name", "custom"}},
        .restore = restore,
    });
    VELOX_ASSERT_THROW(
        write(handle, {makeRows(0, 1, "a/b=c", 7)}),
        "Try to write partition {dt=a/b=c, hr=7} with a new bucket num 4, but "
        "the previous bucket num is 2.");
    VELOX_ASSERT_THROW(
        write(handle, {makeRows(0, 1, std::nullopt, 7)}),
        "Try to write partition {dt=__DEFAULT_PARTITION__, hr=7} with a new "
        "bucket num 4");
  }
}

TEST_F(PaimonDataSinkTest, rotation) {
  // Files roll over at 'target-file-size' inside fixed buckets too, and not
  // before it.
  for (const auto* targetFileSize : {"1 b", "256 mb"}) {
    SCOPED_TRACE(targetFileSize);
    tableDirectory_ = common::testutil::TempDirectoryPath::create();
    const auto handle = makeHandle({
        .options =
            {{"bucket", "1"},
             {"bucket-key", "id"},
             {"target-file-size", targetFileSize}},
        .overwrite = true,
    });
    const std::vector<RowVectorPtr> batches = {
        makeRows(0, 10, "a", 0),
        makeRows(10, 10, "a", 0),
        makeRows(20, 10, "a", 0),
    };
    const auto written = write(handle, batches);
    ASSERT_EQ(written.messages.size(), 1);
    std::vector<std::string> names;
    for (const auto& file : written.messages[0].dataIncrement.newFiles) {
      names.emplace_back(maskUuid(file.fileName));
    }
    if (std::string_view(targetFileSize) == "1 b") {
      EXPECT_THAT(
          names,
          testing::ElementsAre(
              "data-<uuid>-0.parquet",
              "data-<uuid>-1.parquet",
              "data-<uuid>-2.parquet"));
    } else {
      EXPECT_THAT(names, testing::ElementsAre("data-<uuid>-0.parquet"));
    }
    assertReadBack(written, batches);
  }
}

// Returns the columns of the data files of a table of the columns 'tableType'
// with the primary key (name, id), with their field IDs: the _KEY_ columns of
// the primary key unless 'thinMode', _SEQUENCE_NUMBER, _VALUE_KIND, and the
// columns of the table with the field IDs of makeFieldIds().
std::pair<RowTypePtr, std::vector<PaimonFieldId>> primaryKeyFileColumns(
    const RowType& tableType,
    bool thinMode) {
  const auto tableFieldIds = makeFieldIds(tableType);
  std::vector<std::string> names;
  std::vector<TypePtr> types;
  std::vector<PaimonFieldId> fieldIds;
  if (!thinMode) {
    for (const auto* key : {"name", "id"}) {
      const auto index = tableType.getChildIdx(key);
      names.emplace_back(fmt::format("_KEY_{}", key));
      types.emplace_back(tableType.childAt(index));
      fieldIds.push_back(
          {PaimonSpecialFields::keyFieldId(tableFieldIds[index].id), {}});
    }
  }
  names.emplace_back("_SEQUENCE_NUMBER");
  types.emplace_back(BIGINT());
  fieldIds.push_back({PaimonSpecialFields::kSequenceNumberFieldId, {}});
  names.emplace_back("_VALUE_KIND");
  types.emplace_back(TINYINT());
  fieldIds.push_back({PaimonSpecialFields::kValueKindFieldId, {}});
  for (column_index_t i = 0; i < tableType.size(); ++i) {
    names.emplace_back(tableType.nameOf(i));
    types.emplace_back(tableType.childAt(i));
    fieldIds.emplace_back(tableFieldIds[i]);
  }
  return {ROW(std::move(names), std::move(types)), std::move(fieldIds)};
}

TEST_F(PaimonDataSinkTest, primaryKeyFiles) {
  struct TestParam {
    // Name of the fixture, which Paimon Java wrote with the options of the
    // case. The Nimble cases compare with the Parquet fixtures of the same
    // options, whose files take the same statistics.
    std::string name;
    std::unordered_map<std::string, std::string> options;
    dwio::common::FileFormat format{dwio::common::FileFormat::PARQUET};

    std::string debugString() const {
      return fmt::format("name {}, format {}", name, format);
    }
  };
  const std::vector<TestParam> testSettings = {
      {"pk_deduplicate",
       {{"rowkind.field", "kind"},
        {"file-index.bloom-filter.columns", "tag"},
        {"file-index.bloom-filter.tag.items", "5"}}},
#ifdef VELOX_ENABLE_NIMBLE
      {"pk_deduplicate",
       {{"file.format", "nimble"},
        {"rowkind.field", "kind"},
        {"file-index.bloom-filter.columns", "tag"},
        {"file-index.bloom-filter.tag.items", "5"}},
       dwio::common::FileFormat::NIMBLE},
#endif
      {"pk_first_row",
       {{"merge-engine", "first-row"}, {"rowkind.field", "kind"}}},
      {"pk_partial_update",
       {{"merge-engine", "partial-update"},
        {"partial-update.remove-record-on-delete", "true"},
        {"rowkind.field", "kind"}}},
      {"pk_partial_update_groups",
       {{"merge-engine", "partial-update"},
        {"fields.seq.sequence-group", "price,tag"},
        {"rowkind.field", "kind"}}},
      {"pk_aggregation",
       {{"merge-engine", "aggregation"},
        {"fields.v.aggregate-function", "sum"},
        {"fields.price.aggregate-function", "max"},
        {"fields.price.ignore-retract", "true"},
        {"rowkind.field", "kind"}}},
      {"pk_aggregation_remove_on_delete",
       {{"merge-engine", "aggregation"},
        {"fields.v.aggregate-function", "sum"},
        {"aggregation.remove-record-on-delete", "true"},
        {"rowkind.field", "kind"}}},
      // Paimon Java sorts the rows of a key by ascending sequence fields when
      // it writes them, whatever 'sequence.field.sort-order' says.
      {"pk_sequence_field",
       {{"sequence.field", "seq"},
        {"sequence.field.sort-order", "descending"},
        {"rowkind.field", "kind"}}},
      {"pk_thin", {{"data-file.thin-mode", "true"}, {"rowkind.field", "kind"}}},
      {"pk_ignore_delete",
       {{"ignore-delete", "true"}, {"rowkind.field", "kind"}}},
      {"pk_ignore_update_before",
       {{"ignore-update-before", "true"}, {"rowkind.field", "kind"}}},
      {"pk_first_columns",
       {{"metadata.stats-mode", "full"},
        {"metadata.stats-keep-first-n-columns", "2"},
        {"rowkind.field", "kind"}}},
#ifdef VELOX_ENABLE_NIMBLE
      {"pk_first_columns",
       {{"file.format", "nimble"},
        {"metadata.stats-mode", "full"},
        {"metadata.stats-keep-first-n-columns", "2"},
        {"rowkind.field", "kind"}},
       dwio::common::FileFormat::NIMBLE},
#endif
  };
  const auto tableType = primaryKeyTableType();
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    tableDirectory_ = common::testutil::TempDirectoryPath::create();
    auto options = testData.options;
    options["bucket"] = "1";
    // Paimon Java wrote the fixtures with 'write-only', so it did not compact
    // them.
    options.emplace("write-only", "true");
    const auto handle = makeHandle({
        .rowType = tableType,
        .primaryKeys = {"name", "id"},
        .options = options,
        .restore = std::make_shared<RecordingWriteRestore>(
            PaimonWriteRestore::Bucket{}),
    });
    const auto& expected = fixture(testData.name);
    const auto written =
        write(handle, {makeFixtureRows(tableType, expected.at("input"))});
    ASSERT_EQ(written.messages.size(), 1);
    const auto& message = written.messages[0];
    EXPECT_EQ(message.bucket, 0);
    EXPECT_EQ(message.totalBuckets, 1);
    EXPECT_THAT(message.dataIncrement.changelogFiles, testing::IsEmpty());
    const auto& files = message.dataIncrement.newFiles;
    const auto& expectedFiles = expected.at("files");
    ASSERT_EQ(files.size(), expectedFiles.size());
    const bool thinMode = options.contains("data-file.thin-mode");
    const auto [fileType, fileFieldIds] =
        primaryKeyFileColumns(*tableType, thinMode);
    // The rows of the files as Paimon Java reads them: their sequence numbers,
    // row kinds and columns.
    std::vector<std::string> rowNames{"_SEQUENCE_NUMBER", "_VALUE_KIND"};
    std::vector<TypePtr> rowTypes{BIGINT(), TINYINT()};
    for (column_index_t i = 0; i < tableType->size(); ++i) {
      rowNames.emplace_back(tableType->nameOf(i));
      rowTypes.emplace_back(tableType->childAt(i));
    }
    const auto rowType = ROW(rowNames, rowTypes);
    std::vector<RowVectorPtr> readBack;
    for (size_t i = 0; i < files.size(); ++i) {
      const auto& file = files[i];
      const auto& expectedFile = expectedFiles[i];
      SCOPED_TRACE(file.fileName);
      auto expectedName = expectedFile.at("fileName").asString();
      if (testData.format == dwio::common::FileFormat::NIMBLE) {
        expectedName.replace(
            expectedName.rfind('.'), std::string::npos, ".nimble");
      }
      EXPECT_EQ(maskUuid(file.fileName), expectedName);
      EXPECT_EQ(file.rowCount, expectedFile.at("rowCount").asInt());
      EXPECT_EQ(
          folly::hexlify(file.minKey), expectedFile.at("minKey").asString());
      EXPECT_EQ(
          folly::hexlify(file.maxKey), expectedFile.at("maxKey").asString());
      assertStats(file.keyStats, expectedFile.at("keyStats"));
      assertValueStats(file, expectedFile);
      EXPECT_EQ(
          file.minSequenceNumber, expectedFile.at("minSequenceNumber").asInt());
      EXPECT_EQ(
          file.maxSequenceNumber, expectedFile.at("maxSequenceNumber").asInt());
      EXPECT_EQ(file.deleteRowCount, expectedFile.at("deleteRowCount").asInt());
      EXPECT_EQ(file.level, expectedFile.at("level").asInt());
      EXPECT_EQ(file.fileSource, PaimonDataFile::Source::kAppend);
      EXPECT_EQ(file.schemaId, 3);
      EXPECT_THAT(file.extraFiles, testing::IsEmpty());
      const auto& embeddedIndex = expectedFile.at("embeddedIndex");
      EXPECT_EQ(
          file.embeddedIndex.has_value()
              ? std::optional<std::string>(folly::hexlify(*file.embeddedIndex))
              : std::nullopt,
          embeddedIndex.isNull()
              ? std::nullopt
              : std::optional<std::string>(embeddedIndex.asString()));
      EXPECT_EQ(
          file.fileSize,
          std::filesystem::file_size(written.paths.at(file.fileName)));

      const auto fileRows = readDataFile(
          written.paths.at(file.fileName),
          testData.format,
          fileType,
          fileFieldIds);
      std::vector<VectorPtr> columns;
      columns.reserve(rowNames.size());
      for (const auto& name : rowNames) {
        columns.emplace_back(fileRows->childAt(name));
      }
      velox::test::assertEqualVectors(
          makeFixtureRows(rowType, expectedFile.at("rows")),
          makeRowVector(rowNames, columns));
      // The _KEY_ columns copy the primary key columns.
      if (!thinMode) {
        velox::test::assertEqualVectors(
            fileRows->childAt("name"), fileRows->childAt("_KEY_name"));
        velox::test::assertEqualVectors(
            fileRows->childAt("id"), fileRows->childAt("_KEY_id"));
      }
      // A merge read keeps the INSERT and UPDATE_AFTER rows of the files,
      // which have one row per key.
      std::vector<vector_size_t> kept;
      const auto* kinds =
          fileRows->childAt("_VALUE_KIND")->asFlatVector<int8_t>();
      for (vector_size_t row = 0; row < fileRows->size(); ++row) {
        const auto kind = paimonRowKindFromValue(kinds->valueAt(row));
        if (kind == PaimonRowKind::kInsert ||
            kind == PaimonRowKind::kUpdateAfter) {
          kept.push_back(row);
        }
      }
      std::vector<VectorPtr> tableColumns;
      tableColumns.reserve(tableType->size());
      for (const auto& name : tableType->names()) {
        tableColumns.emplace_back(fileRows->childAt(name));
      }
      const auto tableRows = makeRowVector(tableType->names(), tableColumns);
      const auto numKept = static_cast<vector_size_t>(kept.size());
      auto keptRows = std::static_pointer_cast<RowVector>(
          BaseVector::create(tableType, numKept, pool()));
      for (vector_size_t j = 0; j < numKept; ++j) {
        keptRows->copy(tableRows.get(), j, kept[j], 1);
      }
      readBack.emplace_back(std::move(keptRows));
    }
    assertPrimaryKeyReadBack(written, options, readBack);
  }
}

TEST_F(PaimonDataSinkTest, primaryKeySequenceNumbers) {
  // The rows of a restored bucket take the sequence numbers after the largest
  // existing one, 41, in the order of the rows over the batches. A merged row
  // takes that of the last row of its key.
  const auto restore = std::make_shared<RecordingWriteRestore>(
      PaimonWriteRestore::Bucket{.totalBuckets = 1, .maxSequenceNumber = 41});
  const auto tableType = primaryKeyTableType();
  const auto handle = makeHandle({
      .rowType = tableType,
      .primaryKeys = {"name", "id"},
      .options = {{"bucket", "1"}},
      .restore = restore,
  });
  const auto makeBatch = [&](const std::vector<int64_t>& ids,
                             const std::vector<int32_t>& values) {
    const auto numRows = static_cast<vector_size_t>(ids.size());
    return makeRowVector(
        tableType->names(),
        {
            makeFlatVector<int64_t>(ids),
            makeConstant<std::string>("a", numRows),
            makeNullConstant(TypeKind::BIGINT, numRows),
            makeFlatVector<int32_t>(values),
            makeNullConstant(TypeKind::DOUBLE, numRows),
            makeNullConstant(TypeKind::VARCHAR, numRows),
            makeConstant<std::string>("+I", numRows),
        });
  };
  const auto written =
      write(handle, {makeBatch({1, 2}, {10, 20}), makeBatch({1}, {30})});
  ASSERT_EQ(written.messages.size(), 1);
  EXPECT_THAT(
      sequenceNumbers(written.messages[0]),
      testing::ElementsAre(std::pair<int64_t, int64_t>{43, 44}));
  EXPECT_THAT(
      restore->requests(),
      testing::ElementsAre(
          RecordingWriteRestore::Request{
              std::string(PaimonBinaryWriter::row(0).complete()), 0}));
  const auto& file = written.messages[0].dataIncrement.newFiles[0];
  const auto [fileType, fileFieldIds] =
      primaryKeyFileColumns(*tableType, /*thinMode=*/false);
  const auto fileRows = readDataFile(
      written.paths.at(file.fileName),
      dwio::common::FileFormat::PARQUET,
      fileType,
      fileFieldIds);
  velox::test::assertEqualVectors(
      makeFlatVector<int64_t>({44, 43}), fileRows->childAt("_SEQUENCE_NUMBER"));
  velox::test::assertEqualVectors(
      makeFlatVector<int32_t>({30, 20}), fileRows->childAt("v"));
}

TEST_F(PaimonDataSinkTest, primaryKeyWriteBuffer) {
  // Rows that take 'write-buffer-size' go to a data file before the next
  // batch, so a write buffer of a byte writes a data file per batch, and a
  // key in two batches has a row in each file. The metadata of each file, as
  // the commit message holds it, describes the rows of the file.
  const auto tableType = primaryKeyTableType();
  const std::unordered_map<std::string, std::string> options{
      {"bucket", "1"}, {"write-buffer-size", "1 b"}};
  const auto handle = makeHandle({
      .rowType = tableType,
      .primaryKeys = {"name", "id"},
      .options = options,
      .restore =
          std::make_shared<RecordingWriteRestore>(PaimonWriteRestore::Bucket{}),
  });
  const auto makeBatch = [&](const std::vector<std::string>& names,
                             const std::vector<int32_t>& values) {
    const auto numRows = static_cast<vector_size_t>(names.size());
    return makeRowVector(
        tableType->names(),
        {
            makeConstant<int64_t>(1, numRows),
            makeFlatVector<std::string>(names),
            makeNullConstant(TypeKind::BIGINT, numRows),
            makeFlatVector<int32_t>(values),
            makeNullConstant(TypeKind::DOUBLE, numRows),
            makeNullConstant(TypeKind::VARCHAR, numRows),
            makeConstant<std::string>("+I", numRows),
        });
  };
  const auto written = write(
      handle,
      {makeBatch({"b", "a"}, {10, 20}), makeBatch({"c", "a"}, {30, 40})});
  ASSERT_EQ(written.messages.size(), 1);
  const auto& files = written.messages[0].dataIncrement.newFiles;
  ASSERT_EQ(files.size(), 2);
  std::vector<std::string> names;
  names.reserve(files.size());
  for (const auto& file : files) {
    names.emplace_back(maskUuid(file.fileName));
  }
  EXPECT_THAT(
      names,
      testing::ElementsAre("data-<uuid>-0.parquet", "data-<uuid>-1.parquet"));
  EXPECT_THAT(
      sequenceNumbers(written.messages[0]),
      testing::ElementsAre(
          std::pair<int64_t, int64_t>{0, 1},
          std::pair<int64_t, int64_t>{2, 3}));
  const auto [fileType, fileFieldIds] =
      primaryKeyFileColumns(*tableType, /*thinMode=*/false);
  const auto serializeKey = [](const std::string& name) {
    auto key = PaimonBinaryWriter::row(2);
    key.writeBinary(0, name);
    key.writeLong(1, 1);
    return PaimonBinaryRow::serialize(2, key.complete());
  };
  const std::vector<std::vector<std::string>> expectedNames = {
      {"a", "b"}, {"a", "c"}};
  for (size_t i = 0; i < files.size(); ++i) {
    const auto& file = files[i];
    SCOPED_TRACE(file.fileName);
    const auto& path = written.paths.at(file.fileName);
    const auto fileRows = readDataFile(
        path, dwio::common::FileFormat::PARQUET, fileType, fileFieldIds);
    velox::test::assertEqualVectors(
        makeFlatVector<std::string>(expectedNames[i]),
        fileRows->childAt("name"));

    EXPECT_EQ(file.fileSize, std::filesystem::file_size(path));
    EXPECT_EQ(file.rowCount, fileRows->size());
    EXPECT_EQ(file.minKey, serializeKey(expectedNames[i].front()));
    EXPECT_EQ(file.maxKey, serializeKey(expectedNames[i].back()));
    const auto* fileSequenceNumbers =
        fileRows->childAt("_SEQUENCE_NUMBER")->asFlatVector<int64_t>();
    const auto [min, max] = std::minmax_element(
        fileSequenceNumbers->rawValues(),
        fileSequenceNumbers->rawValues() + fileRows->size());
    EXPECT_EQ(file.minSequenceNumber, *min);
    EXPECT_EQ(file.maxSequenceNumber, *max);
    EXPECT_EQ(file.schemaId, handle->schemaId());
    EXPECT_EQ(file.level, 0);
    EXPECT_EQ(file.deleteRowCount, 0);
    EXPECT_EQ(file.fileSource, PaimonDataFile::Source::kAppend);
  }
  // A read of the files by their metadata merges the 2 rows of key a.
  assertPrimaryKeyReadBack(
      written, options, {makeBatch({"a", "b", "c"}, {40, 10, 30})});
}

TEST_F(PaimonDataSinkTest, creationTimes) {
  // A file takes its creation time when it closes, not when the sink closes,
  // both for a primary-key and for an append-only table.
  struct TestParam {
    std::vector<std::string> primaryKeys;
    // Closes a file after each batch.
    std::unordered_map<std::string, std::string> options;

    std::string debugString() const {
      return fmt::format("primaryKeys [{}]", fmt::join(primaryKeys, ", "));
    }
  };
  const std::vector<TestParam> testSettings = {
      {{},
       {{"bucket", "1"}, {"bucket-key", "id"}, {"target-file-size", "1 b"}}},
      {{"id"}, {{"bucket", "1"}, {"write-buffer-size", "1 b"}}},
  };
  const auto rowType = ROW("id", BIGINT());
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    tableDirectory_ = common::testutil::TempDirectoryPath::create();
    const auto handle = makeHandle({
        .rowType = rowType,
        .primaryKeys = testData.primaryKeys,
        .options = testData.options,
        .restore = std::make_shared<RecordingWriteRestore>(
            PaimonWriteRestore::Bucket{}),
    });
    auto sink = connector_->createDataSink(
        rowType, handle, connectorQueryCtx_.get(), CommitStrategy::kNoCommit);
    const auto startTimeMs = localTimeNowMs();
    sink->appendData(makeRowVector({"id"}, {makeFlatVector<int64_t>({1})}));
    const auto firstFileTimeMs = localTimeNowMs();
    // The second file closes at a later millisecond.
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    sink->appendData(makeRowVector({"id"}, {makeFlatVector<int64_t>({2})}));
    EXPECT_TRUE(sink->finish());
    const auto written = decode(handle, sink->close());
    ASSERT_EQ(written.messages.size(), 1);
    const auto& files = written.messages[0].dataIncrement.newFiles;
    ASSERT_EQ(files.size(), 2);
    EXPECT_GE(files[0].creationTimeMs, startTimeMs);
    EXPECT_LE(files[0].creationTimeMs, firstFileTimeMs);
    EXPECT_GT(files[1].creationTimeMs, firstFileTimeMs);
    EXPECT_LE(files[1].creationTimeMs, localTimeNowMs());
  }
}

TEST_F(PaimonDataSinkTest, primaryKeyRollover) {
  // The merged rows of a flush go to the data files in batches of 1,024 rows,
  // and a file rolls over at 'target-file-size' after a batch. Each file then
  // has a range of keys after those of the file before.
  for (const auto* targetFileSize : {"1 b", "128 mb"}) {
    SCOPED_TRACE(targetFileSize);
    tableDirectory_ = common::testutil::TempDirectoryPath::create();
    const auto tableType = primaryKeyTableType();
    const auto handle = makeHandle({
        .rowType = tableType,
        .primaryKeys = {"name", "id"},
        .options = {{"bucket", "1"}, {"target-file-size", targetFileSize}},
        .restore = std::make_shared<RecordingWriteRestore>(
            PaimonWriteRestore::Bucket{}),
    });
    constexpr vector_size_t kNumRows{2'500};
    const auto batch = makeRowVector(
        tableType->names(),
        {
            makeFlatVector<int64_t>(
                kNumRows, [](auto row) { return kNumRows - row; }),
            makeConstant<std::string>("a", kNumRows),
            makeNullConstant(TypeKind::BIGINT, kNumRows),
            makeFlatVector<int32_t>(kNumRows, [](auto row) { return row; }),
            makeNullConstant(TypeKind::DOUBLE, kNumRows),
            makeNullConstant(TypeKind::VARCHAR, kNumRows),
            makeConstant<std::string>("+I", kNumRows),
        });
    const auto written = write(handle, {batch});
    ASSERT_EQ(written.messages.size(), 1);
    std::vector<int64_t> rowCounts;
    std::vector<std::string> minKeys;
    for (const auto& file : written.messages[0].dataIncrement.newFiles) {
      rowCounts.push_back(file.rowCount);
      minKeys.emplace_back(file.minKey);
    }
    if (std::string_view(targetFileSize) == "1 b") {
      EXPECT_THAT(rowCounts, testing::ElementsAre(1'024, 1'024, 452));
    } else {
      EXPECT_THAT(rowCounts, testing::ElementsAre(kNumRows));
    }
    // The keys of a file are (a, id) with ids from 1 up.
    auto key = PaimonBinaryWriter::row(2);
    for (size_t i = 0; i < minKeys.size(); ++i) {
      key.reset();
      key.writeBinary(0, "a");
      key.writeLong(1, static_cast<int64_t>(i * 1'024 + 1));
      EXPECT_EQ(minKeys[i], PaimonBinaryRow::serialize(2, key.complete()));
    }
    assertPrimaryKeyReadBack(written, {{"bucket", "1"}}, {batch});
  }
}

TEST_F(PaimonDataSinkTest, primaryKeyErrors) {
  const auto tableType = primaryKeyTableType();
  const auto makeBatch =
      [&](const std::vector<std::optional<std::string>>& names,
          const std::vector<std::optional<std::string>>& kinds) {
        const auto numRows = static_cast<vector_size_t>(names.size());
        return makeRowVector(
            tableType->names(),
            {
                makeConstant<int64_t>(1, numRows),
                makeNullableFlatVector<std::string>(names),
                makeNullConstant(TypeKind::BIGINT, numRows),
                makeConstant<int32_t>(0, numRows),
                makeNullConstant(TypeKind::DOUBLE, numRows),
                makeNullConstant(TypeKind::VARCHAR, numRows),
                makeNullableFlatVector<std::string>(kinds),
            });
      };
  struct TestParam {
    std::unordered_map<std::string, std::string> options;
    RowVectorPtr batch;
    std::string error;

    std::string debugString() const {
      return error;
    }
  };
  const std::vector<TestParam> testSettings = {
      // Paimon Java checks the rows of a key against its merge engine only when
      // they meet in the write buffer.
      {{{"merge-engine", "first-row"},
        {"rowkind.field", "kind"},
        {"write-only", "true"}},
       makeBatch({"a", "a"}, {"+I", "-D"}),
       "Paimon first-row table cannot merge a DELETE or UPDATE_BEFORE row "
       "unless 'ignore-delete' is true"},
      {{{"merge-engine", "partial-update"}, {"rowkind.field", "kind"}},
       makeBatch({"a", "a"}, {"+I", "-U"}),
       "Paimon partial-update table cannot merge a DELETE or UPDATE_BEFORE "
       "row"},
      {{{"rowkind.field", "kind"}},
       makeBatch({"a", std::nullopt}, {"+I", "+I"}),
       "Paimon primary key column must not be null: name"},
      {{{"rowkind.field", "kind"}},
       makeBatch({"a"}, {"+X"}),
       "Paimon row kind must be +I, -U, +U or -D: +X"},
      {{{"rowkind.field", "kind"}},
       makeBatch({"a"}, {std::nullopt}),
       "Paimon row kind column must not be null: kind"},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    tableDirectory_ = common::testutil::TempDirectoryPath::create();
    auto options = testData.options;
    options["bucket"] = "1";
    const auto handle = makeHandle({
        .rowType = tableType,
        .primaryKeys = {"name", "id"},
        .options = options,
        .restore = std::make_shared<RecordingWriteRestore>(
            PaimonWriteRestore::Bucket{}),
    });
    VELOX_ASSERT_THROW(write(handle, {testData.batch}), testData.error);
  }
  // Lone DELETE and UPDATE_BEFORE rows of their keys pass the merge engine by,
  // as in Paimon Java, and count as deleted rows.
  {
    tableDirectory_ = common::testutil::TempDirectoryPath::create();
    const auto handle = makeHandle({
        .rowType = tableType,
        .primaryKeys = {"name", "id"},
        .options =
            {{"bucket", "1"},
             {"merge-engine", "first-row"},
             {"rowkind.field", "kind"},
             {"write-only", "true"}},
        .restore = std::make_shared<RecordingWriteRestore>(
            PaimonWriteRestore::Bucket{}),
    });
    const auto written =
        write(handle, {makeBatch({"a", "b", "c"}, {"+I", "-D", "-U"})});
    ASSERT_EQ(written.messages.size(), 1);
    EXPECT_EQ(written.messages[0].dataIncrement.newFiles[0].deleteRowCount, 2);
  }
}

#ifdef VELOX_ENABLE_NIMBLE
// Appends the 'paimon.id' attribute of each node of 'type' in pre-order, or ""
// for a node without one.
void appendNimbleFieldIds(
    const facebook::nimble::Type& type,
    std::vector<std::string>& fieldIds) {
  std::string fieldId;
  for (const auto& [key, value] : type.attributes()) {
    if (key == PaimonSpecialFields::kFieldIdAttribute) {
      fieldId = value;
    }
  }
  fieldIds.emplace_back(std::move(fieldId));
  switch (type.kind()) {
    case facebook::nimble::Kind::Row:
      for (size_t i = 0; i < type.asRow().childrenCount(); ++i) {
        appendNimbleFieldIds(*type.asRow().childAt(i), fieldIds);
      }
      break;
    case facebook::nimble::Kind::Array:
      appendNimbleFieldIds(*type.asArray().elements(), fieldIds);
      break;
    case facebook::nimble::Kind::Map:
      appendNimbleFieldIds(*type.asMap().keys(), fieldIds);
      appendNimbleFieldIds(*type.asMap().values(), fieldIds);
      break;
    default:
      break;
  }
}

TEST_F(PaimonDataSinkTest, nimbleFieldIds) {
  const auto handle = makeHandle({
      .rowType = nestedRowType(),
      .fieldIds = nestedFieldIds(),
      .options = {{"file.format", "nimble"}},
  });
  const auto batches = std::vector<RowVectorPtr>{makeNestedRows()};
  const auto written = write(handle, batches);
  ASSERT_EQ(written.paths.size(), 1);
  const auto readFile =
      std::make_shared<LocalReadFile>(written.paths.begin()->second);
  const auto reader = facebook::nimble::ReaderBase::create(
      std::make_unique<dwio::common::BufferedInput>(
          readFile, FileIoContext{.pool = pool()}),
      dwio::common::ReaderOptions(pool(), /*scanSpec=*/nullptr));
  std::vector<std::string> fieldIds;
  appendNimbleFieldIds(*reader->nimbleSchema(), fieldIds);
  auto expected = nestedPreorderFieldIds();
  expected.insert(expected.begin(), "");
  EXPECT_EQ(fieldIds, expected);
  assertReadBack(written, batches);
}
#endif

#ifdef VELOX_ENABLE_PARQUET
// Appends the name of each node of 'node' in pre-order, which a reader that
// names nodes by their field IDs gives them.
void appendParquetNames(
    const dwio::common::TypeWithId& node,
    std::vector<std::string>& names) {
  names.emplace_back(
      static_cast<const parquet::ParquetTypeWithId&>(node).name_);
  for (uint32_t i = 0; i < node.size(); ++i) {
    appendParquetNames(*node.childAt(i), names);
  }
}

TEST_F(PaimonDataSinkTest, parquetFieldIds) {
  const auto handle = makeHandle({
      .rowType = nestedRowType(),
      .fieldIds = nestedFieldIds(),
  });
  const auto batches = std::vector<RowVectorPtr>{makeNestedRows()};
  const auto written = write(handle, batches);
  ASSERT_EQ(written.paths.size(), 1);
  const auto reader = parquetReader(written.paths.begin()->second);
  std::vector<std::string> names;
  for (uint32_t i = 0; i < reader->typeWithId()->size(); ++i) {
    appendParquetNames(*reader->typeWithId()->childAt(i), names);
  }
  EXPECT_EQ(names, nestedPreorderFieldIds());
  assertReadBack(written, batches);
}

TEST_F(PaimonDataSinkTest, parquetTimestamps) {
  // Paimon Java reads INT64 timestamps in milliseconds for precisions of 3 or
  // less and in microseconds for 4 to 6. Files whose timestamps need more,
  // or units of both, or whose precisions are unknown, store INT96.
  struct TestParam {
    std::vector<int32_t> precisions;
    bool nested{false};
    std::string expected;

    std::string debugString() const {
      return fmt::format(
          "precisions {}, nested {}", folly::join(",", precisions), nested);
    }
  };
  const std::vector<TestParam> testSettings = {
      {{0, 3}, false, "INT64 MILLIS"},
      {{4, 6}, false, "INT64 MICROS"},
      {{7}, false, "INT96"},
      {{9}, false, "INT96"},
      {{3, 6}, false, "INT96"},
      {{3}, true, "INT96"},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    tableDirectory_ = common::testutil::TempDirectoryPath::create();
    std::vector<std::string> names;
    std::vector<TypePtr> types;
    std::vector<VectorPtr> columns;
    std::unordered_map<std::string, int32_t> precisions;
    for (size_t i = 0; i < testData.precisions.size(); ++i) {
      const auto precision = testData.precisions[i];
      names.emplace_back(fmt::format("ts{}", i));
      types.emplace_back(TIMESTAMP());
      precisions.emplace(names.back(), precision);
      // Nanoseconds that the precision of the column keeps.
      uint64_t unit{1};
      for (int32_t digits = precision; digits < 9; ++digits) {
        unit *= 10;
      }
      columns.emplace_back(
          makeFlatVector<Timestamp>(
              {Timestamp(1'700'000'000, 123'456'789 / unit * unit),
               Timestamp(-1, 999'999'999 / unit * unit)}));
    }
    if (testData.nested) {
      names.emplace_back("nested");
      types.emplace_back(ARRAY(TIMESTAMP()));
      columns.emplace_back(
          makeArrayVector<Timestamp>({{Timestamp(1, 2)}, {Timestamp(3, 4)}}));
    }
    const auto rowType = ROW(names, types);
    const auto handle = makeHandle({
        .rowType = rowType,
        .timestampPrecisions = precisions,
    });
    const auto batches =
        std::vector<RowVectorPtr>{makeRowVector(names, columns)};
    const auto written = write(handle, batches);
    ASSERT_EQ(written.paths.size(), 1);
    const auto reader = parquetReader(written.paths.begin()->second);
    for (uint32_t i = 0; i < testData.precisions.size(); ++i) {
      const auto& node = static_cast<const parquet::ParquetTypeWithId&>(
          *reader->typeWithId()->childAt(i));
      std::string kind;
      if (node.parquetType_ == parquet::thrift::Type::INT96) {
        kind = "INT96";
      } else {
        ASSERT_EQ(node.parquetType_, parquet::thrift::Type::INT64);
        const auto unit =
            node.logicalType_->TIMESTAMP().value().unit()->getType();
        kind = unit == parquet::thrift::TimeUnit::Type::MILLIS
            ? "INT64 MILLIS"
            : (unit == parquet::thrift::TimeUnit::Type::MICROS ? "INT64 MICROS"
                                                               : "INT64 NANOS");
      }
      EXPECT_EQ(kind, testData.expected);
    }
    assertReadBack(written, batches);
  }
}

TEST_F(PaimonDataSinkTest, parquetCompression) {
  struct TestParam {
    std::unordered_map<std::string, std::string> options;
    common::CompressionKind expected;

    std::string debugString() const {
      return fmt::format(
          "expected {}", common::compressionKindToString(expected));
    }
  };
  const std::vector<TestParam> testSettings = {
      {{}, common::CompressionKind_ZSTD},
      {{{"file.compression", "snappy"}}, common::CompressionKind_SNAPPY},
      {{{"file.compression", "gzip"}, {"parquet.compression", "uncompressed"}},
       common::CompressionKind_NONE},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    tableDirectory_ = common::testutil::TempDirectoryPath::create();
    const auto handle = makeHandle({.options = testData.options});
    const auto batches =
        std::vector<RowVectorPtr>{makeRows(0, 10, "2024-01-01", 1)};
    const auto written = write(handle, batches);
    ASSERT_EQ(written.paths.size(), 1);
    const auto reader = parquetReader(written.paths.begin()->second);
    EXPECT_EQ(
        reader->fileMetaData().rowGroup(0).columnChunk(0).compression(),
        testData.expected);
    assertReadBack(written, batches);
  }
}
#endif

TEST_F(PaimonDataSinkTest, invalidSink) {
  const auto handle = makeHandle({});
  VELOX_ASSERT_THROW(
      connector_->createDataSink(
          ROW("id", BIGINT()),
          handle,
          connectorQueryCtx_.get(),
          CommitStrategy::kNoCommit),
      "Paimon write input must have the columns of the table");
  VELOX_ASSERT_THROW(
      connector_->createDataSink(
          handle->rowType(),
          handle,
          connectorQueryCtx_.get(),
          CommitStrategy::kTaskCommit),
      "Paimon writes do not support the commit strategy: TASK_COMMIT");
#ifdef VELOX_ENABLE_NIMBLE
  {
    const auto nimbleHandle = makeHandle({
        .rowType = ROW({{"id", BIGINT()}, {"prices", ARRAY(DECIMAL(38, 10))}}),
        .options = {{"file.format", "nimble"}},
    });
    VELOX_ASSERT_THROW(
        connector_->createDataSink(
            nimbleHandle->rowType(),
            nimbleHandle,
            connectorQueryCtx_.get(),
            CommitStrategy::kNoCommit),
        "Paimon writes of Nimble files do not support decimals of a precision "
        "over 18: prices");
  }
#endif
}

TEST_F(PaimonDataSinkTest, tableWriter) {
  // A table write plan writes the rows and returns the commit messages as
  // fragments.
  const auto handle = makeHandle({
      .partitionKeys = {"dt"},
      .options = {{"bucket", "2"}, {"bucket-key", "id"}},
      .overwrite = true,
  });
  const std::vector<RowVectorPtr> batches = {
      makeRows(0, 50, "x", 0),
      makeRows(50, 50, "y", 0),
  };
  const auto plan = exec::test::PlanBuilder()
                        .values(batches)
                        .startTableWriter()
                        .connectorId(kPaimonConnectorId)
                        .insertHandle(handle)
                        .endTableWriter()
                        .planNode();
  const auto result = exec::test::AssertQueryBuilder(plan).copyResults(pool());
  const auto* fragments =
      result->childAt(1)->asChecked<SimpleVector<StringView>>();
  std::vector<std::string> messages;
  for (vector_size_t row = 0; row < result->size(); ++row) {
    if (!fragments->isNullAt(row)) {
      messages.emplace_back(fragments->valueAt(row).str());
    }
  }
  const auto written = decode(handle, messages);
  EXPECT_EQ(written.messages.size(), 4);
  assertReadBack(written, batches);
}

} // namespace
} // namespace facebook::velox::connector::paimon

// Initializes folly, which gtest_main does not. The queries of these tests use
// folly singletons, such as the Timekeeper that a failed query waits on.
int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init{&argc, &argv, false};
  return RUN_ALL_TESTS();
}
