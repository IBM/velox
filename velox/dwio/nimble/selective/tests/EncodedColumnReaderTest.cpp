/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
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

#include "velox/dwio/nimble/selective/EncodedColumnReader.h"

#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/io/IoStatistics.h"
#include "velox/dwio/nimble/common/tests/GTestUtils.h"
#include "velox/dwio/nimble/common/tests/NimbleFileWriter.h"
#include "velox/dwio/nimble/selective/CustomColumnDecoder.h"
#include "velox/dwio/nimble/selective/EncodedValuesDecoder.h"
#include "velox/dwio/nimble/selective/SelectiveNimbleReader.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::nimble {
namespace {

using namespace facebook::velox;

// The payload the test decoder makes for one row: its decoded values, one for
// a scalar column.
struct DecodedRow {
  std::vector<int64_t> values;
};

// Number of batches made from deduplicated arrays, which have offsets.
int32_t& numDeduplicatedBatches() {
  static int32_t count{0};
  return count;
}

// Decodes the rows of 'stream'.
template <typename T>
std::vector<std::optional<T>> decodeStream(
    const EncodedStream& stream,
    const Encoding::Options& encodingOptions,
    memory::MemoryPool& pool) {
  const auto numRows = stream.rows.numRows();
  std::vector<T> decoded(numRows);
  std::vector<uint64_t> nulls(bits::nwords(numRows));
  EncodedValuesDecoder<T>{stream, encodingOptions, pool}.decode(
      stream.rows, decoded.data(), nulls.data(), /*keep=*/false);

  std::vector<std::optional<T>> values;
  values.reserve(numRows);
  for (uint32_t row = 0; row < numRows; ++row) {
    values.push_back(
        bits::isBitNull(nulls.data(), row) ? std::nullopt
                                           : std::optional<T>{decoded[row]});
  }
  return values;
}

// Decodes 'batch' into one DecodedRow per non-null row.
VectorPtr decodeBatch(
    EncodedBatch batch,
    const CustomColumnDecoderContext& context) {
  const auto decode = [&](int32_t stream, auto type) {
    return decodeStream<decltype(type)>(
        batch.streams.at(stream), batch.encodingOptions, *context.pool);
  };
  const auto& schema = *batch.schema;

  // A scalar column: a value per row.
  if (schema.isScalar()) {
    const auto values = decode(0, int64_t{});
    const auto numRows = static_cast<vector_size_t>(values.size());
    auto result = BaseVector::create<FlatVector<std::shared_ptr<void>>>(
        context.targetType, numRows, context.pool);
    for (vector_size_t row = 0; row < numRows; ++row) {
      if (!values[row].has_value()) {
        result->setNull(row, true);
        continue;
      }
      auto decoded = std::make_shared<DecodedRow>();
      decoded->values = {*values[row]};
      result->set(row, decoded);
    }
    return result;
  }

  // An array: the lengths, or offsets when deduplicated, have a row each.
  const auto rows = decode(0, uint32_t{});
  const auto numRows = static_cast<vector_size_t>(rows.size());
  auto result = BaseVector::create<FlatVector<std::shared_ptr<void>>>(
      context.targetType, numRows, context.pool);
  const auto setRow = [&](vector_size_t row, std::vector<int64_t> values) {
    auto decoded = std::make_shared<DecodedRow>();
    decoded->values = std::move(values);
    result->set(row, decoded);
  };

  // An array: its elements follow each other in row order.
  if (schema.isArray()) {
    const auto elements = decode(1, int64_t{});
    size_t next{0};
    for (vector_size_t row = 0; row < rows.size(); ++row) {
      if (!rows[row].has_value()) {
        result->setNull(row, true);
        continue;
      }
      std::vector<int64_t> values;
      values.reserve(*rows[row]);
      for (uint32_t i = 0; i < *rows[row]; ++i) {
        values.push_back(elements.at(next++).value());
      }
      setRow(row, std::move(values));
    }
    EXPECT_EQ(next, elements.size());
    return result;
  }

  // A deduplicated array: each row's offset is the index of its run in the
  // stripe. The batch's lengths start with the first row's run.
  ++numDeduplicatedBatches();
  const auto lengths = decode(1, uint32_t{});
  const auto elements = decode(2, int64_t{});
  std::vector<size_t> runStarts{0};
  for (const auto& length : lengths) {
    runStarts.push_back(runStarts.back() + length.value());
  }
  EXPECT_EQ(runStarts.back(), elements.size());
  std::optional<uint32_t> firstOffset;
  for (vector_size_t row = 0; row < numRows; ++row) {
    if (!rows[row].has_value()) {
      result->setNull(row, true);
      continue;
    }
    firstOffset = firstOffset.value_or(*rows[row]);
    const auto run = *rows[row] - *firstOffset;
    std::vector<int64_t> values;
    values.reserve(lengths.at(run).value());
    for (auto i = runStarts.at(run); i < runStarts.at(run + 1); ++i) {
      values.push_back(elements[i].value());
    }
    setRow(row, std::move(values));
  }
  return result;
}

// Accepts the columns the reader reads encoded.
bool acceptsColumn(const CustomColumnDecoderFilterContext& context) {
  const auto& fileType = *context.fileType;
  return fileType.isScalar() || fileType.isArray() ||
      fileType.isArrayWithOffsets();
}

class EncodedColumnReaderTest : public ::testing::Test,
                                public velox::test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(
        velox::memory::MemoryManager::Options{});
    registerSelectiveNimbleReaderFactory();
    registerCustomColumnDecoder(encodedType(), decodeBatch, acceptsColumn);
  }

  static void TearDownTestCase() {
    unregisterCustomColumnDecoder(encodedType());
    unregisterSelectiveNimbleReaderFactory();
  }

  static TypePtr encodedType() {
    return OPAQUE<DecodedRow>();
  }

  // Writes 'stripes' to a file, a stripe each, and reads it as 'outputType'
  // 'batchSize' rows at a time.
  RowVectorPtr writeAndRead(
      const std::vector<VectorPtr>& stripes,
      const RowTypePtr& outputType,
      const std::shared_ptr<common::ScanSpec>& scanSpec,
      WriterOptions writerOptions,
      vector_size_t batchSize) {
    return writeAndRead(
        stripes,
        outputType,
        outputType,
        scanSpec,
        std::move(writerOptions),
        batchSize);
  }

  // As above, with the reader given 'requestedType' and the batches of
  // 'outputType'. They differ for flat maps read as structs, which are
  // requested as MAP and read as ROW.
  RowVectorPtr writeAndRead(
      const std::vector<VectorPtr>& stripes,
      const RowTypePtr& requestedType,
      const RowTypePtr& outputType,
      const std::shared_ptr<common::ScanSpec>& scanSpec,
      WriterOptions writerOptions,
      vector_size_t batchSize) {
    const auto file =
        test::createNimbleFile(*rootPool_, stripes, std::move(writerOptions));
    dwio::common::ReaderOptions options{pool(), scanSpec};
    options.setDataIoStats(ioStats_);
    options.setMetadataIoStats(ioStats_);
    auto reader =
        dwio::common::getReaderFactory(dwio::common::FileFormat::NIMBLE)
            ->createReader(
                std::make_unique<dwio::common::BufferedInput>(
                    std::make_shared<InMemoryReadFile>(file),
                    FileIoContext{.pool = pool()}),
                options);
    dwio::common::RowReaderOptions rowOptions;
    rowOptions.setRequestedType(requestedType);
    rowOptions.setTrackRowSize(true);
    auto rowReader = reader->createRowReader(rowOptions);

    // Read batch by batch into one result.
    auto result = BaseVector::create<RowVector>(outputType, 0, pool());
    VectorPtr batch = BaseVector::create(outputType, 0, pool());
    while (rowReader->next(batchSize, batch) > 0) {
      for (auto i = 0; i < outputType->size(); ++i) {
        auto& child = batch->asUnchecked<RowVector>()->childAt(i);
        child = BaseVector::loadedVectorShared(child);
      }
      result->append(batch.get());
    }
    return result;
  }

  // Returns a scan spec reading every column of 'outputType'.
  static std::shared_ptr<common::ScanSpec> makeScanSpec(
      const RowTypePtr& outputType) {
    auto scanSpec = std::make_shared<common::ScanSpec>("root");
    scanSpec->addAllChildFields(*outputType);
    return scanSpec;
  }

  // Converts the DecodedRow cells of 'vector' to an ARRAY(BIGINT).
  VectorPtr toArrays(const VectorPtr& vector) {
    std::vector<std::optional<std::vector<std::optional<int64_t>>>> rows;
    for (vector_size_t row = 0; row < vector->size(); ++row) {
      if (vector->isNullAt(row)) {
        rows.emplace_back(std::nullopt);
        continue;
      }
      const auto& decoded = *std::static_pointer_cast<DecodedRow>(
          vector->as<SimpleVector<std::shared_ptr<void>>>()->valueAt(row));
      rows.emplace_back(
          std::vector<std::optional<int64_t>>{
              decoded.values.begin(), decoded.values.end()});
    }
    return makeNullableArrayVector<int64_t>(rows);
  }

  // Converts the DecodedRow cells of 'vector' to a BIGINT.
  VectorPtr toScalars(const VectorPtr& vector) {
    std::vector<std::optional<int64_t>> rows;
    for (vector_size_t row = 0; row < vector->size(); ++row) {
      if (vector->isNullAt(row)) {
        rows.emplace_back(std::nullopt);
        continue;
      }
      const auto& decoded = *std::static_pointer_cast<DecodedRow>(
          vector->as<SimpleVector<std::shared_ptr<void>>>()->valueAt(row));
      EXPECT_EQ(decoded.values.size(), 1);
      rows.emplace_back(decoded.values.at(0));
    }
    return makeNullableFlatVector<int64_t>(rows);
  }

  // Returns column 'column' of every stripe, appended.
  VectorPtr appendStripes(
      const std::vector<VectorPtr>& stripes,
      column_index_t column) {
    auto result =
        BaseVector::create(stripes[0]->type()->childAt(column), 0, pool());
    for (const auto& stripe : stripes) {
      result->append(stripe->asUnchecked<RowVector>()->childAt(column).get());
    }
    return result;
  }

  // Scalars of 'numRows' rows, every 6th row null.
  VectorPtr makeScalars(vector_size_t numRows, int64_t firstValue) {
    return makeFlatVector<int64_t>(
        numRows,
        [firstValue](auto row) { return firstValue + row * 7; },
        nullEvery(6));
  }

  // Arrays of 'numRows' rows, row i with i % 7 elements and every 5th row null.
  VectorPtr makeArrays(vector_size_t numRows, int64_t firstValue) {
    return makeArrayVector<int64_t>(
        numRows,
        [](auto row) { return row % 7; },
        [firstValue](auto index) { return firstValue + index * 3; },
        nullEvery(5));
  }

  // Arrays of 'numRows' rows in runs of 1 to 9 equal rows, every 7th row null.
  // Run r has r % 5 elements, so some runs are empty.
  VectorPtr makeRunArrays(vector_size_t numRows, int64_t firstValue) {
    std::vector<int32_t> runs;
    for (int32_t run = 0; runs.size() < numRows; ++run) {
      runs.insert(runs.end(), 1 + run % 9, run);
    }
    runs.resize(numRows);
    return makeArrayVector<int64_t>(
        numRows,
        [&](auto row) { return runs[row] % 5; },
        [&](auto row, auto index) {
          return firstValue + runs[row] * 10 + index;
        },
        nullEvery(7));
  }

  const std::shared_ptr<io::IoStatistics> ioStats_{
      std::make_shared<io::IoStatistics>()};
};

TEST_F(EncodedColumnReaderTest, scalarColumn) {
  const std::vector<VectorPtr> stripes{
      makeRowVector({makeScalars(300, 0)}),
      makeRowVector({makeScalars(200, 10'000)}),
  };
  const auto outputType = ROW("c0", encodedType());

  WriterOptions writerOptions;
  writerOptions.maxStreamChunkRawSize = 256;
  writerOptions.minStreamChunkRawSize = 1;
  const auto result = writeAndRead(
      stripes,
      outputType,
      makeScanSpec(outputType),
      std::move(writerOptions),
      /*batchSize=*/37);

  velox::test::assertEqualVectors(
      appendStripes(stripes, 0), toScalars(result->childAt(0)));
}

TEST_F(EncodedColumnReaderTest, nullScalarStripe) {
  const std::vector<VectorPtr> stripes{
      makeRowVector({makeNullConstant(TypeKind::BIGINT, 10)}),
      makeRowVector({makeScalars(20, 0)}),
  };
  const auto outputType = ROW("c0", encodedType());

  const auto result = writeAndRead(
      stripes,
      outputType,
      makeScanSpec(outputType),
      WriterOptions{},
      /*batchSize=*/8);

  velox::test::assertEqualVectors(
      appendStripes(stripes, 0), toScalars(result->childAt(0)));
}

TEST_F(EncodedColumnReaderTest, scalarInNullableRow) {
  // Rows of a null struct have no rows in the scalar's stream.
  const std::vector<VectorPtr> stripes{makeRowVector(
      {makeRowVector({"a"}, {makeScalars(100, 0)}, nullEvery(4))})};
  const auto outputType = ROW("c0", ROW("a", encodedType()));

  const auto result = writeAndRead(
      stripes,
      outputType,
      makeScanSpec(outputType),
      WriterOptions{},
      /*batchSize=*/9);

  // Rows of a null struct read as null. The values under them are undefined.
  const auto* output = result->childAt(0)->asUnchecked<RowVector>();
  auto values = BaseVector::copy(*output->childAt(0));
  for (vector_size_t row = 0; row < output->size(); ++row) {
    if (output->isNullAt(row)) {
      values->setNull(row, true);
    }
  }
  const auto scalars = std::make_shared<RowVector>(
      pool(),
      ROW("a", BIGINT()),
      output->nulls(),
      output->size(),
      std::vector<VectorPtr>{toScalars(values)});
  velox::test::assertEqualVectors(appendStripes(stripes, 0), scalars);
}

TEST_F(EncodedColumnReaderTest, rowsSkippedByFilter) {
  // c0 keeps rows 1 and 3 of each batch of 10, so c1 picks rows of what it
  // reads and skips the rest of each batch.
  constexpr vector_size_t kNumRows = 100;
  const std::vector<VectorPtr> stripes{makeRowVector({
      makeFlatVector<int64_t>(kNumRows, [](auto row) { return row % 10; }),
      makeScalars(kNumRows, 0),
  })};
  const auto read = [&](const TypePtr& valueType) {
    const auto outputType = ROW({{"c0", BIGINT()}, {"c1", valueType}});
    auto scanSpec = makeScanSpec(outputType);
    scanSpec->childByName("c0")->setFilter(
        common::createBigintValues({1, 3}, /*nullAllowed=*/false));
    return writeAndRead(
        stripes, outputType, scanSpec, WriterOptions{}, /*batchSize=*/10);
  };

  // The encoded values are those of the same rows read decoded.
  velox::test::assertEqualVectors(
      read(BIGINT())->childAt(1), toScalars(read(encodedType())->childAt(1)));
}

TEST_F(EncodedColumnReaderTest, flatMapAsStruct) {
  // Key 1 is in every row, key 2 in every 3rd row.
  constexpr vector_size_t kNumRows = 100;
  std::vector<vector_size_t> offsets;
  std::vector<int32_t> keys;
  for (vector_size_t row = 0; row < kNumRows; ++row) {
    offsets.push_back(keys.size());
    keys.push_back(1);
    if (row % 3 == 0) {
      keys.push_back(2);
    }
  }
  const std::vector<VectorPtr> stripes{makeRowVector({
      makeMapVector(
          offsets, makeFlatVector<int32_t>(keys), makeScalars(keys.size(), 0)),
      makeFlatVector<int64_t>(kNumRows, [](auto row) { return row % 10; }),
  })};

  // Reads the keys as a struct of 'valueType'. The filter on c1 skips rows.
  const auto read = [&](const TypePtr& valueType) {
    const auto outputType =
        ROW({{"c0", ROW({"1", "2"}, valueType)}, {"c1", BIGINT()}});
    auto scanSpec = makeScanSpec(outputType);
    scanSpec->childByName("c0")->setFlatMapAsStruct(true);
    scanSpec->childByName("c1")->setFilter(
        common::createBigintValues({1, 3, 4}, /*nullAllowed=*/false));
    scanSpec->disableStatsBasedFilterReorder();
    WriterOptions writerOptions;
    writerOptions.flatMapColumns = {{"c0", {}}};
    return writeAndRead(
        stripes,
        ROW({{"c0", MAP(INTEGER(), valueType)}, {"c1", BIGINT()}}),
        outputType,
        scanSpec,
        std::move(writerOptions),
        /*batchSize=*/10);
  };

  // Rows without a key read as null, as when the keys are read decoded.
  const auto expected = read(BIGINT())->childAt(0);
  const auto actual = read(encodedType())->childAt(0);
  for (column_index_t key = 0; key < 2; ++key) {
    velox::test::assertEqualVectors(
        expected->asUnchecked<RowVector>()->childAt(key),
        toScalars(actual->asUnchecked<RowVector>()->childAt(key)));
  }
}

TEST_F(EncodedColumnReaderTest, arrayColumn) {
  const std::vector<VectorPtr> stripes{
      makeRowVector({makeArrays(300, 0)}),
      makeRowVector({makeArrays(200, 10'000)}),
  };
  const auto outputType = ROW("c0", encodedType());

  // Small chunks make batches start and end inside chunks.
  WriterOptions writerOptions;
  writerOptions.maxStreamChunkRawSize = 256;
  writerOptions.minStreamChunkRawSize = 1;
  const auto result = writeAndRead(
      stripes,
      outputType,
      makeScanSpec(outputType),
      std::move(writerOptions),
      /*batchSize=*/37);

  velox::test::assertEqualVectors(
      appendStripes(stripes, 0), toArrays(result->childAt(0)));
}

TEST_F(EncodedColumnReaderTest, nullArrayStripe) {
  const std::vector<VectorPtr> stripes{
      makeRowVector({makeNullableArrayVector<int64_t>(
          std::vector<std::optional<std::vector<std::optional<int64_t>>>>(
              10, std::nullopt))}),
      makeRowVector({makeArrays(20, 0)}),
  };
  const auto outputType = ROW("c0", encodedType());

  const auto result = writeAndRead(
      stripes,
      outputType,
      makeScanSpec(outputType),
      WriterOptions{},
      /*batchSize=*/8);

  velox::test::assertEqualVectors(
      appendStripes(stripes, 0), toArrays(result->childAt(0)));
}

TEST_F(EncodedColumnReaderTest, arrayInNullableRow) {
  // Rows of a null struct have no rows in the lengths, and some arrays are
  // null.
  const std::vector<VectorPtr> stripes{makeRowVector(
      {makeRowVector({"a"}, {makeArrays(100, 0)}, nullEvery(4))})};
  const auto read = [&](const TypePtr& valueType) {
    const auto outputType = ROW("c0", ROW("a", valueType));
    return writeAndRead(
        stripes,
        outputType,
        makeScanSpec(outputType),
        WriterOptions{},
        /*batchSize=*/9);
  };

  // Rows of a null struct read as null. The values under them are undefined.
  const auto nullUnderNullRows = [](const VectorPtr& row) {
    auto values = BaseVector::copy(*row->asUnchecked<RowVector>()->childAt(0));
    for (vector_size_t i = 0; i < row->size(); ++i) {
      if (row->isNullAt(i)) {
        values->setNull(i, true);
      }
    }
    return values;
  };
  velox::test::assertEqualVectors(
      nullUnderNullRows(read(ARRAY(BIGINT()))->childAt(0)),
      toArrays(nullUnderNullRows(read(encodedType())->childAt(0))));
}

TEST_F(EncodedColumnReaderTest, arraysSkippedByFilter) {
  // c0 keeps rows 1 and 3 of each batch of 10, so c1 picks rows of what it
  // reads and skips the rest of each batch.
  constexpr vector_size_t kNumRows = 100;
  const std::vector<VectorPtr> stripes{makeRowVector({
      makeFlatVector<int64_t>(kNumRows, [](auto row) { return row % 10; }),
      makeArrays(kNumRows, 0),
  })};
  const auto read = [&](const TypePtr& valueType) {
    const auto outputType = ROW({{"c0", BIGINT()}, {"c1", valueType}});
    auto scanSpec = makeScanSpec(outputType);
    scanSpec->childByName("c0")->setFilter(
        common::createBigintValues({1, 3}, /*nullAllowed=*/false));
    return writeAndRead(
        stripes, outputType, scanSpec, WriterOptions{}, /*batchSize=*/10);
  };

  // The encoded arrays are those of the same rows read decoded.
  velox::test::assertEqualVectors(
      read(ARRAY(BIGINT()))->childAt(1),
      toArrays(read(encodedType())->childAt(1)));
}

TEST_F(EncodedColumnReaderTest, arraysOfFlatMapAsStruct) {
  // Key 1 is in every row, key 2 in every 3rd row.
  constexpr vector_size_t kNumRows = 100;
  std::vector<vector_size_t> offsets;
  std::vector<int32_t> keys;
  for (vector_size_t row = 0; row < kNumRows; ++row) {
    offsets.push_back(static_cast<vector_size_t>(keys.size()));
    keys.push_back(1);
    if (row % 3 == 0) {
      keys.push_back(2);
    }
  }
  const std::vector<VectorPtr> stripes{makeRowVector({
      makeMapVector(
          offsets,
          makeFlatVector<int32_t>(keys),
          makeArrays(static_cast<vector_size_t>(keys.size()), 0)),
      makeFlatVector<int64_t>(kNumRows, [](auto row) { return row % 10; }),
  })};

  // Reads the keys as a struct of 'valueType'. The filter on c1 skips rows.
  const auto read = [&](const TypePtr& valueType) {
    const auto outputType =
        ROW({{"c0", ROW({"1", "2"}, valueType)}, {"c1", BIGINT()}});
    auto scanSpec = makeScanSpec(outputType);
    scanSpec->childByName("c0")->setFlatMapAsStruct(true);
    scanSpec->childByName("c1")->setFilter(
        common::createBigintValues({1, 3, 4}, /*nullAllowed=*/false));
    scanSpec->disableStatsBasedFilterReorder();
    WriterOptions writerOptions;
    writerOptions.flatMapColumns = {{"c0", {}}};
    return writeAndRead(
        stripes,
        ROW({{"c0", MAP(INTEGER(), valueType)}, {"c1", BIGINT()}}),
        outputType,
        scanSpec,
        std::move(writerOptions),
        /*batchSize=*/10);
  };

  // Rows without a key read as null, as when the keys are read decoded.
  const auto expected = read(ARRAY(BIGINT()))->childAt(0);
  const auto actual = read(encodedType())->childAt(0);
  for (column_index_t key = 0; key < 2; ++key) {
    velox::test::assertEqualVectors(
        expected->asUnchecked<RowVector>()->childAt(key),
        toArrays(actual->asUnchecked<RowVector>()->childAt(key)));
  }
}

TEST_F(EncodedColumnReaderTest, deduplicatedArrayColumn) {
  const std::vector<VectorPtr> stripes{
      makeRowVector({makeRunArrays(300, 0)}),
      makeRowVector({makeRunArrays(200, 10'000)}),
  };
  const auto outputType = ROW("c0", encodedType());

  // Small chunks and batches make runs span both.
  WriterOptions writerOptions;
  writerOptions.dictionaryArrayColumns = {"c0"};
  writerOptions.maxStreamChunkRawSize = 64;
  writerOptions.minStreamChunkRawSize = 1;
  numDeduplicatedBatches() = 0;
  const auto result = writeAndRead(
      stripes,
      outputType,
      makeScanSpec(outputType),
      std::move(writerOptions),
      /*batchSize=*/4);
  EXPECT_GT(numDeduplicatedBatches(), 0);

  velox::test::assertEqualVectors(
      appendStripes(stripes, 0), toArrays(result->childAt(0)));
}

TEST_F(EncodedColumnReaderTest, deduplicatedBatchesSkipped) {
  constexpr vector_size_t kNumRows = 400;
  const std::vector<VectorPtr> stripes{makeRowVector({
      makeFlatVector<int64_t>(kNumRows, [](auto row) { return row / 30 % 2; }),
      makeRunArrays(kNumRows, 0),
  })};
  const auto outputType = ROW({{"c0", BIGINT()}, {"c1", encodedType()}});

  // Batches of 10 rows the c0 filter drops entirely are skipped in c1.
  auto scanSpec = makeScanSpec(outputType);
  scanSpec->childByName("c0")->setFilter(
      std::make_shared<common::BigintRange>(0, 0, false));
  WriterOptions writerOptions;
  writerOptions.dictionaryArrayColumns = {"c1"};
  numDeduplicatedBatches() = 0;
  const auto result = writeAndRead(
      stripes,
      outputType,
      scanSpec,
      std::move(writerOptions),
      /*batchSize=*/10);
  EXPECT_GT(numDeduplicatedBatches(), 0);

  std::vector<vector_size_t> kept;
  for (vector_size_t row = 0; row < kNumRows; ++row) {
    if (row / 30 % 2 == 0) {
      kept.push_back(row);
    }
  }
  const auto expected = BaseVector::wrapInDictionary(
      nullptr,
      makeIndices(kept),
      static_cast<vector_size_t>(kept.size()),
      stripes[0]->asUnchecked<RowVector>()->childAt(1));
  velox::test::assertEqualVectors(expected, toArrays(result->childAt(1)));
}

TEST_F(EncodedColumnReaderTest, unregisteredType) {
  const std::vector<VectorPtr> stripes{makeRowVector({makeScalars(10, 0)})};
  const auto outputType = ROW("c0", OPAQUE<int64_t>());

  VELOX_ASSERT_USER_THROW(
      writeAndRead(
          stripes,
          outputType,
          makeScanSpec(outputType),
          WriterOptions{},
          /*batchSize=*/10),
      "Schema mismatch");
}

TEST_F(EncodedColumnReaderTest, rejectedColumn) {
  const std::vector<VectorPtr> stripes{
      makeRowVector({makeMapVector<int64_t, int64_t>({{{1, 10}}, {{2, 20}}})})};
  const auto outputType = ROW("c0", encodedType());

  NIMBLE_ASSERT_USER_THROW(
      writeAndRead(
          stripes,
          outputType,
          makeScanSpec(outputType),
          WriterOptions{},
          /*batchSize=*/10),
      "doesn't accept the column's schema: Map");
}

TEST_F(EncodedColumnReaderTest, unsupportedColumn) {
  // A decoder that accepts any column.
  const auto type = OPAQUE<int32_t>();
  registerCustomColumnDecoder(
      type, decodeBatch, [](const CustomColumnDecoderFilterContext&) {
        return true;
      });
  SCOPE_EXIT {
    unregisterCustomColumnDecoder(type);
  };
  const std::vector<VectorPtr> stripes{makeRowVector(
      {makeNestedArrayVectorFromJson<int64_t>({"[[1, 2], [3]]", "[[4]]"})})};
  const auto outputType = ROW("c0", type);

  NIMBLE_ASSERT_USER_THROW(
      writeAndRead(
          stripes,
          outputType,
          makeScanSpec(outputType),
          WriterOptions{},
          /*batchSize=*/10),
      "Encoded reads of columns other than scalars and arrays of scalars are not supported");
}

TEST_F(EncodedColumnReaderTest, filteredColumn) {
  const auto outputType = ROW("c0", encodedType());

  // The values stay encoded, so the reader can't filter them.
  auto scanSpec = makeScanSpec(outputType);
  scanSpec->childByName("c0")->setFilter(
      std::make_unique<common::BigintRange>(0, 20, /*nullAllowed=*/false));

  // A stripe with values.
  {
    const std::vector<VectorPtr> stripes{makeRowVector({makeScalars(10, 0)})};
    NIMBLE_ASSERT_USER_THROW(
        writeAndRead(
            stripes, outputType, scanSpec, WriterOptions{}, /*batchSize=*/10),
        "Filters on encoded columns are not supported: BigintRange");
  }

  // A stripe of only nulls, which has no values stream, fails the same way.
  {
    const std::vector<VectorPtr> stripes{
        makeRowVector({makeNullConstant(TypeKind::BIGINT, 10)})};
    NIMBLE_ASSERT_USER_THROW(
        writeAndRead(
            stripes, outputType, scanSpec, WriterOptions{}, /*batchSize=*/10),
        "Filters on encoded columns are not supported: BigintRange");
  }

  // Array nulls stay in the encoding of the lengths, as a scalar's in its
  // values, so a nulls filter can't apply to them either.
  {
    auto arraysScanSpec = makeScanSpec(outputType);
    arraysScanSpec->childByName("c0")->setFilter(
        std::make_unique<common::IsNotNull>());
    const std::vector<VectorPtr> stripes{makeRowVector({makeArrays(10, 0)})};
    NIMBLE_ASSERT_USER_THROW(
        writeAndRead(
            stripes,
            outputType,
            arraysScanSpec,
            WriterOptions{},
            /*batchSize=*/10),
        "Filters on encoded columns are not supported: Filter(IsNotNull");
  }
}

} // namespace
} // namespace facebook::nimble
