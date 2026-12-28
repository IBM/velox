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

#include <cuda_runtime.h> // @manual
#include <gtest/gtest.h>

#include <folly/Random.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/experimental/wave/common/StringView.h"
#include "velox/experimental/wave/serial/PageReader.h"
#include "velox/experimental/wave/serial/PageWriter.h"
#include "velox/vector/fuzzer/VectorFuzzer.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::wave {
namespace {

class PageSerializationTest : public testing::Test,
                              public velox::test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  void SetUp() override {
    if (int device; cudaGetDevice(&device) != cudaSuccess) {
      GTEST_SKIP() << "No CUDA detected, skipping GPU test";
    }
    arena_ = std::make_unique<GpuArena>(1 << 28, getAllocator(getDevice()));
    stream_ = std::make_unique<Stream>();
  }

  // A column of every type the pages hold, nested and with nulls, after a
  // first column with the row number.
  static RowTypePtr allTypes() {
    return ROW({
        {"rowNumber", BIGINT()},
        {"boolean", BOOLEAN()},
        {"tinyint", TINYINT()},
        {"smallint", SMALLINT()},
        {"integer", INTEGER()},
        {"real", REAL()},
        {"double", DOUBLE()},
        {"timestamp", TIMESTAMP()},
        {"longDecimal", DECIMAL(30, 4)},
        {"varchar", VARCHAR()},
        {"varbinary", VARBINARY()},
        {"integers", ARRAY(INTEGER())},
        {"strings", ARRAY(VARCHAR())},
        {"nestedArrays", ARRAY(ARRAY(SMALLINT()))},
        {"map", MAP(VARCHAR(), ARRAY(BIGINT()))},
        {"struct",
         ROW({{"x", BIGINT()}, {"y", VARCHAR()}, {"z", ARRAY(DOUBLE())}})},
        {"structs", ARRAY(ROW({{"p", INTEGER()}, {"q", VARCHAR()}}))},
        {"mapOfStructs",
         MAP(BIGINT(),
             ROW({{"u", BOOLEAN()}, {"w", MAP(INTEGER(), VARCHAR())}}))},
    });
  }

  // Returns 'numRows' random rows of 'type'. The first column is the row
  // number.
  RowVectorPtr makeInput(const RowTypePtr& type, int32_t numRows) {
    VectorFuzzer::Options options;
    options.vectorSize = numRows;
    options.nullRatio = 0.1;
    options.stringLength = 40;
    options.stringVariableLength = true;
    options.containerLength = 6;
    VectorFuzzer fuzzer(options, pool(), 1);
    std::vector<VectorPtr> columns{
        makeFlatVector<int64_t>(numRows, [](auto row) { return row; })};
    for (uint32_t i = 1; i < type->size(); ++i) {
      columns.push_back(fuzzer.fuzzFlat(type->childAt(i)));
    }
    return makeRowVector(type->names(), columns);
  }

  // Returns a device vector with the values of 'input'.
  std::unique_ptr<WaveVector> toWave(const VectorPtr& input) {
    VectorPtr vector = BaseVector::copy(*input);
    BaseVector::flattenVector(vector);
    const auto numRows = vector->size();
    auto result = std::make_unique<WaveVector>(vector->type(), *arena_);
    result->resize(numRows, vector->mayHaveNulls());
    if (vector->mayHaveNulls()) {
      for (auto row = 0; row < numRows; ++row) {
        result->nulls()[row] = vector->isNullAt(row) ? kNull : kNotNull;
      }
    }
    switch (vector->typeKind()) { // NOLINT(clang-diagnostic-switch-enum)
      case TypeKind::ROW: {
        std::vector<std::unique_ptr<WaveVector>> fields;
        for (const auto& field : vector->as<RowVector>()->children()) {
          fields.push_back(toWave(field));
        }
        result->setChildren(std::move(fields));
        break;
      }
      case TypeKind::ARRAY:
      case TypeKind::MAP: {
        const auto* arrays = vector->as<ArrayVectorBase>();
        for (auto row = 0; row < numRows; ++row) {
          const bool isNull = vector->isNullAt(row);
          result->offsets()[row] = isNull ? 0 : arrays->offsetAt(row);
          result->sizes()[row] = isNull ? 0 : arrays->sizeAt(row);
        }
        std::vector<std::unique_ptr<WaveVector>> children;
        if (vector->typeKind() == TypeKind::ARRAY) {
          children.push_back(toWave(vector->as<ArrayVector>()->elements()));
        } else {
          children.push_back(toWave(vector->as<MapVector>()->mapKeys()));
          children.push_back(toWave(vector->as<MapVector>()->mapValues()));
        }
        result->setChildren(std::move(children));
        break;
      }
      case TypeKind::VARCHAR:
      case TypeKind::VARBINARY: {
        const auto* strings = vector->asFlatVector<velox::StringView>();
        int64_t numBytes = 1;
        for (auto row = 0; row < numRows; ++row) {
          numBytes += static_cast<int64_t>(strings->valueAt(row).size());
        }
        auto bytes = arena_->allocateBytes(numBytes);
        auto* fill = bytes->as<char>();
        for (auto row = 0; row < numRows; ++row) {
          const auto string = vector->isNullAt(row) ? velox::StringView()
                                                    : strings->valueAt(row);
          memcpy(fill, string.data(), string.size());
          result->values<StringView>()[row].init(
              fill, static_cast<uint32_t>(string.size()));
          fill += string.size();
        }
        result->addStringBuffer(std::move(bytes));
        break;
      }
      case TypeKind::BOOLEAN: {
        const auto* booleans = vector->asFlatVector<bool>();
        for (auto row = 0; row < numRows; ++row) {
          result->values<uint8_t>()[row] = booleans->valueAt(row);
        }
        break;
      }
      default:
        if (numRows == 0) {
          // A vector without rows has no buffer.
          break;
        }
        memcpy(
            result->values<char>(),
            vector->valuesAsVoid(),
            numRows * vector->type()->cppSizeInBytes());
    }
    return result;
  }

  // Appends rows [begin, end) of 'input' whose entry in 'destinations' is >=
  // 0.
  void append(
      PageWriter& writer,
      const RowVectorPtr& input,
      const std::vector<int32_t>& destinations,
      int32_t begin,
      int32_t end) {
    auto batch = toWave(input->slice(begin, end - begin));
    auto deviceDestinations = arena_->allocate<int32_t>(end - begin);
    std::copy(
        destinations.begin() + begin,
        destinations.begin() + end,
        deviceDestinations->as<int32_t>());
    writer.append(*batch, deviceDestinations->as<int32_t>(), *stream_);
  }

  // Reads 'pages' in batches of up to 'maxRows' rows.
  std::vector<RowVectorPtr> read(
      const RowTypePtr& type,
      const std::vector<SerializedPagePtr>& pages,
      int32_t maxRows) {
    PageReader reader(type, *arena_);
    for (const auto& page : pages) {
      reader.addPage(page);
    }
    std::vector<RowVectorPtr> batches;
    while (auto batch = reader.next(maxRows, *stream_)) {
      EXPECT_LE(batch->size(), maxRows);
      batches.push_back(
          std::dynamic_pointer_cast<RowVector>(batch->toVelox(pool())));
    }
    EXPECT_EQ(reader.numRowsLeft(), 0);
    return batches;
  }

  // Checks that 'batches' have each row of 'input' whose destination is
  // 'destination' exactly once, with its values.
  void checkRows(
      const RowVectorPtr& input,
      const std::vector<int32_t>& destinations,
      int32_t destination,
      const std::vector<RowVectorPtr>& batches) {
    std::vector<int64_t> rowNumbers;
    for (const auto& batch : batches) {
      const auto numRows = batch->size();
      auto indices = allocateIndices(numRows, pool());
      auto* rawIndices = indices->asMutable<vector_size_t>();
      const auto* rows = batch->childAt(0)->asFlatVector<int64_t>();
      for (auto row = 0; row < numRows; ++row) {
        rawIndices[row] = static_cast<vector_size_t>(rows->valueAt(row));
        rowNumbers.push_back(rows->valueAt(row));
      }
      velox::test::assertEqualVectors(
          BaseVector::wrapInDictionary(nullptr, indices, numRows, input),
          batch);
    }
    std::vector<int64_t> expected;
    for (int64_t row = 0; row < destinations.size(); ++row) {
      if (destinations[row] == destination) {
        expected.push_back(row);
      }
    }
    std::sort(rowNumbers.begin(), rowNumbers.end());
    EXPECT_EQ(rowNumbers, expected);
  }

  std::unique_ptr<GpuArena> arena_;
  std::unique_ptr<Stream> stream_;
};

TEST_F(PageSerializationTest, fractionOfBatchToOneDestination) {
  const auto type = allTypes();
  const auto input = makeInput(type, 1'000);
  std::vector<int32_t> destinations(input->size());
  for (auto row = 0; row < destinations.size(); ++row) {
    destinations[row] = row % 3 == 0 ? 0 : -1;
  }

  PageWriter writer(type, 1, PageWriterOptions{}, *arena_);
  append(writer, input, destinations, 0, input->size());
  writer.flush();
  const auto pages = writer.takePages(0);

  ASSERT_EQ(pages.size(), 1);
  EXPECT_EQ(pages[0]->numRows(), 334);
  const auto batches = read(type, pages, 10'000);
  ASSERT_EQ(batches.size(), 1);
  checkRows(input, destinations, 0, batches);
}

TEST_F(PageSerializationTest, severalPagesWithPartialLastIntoBatches) {
  const auto type = allTypes();
  const auto input = makeInput(type, 2'000);
  constexpr int32_t kNumDestinations = 3;
  folly::Random::DefaultGenerator rng(11);
  std::vector<int32_t> destinations(input->size());
  for (auto& destination : destinations) {
    const auto draw = static_cast<int32_t>(folly::Random::rand32(5, rng));
    destination = draw < kNumDestinations ? draw : -1;
  }

  // Small batches make appends that are small next to a chunk, so that
  // pages fill several chunks.
  PageWriterOptions options;
  options.rowsPerPage = 100;
  options.chunkBytes = 32 << 10;
  PageWriter writer(type, kNumDestinations, options, *arena_);
  for (int32_t begin = 0; begin < input->size(); begin += 20) {
    append(writer, input, destinations, begin, begin + 20);
  }
  writer.flush();

  bool hasMultiChunkPage = false;
  for (int32_t destination = 0; destination < kNumDestinations; ++destination) {
    const auto pages = writer.takePages(destination);
    ASSERT_GT(pages.size(), 2);
    for (const auto& page : pages) {
      hasMultiChunkPage |= page->chunks.size() > 1;
    }
    // Batches of 130 rows end inside pages of up to 100 rows, so the rest of
    // a page starts the next batch.
    checkRows(input, destinations, destination, read(type, pages, 130));
  }
  EXPECT_TRUE(hasMultiChunkPage);
}

TEST_F(PageSerializationTest, tooManyBytesForChunk) {
  // The strings of the 256 rows are 4GB, whose size in 32 bits is 0. They
  // share their bytes.
  constexpr int32_t kNumRows = 256;
  constexpr int32_t kStringSize = 1 << 24;
  auto bytes = arena_->allocateBytes(kStringSize);
  memset(bytes->as<char>(), 'x', kStringSize);
  const auto makeStrings = [&](int32_t numRows, bool isArray) {
    auto strings = std::make_unique<WaveVector>(VARCHAR(), *arena_);
    strings->resize(numRows, false);
    for (auto row = 0; row < numRows; ++row) {
      strings->values<StringView>()[row].init(bytes->as<char>(), kStringSize);
    }
    std::vector<std::unique_ptr<WaveVector>> columns;
    if (isArray) {
      // One row with all the strings.
      auto array = std::make_unique<WaveVector>(ARRAY(VARCHAR()), *arena_);
      array->resize(1, false);
      array->offsets()[0] = 0;
      array->sizes()[0] = numRows;
      std::vector<std::unique_ptr<WaveVector>> elements;
      elements.push_back(std::move(strings));
      array->setChildren(std::move(elements));
      columns.push_back(std::move(array));
    } else {
      columns.push_back(std::move(strings));
    }
    const auto numTopRows = isArray ? 1 : numRows;
    auto batch =
        std::make_unique<WaveVector>(ROW({columns[0]->type()}), *arena_);
    batch->resize(numTopRows, false);
    batch->setChildren(std::move(columns));
    return batch;
  };
  auto destinations = arena_->allocate<int32_t>(kNumRows);
  std::fill_n(destinations->as<int32_t>(), kNumRows, 0);

  for (const bool isArray : {false, true}) {
    SCOPED_TRACE(isArray ? "one row" : "many rows");
    const auto batch = makeStrings(kNumRows, isArray);
    PageWriter writer(
        asRowType(batch->type()), 1, PageWriterOptions{}, *arena_);
    VELOX_ASSERT_THROW(
        writer.append(*batch, destinations->as<int32_t>(), *stream_),
        "Rows of one destination do not fit in a chunk of a Wave page");
  }
}

TEST_F(PageSerializationTest, fractionalBatchesLoseNoRows) {
  const auto type = allTypes();
  const std::vector<int32_t> batchSizes{1, 7, 255, 256, 257, 300, 1'000};
  int32_t numRows = 0;
  for (auto size : batchSizes) {
    numRows += 4 * size;
  }
  const auto input = makeInput(type, numRows);
  constexpr int32_t kNumDestinations = 5;
  // Each batch size with no row, one row, half the rows and all rows
  // selected.
  std::vector<int32_t> destinations(numRows, -1);
  std::vector<std::pair<int32_t, int32_t>> batches;
  int32_t begin = 0;
  for (auto size : batchSizes) {
    for (int32_t selection = 0; selection < 4; ++selection) {
      for (int32_t i = 0; i < size; ++i) {
        const bool selected = (selection == 1 && i == size / 2) ||
            (selection == 2 && i % 2 == 0) || selection == 3;
        if (selected) {
          destinations[begin + i] = (begin + i) % kNumDestinations;
        }
      }
      batches.emplace_back(begin, begin + size);
      begin += size;
    }
  }

  // Small pages, few segments and few small chunks make appends not fit.
  PageWriterOptions options;
  options.rowsPerPage = 37;
  options.maxSegments = 8;
  options.chunkBytes = 1'024;
  options.poolChunks = 2;
  PageWriter writer(type, kNumDestinations, options, *arena_);
  for (const auto& [batchBegin, batchEnd] : batches) {
    append(writer, input, destinations, batchBegin, batchEnd);
  }
  writer.flush();

  EXPECT_GT(writer.numLaunches(), batches.size());
  for (int32_t destination = 0; destination < kNumDestinations; ++destination) {
    checkRows(
        input,
        destinations,
        destination,
        read(type, writer.takePages(destination), 50));
  }
}

// Pages that find the chunk pool empty in a launch take chunks in the next
// one. They are not closed while they have space.
TEST_F(PageSerializationTest, emptyPoolKeepsPagesOpen) {
  const auto type = allTypes();
  const auto input = makeInput(type, 2'000);
  constexpr int32_t kNumDestinations = 8;
  std::vector<int32_t> destinations(input->size());
  for (auto row = 0; row < destinations.size(); ++row) {
    destinations[row] = row % kNumDestinations;
  }

  PageWriterOptions options;
  // A chunk holds a few of the groups of rows that a thread block appends
  // to one destination, so that each page needs several chunks in a launch.
  options.chunkBytes = 64 << 10;
  options.poolChunks = 2;
  PageWriter writer(type, kNumDestinations, options, *arena_);
  append(writer, input, destinations, 0, input->size());
  writer.flush();

  for (int32_t destination = 0; destination < kNumDestinations; ++destination) {
    const auto pages = writer.takePages(destination);
    ASSERT_EQ(pages.size(), 1);
    EXPECT_GT(pages[0]->chunks.size(), options.poolChunks);
    checkRows(input, destinations, destination, read(type, pages, 10'000));
  }
}

// A group of rows that no pool chunk can hold needs a new page. The page is
// closed after the first launch, also if other groups found the pool empty.
TEST_F(PageSerializationTest, rowsLargerThanChunkWithEmptyPool) {
  const auto type = ROW({{"rowNumber", BIGINT()}, {"string", VARCHAR()}});
  constexpr int32_t kNumRows = 4 * kPageBlockSize;
  // Each of the first three thread blocks needs most of a chunk. The last
  // needs more than a chunk.
  const auto input = makeRowVector(
      type->names(),
      {makeFlatVector<int64_t>(kNumRows, [](auto row) { return row; }),
       makeFlatVector<std::string>(kNumRows, [](auto row) {
         return std::string(
             row < 3 * kPageBlockSize ? 200 : 1'000, 'a' + row % 26);
       })});
  const std::vector<int32_t> destinations(kNumRows, 0);

  PageWriterOptions options;
  options.chunkBytes = 64 << 10;
  options.poolChunks = 1;
  PageWriter writer(type, 1, options, *arena_);
  append(writer, input, destinations, 0, kNumRows);
  writer.flush();

  const auto pages = writer.takePages(0);
  ASSERT_GE(pages.size(), 2);
  // One block in the first chunk and one in the chunk from the pool.
  EXPECT_EQ(pages[0]->numRows(), 2 * kPageBlockSize);
  checkRows(input, destinations, 0, read(type, pages, 10'000));
}

// A page whose header or segment table would make the reader leave its buffers
// is rejected.
TEST_F(PageSerializationTest, invalidPages) {
  const auto type = ROW({{"rowNumber", BIGINT()}, {"string", VARCHAR()}});
  const auto input = makeInput(type, 100);
  const auto makePage = [&]() {
    PageWriter writer(type, 1, PageWriterOptions{}, *arena_);
    append(writer, input, std::vector<int32_t>(100, 0), 0, 100);
    writer.flush();
    return writer.takePages(0)[0];
  };
  const auto expectRejected = [&](const std::string& message, auto corrupt) {
    SCOPED_TRACE(message);
    auto page = makePage();
    corrupt(*page, *page->fixed->as<PageHeader>());
    PageReader reader(type, *arena_);
    // The first page gives the capacity of the pages.
    reader.addPage(makePage());
    VELOX_ASSERT_THROW(reader.addPage(page), message);
    EXPECT_EQ(reader.numRowsLeft(), 100);
  };
  const auto entry = [](SerializedPage& page) {
    return const_cast<uint32_t*>(page.segment(0));
  };
  expectRejected("Page of another row type", [](auto&, auto& header) {
    ++header.typeFingerprint;
  });
  expectRejected(
      "Wave page capacity", [](auto&, auto& header) { header.capacity *= 2; });
  expectRejected("Wave page segment count", [](auto&, auto& header) {
    header.maxSegments *= 2;
  });
  expectRejected("Wave page segment stride", [](auto&, auto& header) {
    ++header.segmentStride;
  });
  expectRejected("Wave page segment table offset", [](auto&, auto& header) {
    header.segmentTableOffset = 1 << 30;
  });
  expectRejected("Fixed part of a Wave page too small", [&](auto& page, auto&) {
    auto fixed = arena_->allocateBytes(sizeof(PageHeader));
    memcpy(
        fixed->template as<char>(),
        page.fixed->template as<char>(),
        sizeof(PageHeader));
    page.fixed = std::move(fixed);
  });
  expectRejected("Rows of a segment outside", [&](auto& page, auto&) {
    entry(page)[kSegmentFirstRow] = ~0U;
  });
  expectRejected("Segment in a missing chunk", [&](auto& page, auto&) {
    entry(page)[kSegmentChunk] = 1;
  });
  expectRejected("Stream outside of the chunk", [&](auto& page, auto&) {
    entry(page)[kSegmentStreams] = ~0U;
  });
}

TEST_F(PageSerializationTest, nextNeedsPositiveMaxRows) {
  const auto type = ROW({{"rowNumber", BIGINT()}});
  const auto input = makeInput(type, 10);
  PageWriter writer(type, 1, PageWriterOptions{}, *arena_);
  append(writer, input, std::vector<int32_t>(10, 0), 0, 10);
  writer.flush();

  PageReader reader(type, *arena_);
  for (const auto& page : writer.takePages(0)) {
    reader.addPage(page);
  }
  VELOX_ASSERT_THROW(reader.next(0, *stream_), "(0 vs. 0)");
  VELOX_ASSERT_THROW(reader.next(-1, *stream_), "(-1 vs. 0)");
  EXPECT_EQ(reader.numRowsLeft(), 10);
}

TEST_F(PageSerializationTest, typeLimits) {
  VELOX_ASSERT_USER_THROW(
      PageLayout(ROW(std::vector<TypePtr>(kMaxPageNodes, BIGINT())), 100, 10),
      "Too many columns and nested types for a Wave page");
  TypePtr nested = BIGINT();
  for (int32_t i = 0; i < kMaxPageWalkFrames; ++i) {
    nested = ARRAY(nested);
  }
  VELOX_ASSERT_USER_THROW(
      PageLayout(ROW({nested}), 100, 10),
      "Too deeply nested type for a Wave page");
  VELOX_ASSERT_USER_THROW(
      PageLayout(
          ROW(std::vector<TypePtr>(kMaxPageStreams + 1, VARCHAR())), 100, 10),
      "Too many variable length columns for a Wave page");
}

TEST_F(PageSerializationTest, rowsLargerThanChunk) {
  const auto type = ROW(
      {{"rowNumber", BIGINT()},
       {"string", VARCHAR()},
       {"strings", ARRAY(VARCHAR())}});
  constexpr int32_t kNumRows = 600;
  const auto input = makeRowVector(
      type->names(),
      {makeFlatVector<int64_t>(kNumRows, [](auto row) { return row; }),
       makeFlatVector<std::string>(
           kNumRows,
           [](auto row) { return std::string(100 + row * 7, 'a' + row % 26); }),
       makeArrayVector<std::string>(
           kNumRows,
           [](auto row) { return row % 4; },
           [](auto row, auto index) {
             return std::string(3'000 + index, 'A' + row % 26);
           })});
  std::vector<int32_t> destinations(kNumRows);
  for (auto row = 0; row < kNumRows; ++row) {
    destinations[row] = row % 2;
  }

  PageWriterOptions options;
  options.chunkBytes = 1'024;
  PageWriter writer(type, 2, options, *arena_);
  append(writer, input, destinations, 0, kNumRows);
  writer.flush();

  for (int32_t destination = 0; destination < 2; ++destination) {
    checkRows(
        input,
        destinations,
        destination,
        read(type, writer.takePages(destination), 1'000));
  }
}

TEST_F(PageSerializationTest, wrappedColumns) {
  const auto type = allTypes();
  constexpr int32_t kNumRows = 1'000;
  const auto input = makeInput(type, kNumRows);
  auto batch = toWave(input);
  Operand root{};
  batch->toOperand(&root);
  const auto numColumns = type->size();
  auto columnBuffer = arena_->allocate<Operand>(numColumns);
  auto* columns = columnBuffer->as<Operand>();
  std::copy(root.children, root.children + numColumns, columns);

  // The columns after the row number read the rows in reverse, with a null
  // for every 13th row. The second block has no indices, so its rows are
  // not wrapped.
  constexpr int32_t kNumBlocks = (kNumRows + kBlockSize - 1) / kBlockSize;
  auto indexBuffer = arena_->allocate<int32_t>(kNumBlocks * kBlockSize);
  auto blockBuffer = arena_->allocate<int32_t*>(kNumBlocks);
  auto* blocks = blockBuffer->as<int32_t*>();
  auto expectedIndices = allocateIndices(kNumRows, pool());
  auto* rawIndices = expectedIndices->asMutable<vector_size_t>();
  auto expectedNulls = allocateNulls(kNumRows, pool());
  auto* rawNulls = expectedNulls->asMutable<uint64_t>();
  for (int32_t block = 0; block < kNumBlocks; ++block) {
    blocks[block] =
        block == 1 ? nullptr : indexBuffer->as<int32_t>() + block * kBlockSize;
  }
  for (int32_t row = 0; row < kNumRows; ++row) {
    const int32_t block = row / kBlockSize;
    if (block == 1) {
      rawIndices[row] = row;
      continue;
    }
    const bool isNull = row % 13 == 0;
    const int32_t index = isNull ? kNullIndex : kNumRows - 1 - row;
    blocks[block][row % kBlockSize] = index;
    rawIndices[row] = isNull ? 0 : index;
    bits::setNull(rawNulls, row, isNull);
  }
  std::vector<VectorPtr> expectedColumns{input->childAt(0)};
  for (int32_t column = 1; column < numColumns; ++column) {
    columns[column].indices = blocks;
    expectedColumns.push_back(
        BaseVector::wrapInDictionary(
            expectedNulls, expectedIndices, kNumRows, input->childAt(column)));
  }
  const auto expected = makeRowVector(type->names(), expectedColumns);

  std::vector<int32_t> destinations(kNumRows);
  for (auto row = 0; row < kNumRows; ++row) {
    destinations[row] = row % 2;
  }
  auto deviceDestinations = arena_->allocate<int32_t>(kNumRows);
  std::copy(
      destinations.begin(),
      destinations.end(),
      deviceDestinations->as<int32_t>());
  PageWriter writer(type, 2, PageWriterOptions{}, *arena_);
  writer.append(columns, kNumRows, deviceDestinations->as<int32_t>(), *stream_);
  writer.flush();

  for (int32_t destination = 0; destination < 2; ++destination) {
    checkRows(
        expected,
        destinations,
        destination,
        read(type, writer.takePages(destination), 10'000));
  }
}

TEST_F(PageSerializationTest, targetPageBytes) {
  const auto type = allTypes();
  const auto input = makeInput(type, 2'000);
  const std::vector<int32_t> destinations(input->size(), 0);

  auto writePages = [&](int64_t targetPageBytes) {
    PageWriterOptions options;
    options.targetPageBytes = targetPageBytes;
    PageWriter writer(type, 1, options, *arena_);
    for (int32_t begin = 0; begin < input->size(); begin += 50) {
      append(writer, input, destinations, begin, begin + 50);
    }
    writer.flush();
    return writer.takePages(0);
  };

  const auto unlimited = writePages(0);
  ASSERT_EQ(unlimited.size(), 1);
  constexpr int64_t kTargetBytes = 64 << 10;
  const auto limited = writePages(kTargetBytes);
  ASSERT_GT(limited.size(), 2);
  for (int32_t i = 0; i + 1 < limited.size(); ++i) {
    const auto& header = limited[i]->header();
    PageLayout layout(type, header.capacity, header.maxSegments);
    EXPECT_GE(limited[i]->numBytes(layout), kTargetBytes);
  }
  checkRows(input, destinations, 0, read(type, limited, 10'000));
}

} // namespace
} // namespace facebook::velox::wave
