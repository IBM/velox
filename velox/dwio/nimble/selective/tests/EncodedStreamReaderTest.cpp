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

#include "velox/dwio/nimble/selective/EncodedStreamReader.h"

#include <numeric>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/common/Casts.h"
#include "velox/common/memory/Memory.h"
#include "velox/dwio/nimble/common/Buffer.h"
#include "velox/dwio/nimble/common/ChunkHeader.h"
#include "velox/dwio/nimble/common/tests/GTestUtils.h"
#include "velox/dwio/nimble/encodings/common/EncodingFactory.h"
#include "velox/dwio/nimble/encodings/selection/EncodingSelectionPolicy.h"
#include "velox/dwio/nimble/writer/ChunkedStreamWriter.h"

namespace facebook::nimble {
namespace {

using namespace facebook::velox;

class EncodedStreamReaderTest : public ::testing::Test {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  // Returns a stream with one chunk per element of 'chunks'.
  std::string encodeStream(
      const std::vector<std::vector<int64_t>>& chunks,
      CompressionType compressionType) {
    Buffer buffer{*pool_};
    const ManualEncodingSelectionPolicyFactory policyFactory{
        {{EncodingType::Trivial, 1.0}}, std::nullopt};
    std::string stream;
    for (const auto& values : chunks) {
      const auto encoded = EncodingFactory::encode<int64_t>(
          checkedPointerCast<EncodingSelectionPolicy<int64_t>>(
              policyFactory.createPolicy(DataType::Int64)),
          values,
          buffer);
      ChunkedStreamWriter writer{buffer, {.type = compressionType}};
      for (const auto segment : writer.encode(encoded)) {
        stream += segment;
      }
    }
    return stream;
  }

  // Returns a reader of 'stream' whose input buffers hold 'blockSize' bytes.
  EncodedStreamReader makeReader(
      const std::string& stream,
      uint64_t blockSize) {
    return EncodedStreamReader{
        std::make_unique<dwio::common::SeekableArrayInputStream>(
            stream.data(), stream.size(), blockSize),
        /*dictionaryAlphabetLoader=*/nullptr,
        /*useVarintRowCount=*/false,
        *pool_};
  }

  // Decodes the rows of 'stream'.
  std::vector<int64_t> decode(const EncodedStream& stream) {
    std::vector<int64_t> values;
    uint32_t skip = stream.rows.startRow;
    uint32_t remaining = stream.rows.numRows();
    for (const auto& chunk : stream.chunks) {
      // Open the chunk. The run starts in the first one.
      auto encoding = EncodingFactory{}.create(
          *pool_,
          std::string_view{chunk->as<char>(), chunk->size()},
          [](uint32_t) { return nullptr; });
      if (skip >= encoding->rowCount()) {
        ADD_FAILURE() << "Run starts outside the first chunk";
        return {};
      }

      // Decode the chunk's rows of the stream.
      encoding->skip(skip);
      const auto count = std::min(encoding->rowCount() - skip, remaining);
      const auto start = values.size();
      values.resize(start + count);
      encoding->materialize(count, values.data() + start);
      skip = 0;
      remaining -= count;
    }
    EXPECT_EQ(remaining, 0);
    return values;
  }

  // Returns the values [begin, end).
  static std::vector<int64_t> sequence(int64_t begin, int64_t end) {
    std::vector<int64_t> values(end - begin);
    std::iota(values.begin(), values.end(), begin);
    return values;
  }

  const std::shared_ptr<memory::MemoryPool> pool_{
      memory::memoryManager()->addLeafPool()};
};

TEST_F(EncodedStreamReaderTest, readAcrossChunks) {
  const auto stream = encodeStream(
      {sequence(0, 5), sequence(5, 10), sequence(10, 15)},
      CompressionType::Uncompressed);
  auto reader = makeReader(stream, /*blockSize=*/0);

  // Values within the first chunk.
  {
    const auto run = reader.read(3);
    EXPECT_THAT(run.chunks, testing::SizeIs(1));
    EXPECT_EQ(run.rows, (RowRange{0, 3}));
    EXPECT_EQ(decode(run), sequence(0, 3));
  }

  // Values spanning two chunks: the rows start in the first.
  {
    const auto run = reader.read(5);
    EXPECT_THAT(run.chunks, testing::SizeIs(2));
    EXPECT_EQ(run.rows, (RowRange{3, 8}));
    EXPECT_EQ(decode(run), sequence(3, 8));
  }

  // Skipped values are in no run.
  {
    reader.skipTo(12);
    EXPECT_EQ(reader.position(), 12);
    const auto run = reader.read(3);
    EXPECT_THAT(run.chunks, testing::SizeIs(1));
    EXPECT_EQ(run.rows, (RowRange{2, 5}));
    EXPECT_EQ(decode(run), sequence(12, 15));
    EXPECT_EQ(reader.position(), 15);
  }

  // No values, no chunks.
  EXPECT_THAT(reader.read(0).chunks, testing::IsEmpty());
}

TEST_F(EncodedStreamReaderTest, runsShareChunks) {
  const auto stream =
      encodeStream({sequence(0, 10)}, CompressionType::Uncompressed);
  auto reader = makeReader(stream, /*blockSize=*/0);

  const auto first = reader.read(2);
  const auto second = reader.read(3);
  ASSERT_THAT(first.chunks, testing::SizeIs(1));
  ASSERT_THAT(second.chunks, testing::SizeIs(1));
  EXPECT_EQ(first.chunks[0], second.chunks[0]);
  EXPECT_EQ(second.rows, (RowRange{2, 5}));
  EXPECT_EQ(decode(second), sequence(2, 5));
}

TEST_F(EncodedStreamReaderTest, compressedChunks) {
  const std::vector<int64_t> values(1'000, 7);
  const auto stream = encodeStream({values, values}, CompressionType::Zstd);
  const char* headerPosition = stream.data();
  ASSERT_EQ(
      readChunkHeader(headerPosition).compressionType, CompressionType::Zstd);
  auto reader = makeReader(stream, /*blockSize=*/0);

  std::vector<int64_t> expected(values);
  expected.insert(expected.end(), values.begin(), values.end());
  EXPECT_EQ(decode(reader.read(2'000)), expected);
}

TEST_F(EncodedStreamReaderTest, smallInputBuffers) {
  const auto stream = encodeStream(
      {sequence(0, 5), sequence(5, 10)}, CompressionType::Uncompressed);
  auto reader = makeReader(stream, /*blockSize=*/1);

  EXPECT_EQ(decode(reader.read(10)), sequence(0, 10));
}

TEST_F(EncodedStreamReaderTest, dictionaryAlphabetLoadedOnce) {
  const auto stream = encodeStream(
      {sequence(0, 5), sequence(5, 10)}, CompressionType::Uncompressed);
  int numLoads{0};
  EncodedStreamReader reader{
      std::make_unique<dwio::common::SeekableArrayInputStream>(
          stream.data(), stream.size()),
      [&numLoads] {
        ++numLoads;
        return std::shared_ptr<const SharedDictionaryAlphabet>{};
      },
      /*useVarintRowCount=*/false,
      *pool_};
  EXPECT_EQ(numLoads, 0);

  // Skipping values opens a chunk but doesn't load the dictionary.
  reader.skipTo(3);
  EXPECT_EQ(numLoads, 0);

  // Reading loads it once for the whole stream.
  reader.read(4);
  EXPECT_EQ(numLoads, 1);
  reader.read(3);
  EXPECT_EQ(numLoads, 1);
}

TEST_F(EncodedStreamReaderTest, errors) {
  {
    EncodedStreamReader reader{/*input=*/nullptr,
                               /*dictionaryAlphabetLoader=*/nullptr,
                               /*useVarintRowCount=*/false,
                               *pool_};
    NIMBLE_ASSERT_FILE_THROW(reader.read(1), "Stream without data has values");
  }

  {
    const auto stream =
        encodeStream({sequence(0, 5)}, CompressionType::Uncompressed);
    auto reader = makeReader(stream, /*blockSize=*/0);
    NIMBLE_ASSERT_FILE_THROW(reader.read(6), "Encoded stream is truncated");
  }

  {
    const auto stream =
        encodeStream({sequence(0, 5)}, CompressionType::Uncompressed);
    auto reader = makeReader(stream, /*blockSize=*/0);
    reader.skipTo(3);
    NIMBLE_ASSERT_THROW(reader.skipTo(2), "Encoded stream cannot seek back");
  }
}

} // namespace
} // namespace facebook::nimble
