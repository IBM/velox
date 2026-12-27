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

#include "velox/dwio/nimble/selective/EncodedValuesDecoder.h"

#include <cstring>
#include <numeric>

#include <gtest/gtest.h>

#include "velox/common/Casts.h"
#include "velox/common/memory/Memory.h"
#include "velox/dwio/nimble/common/Buffer.h"
#include "velox/dwio/nimble/common/tests/GTestUtils.h"
#include "velox/dwio/nimble/encodings/common/EncodingFactory.h"
#include "velox/dwio/nimble/encodings/selection/EncodingSelectionPolicy.h"

namespace facebook::nimble {
namespace {

using namespace facebook::velox;

class EncodedValuesDecoderTest : public ::testing::Test {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  // Returns a chunk holding 'encoded'.
  BufferPtr makeChunk(std::string_view encoded) {
    auto chunk = AlignedBuffer::allocate<char>(encoded.size(), pool_.get());
    std::memcpy(chunk->asMutable<char>(), encoded.data(), encoded.size());
    return chunk;
  }

  // Returns a chunk of 'values'.
  BufferPtr makeChunk(const std::vector<int64_t>& values) {
    Buffer buffer{*pool_};
    return makeChunk(
        EncodingFactory::encode<int64_t>(makePolicy(), values, buffer));
  }

  // Returns a chunk of one value per element of 'notNulls': the next of
  // 'values' where it is true, a null where it is false.
  BufferPtr makeNullableChunk(
      const std::vector<int64_t>& values,
      const std::vector<bool>& notNulls) {
    Buffer buffer{*pool_};
    const std::unique_ptr<bool[]> notNullFlags{new bool[notNulls.size()]};
    std::copy(notNulls.begin(), notNulls.end(), notNullFlags.get());
    return makeChunk(
        EncodingFactory::encodeNullable<int64_t>(
            makePolicy(),
            values,
            std::span<const bool>{notNullFlags.get(), notNulls.size()},
            buffer));
  }

  static std::unique_ptr<EncodingSelectionPolicy<int64_t>> makePolicy() {
    return checkedPointerCast<EncodingSelectionPolicy<int64_t>>(
        ManualEncodingSelectionPolicyFactory{}.createPolicy(DataType::Int64));
  }

  // Returns a decoder of a stream of 'chunks'.
  EncodedValuesDecoder<int64_t> makeDecoder(std::vector<BufferPtr> chunks) {
    return EncodedValuesDecoder<int64_t>{
        EncodedStream{.chunks = std::move(chunks)},
        Encoding::Options{},
        *pool_};
  }

  // Decodes rows [startRow, endRow).
  static std::vector<int64_t> decode(
      EncodedValuesDecoder<int64_t>& decoder,
      uint32_t startRow,
      uint32_t endRow,
      bool keep) {
    std::vector<int64_t> values(endRow - startRow);
    decoder.decode(
        RowRange{startRow, endRow}, values.data(), /*nulls=*/nullptr, keep);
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

TEST_F(EncodedValuesDecoderTest, forwardReadsContinue) {
  auto decoder = makeDecoder({makeChunk(sequence(0, 20))});

  EXPECT_EQ(decode(decoder, 0, 5, /*keep=*/false), sequence(0, 5));
  EXPECT_EQ(decode(decoder, 8, 12, /*keep=*/false), sequence(8, 12));
  EXPECT_EQ(decode(decoder, 15, 20, /*keep=*/false), sequence(15, 20));
  EXPECT_EQ(decoder.stats().numOpens, 1);
  EXPECT_EQ(decoder.stats().numDecodedValues, 14);
}

TEST_F(EncodedValuesDecoderTest, readAcrossChunks) {
  auto decoder = makeDecoder(
      {makeChunk(sequence(0, 10)),
       makeChunk(sequence(10, 20)),
       makeChunk(sequence(20, 30))});

  EXPECT_EQ(decode(decoder, 5, 25, /*keep=*/false), sequence(5, 25));
  EXPECT_EQ(decoder.stats().numOpens, 3);
  EXPECT_EQ(decoder.stats().numDecodedValues, 20);
}

TEST_F(EncodedValuesDecoderTest, rowsPastTheChunks) {
  auto decoder = makeDecoder({makeChunk(sequence(0, 10))});

  NIMBLE_ASSERT_THROW(
      decode(decoder, 5, 11, /*keep=*/false),
      "Rows must be within the stream's chunks");
}

TEST_F(EncodedValuesDecoderTest, chunkOfAnotherType) {
  // A chunk of 4-byte values, read as 8-byte values.
  Buffer buffer{*pool_};
  auto policy = checkedPointerCast<EncodingSelectionPolicy<int32_t>>(
      ManualEncodingSelectionPolicyFactory{}.createPolicy(DataType::Int32));
  const std::vector<int32_t> values{1, 2, 3};
  auto decoder = makeDecoder({makeChunk(
      EncodingFactory::encode<int32_t>(std::move(policy), values, buffer))});

  NIMBLE_ASSERT_THROW(
      decode(decoder, 0, 3, /*keep=*/false),
      "A chunk must have the decoder's data type");
}

TEST_F(EncodedValuesDecoderTest, chunksStayOpen) {
  // Reads alternate between two chunks, each continuing where it stopped.
  auto decoder =
      makeDecoder({makeChunk(sequence(0, 10)), makeChunk(sequence(10, 20))});

  EXPECT_EQ(decode(decoder, 0, 3, /*keep=*/false), sequence(0, 3));
  EXPECT_EQ(decode(decoder, 10, 14, /*keep=*/false), sequence(10, 14));
  EXPECT_EQ(decode(decoder, 3, 10, /*keep=*/false), sequence(3, 10));
  EXPECT_EQ(decode(decoder, 14, 20, /*keep=*/false), sequence(14, 20));
  EXPECT_EQ(decoder.stats().numOpens, 2);
}

TEST_F(EncodedValuesDecoderTest, backwardReadReopens) {
  auto decoder = makeDecoder({makeChunk(sequence(0, 20))});

  EXPECT_EQ(decode(decoder, 10, 15, /*keep=*/false), sequence(10, 15));
  EXPECT_EQ(decode(decoder, 2, 5, /*keep=*/false), sequence(2, 5));
  EXPECT_EQ(decoder.stats().numOpens, 2);
}

TEST_F(EncodedValuesDecoderTest, resetKeepsLastChunkOpen) {
  const auto first = makeChunk(sequence(0, 10));
  const auto second = makeChunk(sequence(10, 20));
  auto decoder = makeDecoder({first});
  EXPECT_EQ(decode(decoder, 2, 6, /*keep=*/true), sequence(2, 6));

  // The next stream starts in the open chunk: reading on doesn't reopen it.
  decoder.reset(EncodedStream{.chunks = {first, second}, .rows = {6, 15}});
  EXPECT_EQ(decode(decoder, 6, 15, /*keep=*/false), sequence(6, 15));
  EXPECT_EQ(decoder.stats().numOpens, 2);
  EXPECT_EQ(decoder.stats().numCopiedValues, 0);

  // A stream that starts in another chunk opens it.
  decoder.reset(EncodedStream{.chunks = {first}, .rows = {0, 2}});
  EXPECT_EQ(decode(decoder, 0, 2, /*keep=*/false), sequence(0, 2));
  EXPECT_EQ(decoder.stats().numOpens, 3);
}

TEST_F(EncodedValuesDecoderTest, keptRowsAreCopied) {
  auto decoder = makeDecoder({makeChunk(sequence(0, 20))});

  // Reads within the kept rows copy them.
  EXPECT_EQ(decode(decoder, 4, 9, /*keep=*/true), sequence(4, 9));
  EXPECT_EQ(decode(decoder, 4, 9, /*keep=*/false), sequence(4, 9));
  EXPECT_EQ(decode(decoder, 5, 8, /*keep=*/false), sequence(5, 8));
  EXPECT_EQ(decoder.stats().numDecodedValues, 5);
  EXPECT_EQ(decoder.stats().numCopiedValues, 8);

  // A read past them decodes.
  EXPECT_EQ(decode(decoder, 7, 11, /*keep=*/false), sequence(7, 11));
  EXPECT_EQ(decoder.stats().numDecodedValues, 9);
}

TEST_F(EncodedValuesDecoderTest, nulls) {
  // Values 0, null, 2, null, 4, 5.
  auto decoder = makeDecoder({makeNullableChunk(
      {0, 2, 4, 5}, {true, false, true, false, true, true})});
  const auto expectNulls = [](const std::vector<int64_t>& values,
                              uint64_t nulls) {
    EXPECT_EQ(values[0], 0);
    EXPECT_EQ(values[2], 2);
    EXPECT_EQ(values[4], 4);
    EXPECT_EQ(values[5], 5);
    EXPECT_EQ(nulls & 0x3f, 0b110101);
  };

  // Decoded rows, kept, then copied.
  for (auto i = 0; i < 2; ++i) {
    std::vector<int64_t> values(6);
    uint64_t nulls{0};
    decoder.decode(RowRange{0, 6}, values.data(), &nulls, /*keep=*/true);
    expectNulls(values, nulls);
  }
  EXPECT_EQ(decoder.stats().numDecodedValues, 6);
  EXPECT_EQ(decoder.stats().numCopiedValues, 6);
}

TEST_F(EncodedValuesDecoderTest, nullsAcrossChunks) {
  // Values 0, null, 2, then null, 4.
  auto decoder = makeDecoder(
      {makeNullableChunk({0, 2}, {true, false, true}),
       makeNullableChunk({4}, {false, true})});

  std::vector<int64_t> values(4);
  uint64_t nulls{0};
  decoder.decode(RowRange{1, 5}, values.data(), &nulls, /*keep=*/false);
  EXPECT_EQ(nulls & 0b1111, 0b1010);
  EXPECT_EQ(values[1], 2);
  EXPECT_EQ(values[3], 4);
}

TEST_F(EncodedValuesDecoderTest, nullsOfRowsKeptWithout) {
  // Values 0, null, 2.
  auto decoder = makeDecoder({makeNullableChunk({0, 2}, {true, false, true})});

  // Rows kept without their nulls are decoded again for them.
  std::vector<int64_t> values(3);
  decoder.decode(
      RowRange{0, 3}, values.data(), /*nulls=*/nullptr, /*keep=*/true);
  uint64_t nulls{0};
  decoder.decode(RowRange{0, 3}, values.data(), &nulls, /*keep=*/false);
  EXPECT_EQ(nulls & 0b111, 0b101);
  EXPECT_EQ(decoder.stats().numCopiedValues, 0);
  EXPECT_EQ(decoder.stats().numDecodedValues, 6);
}

} // namespace
} // namespace facebook::nimble
