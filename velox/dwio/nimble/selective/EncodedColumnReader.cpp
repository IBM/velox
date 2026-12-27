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

#include <algorithm>
#include <limits>

#include "velox/dwio/common/SelectiveColumnReaderInternal.h"
#include "velox/dwio/nimble/common/Exceptions.h"
#include "velox/dwio/nimble/encodings/common/EncodingPrefix.h"
#include "velox/dwio/nimble/selective/EncodedStreamReader.h"
#include "velox/dwio/nimble/selective/EncodedValuesDecoder.h"
#include "velox/dwio/nimble/selective/NullColumnReader.h"
#include "velox/dwio/nimble/selective/ReaderBase.h"

namespace facebook::nimble {

using namespace facebook::velox;

namespace {

// Returns options to decode chunks with after the reader is gone: drops the
// pools and statistics the reader owns, and the shared dictionary, which each
// stream supplies itself.
Encoding::Options detachedOptions(Encoding::Options options) {
  options.bufferPool = nullptr;
  options.encodingBufferPool = nullptr;
  options.decodingStats = nullptr;
  options.sharedDictionaryAlphabet = nullptr;
  return options;
}

// Returns the number of values in 'chunk'.
uint32_t chunkSize(const BufferPtr& chunk, bool useVarintRowCount) {
  return EncodingPrefix::readRowCount(
      std::string_view{chunk->as<char>(), chunk->size()}, useVarintRowCount);
}

// Returns the last 'count' rows of 'stream'.
EncodedStream
lastRows(const EncodedStream& stream, uint32_t count, bool useVarintRowCount) {
  NIMBLE_CHECK_LE(count, stream.rows.numRows());
  EncodedStream result;
  result.dictionaryAlphabet = stream.dictionaryAlphabet;
  if (count == 0) {
    return result;
  }

  // Find the chunk holding the first of the rows.
  const auto first = stream.rows.endRow - count;
  size_t chunk{0};
  uint32_t chunkStart{0};
  for (;;) {
    const auto size = chunkSize(stream.chunks.at(chunk), useVarintRowCount);
    if (first < chunkStart + size) {
      break;
    }
    chunkStart += size;
    ++chunk;
  }

  // Keep that chunk and the ones after it.
  result.chunks.assign(
      stream.chunks.begin() + static_cast<std::ptrdiff_t>(chunk),
      stream.chunks.end());
  result.rows = RowRange{first - chunkStart, stream.rows.endRow - chunkStart};
  return result;
}

// Returns 'first' followed by 'second', which continues it in the stream.
EncodedStream concat(EncodedStream first, const EncodedStream& second) {
  if (first.chunks.empty()) {
    return second;
  }
  if (second.chunks.empty()) {
    return first;
  }

  // 'second' starts in the last chunk of 'first' or in the chunk after it.
  const bool sharesChunk = second.chunks.front() == first.chunks.back();
  first.chunks.insert(
      first.chunks.end(),
      second.chunks.begin() + (sharesChunk ? 1 : 0),
      second.chunks.end());

  // The rows of both must fit a row range.
  NIMBLE_CHECK_LE(
      second.rows.numRows(),
      std::numeric_limits<uint32_t>::max() - first.rows.endRow,
      "Encoded stream run is too long");
  first.rows.endRow += second.rows.numRows();
  return first;
}

// Reads the rows of a column's streams as chunks, without decoding them. The
// streams of a column form a tree that follows its type: a scalar has a
// stream, and an array has its lengths and the streams of its elements.
class EncodedStreams {
 public:
  explicit EncodedStreams(std::shared_ptr<const Type> type)
      : type_{std::move(type)} {}

  virtual ~EncodedStreams() = default;

  // Reads the next 'numRows' rows, and adds their streams to 'streams' in the
  // order of their offsets in type(). Only skips the rows if 'keep' is false.
  virtual void
  read(uint32_t numRows, bool keep, std::vector<EncodedStream>& streams) = 0;

  // The column's type, with its streams numbered as the streams read() adds.
  const std::shared_ptr<const Type>& type() const {
    return type_;
  }

 private:
  const std::shared_ptr<const Type> type_;
};

// The stream of a scalar column.
class ScalarStreams : public EncodedStreams {
 public:
  ScalarStreams(
      std::shared_ptr<const Type> type,
      std::unique_ptr<EncodedStreamReader> stream)
      : EncodedStreams{std::move(type)}, stream_{std::move(stream)} {}

  void read(uint32_t numRows, bool keep, std::vector<EncodedStream>& streams)
      override {
    if (keep) {
      streams.push_back(stream_->read(numRows));
    } else {
      stream_->skipTo(stream_->position() + numRows);
    }
  }

 private:
  const std::unique_ptr<EncodedStreamReader> stream_;
};

// A stream of lengths or offsets, read as chunks and decoded from the same
// chunks.
class DecodedStream {
 public:
  DecodedStream(
      std::unique_ptr<EncodedStreamReader> stream,
      const Encoding::Options& options,
      memory::MemoryPool& pool)
      : stream_{std::move(stream)},
        decoder_{EncodedStream{}, options, pool},
        pool_{&pool} {}

  // Reads the next 'numRows' rows, and decodes them into values() and
  // nulls().
  EncodedStream read(uint32_t numRows);

  // The values of the last read's rows.
  const std::vector<uint32_t>& values() const {
    return values_;
  }

  // The nulls of the last read's rows.
  const uint64_t* nulls() const {
    return nulls_->as<uint64_t>();
  }

 private:
  const std::unique_ptr<EncodedStreamReader> stream_;
  EncodedValuesDecoder<uint32_t> decoder_;
  memory::MemoryPool* const pool_;
  std::vector<uint32_t> values_;
  BufferPtr nulls_;
};

EncodedStream DecodedStream::read(uint32_t numRows) {
  // Room for a value and a null bit per row.
  auto rows = stream_->read(numRows);
  values_.resize(numRows);
  if (nulls_ == nullptr || !nulls_->isMutable() ||
      nulls_->capacity() < bits::nbytes(numRows)) {
    nulls_ = allocateNulls(static_cast<vector_size_t>(numRows), pool_);
  }

  // Nothing to decode: keep the open chunk for the next read.
  if (numRows == 0) {
    return rows;
  }

  // The rows follow the last read's, so the chunk where those ended stays
  // open.
  decoder_.reset(rows);
  decoder_.decode(
      rows.rows, values_.data(), nulls_->asMutable<uint64_t>(), /*keep=*/false);
  return rows;
}

// The streams of an array column: the lengths, which have the rows' nulls,
// and the streams of the elements. Decodes the lengths only to know how many
// elements the rows have.
class LengthsStreams : public EncodedStreams {
 public:
  LengthsStreams(
      std::shared_ptr<const Type> type,
      std::unique_ptr<EncodedStreamReader> lengths,
      std::vector<std::unique_ptr<EncodedStreams>> children,
      const Encoding::Options& options,
      memory::MemoryPool& pool)
      : EncodedStreams{std::move(type)},
        lengths_{std::move(lengths), options, pool},
        children_{std::move(children)} {}

  void read(uint32_t numRows, bool keep, std::vector<EncodedStream>& streams)
      override;

 private:
  DecodedStream lengths_;
  const std::vector<std::unique_ptr<EncodedStreams>> children_;
};

void LengthsStreams::read(
    uint32_t numRows,
    bool keep,
    std::vector<EncodedStream>& streams) {
  // The lengths, decoded with the nulls.
  auto lengths = lengths_.read(numRows);
  const auto* nulls = lengths_.nulls();
  int64_t numElements{0};
  bits::forEachSetBit(nulls, 0, static_cast<int32_t>(numRows), [&](auto row) {
    numElements += lengths_.values()[row];
  });
  if (keep) {
    streams.push_back(std::move(lengths));
  }

  // The elements of the rows.
  for (const auto& child : children_) {
    child->read(static_cast<uint32_t>(numElements), keep, streams);
  }
}

// The streams of a deduplicated array column (ArrayWithOffsets): an offset per
// row, which has the rows' nulls, and a length and the elements per run of
// rows with the same offset. For example, rows [1, 2], [1, 2], [3] form two
// runs, with elements 1, 2, 3. A run can continue into the next batch, whose
// streams then start with the run's length and elements. The elements are
// scalars, so that the last run's can be cut from their stream.
class DeduplicatedStreams : public EncodedStreams {
 public:
  DeduplicatedStreams(
      std::shared_ptr<const Type> type,
      std::unique_ptr<EncodedStreamReader> offsets,
      std::unique_ptr<EncodedStreamReader> lengths,
      std::unique_ptr<EncodedStreamReader> elements,
      const Encoding::Options& options,
      memory::MemoryPool& pool)
      : EncodedStreams{std::move(type)},
        offsets_{std::move(offsets), options, pool},
        lengths_{std::move(lengths), options, pool},
        elements_{std::move(elements)},
        useVarintRowCount_{options.useVarintRowCount} {}

  void read(uint32_t numRows, bool keep, std::vector<EncodedStream>& streams)
      override;

 private:
  DecodedStream offsets_;
  DecodedStream lengths_;
  const std::unique_ptr<EncodedStreamReader> elements_;
  const bool useVarintRowCount_;

  // The offset of the last run read, and its length and elements.
  int64_t latestOffset_{-1};
  EncodedStream lastRunLength_;
  EncodedStream lastRunElements_;
};

void DeduplicatedStreams::read(
    uint32_t numRows,
    bool keep,
    std::vector<EncodedStream>& streams) {
  // The offsets, decoded with the nulls.
  auto offsets = offsets_.read(numRows);
  const auto* nulls = offsets_.nulls();

  // A non-null row whose offset differs from the last non-null row's starts a
  // run. Rows before the first new run continue the last run read.
  auto offset = latestOffset_;
  uint32_t numNewRuns{0};
  bool continuesLastRun{false};
  bits::forEachSetBit(nulls, 0, static_cast<int32_t>(numRows), [&](auto row) {
    const auto rowOffset = offsets_.values()[row];
    if (rowOffset != offset) {
      offset = rowOffset;
      ++numNewRuns;
    } else if (numNewRuns == 0) {
      continuesLastRun = true;
    }
  });

  // One length per new run, and their elements.
  auto lengths = lengths_.read(numNewRuns);
  int64_t numElements{0};
  for (uint32_t run = 0; run < numNewRuns; ++run) {
    numElements += lengths_.values()[run];
  }
  const uint32_t lastLength =
      numNewRuns > 0 ? lengths_.values()[numNewRuns - 1] : 0;

  // Read the elements kept: all of them, or only the last run's.
  if (!keep) {
    elements_->skipTo(elements_->position() + numElements - lastLength);
  }
  auto elements = elements_->read(keep ? numElements : lastLength);

  // The streams start with the run the batch continues.
  if (keep) {
    streams.push_back(std::move(offsets));
    streams.push_back(
        continuesLastRun ? concat(lastRunLength_, lengths) : lengths);
    streams.push_back(
        continuesLastRun ? concat(lastRunElements_, elements) : elements);
  }

  // Keep the last run for a batch that continues it.
  if (numNewRuns > 0) {
    lastRunLength_ = lastRows(lengths, 1, useVarintRowCount_);
    lastRunElements_ = lastRows(elements, lastLength, useVarintRowCount_);
    latestOffset_ = offset;
  }
}

// Opens the streams of a column, and numbers them as EncodedBatch has them.
struct StreamsContext {
  NimbleParams& params;
  const Encoding::Options& options;
  memory::MemoryPool& pool;

  // The offset of the next stream in the type of the streams.
  offset_size nextOffset{0};

  // A reader of the stream 'descriptor'.
  std::unique_ptr<EncodedStreamReader> openStream(
      const StreamDescriptor& descriptor) {
    const auto streamId = descriptor.offset();
    return std::make_unique<EncodedStreamReader>(
        params.streams().enqueue(streamId, params.lazyColumnIo()),
        params.streams().dictionaryAlphabetLoader(streamId),
        options.useVarintRowCount,
        pool);
  }

  // Returns 'descriptor' with the offset of the next stream in
  // EncodedBatch::streams.
  StreamDescriptor renumber(const StreamDescriptor& descriptor) {
    return StreamDescriptor{nextOffset++, descriptor.scalarKind()};
  }
};

std::unique_ptr<EncodedStreams> makeStreams(
    const Type& nimbleType,
    StreamsContext& context);

// Returns the streams of a scalar column.
std::unique_ptr<EncodedStreams> makeStreamsScalar(
    const ScalarType& scalar,
    StreamsContext& context) {
  const auto& descriptor = scalar.scalarDescriptor();
  auto stream = context.openStream(descriptor);
  auto type = std::make_shared<ScalarType>(context.renumber(descriptor));
  return std::make_unique<ScalarStreams>(std::move(type), std::move(stream));
}

// Returns the streams of an array column: the lengths come before the
// elements' streams.
std::unique_ptr<EncodedStreams> makeStreamsArray(
    const ArrayType& array,
    StreamsContext& context) {
  // The lengths.
  auto lengths = context.openStream(array.lengthsDescriptor());
  auto lengthsDescriptor = context.renumber(array.lengthsDescriptor());

  // The elements' streams follow.
  std::vector<std::unique_ptr<EncodedStreams>> children;
  children.push_back(makeStreams(*array.elements(), context));
  auto type = std::make_shared<ArrayType>(
      std::move(lengthsDescriptor), children[0]->type());
  return std::make_unique<LengthsStreams>(
      std::move(type),
      std::move(lengths),
      std::move(children),
      context.options,
      context.pool);
}

// Returns the streams of a deduplicated array column: the offsets and lengths
// come before the elements' stream.
std::unique_ptr<EncodedStreams> makeStreamsArrayWithOffsets(
    const ArrayWithOffsetsType& array,
    StreamsContext& context) {
  // The offsets, the lengths and the elements' stream.
  const auto& elements = array.elements()->asScalar().scalarDescriptor();
  auto offsets = context.openStream(array.offsetsDescriptor());
  auto lengths = context.openStream(array.lengthsDescriptor());
  auto elementsStream = context.openStream(elements);

  // Numbered in that order.
  auto offsetsDescriptor = context.renumber(array.offsetsDescriptor());
  auto lengthsDescriptor = context.renumber(array.lengthsDescriptor());
  auto elementsDescriptor = context.renumber(elements);
  auto type = std::make_shared<ArrayWithOffsetsType>(
      std::move(offsetsDescriptor),
      std::move(lengthsDescriptor),
      std::make_shared<ScalarType>(std::move(elementsDescriptor)));
  return std::make_unique<DeduplicatedStreams>(
      std::move(type),
      std::move(offsets),
      std::move(lengths),
      std::move(elementsStream),
      context.options,
      context.pool);
}

// Returns the streams of a column of 'nimbleType', numbered from
// 'context.nextOffset' in their type(). Advances 'context.nextOffset' past
// them.
std::unique_ptr<EncodedStreams> makeStreams(
    const Type& nimbleType,
    StreamsContext& context) {
  switch (nimbleType.kind()) {
    case Kind::Scalar:
      return makeStreamsScalar(nimbleType.asScalar(), context);
    case Kind::Array:
      return makeStreamsArray(nimbleType.asArray(), context);
    case Kind::ArrayWithOffsets:
      return makeStreamsArrayWithOffsets(
          nimbleType.asArrayWithOffsets(), context);
    default:
      NIMBLE_UNREACHABLE(
          "Unsupported encoded column: {}", toString(nimbleType.kind()));
  }
}

// Returns the streams of a column of 'nimbleType', numbered from 0 as
// EncodedBatch has them.
std::unique_ptr<EncodedStreams> makeStreams(
    const Type& nimbleType,
    NimbleParams& params,
    const Encoding::Options& options,
    memory::MemoryPool& pool) {
  StreamsContext context{.params = params, .options = options, .pool = pool};
  return makeStreams(nimbleType, context);
}

// Reads a column without decoding it, and makes the output vector of each
// batch with a user-defined decoder. Reads the column's streams as chunks with
// EncodedStreams.
class EncodedColumnReader : public dwio::common::SelectiveColumnReader {
 public:
  // Reads the streams with 'params', and the nulls of rows without rows in
  // the streams with 'rowsParams'. See createEncodedColumnReader().
  EncodedColumnReader(
      const TypePtr& requestedType,
      const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
      NimbleParams& params,
      NimbleParams& rowsParams,
      common::ScanSpec& scanSpec,
      CustomColumnDecoder decoder);

  uint64_t skip(uint64_t numValues) override;

  void read(int64_t offset, const RowSet& rows, const uint64_t* incomingNulls)
      override;

  void getValues(const RowSet& rows, VectorPtr* result) override;

  void seekToRowGroup(int64_t /*index*/) override {
    NIMBLE_UNREACHABLE("Nimble has no row groups");
  }

  // Nulls come from the streams, which a nulls-only read would not advance.
  bool readsNullsOnly() const override {
    return false;
  }

 private:
  // Reads the next 'numRows' rows of the streams. Keeps their chunks in
  // 'batch_' if 'keep' is true.
  void readStreamRows(uint32_t numRows, bool keep);

  const CustomColumnDecoder decoder_;
  const TypePtr outputType_;
  const Encoding::Options encodingOptions_;
  const std::unique_ptr<EncodedStreams> streams_;

  // The chunks of the rows the last read covered.
  EncodedBatch batch_;
  uint32_t numStreamRows_{0};
};

EncodedColumnReader::EncodedColumnReader(
    const TypePtr& requestedType,
    const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
    NimbleParams& params,
    NimbleParams& rowsParams,
    common::ScanSpec& scanSpec,
    CustomColumnDecoder decoder)
    : SelectiveColumnReader{requestedType, fileType, rowsParams, scanSpec},
      decoder_{std::move(decoder)},
      outputType_{requestedType},
      encodingOptions_{detachedOptions(params.encodingFactory().options())},
      streams_{
          makeStreams(*params.nimbleType(), params, encodingOptions_, *pool_)} {
}

void EncodedColumnReader::readStreamRows(uint32_t numRows, bool keep) {
  batch_ = EncodedBatch{};
  numStreamRows_ = numRows;
  streams_->read(numRows, keep, batch_.streams);

  // The batch's schema and options.
  if (keep) {
    batch_.schema = streams_->type();
    batch_.encodingOptions = encodingOptions_;
  }
}

uint64_t EncodedColumnReader::skip(uint64_t numValues) {
  // Rows of a flat map without the key have no rows in the streams.
  const auto numStreamRows = SelectiveColumnReader::skip(numValues);
  readStreamRows(static_cast<uint32_t>(numStreamRows), /*keep=*/false);
  return numStreamRows;
}

void EncodedColumnReader::read(
    int64_t offset,
    const RowSet& rows,
    const uint64_t* incomingNulls) {
  // Skip to 'offset', and read the nulls of rows without rows in the streams.
  prepareRead<char>(offset, rows, incomingNulls);
  const vector_size_t numRows = rows.back() + 1;
  const auto numStreamRows = nullsInReadRange_ != nullptr
      ? bits::countNonNulls(nullsInReadRange_->as<uint64_t>(), 0, numRows)
      : numRows;
  readStreamRows(static_cast<uint32_t>(numStreamRows), /*keep=*/true);
  readOffset_ = offset + numRows;
  anyNulls_ = nullsInReadRange_ != nullptr;
  numValues_ = static_cast<vector_size_t>(rows.size());
}

void EncodedColumnReader::getValues(const RowSet& rows, VectorPtr* result) {
  // The decoder makes a value per stream row.
  const auto decoded =
      decoder_(std::move(batch_), {.targetType = outputType_, .pool = pool_});
  batch_ = EncodedBatch{};
  NIMBLE_CHECK_EQ(decoded->size(), numStreamRows_);

  // All the rows have stream rows: the decoded vector is the result.
  const auto numRows = static_cast<vector_size_t>(rows.size());
  const auto* parentNulls = nullsInReadRange_ != nullptr
      ? nullsInReadRange_->as<uint64_t>()
      : nullptr;
  if (parentNulls == nullptr &&
      static_cast<uint32_t>(numRows) == numStreamRows_) {
    *result = decoded;
    return;
  }

  // No row has a stream row: all are null.
  if (numStreamRows_ == 0) {
    *result = BaseVector::createNullConstant(outputType_, numRows, pool_);
    return;
  }

  // Index each row's stream row, or null the rows without one.
  auto indices = allocateIndices(numRows, pool_);
  auto* rawIndices = indices->asMutable<vector_size_t>();
  BufferPtr nulls =
      parentNulls != nullptr ? allocateNulls(numRows, pool_) : nullptr;
  vector_size_t row{0};
  vector_size_t streamRow{0};
  for (vector_size_t i = 0; i < numRows; ++i) {
    for (; row < rows[i]; ++row) {
      streamRow += parentNulls == nullptr || !bits::isBitNull(parentNulls, row);
    }
    if (parentNulls != nullptr && bits::isBitNull(parentNulls, rows[i])) {
      bits::setNull(nulls->asMutable<uint64_t>(), i);
      rawIndices[i] = 0;
    } else {
      rawIndices[i] = streamRow;
    }
  }

  // Wrap the decoded values rather than copy them.
  *result = BaseVector::wrapInDictionary(
      std::move(nulls), std::move(indices), numRows, decoded);
}

// Returns the elements of an array of 'nimbleType', or nullptr if it is not an
// array.
const Type* FOLLY_NULLABLE getElements(const Type& nimbleType) {
  switch (nimbleType.kind()) {
    case Kind::Array:
      return nimbleType.asArray().elements().get();
    case Kind::ArrayWithOffsets:
      return nimbleType.asArrayWithOffsets().elements().get();
    default:
      return nullptr;
  }
}

// Returns the stream of a column of 'nimbleType' that has a value per row.
const StreamDescriptor& rowsStream(const Type& nimbleType) {
  switch (nimbleType.kind()) {
    case Kind::Scalar:
      return nimbleType.asScalar().scalarDescriptor();
    case Kind::Array:
      return nimbleType.asArray().lengthsDescriptor();
    case Kind::ArrayWithOffsets:
      return nimbleType.asArrayWithOffsets().offsetsDescriptor();
    default:
      NIMBLE_UNREACHABLE(
          "Unsupported encoded column: {}", toString(nimbleType.kind()));
  }
}

} // namespace

std::unique_ptr<dwio::common::SelectiveColumnReader> createEncodedColumnReader(
    const TypePtr& requestedType,
    const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
    NimbleParams& params,
    common::ScanSpec& scanSpec,
    CustomColumnDecoder decoder) {
  NIMBLE_CHECK(decoder != nullptr, "Custom column decoder is empty");

  // Check the column before choosing its reader, so that a stripe of only
  // nulls fails as the stripes with values do.
  const auto& nimbleType = *params.nimbleType();
  const auto* elements = getElements(nimbleType);
  NIMBLE_USER_CHECK(
      nimbleType.isScalar() || (elements != nullptr && elements->isScalar()),
      "Encoded reads of columns other than scalars and arrays of scalars are not supported: {}",
      fileType->type()->toString());

  // Nulls stay inside the encodings, so filters can't apply to them.
  if (const auto* filter = scanSpec.filter()) {
    NIMBLE_USER_CHECK(
        filter->kind() == common::FilterKind::kAlwaysTrue,
        "Filters on encoded columns are not supported: {}",
        filter->toString());
  }

  // A stripe without the stream that has a value per row has only null rows.
  if (!params.streams().hasStream(rowsStream(nimbleType).offset())) {
    return std::make_unique<NullColumnReader>(
        requestedType, fileType, params, scanSpec);
  }

  // The format data sees the column as a scalar of the stream with a value per
  // row: as for any scalar, it reads only the nulls of rows without rows in
  // the streams, of a null parent or a flat map without the key. The nulls in
  // that stream, as the lengths or offsets of arrays, stay in its encoding for
  // the decoder. The format data copies 'rowsType', so it can go with the
  // params.
  const std::shared_ptr<const Type> rowsType =
      std::make_shared<ScalarType>(rowsStream(nimbleType));
  auto rowsParams = params.makeChildParams(rowsType);
  rowsParams.setInMapDecoder(params.inMapDecoder());
  return std::make_unique<EncodedColumnReader>(
      requestedType,
      fileType,
      params,
      rowsParams,
      scanSpec,
      std::move(decoder));
}

} // namespace facebook::nimble
