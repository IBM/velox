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

#pragma once

#include <folly/container/F14Set.h>

#include "velox/dwio/common/FormatData.h"
#include "velox/dwio/common/Statistics.h"
#include "velox/dwio/nimble/encodings/common/EncodingFactory.h"
#include "velox/dwio/nimble/selective/ReaderBase.h"
#include "velox/dwio/nimble/selective/RowSizeTracker.h"

namespace facebook::nimble {

class ChunkedDecoder;
class FlatMapKeyNodePool;

class NimbleData : public velox::dwio::common::FormatData {
 public:
  NimbleData(
      const std::shared_ptr<const Type>& nimbleType,
      StripeStreams& streams,
      velox::memory::MemoryPool& memoryPool,
      ChunkedDecoder* inMapDecoder,
      const EncodingFactory& encodingFactory,
      bool preserveDictionaryEncoding = false,
      bool lazyColumnIo = false,
      velox::dwio::common::DecodingStats* decodingStats = nullptr,
      bool dictionaryAwareReads = false,
      bool scanFastPath = false,
      bool deferredDecoding = false);

  /// Read internal node nulls. For leaf nodes, we only copy `incomingNulls' if
  /// it exists. A nulls-only read of a scalar column reads its nulls from the
  /// value stream instead. With an in-map stream, the rows without the key come
  /// out null.
  void readNulls(
      velox::vector_size_t numValues,
      const uint64_t* incomingNulls,
      velox::BufferPtr& nulls,
      bool nullsOnly) override;

  /// With nulls-only reads enabled, a nulls-only skip skips the value stream,
  /// which holds the nulls, and returns 0. With an in-map stream, it skips the
  /// in-map stream too, and only the values of the rows with the key.
  uint64_t skipNulls(uint64_t numValues, bool nullsOnly) override;

  /// Decodes the nulls of the next 'numValues' rows, as readNulls() does, into
  /// a buffer that this object reuses across calls. Returns null if the column
  /// has no nulls. The result is valid until the next call. For a list or map,
  /// getPreloadedValues() then holds the lengths of these rows, so its skip
  /// sums the lengths of the non-null rows without decoding anything else.
  const uint64_t* readSkippedNulls(velox::vector_size_t numValues);

  uint64_t skip(uint64_t numValues) final {
    return skipNulls(numValues, false);
  }

  bool hasNulls() const final {
    return nullsDecoder_ != nullptr;
  }

  velox::dwio::common::PositionProvider seekToRowGroup(
      int64_t /*index*/) final {
    NIMBLE_UNSUPPORTED();
  }

  void filterRowGroups(
      const velox::common::ScanSpec& /*scanSpec*/,
      uint64_t /*rowsPerRowGroup*/,
      const velox::dwio::common::StatsContext& /*writerContext*/,
      FilterRowGroupsResult& /*result*/) final {
    NIMBLE_UNSUPPORTED();
  }

  const Type& nimbleType() const {
    return *nimbleType_;
  }

  ChunkedDecoder makeScalarDecoder();

  /// Rebinds the decoder that this column owns for its nulls, lengths or
  /// offsets stream to the stripe that its StripeStreams now reads. Makes the
  /// decoder if only the new stripe has the stream, and drops it if only the
  /// earlier stripe had it, as a column made for the new stripe would. Scalar
  /// columns decode their nulls with their values and own no such decoder. The
  /// columns of a reader tree share one StripeStreams. The caller moves it to
  /// the new stripe once for all of them with FileStripeStreams::setStripe()
  /// before this call, and loads the streams enqueued with
  /// FileStripeStreams::load() after it (see rebindColumnReader()).
  void rebindNullsDecoder();

  /// Drops the stream of the decoder that rebindNullsDecoder() rebinds, and
  /// keeps the decoder and its buffers for a later stripe (see
  /// SelectiveColumnReader::unbind()).
  void unbindNullsDecoder();

  /// Points 'decoder', which makeScalarDecoder() made for an earlier stripe, at
  /// this column's scalar stream in the current stripe. Call it between
  /// FileStripeStreams::setStripe() and FileStripeStreams::load(), like
  /// rebindNullsDecoder(). Returns false, having enqueued no stream, if the
  /// current stripe has no such stream.
  bool rebindScalarDecoder(ChunkedDecoder& decoder);

  /// Returns the StripeStreams that this column reads its streams from, which
  /// the columns of a reader tree share.
  const StripeStreams& streams() const {
    return *streams_;
  }

  /// Enables nulls-only reads through 'decoder', which decodes this scalar
  /// column's value stream. Takes effect only when:
  ///
  /// - scanFastPath is on.
  /// - The encodings are non-legacy.
  void setNullsOnlyDecoder(ChunkedDecoder* decoder);

  /// Sets the in-map decoder of the current stripe. The caller binds it to the
  /// stripe's in-map stream first. Null if the stripe has no in-map stream,
  /// which means every row has the key. inMapBuffer() then returns null.
  void setInMapDecoder(ChunkedDecoder* inMapDecoder);

  /// Returns true if nulls-only reads are enabled and 'scanSpec' needs only the
  /// column's nulls:
  ///
  /// - An IS NULL filter.
  /// - An IS NOT NULL filter on a column whose values are not kept.
  bool readsNullsOnly(const velox::common::ScanSpec& scanSpec) const;

  // Decoders for Timestamps
  ChunkedDecoder makeMicrosDecoder();
  ChunkedDecoder makeNanosDecoder();

  const velox::BufferPtr& getPreloadedValues();

  const uint64_t* inMap() const {
    return inMapDecoder_ ? inMap_->as<uint64_t>() : nullptr;
  }

  const velox::BufferPtr& inMapBuffer() {
    return inMap_;
  }

  const ChunkedDecoder* nullsDecoder() const {
    return nullsDecoder_.get();
  }

  const ChunkedDecoder* inMapDecoder() const {
    return inMapDecoder_;
  }

  /// Makes a decoder for the lengths stream of an ArrayWithOffsets,
  /// SlidingWindowArray or MapWithOffsets column. Their nulls stream is their
  /// offsets stream, so getPreloadedValues() returns offsets, and the lengths
  /// come from this separate non-nullable stream. An Array or Map column needs
  /// none: its nulls stream is its lengths stream, so getPreloadedValues()
  /// already returns the lengths.
  std::unique_ptr<ChunkedDecoder> makeLengthDecoder();

  /// Makes a decoder of a non-nullable metadata stream of this Hybrid FlatMap
  /// column, such as a group's key-presence or in-map stream, or returns null
  /// when the stripe lacks the stream.
  std::unique_ptr<ChunkedDecoder> makeMetadataDecoder(
      const StreamDescriptor& descriptor);

  bool nimblePreserveDictionaryEncoding() const {
    return preserveDictionaryEncoding_;
  }

  /// Loads the deferred lazy clone of this column's streams. Called from the
  /// shared column-loader read path, so it fires for every loader type and the
  /// streams are always resident before decode. No-op unless this column was
  /// given lazy I/O.
  void loadLazyInputStreams() override;

 private:
  // Makes the decoder of stream 'streamId' of the current stripe, which
  // 'input' reads, with the options of this column. 'decodeValuesWithNulls' is
  // set for the streams that encode nulls with their lengths or offsets.
  ChunkedDecoder makeStreamDecoder(
      std::unique_ptr<velox::dwio::common::SeekableInputStream> input,
      uint32_t streamId,
      bool decodeValuesWithNulls) const;

  std::unique_ptr<ChunkedDecoder> makeDecoder(
      const StreamDescriptor& descriptor,
      bool decodeValuesWithNulls);

  // Makes the decoder of the stream of 'nullsDescriptor_' in the current
  // stripe. Returns nullptr if this column has no such stream, or the current
  // stripe lacks it.
  std::unique_ptr<ChunkedDecoder> makeNullsDecoder();

  // Points 'decoder' at stream 'streamId' of the current stripe. Returns false
  // if the current stripe has no such stream.
  bool rebindDecoder(ChunkedDecoder& decoder, uint32_t streamId);

  const std::shared_ptr<const Type> nimbleType_;

  // Descriptor of the stream that 'nullsDecoder_' decodes: the nulls of a row,
  // flat map or Hybrid FlatMap, or the lengths or offsets, with their nulls, of
  // the other kinds. Null for the kinds that decode their nulls with their
  // values.
  const StreamDescriptor* const nullsDescriptor_;

  StripeStreams* const streams_;
  velox::memory::MemoryPool* const pool_;
  const EncodingFactory* const encodingFactory_;
  const bool lazyColumnIo_{false};
  const bool preserveDictionaryEncoding_{false};
  // Per-column decoding statistics. May be nullptr if column stats collection
  // is disabled.
  velox::dwio::common::DecodingStats* const decodingStats_{nullptr};
  const bool dictionaryAwareReads_{false};
  const bool scanFastPath_{false};

  // Makes the decoders of this column defer the encoding of each chunk to its
  // first read.
  const bool deferredDecoding_{false};

  // In-map decoder of the current stripe. Null if the stripe has no in-map
  // stream, which means every row has the key.
  ChunkedDecoder* inMapDecoder_{nullptr};

  // Decoder of a scalar column's value stream (which holds its nulls), owned by
  // the column reader. Null without scanFastPath.
  ChunkedDecoder* nullsOnlyDecoder_{nullptr};
  std::unique_ptr<ChunkedDecoder> nullsDecoder_;

  // In-map bits of the last readNulls() call. Null if the current stripe has no
  // in-map stream.
  velox::BufferPtr inMap_;
  // Nulls that readSkippedNulls() decodes, kept to reuse the buffer.
  velox::BufferPtr skippedNulls_;
};

class NimbleParams : public velox::dwio::common::FormatParams {
 public:
  /// 'nimbleType' must outlive the params, as a type of the file schema does.
  NimbleParams(
      velox::memory::MemoryPool& pool,
      velox::dwio::common::SplitStats& stats,
      const std::shared_ptr<const Type>& nimbleType,
      StripeStreams& streams,
      RowSizeTracker* rowSizeTracker,
      const EncodingFactory& encodingFactory,
      bool preserveFlatMapsInMemory = false,
      bool nimblePreserveDictionaryEncoding = false,
      const folly::F14FastSet<std::string>* lazyIoColumns = nullptr,
      bool lazyColumnIo = false,
      bool dictionaryAwareReads = false,
      bool scanFastPath = false,
      FlatMapKeyNodePool* flatMapKeyNodePool = nullptr,
      bool generateLazyChildren = true,
      bool deferredDecoding = false)
      : FormatParams(pool, stats),
        nimbleType_(nimbleType),
        streams_(&streams),
        rowSizeTracker_(rowSizeTracker),
        preserveFlatMapsInMemory_(preserveFlatMapsInMemory),
        lazyIoColumns_(lazyIoColumns),
        encodingFactory_(&encodingFactory),
        nimblePreserveDictionaryEncoding_{nimblePreserveDictionaryEncoding},
        dictionaryAwareReads_{dictionaryAwareReads},
        scanFastPath_{scanFastPath},
        flatMapKeyNodePool_{flatMapKeyNodePool},
        generateLazyChildren_{generateLazyChildren},
        deferredDecoding_{deferredDecoding},
        lazyColumnIo_(lazyColumnIo) {}

  /// Rejects a temporary 'nimbleType', which the params would refer to after
  /// it is destroyed.
  template <typename... Args>
  NimbleParams(
      velox::memory::MemoryPool& pool,
      velox::dwio::common::SplitStats& stats,
      std::shared_ptr<const Type>&& nimbleType,
      Args&&... args) = delete;

  std::unique_ptr<velox::dwio::common::FormatData> toFormatData(
      const std::shared_ptr<const velox::dwio::common::TypeWithId>& /*type*/,
      const velox::common::ScanSpec& /*scanSpec*/) override;

  /// Returns the params of a child column of type 'type', which must outlive
  /// them, as a type of the file schema does.
  NimbleParams makeChildParams(const std::shared_ptr<const Type>& type) {
    NimbleParams childParams(
        pool(),
        splitStats(),
        type,
        *streams_,
        rowSizeTracker_,
        *encodingFactory_,
        preserveFlatMapsInMemory_,
        nimblePreserveDictionaryEncoding_,
        /*lazyIoColumns=*/nullptr,
        lazyColumnIo_,
        dictionaryAwareReads_,
        scanFastPath_,
        flatMapKeyNodePool_,
        generateLazyChildren_,
        deferredDecoding_);
    return childParams;
  }

  /// Rejects a temporary 'type', which the params would refer to after it is
  /// destroyed.
  NimbleParams makeChildParams(std::shared_ptr<const Type>&& type) = delete;

  const std::shared_ptr<const Type>& nimbleType() const {
    return nimbleType_;
  }

  StripeStreams& streams() {
    return *streams_;
  }

  /// Marks this column for lazy I/O routing. Called by StructColumnReader
  /// for top-level columns eligible for lazy I/O.
  void setLazyColumnIo(bool lazyColumnIo) {
    lazyColumnIo_ = lazyColumnIo;
  }

  /// Returns true if this column's streams should be routed to the lazy
  /// input clone instead of the main (eager) input.
  bool lazyColumnIo() const {
    return lazyColumnIo_;
  }

  void setInMapDecoder(ChunkedDecoder* decoder) {
    inMapDecoder_ = decoder;
  }

  ChunkedDecoder* inMapDecoder() const {
    return inMapDecoder_;
  }

  FlatMapKeyNodePool* flatMapKeyNodePool() const {
    return flatMapKeyNodePool_;
  }

  bool preserveFlatMapsInMemory() const {
    return preserveFlatMapsInMemory_;
  }

  /// Returns true if any top-level columns are marked for lazy I/O.
  bool hasLazyIoColumns() const {
    return lazyIoColumns_ != nullptr;
  }

  /// Returns true if the top-level column 'name' should use lazy I/O.
  bool lazyIoColumn(const std::string& name) const {
    return lazyIoColumns_ != nullptr && lazyIoColumns_->count(name) > 0;
  }

  RowSizeTracker* rowSizeTracker() const {
    return rowSizeTracker_;
  }

  const EncodingFactory& encodingFactory() const {
    return *encodingFactory_;
  }

  bool dictionaryAwareReads() const {
    return dictionaryAwareReads_;
  }

  bool scanFastPath() const {
    return scanFastPath_;
  }

  /// Returns true if the struct readers built with these params return the
  /// fields that they read as top level as lazy vectors, as DWRF's struct
  /// reader does unless it is built without lazy children.
  bool generateLazyChildren() const {
    return generateLazyChildren_;
  }

  /// Returns true if the decoders of the readers built with these params make
  /// the encoding of each chunk on its first read instead of when it loads.
  bool deferredDecoding() const {
    return deferredDecoding_;
  }

 private:
  // Refers to a type of the file schema, which outlives the params like
  // 'streams_' and 'encodingFactory_' do. Holds no reference count, because
  // the readers make and drop child params for each FlatMap key of each stripe.
  const std::shared_ptr<const Type>& nimbleType_;
  StripeStreams* const streams_{nullptr};
  RowSizeTracker* const rowSizeTracker_{nullptr};
  const bool preserveFlatMapsInMemory_{false};
  const folly::F14FastSet<std::string>* const lazyIoColumns_{nullptr};
  const EncodingFactory* const encodingFactory_;
  const bool nimblePreserveDictionaryEncoding_{false};
  const bool dictionaryAwareReads_{false};
  const bool scanFastPath_{false};

  // Lets the FlatMap readers built with these params, or with params derived
  // from them, rebind the key readers kept in it, and keeps theirs when they
  // are destroyed. Null builds every key reader anew.
  FlatMapKeyNodePool* const flatMapKeyNodePool_{nullptr};

  // When false, the struct readers built with these params, or with params
  // derived from them, read their top-level fields eagerly, which suits a
  // reader that copies every row that it reads right away.
  const bool generateLazyChildren_{true};

  // When true, the decoders of the readers built with these params, or with
  // params derived from them, defer the encoding of each chunk to its first
  // read.
  const bool deferredDecoding_{false};

  // When true, enqueue() routes to the lazy input clone instead of the
  // main eager input. Set for lazy columns; propagated to children via
  // makeChildParams() so nested streams inherit the parent's routing.
  bool lazyColumnIo_{false};
  ChunkedDecoder* inMapDecoder_{nullptr};
};

} // namespace facebook::nimble
