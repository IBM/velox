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

#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "folly/container/F14Map.h"
#include "velox/dwio/common/BufferedInput.h"
#include "velox/dwio/common/Options.h"
#include "velox/dwio/nimble/common/RowRange.h"
#include "velox/dwio/nimble/common/SchemaReader.h"
#include "velox/dwio/nimble/index/ChunkStatsGroup.h"
#include "velox/dwio/nimble/index/ClusterIndex.h"
#include "velox/dwio/nimble/selective/StripeStreams.h"
#include "velox/dwio/nimble/stats/VectorizedStatistics.h"
#include "velox/dwio/nimble/tablet/Constants.h"
#include "velox/dwio/nimble/tablet/TabletReader.h"
#include "velox/dwio/nimble/tablet/TabletReaderCache.h"

namespace facebook::nimble {

class ReaderBase {
 public:
  static std::shared_ptr<ReaderBase> create(
      std::unique_ptr<velox::dwio::common::BufferedInput> input,
      const velox::dwio::common::ReaderOptions& options);

  /// Creates a ReaderBase sharing a cached TabletReader and pre-loaded
  /// schemas. The tablet's metadata (footer, stripes, ClusterIndex) is shared
  /// across all ReaderBase instances using the same tablet. Each ReaderBase
  /// still owns its own BufferedInput for data IO.
  ///
  /// Takes the entry by shared_ptr and retains it: the returned ReaderBase
  /// aliases its tablet pointer onto the entry, so the entry cannot retire
  /// while this reader is still reading through it. There is one
  /// CachedTabletReader per file, shared by every consumer, so moving members
  /// out of it would empty it for everyone else.
  static std::shared_ptr<ReaderBase> create(
      std::unique_ptr<velox::dwio::common::BufferedInput> input,
      const std::shared_ptr<CachedTabletReader>& cachedTablet,
      const velox::dwio::common::ReaderOptions& options);

  velox::dwio::common::BufferedInput& input() {
    return *input_;
  }

  const TabletReader& tablet() const {
    return *tablet_;
  }

  /// Returns the options of the file reader that created this ReaderBase.
  const velox::dwio::common::ReaderOptions& options() const {
    return options_;
  }

  velox::memory::MemoryPool* pool() const {
    return pool_;
  }

  const std::shared_ptr<velox::random::RandomSkipTracker>& randomSkip() const {
    return randomSkip_;
  }

  /// Returns the Nimble-native schema representation stored in the file.
  /// This is the internal schema format read from the file footer, containing
  /// Nimble-specific type information like stream descriptors, FlatMap
  /// structure, and encoding metadata. Used for low-level stream access and
  /// decoding.
  ///
  /// Column names in nimbleSchema() match those in fileSchema() since both are
  /// derived from the same file footer.
  const std::shared_ptr<const Type>& nimbleSchema() const {
    return nimbleSchema_;
  }

  /// Returns the Velox-compatible schema representation stored in the file.
  /// Converted from nimbleSchema() to Velox RowType. Column names come from
  /// the file footer and may differ from the table schema (from metastore) due
  /// to schema evolution (e.g., column renames).
  ///
  /// Note: When reading, column matching between file schema and table schema
  /// is done by column ID (position), not by name. The scanSpec_ uses table
  /// schema column names for query processing. Use Reader::updateColumnNames()
  /// to align file schema column names with table schema when needed.
  const velox::RowTypePtr& fileSchema() const {
    return fileSchema_;
  }

  /// Returns the file schema with node IDs for column projection.
  /// This is a TypeWithId wrapper around fileSchema() that assigns unique node
  /// IDs to each schema node (columns, nested fields). These IDs are used by
  /// column readers to map schema nodes to Nimble stream offsets during
  /// reading.
  ///
  /// When scanSpec_ is provided, the TypeWithId is created with scan spec
  /// context. The scanSpec_ uses table schema column names (from metastore),
  /// while fileSchema_ has file column names. Column matching is done by
  /// column ID (position), not by name.
  ///
  /// Lazily initialized on first access and cached for subsequent calls.
  const std::shared_ptr<const velox::dwio::common::TypeWithId>&
  fileSchemaWithId() const {
    if (!fileSchemaWithId_) {
      fileSchemaWithId_ = scanSpec_
          ? velox::dwio::common::TypeWithId::create(fileSchema_, *scanSpec_)
          : velox::dwio::common::TypeWithId::create(fileSchema_);
    }
    return fileSchemaWithId_;
  }

  /// Returns the ScanSpec from ReaderOptions, shared by row and index readers.
  const std::shared_ptr<velox::common::ScanSpec>& scanSpec() const {
    return scanSpec_;
  }

  /// Returns whether the file has a vectorized stats section.
  bool hasFileColumnStatistics() const;

  /// Returns the file-level statistics of a schema node, or null if the file
  /// has none for it. In lazy mode, builds the node's statistics on first
  /// call.
  const ColumnStatistics* fileColumnStatistics(uint32_t nodeId) const;

  /// Returns the logical size from the node's file-level statistics, or
  /// std::nullopt if the file has none for it. In lazy mode, reads only the
  /// logical size stream.
  std::optional<uint64_t> fileColumnLogicalSize(uint32_t nodeId) const;

 private:
  // 'sharedTablet' is true when other readers may use 'tablet', so this reader
  // leaves the tablet's preloaded stats section for them instead of taking it.
  ReaderBase(
      std::unique_ptr<velox::dwio::common::BufferedInput> input,
      std::shared_ptr<TabletReader> tablet,
      bool sharedTablet,
      const std::shared_ptr<velox::random::RandomSkipTracker>& randomSkip,
      const std::shared_ptr<velox::common::ScanSpec>& scanSpec,
      std::shared_ptr<const Type> nimbleSchema,
      velox::RowTypePtr fileSchema,
      bool lazyFileStats,
      velox::memory::MemoryPool* pool,
      const velox::dwio::common::ReaderOptions& options);

  const std::unique_ptr<velox::dwio::common::BufferedInput> input_;
  const std::shared_ptr<TabletReader> tablet_;
  velox::memory::MemoryPool* const pool_;
  const std::shared_ptr<velox::random::RandomSkipTracker> randomSkip_;
  const std::shared_ptr<velox::common::ScanSpec> scanSpec_;
  const std::shared_ptr<const Type> nimbleSchema_;
  const velox::RowTypePtr fileSchema_;
  // Empty in lazy mode.
  // TODO: Delete once the lazy path is fully rolled out.
  const std::vector<std::unique_ptr<ColumnStatistics>> fileColumnStats_;
  // Null in eager mode, or if the file has no stats section. Holds the
  // section, and its cache pin when cached.
  const std::unique_ptr<VectorizedFileStats> lazyStats_;
  // Options of the file reader that created this ReaderBase. The index reader
  // creates its NimbleIndexProjector with them.
  const velox::dwio::common::ReaderOptions options_;
  mutable std::shared_ptr<const velox::dwio::common::TypeWithId>
      fileSchemaWithId_;
};

/// Physical file location of a stream within a stripe. Used to plan IO
/// without immediately enqueueing reads, enabling callers to collect regions
/// across multiple stripes for a single coalesced load.
struct StreamLocation {
  uint32_t streamId{};
  velox::common::Region region;
};

/// Cloned BufferedInput for lazy I/O columns, loaded on first lazy access.
/// All lazy columns in a stripe share a single LazyInput so their
/// streams are coalesced into one WS read instead of N separate reads.
///
/// NOTE: this object is not thread-safe.
class LazyInput {
 public:
  explicit LazyInput(std::unique_ptr<velox::dwio::common::BufferedInput> input)
      : input_(std::move(input)) {}

  /// Triggers WS I/O to load all enqueued lazy streams. Idempotent —
  /// only the first call fetches data; subsequent calls are no-ops.
  void load();

  /// Returns the underlying BufferedInput for stream routing.
  velox::dwio::common::BufferedInput* bufferedInput() const {
    return input_.get();
  }

 private:
  std::unique_ptr<velox::dwio::common::BufferedInput> input_;
  bool loaded_{false};
};

/// Holds one stripe's streams, read ahead of the row reader. A stream ID is a
/// schema node's offset, so every stripe of a file uses the same IDs for the
/// same columns. The streams to read ahead are therefore the ones an earlier
/// stripe enqueued. For example, if stripe 0 enqueued streams {1, 2} for
/// columns 'a' and 'b', stripe 1 is read ahead as streams {1, 2} at stripe 1's
/// offsets. FileStripeStreams serves the streams it is asked for from here
/// and reads any others as usual.
class PrefetchedStripe : public std::enable_shared_from_this<PrefetchedStripe> {
 public:
  /// Reads 'streamIds' of the stripe 'stripeIdentifier' names, and the stripe
  /// dictionary streams they use, into a clone of the reader's input. Skips
  /// stream IDs the stripe lacks. Returns once each stream's first load is in
  /// memory. DirectBufferedInput caps the first load of a stream it reads
  /// alone, or last in a coalesced read, at its load quantum; the rest of
  /// such a stream is read when the stream is read past it. The read-ahead
  /// reads coalesced regions in parallel only if the input has an IO
  /// executor.
  ///
  /// load() and ioSize() may run on another thread while the row reader uses
  /// 'readerBase': they only clone its input and read tablet metadata.
  static std::shared_ptr<PrefetchedStripe> load(
      const std::shared_ptr<ReaderBase>& readerBase,
      StripeIdentifier stripeIdentifier,
      std::span<const uint32_t> streamIds);

  /// Returns the total size of the regions load() requests for the same
  /// arguments: the distinct streams in 'streamIds' that the stripe has, plus
  /// their stripe dictionary streams. The bytes read can differ, e.g. by gaps
  /// between coalesced regions.
  static uint64_t ioSize(
      const ReaderBase& readerBase,
      const StripeIdentifier& stripeIdentifier,
      std::span<const uint32_t> streamIds);

  uint32_t stripe() const {
    return stripe_;
  }

  /// Returns the number of value streams taken with takeStream().
  uint32_t numStreamsTaken() const {
    return numStreamsTaken_;
  }

  /// Returns the value stream 'streamId', or nullptr if it was not read ahead
  /// or was already taken. The returned stream keeps this object alive.
  std::unique_ptr<velox::dwio::common::SeekableInputStream> takeStream(
      uint32_t streamId);

  /// Returns the stripe dictionary stream used by 'valueStreamId' and sets
  /// 'size' to its length, or returns nullptr if it was not read ahead or was
  /// already taken. Copies the dictionary bytes into a buffer the returned
  /// stream owns, so an alphabet built from it does not keep this object
  /// alive. The copy is made here, when FileStripeStreams enqueues the
  /// dictionary, even if its alphabet is never built.
  std::unique_ptr<velox::dwio::common::SeekableInputStream>
  takeDictionaryStream(uint32_t valueStreamId, uint64_t& size);

 private:
  struct Stream {
    std::unique_ptr<velox::dwio::common::SeekableInputStream> input;
    uint64_t size{};
  };

  PrefetchedStripe(
      StripeIdentifier stripeIdentifier,
      std::unique_ptr<velox::dwio::common::BufferedInput> input,
      velox::memory::MemoryPool* pool);

  // Enqueues the streams and their dictionary streams on 'input_'.
  void enqueue(
      const ReaderBase& readerBase,
      std::span<const uint32_t> streamIds);

  // Loads the enqueued streams and reads each once, so loads that the input
  // defers to a stream's first read (DirectBufferedInput) also happen here.
  void loadStreams();

  // Wraps 'stream' to keep this object alive while it is read.
  std::unique_ptr<velox::dwio::common::SeekableInputStream> wrap(
      std::unique_ptr<velox::dwio::common::SeekableInputStream> stream);

  const uint32_t stripe_;
  // Owns the buffers the streams read from.
  const std::unique_ptr<velox::dwio::common::BufferedInput> input_;
  // Allocates the dictionary copies.
  velox::memory::MemoryPool* const pool_;
  // Keeps the stripe's metadata cached until the reader reaches the stripe;
  // the metadata cache holds weak references.
  const StripeIdentifier stripeIdentifier_;
  // Value streams by stream ID.
  folly::F14FastMap<uint32_t, Stream> streams_;
  // Stripe dictionary streams by the ID of the value stream that uses them.
  folly::F14FastMap<uint32_t, Stream> dictionaryStreams_;
  // Number of takeStream() calls that returned a stream, for the reader's
  // numPrefetchedStreams stat.
  uint32_t numStreamsTaken_{0};
};

/// Reads a stripe's streams from the file through the reader's input. Streams
/// enqueued for the stripe are fetched together by load().
class FileStripeStreams : public StripeStreams {
 public:
  explicit FileStripeStreams(const std::shared_ptr<ReaderBase>& readerBase)
      : readerBase_(readerBase) {}

  void setStripe(int stripe) {
    stripe_ = stripe;
    lazyInput_.reset();
    dictionaryInputs_.clear();
    prefetchedStripe_.reset();
    enqueuedStreamIds_.clear();
    // Keep previous stripe's shared_ptrs (StripeGroup, ChunkStatsGroup)
    // alive while loading the new stripe. This prevents the weak-pointer
    // cache entries from expiring when consecutive stripes share the same
    // group index, avoiding redundant metadata re-reads and re-parses.
    auto prevHolder = std::move(stripeIdentifier_);
    stripeIdentifier_ = readerBase_->tablet().stripeIdentifier(stripe_);
  }

  bool hasStream(uint32_t streamId) const override {
    return streamRegion(streamId).has_value();
  }

  /// Enqueue a stream for loading. When lazyColumnIo is true, routes to the
  /// lazy input clone; otherwise to the main (eager) input. An eager stream
  /// read ahead in the prefetched stripe is served from there instead.
  std::unique_ptr<velox::dwio::common::SeekableInputStream> enqueue(
      uint32_t streamId,
      bool lazyColumnIo) override;

  /// Serves eager streams of the current stripe from 'prefetchedStripe' where
  /// it has them. Must follow setStripe() for the same stripe and precede the
  /// stripe's enqueue() calls. setStripe() drops it.
  void setPrefetchedStripe(std::shared_ptr<PrefetchedStripe> prefetchedStripe);

  /// Returns the IDs of the eager streams enqueued since setStripe(), in
  /// enqueue order, including streams the stripe lacks. These are the streams
  /// to read ahead for later stripes. Lazy streams are left out because they
  /// may never be read.
  const std::vector<uint32_t>& enqueuedStreamIds() const {
    return enqueuedStreamIds_;
  }

  /// Returns the physical file location of each requested stream in the
  /// current stripe. Streams that do not exist or have zero size return
  /// nullopt at the corresponding index. Does not enqueue IO.
  std::vector<std::optional<StreamLocation>> locateStreams(
      std::span<const uint32_t> streamIds) const;

  void load() {
    readerBase_->input().load(velox::dwio::common::LogType::STREAM_BUNDLE);
  }

  /// Create a lazy input clone for lazy column I/O. Ownership is held
  /// by FileStripeStreams; the clone is valid until the next setStripe() call.
  LazyInput* createLazyInput() override;

  /// Loads the lazy input clone, if one exists. Idempotent.
  void loadLazyInput() override {
    if (lazyInput_) {
      lazyInput_->load();
    }
  }

  int32_t stripeIndex() const {
    return stripe_;
  }

  const index::ClusterIndexBase* clusterIndex() const {
    return readerBase_->tablet().clusterIndex();
  }

  std::shared_ptr<index::StreamIndex> streamIndex(
      uint32_t streamId) const override;

  /// Returns a lazy alphabet loader for a value stream, or nullptr if it has
  /// no dictionary binding in the current stripe.
  DictionaryAlphabetLoader dictionaryAlphabetLoader(
      uint32_t valueStreamId) override;

 private:
  struct DictionaryInput {
    // Enqueued stripe dictionary stream held until its alphabet is first
    // requested.
    std::unique_ptr<velox::dwio::common::SeekableInputStream> input;
    // Serialized byte length of the dictionary stream.
    uint64_t size{};
  };

  std::optional<velox::common::Region> streamRegion(uint32_t streamId) const;

  // Enqueues on 'input' the stripe dictionary stream used by 'valueStreamId',
  // if the current stripe has one.
  void enqueueDictionary(
      uint32_t valueStreamId,
      velox::dwio::common::BufferedInput& input);

  // Moves the read-ahead stripe dictionary stream used by 'valueStreamId'
  // into 'dictionaryInputs_'. Returns false if there is none.
  bool takePrefetchedDictionary(uint32_t valueStreamId);

  const std::shared_ptr<ReaderBase> readerBase_;

  int stripe_{};
  // Owns the lazy input clone for the current stripe. Reset on
  // setStripe(). StructColumnReader holds a raw LazyInput* pointer,
  // guarded by the numReads_ version check.
  std::unique_ptr<LazyInput> lazyInput_;
  std::optional<StripeIdentifier> stripeIdentifier_;
  // Inputs awaiting alphabet creation, keyed by projected value stream ID.
  folly::F14FastMap<uint32_t, DictionaryInput> dictionaryInputs_;
  // The current stripe's read-ahead streams, if any.
  std::shared_ptr<PrefetchedStripe> prefetchedStripe_;
  // Eager stream IDs enqueued for the current stripe.
  std::vector<uint32_t> enqueuedStreamIds_;
};

} // namespace facebook::nimble
