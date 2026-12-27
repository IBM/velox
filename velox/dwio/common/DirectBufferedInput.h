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

#pragma once

#include <variant>

#include <folly/Executor.h>
#include <folly/Range.h>
#include <folly/io/IOBuf.h>

#include "velox/common/caching/AsyncDataCache.h"
#include "velox/common/caching/FileGroupStats.h"
#include "velox/common/caching/ScanTracker.h"
#include "velox/common/io/IoStatistics.h"
#include "velox/common/io/Options.h"
#include "velox/common/memory/AllocationPool.h"
#include "velox/dwio/common/BufferedInput.h"
#include "velox/dwio/common/CacheInputStream.h"
#include "velox/dwio/common/InputStream.h"

namespace facebook::velox::dwio::common {

/// Bytes of memory held outside of a pool, reported to the pool for as long as
/// this object lives.
class ExternalMemoryCharge {
 public:
  ExternalMemoryCharge(memory::MemoryPool* pool, int64_t bytes);

  ~ExternalMemoryCharge();

  ExternalMemoryCharge(const ExternalMemoryCharge&) = delete;
  ExternalMemoryCharge& operator=(const ExternalMemoryCharge&) = delete;
  ExternalMemoryCharge(ExternalMemoryCharge&&) = delete;
  ExternalMemoryCharge& operator=(ExternalMemoryCharge&&) = delete;

 private:
  memory::MemoryPool* const pool_;
  const int64_t bytes_;
};

/// An IOBuf chain over a file's own buffers, with the charges for those
/// buffers. Chains that slice the same buffer share its charge, so the pool
/// gets the bytes back only when the last chain holding the buffer is dropped.
struct ChargedIOBuf {
  folly::IOBuf data;
  std::vector<std::shared_ptr<const ExternalMemoryCharge>> charges;

  /// Returns a chain over the same buffers that shares their charges.
  ChargedIOBuf clone() const {
    return ChargedIOBuf{data.cloneAsValue(), charges};
  }

  bool empty() const {
    return data.empty();
  }
};

/// Reads 'regions' from 'input' as IOBufs that keep the file's own buffers
/// instead of copying them. Reserves the requested bytes in 'pool' before the
/// read, so that the arbitrator can reclaim or fail before the file allocates.
/// After the read, replaces the reservation with a charge for each buffer,
/// once, at its full capacity: a slice keeps its whole buffer alive, and the
/// file may have read the gaps between regions into the same buffer. Counts the
/// kept segments in 'ioStats'. Sets 'readUs' to the time spent in the read
/// alone, without waits for memory.
std::vector<ChargedIOBuf> readChargedIOBufs(
    ReadFileInputStream& input,
    folly::Range<const velox::common::Region*> regions,
    memory::MemoryPool* pool,
    IoStatistics& ioStats,
    uint64_t& readUs);

/// A whole file held as the IOBufs the file returned, read without copying them
/// again. Serves contiguous ranges that stay within one IOBuf segment, and
/// ReadFile reads that copy across segments.
class IOBufReadFile : public ReadFile {
 public:
  IOBufReadFile(ChargedIOBuf data, std::string name);

  /// Returns the bytes at 'offset', up to 'length', that are contiguous in
  /// memory. 'offset' must be less than size().
  folly::Range<const char*> contiguousData(uint64_t offset, uint64_t length)
      const;

  std::string_view pread(
      uint64_t offset,
      uint64_t length,
      void* buf,
      const FileIoContext& context = {}) const override;

  bool shouldCoalesce() const override {
    return false;
  }

  uint64_t size() const override {
    return size_;
  }

  uint64_t memoryUsage() const override {
    return size_;
  }

  std::string getName() const override {
    return name_;
  }

  uint64_t getNaturalReadSize() const override {
    return size_;
  }

 private:
  const ChargedIOBuf data_;
  const std::string name_;
  // Non-empty segments of 'data_' and the file offset each starts at.
  std::vector<folly::ByteRange> segments_;
  std::vector<uint64_t> segmentOffsets_;
  uint64_t size_{0};
};

/// Loaded bytes for one region.
struct LoadedBuffer {
  /// Read-only slice of the load's shared allocation. The consumer keeps the
  /// load alive while reading it.
  struct SharedSlice {
    char* data;
  };

  /// Number of request bytes, or 0 if the region was not found.
  int32_t requestBytes{0};

  /// The bytes, empty until the region is loaded: a shared slice, the IOBuf
  /// chain a zero-copy load kept, a non-contiguous allocation, or a string for
  /// a tiny region. All but the shared slice are moved to the consumer.
  std::variant<
      std::monostate,
      SharedSlice,
      ChargedIOBuf,
      memory::Allocation,
      std::string>
      data;

  bool empty() const {
    return std::holds_alternative<std::monostate>(data);
  }
};

struct LoadRequest {
  LoadRequest() = default;
  LoadRequest(velox::common::Region& _region, cache::TrackingId _trackingId)
      : region(_region), trackingId(_trackingId) {}

  bool operator<(const LoadRequest& other) const {
    return region.offset < other.region.offset ||
        (region.offset == other.region.offset &&
         region.length > other.region.length);
  }

  velox::common::Region region;
  cache::TrackingId trackingId;

  const SeekableInputStream* stream;

  /// Loaded bytes for this request; see LoadedBuffer.
  LoadedBuffer buffer;

  /// Set once getData() moved 'buffer' out, so that the next stream of the
  /// same region takes the next request's.
  bool bufferConsumed{false};
};

/// Represents planned loads that should be performed as a single IO.
class DirectCoalescedLoad : public cache::CoalescedLoad {
 public:
  DirectCoalescedLoad(
      std::shared_ptr<ReadFileInputStream> input,
      std::shared_ptr<IoStatistics> ioStatistics,
      std::shared_ptr<velox::IoStats> ioStats,
      uint64_t /* groupId */,
      const std::vector<LoadRequest*>& requests,
      memory::MemoryPool* pool,
      int32_t loadQuantum,
      bool zeroCopyIOBufReads = false)
      : CoalescedLoad({}, {}),
        ioStatistics_(ioStatistics),
        ioStats_(ioStats),
        input_(std::move(input)),
        loadQuantum_(loadQuantum),
        zeroCopyIOBufReads_(zeroCopyIOBufReads),
        pool_(pool),
        sharedAllocation_(pool) {
    VELOX_DCHECK_NOT_NULL(pool_);
    VELOX_DCHECK(
        std::is_sorted(
            requests.cbegin(), requests.cend(), [](auto* x, auto* y) {
              return x->region.offset < y->region.offset;
            }));
    requests_.reserve(requests.size());
    for (auto i = 0; i < requests.size(); ++i) {
      requests_.push_back(std::move(*requests[i]));
    }
  };

  /// Loads the regions. Returns {} since no cache entries are made. The loaded
  /// data is retrieved with getData().
  std::vector<cache::CachePin> loadData(bool prefetch) override;

  /// Returns false since DirectCoalescedLoad reads from remote storage, not
  /// SSD.
  bool isSsdLoad() const override {
    return false;
  }

  /// Returns the loaded buffer for 'region', a region given to
  /// DirectBufferedInput::enqueue(). Streams of the same region take the
  /// buffers of its requests in turn, so with zero-copy reads the load stops
  /// holding IOBufs once every stream has its data. Returns an empty buffer if
  /// there is none left.
  LoadedBuffer getData(const velox::common::Region& region);

  const std::vector<LoadRequest>& requests() {
    return requests_;
  }

  int64_t size() const override {
    int64_t size = 0;
    for (auto& request : requests_) {
      size += request.region.length;
    }
    return size;
  }

 private:
  // Sets each request's 'buffer.requestBytes' and returns the bytes that a
  // shared allocation would avoid in page padding and duplicate buffers.
  int64_t computeLoadSizes();

  // Allocates the buffer of each request that is read and returns the
  // file-ordered ranges for the coalesced read. Adds read bytes to 'size', gap
  // bytes to 'overread'; serves non-tiny buffers from the shared allocation
  // when 'useSharedAllocation' is set.
  std::vector<folly::Range<char*>>
  buildReadRanges(bool useSharedAllocation, int64_t& size, int64_t& overread);

  // Reads each request that is read into the IOBufs the file returns, without
  // copying them.
  void loadIOBufs(bool prefetch);

  // Gives each request that is not read its buffer from the first request at
  // its offset, after the read: a duplicate, or a shorter region at the same
  // offset. Copies the bytes it needs, except from IOBufs, which it clones, and
  // from the shared allocation, whose slice it shares for non-tiny regions.
  void fillFromSources(bool useSharedAllocation);

  const std::shared_ptr<IoStatistics> ioStatistics_;
  const std::shared_ptr<velox::IoStats> ioStats_;
  const std::shared_ptr<ReadFileInputStream> input_;
  const int32_t loadQuantum_;
  // Keep the IOBufs the file returns instead of copying them into 'pool_'.
  const bool zeroCopyIOBufReads_;
  memory::MemoryPool* const pool_;
  // Shared allocation backing all non-tiny request buffers; bump-packs them
  // into a few allocations, freed as a unit on destruction.
  memory::AllocationPool sharedAllocation_;
  std::vector<LoadRequest> requests_;
};

class DirectBufferedInput : public BufferedInput {
 public:
  static constexpr int32_t kTinySize = 2'000;

  /// Reads 'readFile' with 'fileIoContext', which must set 'pool' and must not
  /// set 'ioStats': 'ioStats' sets it, and is shared because loads scheduled on
  /// 'executor' can outlive this input.
  DirectBufferedInput(
      std::shared_ptr<ReadFile> readFile,
      const MetricsLogPtr& metricsLog,
      StringIdLease fileNum,
      std::shared_ptr<cache::ScanTracker> tracker,
      StringIdLease groupId,
      std::shared_ptr<IoStatistics> ioStatistics,
      std::shared_ptr<velox::IoStats> ioStats,
      folly::Executor* executor,
      const io::ReaderOptions& readerOptions,
      FileIoContext fileIoContext);

  ~DirectBufferedInput() override {
    for (auto& load : coalescedLoads_) {
      load->cancel();
    }
  }

  std::unique_ptr<SeekableInputStream> enqueue(
      velox::common::Region region,
      const StreamIdentifier* sid) override;

  void preload() override;

  bool preloaded() const override {
    return preloadData_.has_value();
  }

  void load(const LogType /*unused*/) override;

  bool isBuffered(uint64_t offset, uint64_t length) const override;

  bool shouldPreload(int32_t numPages = 0) override;

  bool shouldPrefetchStripes() const override {
    return false;
  }

  void setNumStripes(int32_t numStripes) override {
    auto* stats = tracker_->fileGroupStats();
    if (stats) {
      stats->recordFile(fileNum_.id(), groupId_.id(), numStripes);
    }
  }

  virtual std::unique_ptr<BufferedInput> clone() const override {
    auto cloned = std::unique_ptr<DirectBufferedInput>(new DirectBufferedInput(
        input_,
        fileNum_,
        tracker_,
        groupId_,
        ioStatistics_,
        ioStats_,
        executor_,
        options_));
    if (preloadData_.has_value() && preloadData_->iobufFile != nullptr) {
      // Shares the preloaded IOBufs with the clone, so a lazy input made after
      // preload() serves its streams from them instead of reading the file
      // again. Only the shared IOBuf file can be shared; pooled and tiny
      // preloads stay with this input.
      cloned->preloadData_.emplace();
      cloned->preloadData_->size = preloadData_->size;
      cloned->preloadData_->iobufFile = preloadData_->iobufFile;
    }
    return cloned;
  }

  memory::MemoryPool* pool() const {
    return pool_;
  }

  /// True if loads keep the IOBufs the file returns instead of copying them.
  bool zeroCopyIOBufReads() const {
    return options_.zeroCopyIOBufReads() &&
        input_->getReadFile()->hasZeroCopyIOBufReads();
  }

  /// Returns the contiguous byte range of preloaded data at 'offset' in the
  /// file, up to 'length' bytes. Caller must call preload() first and ensure
  /// 'offset' < file size.
  folly::Range<const char*> preloadedData(uint64_t offset, uint64_t length)
      const;

  /// Returns the preloaded file when preload() kept the file's IOBufs, else
  /// nullptr. Lets readers that take a ReadFile, such as a footer reader, use
  /// the preloaded bytes instead of reading the file again. The file holds
  /// charges against pool(), so it must not outlive the pool.
  std::shared_ptr<ReadFile> preloadedReadFile() const {
    if (!preloadData_.has_value()) {
      return nullptr;
    }
    return preloadData_->iobufFile;
  }

  /// Returns the CoalescedLoad that contains the correlated loads for
  /// 'stream' or nullptr if none. Returns nullptr on all but first
  /// call for 'stream' since the load is to be triggered by the first
  /// access.
  std::shared_ptr<DirectCoalescedLoad> coalescedLoad(
      const SeekableInputStream* stream);

  std::unique_ptr<SeekableInputStream>
  read(uint64_t offset, uint64_t length, LogType logType) const override;

  folly::Executor* executor() const override {
    return executor_;
  }

  const std::vector<std::shared_ptr<cache::CoalescedLoad>>&
  testingCoalescedLoads() const {
    return coalescedLoads_;
  }

  size_t testingStreamToCoalescedLoadSize() const {
    return streamToCoalescedLoad_.rlock()->size();
  }

  /// Returns the total size of the regions enqueued since the last load(),
  /// before coalescing. This is an upper bound on what the next load() reads.
  uint64_t nextFetchSize() const override;

  /// Resets the buffered input for reuse across different operations.
  void reset() override;

 protected:
  // The constructor and some member variables are protected to allow custom
  // extended buffered inputs.
  // Constructor used by clone().
  DirectBufferedInput(
      std::shared_ptr<ReadFileInputStream> input,
      StringIdLease fileNum,
      std::shared_ptr<cache::ScanTracker> tracker,
      StringIdLease groupId,
      std::shared_ptr<IoStatistics> ioStatistics,
      std::shared_ptr<velox::IoStats> ioStats,
      folly::Executor* executor,
      const io::ReaderOptions& readerOptions)
      : BufferedInput(std::move(input), readerOptions.memoryPool()),
        fileNum_(std::move(fileNum)),
        tracker_(std::move(tracker)),
        groupId_(std::move(groupId)),
        ioStatistics_(std::move(ioStatistics)),
        ioStats_(std::move(ioStats)),
        executor_(executor),
        fileSize_(input_->getLength()),
        options_(readerOptions) {}

  // Regions that are candidates for loading.
  const StringIdLease fileNum_;
  const std::shared_ptr<cache::ScanTracker> tracker_;
  const StringIdLease groupId_;
  const std::shared_ptr<IoStatistics> ioStatistics_;
  const std::shared_ptr<velox::IoStats> ioStats_;
  folly::Executor* const executor_;
  const uint64_t fileSize_;
  const io::ReaderOptions options_;
  std::vector<LoadRequest> requests_;

  // Distinct coalesced loads in 'coalescedLoads_'.
  std::vector<std::shared_ptr<cache::CoalescedLoad>> coalescedLoads_;

 private:
  std::vector<int32_t> groupRequests(
      const std::vector<LoadRequest*>& requests,
      bool prefetch) const;

  // Makes a CoalescedLoad for 'requests' to be read together, coalescing IO if
  // appropriate. If 'prefetch' is set, schedules the CoalescedLoad on
  // 'executor_'. Links the CoalescedLoad  to all DirectInputStreams that it
  // covers.
  void readRegion(const std::vector<LoadRequest*>& requests, bool prefetch);

  // Read coalesced regions.  Regions are grouped together using `groupEnds'.
  // For example if there are 5 regions, 1 and 2 are coalesced together and 3,
  // 4, 5 are coalesced together, we will have {2, 5} in `groupEnds'.
  void readRegions(
      const std::vector<LoadRequest*>& requests,
      bool prefetch,
      const std::vector<int32_t>& groupEnds);

  // Coalesced loads spanning multiple streams in one IO.
  folly::Synchronized<folly::F14FastMap<
      const SeekableInputStream*,
      std::shared_ptr<DirectCoalescedLoad>>>
      streamToCoalescedLoad_;

  // Preloaded file data read in a single IO by preload(). Exactly one of
  // 'tinyData', 'iobufFile' or 'data' is populated: 'iobufFile' when the file
  // is read with zero-copy IOBuf reads, 'tinyData' for other files of size <=
  // kTinySize, 'data' (non-contiguous allocation) otherwise.
  struct PreloadData {
    memory::Allocation data;
    std::string tinyData;
    std::shared_ptr<IOBufReadFile> iobufFile;
    uint64_t size;
  };
  std::optional<PreloadData> preloadData_;
};

} // namespace facebook::velox::dwio::common
