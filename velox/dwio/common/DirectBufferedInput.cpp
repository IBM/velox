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

#include "velox/dwio/common/DirectBufferedInput.h"

#include <algorithm>
#include <cstring>
#include <optional>

#include <folly/container/F14Map.h>
#include <folly/io/Cursor.h>

#include "velox/common/base/Counters.h"
#include "velox/common/base/StatsReporter.h"
#include "velox/common/memory/Allocation.h"
#include "velox/common/testutil/TestValue.h"
#include "velox/dwio/common/DirectInputStream.h"

DECLARE_int32(cache_prefetch_min_pct);

using ::facebook::velox::common::Region;
using facebook::velox::common::testutil::TestValue;

namespace facebook::velox::dwio::common {

using cache::CoalescedLoad;
using cache::ScanTracker;
using cache::TrackingId;

DirectBufferedInput::DirectBufferedInput(
    std::shared_ptr<ReadFile> readFile,
    const MetricsLogPtr& metricsLog,
    StringIdLease fileNum,
    std::shared_ptr<cache::ScanTracker> tracker,
    StringIdLease groupId,
    std::shared_ptr<IoStatistics> ioStatistics,
    std::shared_ptr<velox::IoStats> ioStats,
    folly::Executor* executor,
    const io::ReaderOptions& readerOptions,
    FileIoContext fileIoContext)
    : BufferedInput(
          std::move(readFile),
          detail::withIoStats(std::move(fileIoContext), ioStats.get()),
          metricsLog,
          ioStatistics.get()),
      fileNum_(std::move(fileNum)),
      tracker_(std::move(tracker)),
      groupId_(std::move(groupId)),
      ioStatistics_(std::move(ioStatistics)),
      ioStats_(std::move(ioStats)),
      executor_(executor),
      fileSize_(input_->getLength()),
      options_(readerOptions) {}

ExternalMemoryCharge::ExternalMemoryCharge(
    memory::MemoryPool* pool,
    int64_t bytes)
    : pool_(pool), bytes_(bytes) {
  pool_->reportExternalAllocation(bytes_);
}

ExternalMemoryCharge::~ExternalMemoryCharge() {
  pool_->reportExternalFree(bytes_);
}

std::vector<ChargedIOBuf> readChargedIOBufs(
    ReadFileInputStream& input,
    folly::Range<const Region*> regions,
    memory::MemoryPool* pool,
    IoStatistics& ioStats,
    uint64_t& readUs) {
  int64_t requestedBytes{0};
  for (const auto& region : regions) {
    requestedBytes += static_cast<int64_t>(region.length);
  }
  std::optional<ExternalMemoryCharge> reservation;
  if (requestedBytes > 0) {
    reservation.emplace(pool, requestedBytes);
  }

  std::vector<folly::IOBuf> iobufs(regions.size());
  readUs = 0;
  {
    MicrosecondWallTimer timer(&readUs);
    input.vread(
        regions,
        folly::Range<folly::IOBuf*>(iobufs.data(), iobufs.size()),
        LogType::FILE);
  }

  // The file reports its buffers only after the read, so they are charged
  // after it, by the buffer they are in. The reservation is released first so
  // the bytes are not counted twice.
  reservation.reset();
  folly::F14FastMap<const uint8_t*, std::shared_ptr<const ExternalMemoryCharge>>
      bufferCharges;
  std::vector<ChargedIOBuf> result(regions.size());
  uint64_t keptBytes = 0;
  for (size_t i = 0; i < regions.size(); ++i) {
    VELOX_CHECK_EQ(
        iobufs[i].computeChainDataLength(),
        regions[i].length,
        "IOBuf read returned a wrong number of bytes");
    auto& charges = result[i].charges;
    const folly::IOBuf* segment = &iobufs[i];
    do {
      if (segment->length() > 0) {
        ioStats.zeroCopySegmentBytes().increment(segment->length());
        keptBytes += segment->length();
      }
      if (segment->capacity() > 0) {
        auto& charge = bufferCharges[segment->buffer()];
        if (charge == nullptr) {
          charge = std::make_shared<const ExternalMemoryCharge>(
              pool, static_cast<int64_t>(segment->capacity()));
        }
        if (charges.empty() || charges.back() != charge) {
          charges.push_back(charge);
        }
      }
      segment = segment->next();
    } while (segment != &iobufs[i]);
    result[i].data = std::move(iobufs[i]);
  }
  if (keptBytes > 0) {
    RECORD_METRIC_VALUE(kMetricZeroCopySegmentBytes, keptBytes);
  }
  return result;
}

IOBufReadFile::IOBufReadFile(ChargedIOBuf data, std::string name)
    : data_(std::move(data)), name_(std::move(name)) {
  for (const auto segment : data_.data) {
    if (segment.empty()) {
      continue;
    }
    segments_.push_back(segment);
    segmentOffsets_.push_back(size_);
    size_ += segment.size();
  }
}

folly::Range<const char*> IOBufReadFile::contiguousData(
    uint64_t offset,
    uint64_t length) const {
  VELOX_CHECK_LT(offset, size_, "Offset exceeds preloaded size");
  const auto index =
      std::upper_bound(segmentOffsets_.begin(), segmentOffsets_.end(), offset) -
      segmentOffsets_.begin() - 1;
  const auto& segment = segments_[index];
  const auto offsetInSegment = offset - segmentOffsets_[index];
  return {
      reinterpret_cast<const char*>(segment.data()) + offsetInSegment,
      std::min<uint64_t>(length, segment.size() - offsetInSegment)};
}

std::string_view IOBufReadFile::pread(
    uint64_t offset,
    uint64_t length,
    void* buf,
    const FileIoContext& /*context*/) const {
  VELOX_CHECK_LE(offset + length, size_, "Read past the end of {}", name_);
  bytesRead_ += length;
  auto* out = static_cast<char*>(buf);
  uint64_t copied{0};
  while (copied < length) {
    const auto range = contiguousData(offset + copied, length - copied);
    std::memcpy(out + copied, range.data(), range.size());
    copied += range.size();
  }
  return {out, length};
}

std::unique_ptr<SeekableInputStream> DirectBufferedInput::enqueue(
    Region region,
    const StreamIdentifier* sid = nullptr) {
  if (!coalescedLoads_.empty()) {
    // Results of previous load are no more available here.
    coalescedLoads_.clear();
    streamToCoalescedLoad_.wlock()->clear();
  }
  if (region.length == 0) {
    return std::make_unique<SeekableArrayInputStream>(
        static_cast<const char*>(nullptr), 0);
  }

  TrackingId id;
  if (sid != nullptr) {
    id = TrackingId(sid->getId());
  }
  VELOX_CHECK_LE(region.offset + region.length, fileSize_);
  if (tracker_) {
    tracker_->recordReference(id, region.length, fileNum_.id(), groupId_.id());
  }
  auto stream = std::make_unique<DirectInputStream>(
      this,
      ioStatistics_.get(),
      region,
      input_,
      fileNum_.id(),
      tracker_,
      id,
      groupId_.id(),
      options_.loadQuantum());
  if (!preloaded()) {
    // Only track requests when not preloaded. Preloaded streams serve data
    // directly from preloadData_ without going through coalesced loads.
    requests_.emplace_back(region, id);
    requests_.back().stream = stream.get();
  }
  return stream;
}

uint64_t DirectBufferedInput::nextFetchSize() const {
  uint64_t size{0};
  for (const auto& request : requests_) {
    size += request.region.length;
  }
  return size;
}

bool DirectBufferedInput::isBuffered(uint64_t /*offset*/, uint64_t /*length*/)
    const {
  // When preloaded, the entire file content is already in memory, so any
  // region within the file is considered buffered and can be served without
  // additional I/O.
  return preloaded();
}

bool DirectBufferedInput::shouldPreload(int32_t numPages) {
  return false;
}

namespace {

// True if the percentage is high enough to warrant prefetch.
bool isPrefetchablePct(int32_t pct) {
  return pct >= FLAGS_cache_prefetch_min_pct;
}

bool lessThan(const LoadRequest* left, const LoadRequest* right) {
  return *left < *right;
}

} // namespace

void DirectBufferedInput::load(const LogType /*unused*/) {
  // After load, new requests cannot be merged into pre-load ones.
  auto requests = std::move(requests_);
  std::vector<LoadRequest*> storageLoad[2];
  for (auto& request : requests) {
    cache::TrackingData trackingData;
    const bool prefetchAnyway = request.trackingId.empty() ||
        request.trackingId.id() == StreamIdentifier::sequentialFile().id_;
    if (!prefetchAnyway && tracker_) {
      trackingData = tracker_->trackingData(request.trackingId);
    }
    const int loadIndex =
        (prefetchAnyway || isPrefetchablePct(adjustedReadPct(trackingData)))
        ? 1
        : 0;
    storageLoad[loadIndex].push_back(&request);
  }
  std::sort(storageLoad[1].begin(), storageLoad[1].end(), lessThan);
  std::sort(storageLoad[0].begin(), storageLoad[0].end(), lessThan);
  std::vector<int32_t> groupEnds[2];
  groupEnds[1] = groupRequests(storageLoad[1], true);
  moveCoalesced(
      storageLoad[1],
      groupEnds[1],
      storageLoad[0],
      [](auto* request) { return request->region.offset; },
      [](auto* request) {
        return request->region.offset + request->region.length;
      });
  groupEnds[0] = groupRequests(storageLoad[0], false);
  readRegions(storageLoad[1], true, groupEnds[1]);
  readRegions(storageLoad[0], false, groupEnds[0]);
}

std::vector<int32_t> DirectBufferedInput::groupRequests(
    const std::vector<LoadRequest*>& requests,
    bool prefetch) const {
  if (requests.empty() || (requests.size() < 2 && !prefetch)) {
    // A single request has no other requests to coalesce with and is not
    // eligible to prefetch. This will be loaded by itself on first use.
    return {};
  }
  const int32_t maxDistance = options_.maxCoalesceDistance();
  const auto loadQuantum = options_.loadQuantum();
  // If reading densely accessed, coalesce into large for best throughput, if
  // for sparse, coalesce to quantum to reduce overread. Not all sparse access
  // is correlated.
  const auto maxCoalesceBytes =
      prefetch ? options_.maxCoalesceBytes() : loadQuantum;

  // Combine adjacent short reads.
  int64_t coalescedBytes = 0;
  std::vector<int32_t> ends;
  ends.reserve(requests.size());
  std::vector<char> ranges;
  const auto stats = coalesceIo<LoadRequest*, char>(
      requests,
      maxDistance,
      // Break batches up. Better load more short ones i parallel.
      std::numeric_limits<int32_t>::max(), // limit coalesce by size, not
                                           // count.
      [&](int32_t index) { return requests[index]->region.offset; },
      [&](int32_t index) -> int32_t {
        auto size = requests[index]->region.length;
        if (size > loadQuantum) {
          coalescedBytes += loadQuantum;
          return loadQuantum;
        }
        coalescedBytes += size;
        return size;
      },
      [&](int32_t index) {
        if (coalescedBytes > maxCoalesceBytes) {
          coalescedBytes = 0;
          return kNoCoalesce;
        }
        return 1;
      },
      [&](LoadRequest* /*request*/, std::vector<char>& ranges) {
        // ranges.size() is used in coalesceIo so we cannot leave it empty.
        ranges.push_back(0);
      },
      [&](int32_t /*gap*/, std::vector<char> /*ranges*/) { /*no op*/ },
      [&](const std::vector<LoadRequest*>& /*requests*/,
          int32_t /*begin*/,
          int32_t end,
          uint64_t /*offset*/,
          const std::vector<char>& /*ranges*/) { ends.push_back(end); });
  ioStatistics_->readGap().merge(stats.gaps);
  ioStatistics_->incDuplicateRead(stats.duplicateRegions, stats.duplicateBytes);
  return ends;
}

void DirectBufferedInput::readRegion(
    const std::vector<LoadRequest*>& requests,
    bool prefetch) {
  if (requests.empty() || (requests.size() == 1 && !prefetch)) {
    return;
  }
  auto load = std::make_shared<DirectCoalescedLoad>(
      input_,
      ioStatistics_,
      ioStats_,
      groupId_.id(),
      requests,
      pool_,
      options_.loadQuantum(),
      zeroCopyIOBufReads());
  coalescedLoads_.push_back(load);
  streamToCoalescedLoad_.withWLock([&](auto& loads) {
    for (auto& request : requests) {
      loads[request->stream] = load;
    }
  });
}

void DirectBufferedInput::readRegions(
    const std::vector<LoadRequest*>& requests,
    bool prefetch,
    const std::vector<int32_t>& groupEnds) {
  int i = 0;
  std::vector<LoadRequest*> group;
  for (auto end : groupEnds) {
    while (i < end) {
      group.push_back(requests[i++]);
    }
    readRegion(group, prefetch);
    group.clear();
  }
  if (prefetch && executor_) {
    for (auto i = 0; i < coalescedLoads_.size(); ++i) {
      auto& load = coalescedLoads_[i];
      if (load->state() == CoalescedLoad::State::kPlanned) {
        executor_->add(
            [weakPool = pool_->weak_from_this(),
             weakLoad = std::weak_ptr<cache::CoalescedLoad>(load)]() {
              // Keep the pool alive until the load and its buffers are
              // released.
              auto pool = weakPool.lock();
              if (!pool) {
                return;
              }
              if (auto load = weakLoad.lock()) {
                load->loadOrFuture(nullptr);
              }
            });
      }
    }
  }
}

std::shared_ptr<DirectCoalescedLoad> DirectBufferedInput::coalescedLoad(
    const SeekableInputStream* stream) {
  return streamToCoalescedLoad_.withWLock(
      [&](auto& loads) -> std::shared_ptr<DirectCoalescedLoad> {
        auto it = loads.find(stream);
        if (it == loads.cend()) {
          return nullptr;
        }
        auto load = std::move(it->second);
        loads.erase(it);
        return load;
      });
}

void DirectBufferedInput::reset() {
  BufferedInput::reset();
  for (auto& load : coalescedLoads_) {
    load->cancel();
  }
  coalescedLoads_.clear();
  streamToCoalescedLoad_.wlock()->clear();
  requests_.clear();
}

namespace {
void appendRanges(
    const memory::Allocation& allocation,
    size_t length,
    std::vector<folly::Range<char*>>& buffers) {
  VELOX_CHECK_LE(
      length,
      memory::AllocationTraits::pageBytes(allocation.numPages()),
      "Length exceeds allocation size");
  buffers.reserve(buffers.size() + allocation.numRuns());
  uint64_t offsetInRuns = 0;
  for (int i = 0; i < allocation.numRuns(); ++i) {
    VELOX_CHECK_GE(length, offsetInRuns);
    auto run = allocation.runAt(i);
    const uint64_t bytes = memory::AllocationTraits::pageBytes(run.numPages());
    const uint64_t readSize = std::min(bytes, length - offsetInRuns);
    buffers.emplace_back(run.data<char>(), readSize);
    offsetInRuns += readSize;
    if (offsetInRuns >= length) {
      break;
    }
  }
}

// Returns true if 'request' starts where 'previous', the request before it,
// starts. Requests are sorted by offset and then by decreasing length, so it is
// a duplicate of the first request at that offset or a shorter region at the
// same offset. It gets its bytes from that request instead of being read, since
// the file may reject overlapping ranges.
bool readBySource(const LoadRequest& previous, const LoadRequest& request) {
  return request.region.offset == previous.region.offset;
}

// Copies the first 'bytes' bytes of 'source', which is not an IOBuf, to
// 'destination'.
void copyPrefix(const LoadedBuffer& source, uint64_t bytes, char* destination) {
  if (const auto* slice =
          std::get_if<LoadedBuffer::SharedSlice>(&source.data)) {
    std::memcpy(destination, slice->data, bytes);
    return;
  }
  if (const auto* tiny = std::get_if<std::string>(&source.data)) {
    VELOX_CHECK_LE(bytes, tiny->size());
    std::memcpy(destination, tiny->data(), bytes);
    return;
  }
  const auto& allocation = std::get<memory::Allocation>(source.data);
  VELOX_CHECK_LE(bytes, allocation.byteSize());
  uint64_t copied{0};
  for (int32_t i = 0; copied < bytes; ++i) {
    const auto run = allocation.runAt(i);
    const auto runBytes = std::min<uint64_t>(run.numBytes(), bytes - copied);
    std::memcpy(destination + copied, run.data<const char>(), runBytes);
    copied += runBytes;
  }
}

// Gives 'request' the first bytes of 'source', the first request at its
// offset, after the read. Clones IOBufs, sharing their charges. Shares the
// slice of the shared allocation for a non-tiny region, else copies into the
// representation the read would have given 'request'.
void fillFromSource(
    const LoadRequest& source,
    LoadRequest& request,
    memory::MemoryPool* pool,
    bool useSharedAllocation) {
  const auto bytes = request.buffer.requestBytes;
  VELOX_CHECK_LE(bytes, source.buffer.requestBytes);
  VELOX_CHECK(!source.buffer.empty(), "Source region is empty");
  VELOX_CHECK(request.buffer.empty(), "Region is already loaded");
  if (const auto* chain = std::get_if<ChargedIOBuf>(&source.buffer.data)) {
    ChargedIOBuf head{folly::IOBuf(), chain->charges};
    folly::io::Cursor(&chain->data).clone(head.data, bytes);
    request.buffer.data = std::move(head);
    return;
  }
  if (request.region.length <= DirectBufferedInput::kTinySize) {
    std::string tiny(bytes, '\0');
    copyPrefix(source.buffer, bytes, tiny.data());
    request.buffer.data = std::move(tiny);
    return;
  }
  if (useSharedAllocation) {
    request.buffer.data =
        std::get<LoadedBuffer::SharedSlice>(source.buffer.data);
    return;
  }
  memory::Allocation allocation;
  pool->allocateNonContiguous(
      memory::AllocationTraits::numPages(bytes), allocation);
  memory::Allocation::copy(
      std::get<memory::Allocation>(source.buffer.data), allocation, bytes);
  request.buffer.data = std::move(allocation);
}
} // namespace

void DirectBufferedInput::preload() {
  VELOX_CHECK(!preloadData_.has_value(), "preload() called more than once");
  VELOX_CHECK(requests_.empty(), "preload() must be called before enqueue()");
  // Zero-copy reads keep the file's buffers without allocating pool pages, so
  // they also cover tiny files: otherwise a footer reader would read a tiny
  // file from the file again.
  const bool zeroCopy = fileSize_ > 0 && zeroCopyIOBufReads();
  uint64_t storageReadUs{0};
  // Build the data locally and publish it only after the read succeeds, so a
  // throwing read leaves preloaded() false instead of reporting empty buffers.
  PreloadData data;
  data.size = fileSize_;
  if (zeroCopy) {
    const Region region{0, fileSize_};
    auto iobufs = readChargedIOBufs(
        *input_,
        folly::Range<const Region*>(&region, 1),
        pool_,
        *ioStatistics_,
        storageReadUs);
    data.iobufFile = std::make_shared<IOBufReadFile>(
        std::move(iobufs.front()), input_->getName());
  } else {
    MicrosecondWallTimer timer(&storageReadUs);
    if (fileSize_ <= kTinySize) {
      data.tinyData.resize(fileSize_);
      input_->read(data.tinyData.data(), fileSize_, 0, LogType::FILE);
    } else {
      const auto numPages = memory::AllocationTraits::numPages(fileSize_);
      pool_->allocateNonContiguous(numPages, data.data);
      std::vector<folly::Range<char*>> buffers;
      appendRanges(data.data, fileSize_, buffers);
      input_->read(buffers, 0, LogType::FILE);
    }
  }
  preloadData_.emplace(std::move(data));
  ioStatistics_->read().increment(fileSize_);
  // vread() counts the raw bytes and the scan time itself.
  if (!zeroCopy) {
    ioStatistics_->incRawBytesRead(fileSize_);
    ioStatistics_->incTotalScanTimeNs(storageReadUs * 1'000);
  }
  ioStatistics_->queryThreadIoLatencyUs().increment(storageReadUs);
  ioStatistics_->storageReadLatencyUs().increment(storageReadUs);
}

folly::Range<const char*> DirectBufferedInput::preloadedData(
    uint64_t offset,
    uint64_t length) const {
  VELOX_CHECK(
      preloadData_.has_value(), "preloadedData() called without preload");
  VELOX_CHECK_LT(offset, preloadData_->size, "Offset exceeds preloaded size");
  const auto available =
      std::min<uint64_t>(length, preloadData_->size - offset);
  if (preloadData_->iobufFile != nullptr) {
    return preloadData_->iobufFile->contiguousData(offset, available);
  }
  if (preloadData_->data.numPages() == 0) {
    return {preloadData_->tinyData.data() + offset, available};
  }
  int32_t runIndex;
  int32_t offsetInRun;
  preloadData_->data.findRun(offset, &runIndex, &offsetInRun);
  const auto run = preloadData_->data.runAt(runIndex);
  const auto runBytes = memory::AllocationTraits::pageBytes(run.numPages());
  const auto contiguousBytes =
      std::min<uint64_t>(available, runBytes - offsetInRun);
  return {run.data<const char>() + offsetInRun, contiguousBytes};
}

std::unique_ptr<SeekableInputStream> DirectBufferedInput::read(
    uint64_t offset,
    uint64_t length,
    LogType /*logType*/) const {
  VELOX_CHECK_LE(offset + length, fileSize_);
  return std::make_unique<DirectInputStream>(
      const_cast<DirectBufferedInput*>(this),
      ioStatistics_.get(),
      Region{offset, length},
      input_,
      fileNum_.id(),
      nullptr,
      TrackingId(),
      0,
      options_.loadQuantum());
}

std::vector<cache::CachePin> DirectCoalescedLoad::loadData(bool prefetch) {
  const int64_t avoidableAllocationBytes = computeLoadSizes();

  // Zero-copy loads keep the file's IOBufs and allocate nothing from the pool.
  if (zeroCopyIOBufReads_) {
    loadIOBufs(prefetch);
    TestValue::adjust(
        "facebook::velox::cache::DirectCoalescedLoad::loadData", this);
    return {};
  }

  // The shared allocation has its own minimum run, so use it only when it
  // avoids more page padding and duplicate buffers than that minimum.
  constexpr int64_t kMinPaddingBytesToUseSharedAllocation =
      static_cast<int64_t>(memory::AllocationPool::kMinPages) *
      static_cast<int64_t>(memory::AllocationTraits::kPageSize);
  const bool useSharedAllocation =
      avoidableAllocationBytes > kMinPaddingBytesToUseSharedAllocation;

  int64_t size = 0;
  int64_t overread = 0;
  const auto buffers = buildReadRanges(useSharedAllocation, size, overread);

  uint64_t usecs{0};
  {
    MicrosecondWallTimer timer(&usecs);
    input_->read(buffers, requests_[0].region.offset, LogType::FILE);
  }

  ioStatistics_->read().increment(size + overread);
  ioStatistics_->incRawBytesRead(size);
  ioStatistics_->incTotalScanTimeNs(static_cast<int64_t>(usecs * 1'000));
  ioStatistics_->storageReadLatencyUs().increment(usecs);
  ioStatistics_->incRawOverreadBytes(overread);
  if (prefetch) {
    ioStatistics_->prefetch().increment(size + overread);
  }

  fillFromSources(useSharedAllocation);

  TestValue::adjust(
      "facebook::velox::cache::DirectCoalescedLoad::loadData", this);
  return {};
}

void DirectCoalescedLoad::loadIOBufs(bool prefetch) {
  // One region per request that is read. The file may still read the gaps
  // between them, which readChargedIOBufs() charges.
  std::vector<Region> regions;
  std::vector<LoadRequest*> sources;
  regions.reserve(requests_.size());
  sources.reserve(requests_.size());
  int64_t size = 0;
  for (size_t i = 0; i < requests_.size(); ++i) {
    auto& request = requests_[i];
    if (i > 0 && readBySource(requests_[i - 1], request)) {
      continue;
    }
    regions.emplace_back(
        request.region.offset,
        static_cast<uint64_t>(request.buffer.requestBytes));
    sources.push_back(&request);
    size += request.buffer.requestBytes;
  }

  // vread() counts the raw bytes and the scan time itself.
  uint64_t usecs{0};
  auto iobufs =
      readChargedIOBufs(*input_, regions, pool_, *ioStatistics_, usecs);
  for (size_t i = 0; i < sources.size(); ++i) {
    sources[i]->buffer.data = std::move(iobufs[i]);
  }
  fillFromSources(/*useSharedAllocation=*/false);

  ioStatistics_->read().increment(size);
  ioStatistics_->storageReadLatencyUs().increment(usecs);
  if (prefetch) {
    ioStatistics_->prefetch().increment(size);
  }
}

int64_t DirectCoalescedLoad::computeLoadSizes() {
  int64_t avoidableAllocationBytes{0};
  for (size_t i = 0; i < requests_.size(); ++i) {
    auto& request = requests_[i];
    const auto& region = request.region;
    if (i > 0 && readBySource(requests_[i - 1], request)) {
      // Never longer than the request before it, which starts at the same
      // offset.
      request.buffer.requestBytes = static_cast<int32_t>(std::min<uint64_t>(
          region.length, requests_[i - 1].buffer.requestBytes));
      if (request.buffer.requestBytes > DirectBufferedInput::kTinySize) {
        avoidableAllocationBytes +=
            static_cast<int64_t>(memory::AllocationTraits::roundUpPageBytes(
                request.buffer.requestBytes));
      }
      continue;
    }
    if (region.length > DirectBufferedInput::kTinySize) {
      if (&request != &requests_.back()) {
        // Request is a little over quantum but is followed by another within
        // the max distance. Coalesce and read the whole region in one piece.
        // This is the only path that does not clamp to 'loadQuantum_', so it is
        // the only one where an oversized region could overflow the int32_t
        // 'requestBytes'. Fail loudly instead of truncating: a wrapped value
        // makes buildReadRanges() read fewer bytes than the region and hand the
        // stream silently wrong data.
        VELOX_CHECK_LE(
            region.length,
            static_cast<uint64_t>(std::numeric_limits<int32_t>::max()),
            "Coalesced region is too large to read in one piece");
        request.buffer.requestBytes = static_cast<int32_t>(region.length);
      } else {
        request.buffer.requestBytes = static_cast<int32_t>(
            std::min<uint64_t>(region.length, loadQuantum_));
      }
      const auto paddedBytes = memory::AllocationTraits::roundUpPageBytes(
          request.buffer.requestBytes);
      avoidableAllocationBytes +=
          static_cast<int64_t>(paddedBytes) - request.buffer.requestBytes;
    } else {
      request.buffer.requestBytes = static_cast<int32_t>(region.length);
    }
  }
  return avoidableAllocationBytes;
}

std::vector<folly::Range<char*>> DirectCoalescedLoad::buildReadRanges(
    bool useSharedAllocation,
    int64_t& size,
    int64_t& overread) {
  std::vector<folly::Range<char*>> buffers;
  uint64_t lastEnd = requests_[0].region.offset;
  for (size_t i = 0; i < requests_.size(); ++i) {
    auto& request = requests_[i];
    const auto& region = request.region;
    if (i > 0 && readBySource(requests_[i - 1], request)) {
      // Filled from its source by fillFromSources() after the read.
      continue;
    }
    if (region.offset > lastEnd) {
      buffers.emplace_back(
          nullptr,
          // NOLINTNEXTLINE(performance-no-int-to-ptr)
          reinterpret_cast<char*>(
              static_cast<uint64_t>(region.offset - lastEnd)));
      overread += static_cast<int64_t>(buffers.back().size());
    }

    if (region.length <= DirectBufferedInput::kTinySize) {
      auto& tiny =
          request.buffer.data.emplace<std::string>(region.length, '\0');
      buffers.emplace_back(tiny.data(), region.length);
    } else if (useSharedAllocation) {
      auto* slice =
          sharedAllocation_.allocateFixed(request.buffer.requestBytes);
      request.buffer.data = LoadedBuffer::SharedSlice{slice};
      buffers.emplace_back(slice, request.buffer.requestBytes);
    } else {
      const auto numPages =
          memory::AllocationTraits::numPages(request.buffer.requestBytes);
      auto& allocation = request.buffer.data.emplace<memory::Allocation>();
      pool_->allocateNonContiguous(numPages, allocation);
      appendRanges(allocation, request.buffer.requestBytes, buffers);
    }
    lastEnd = region.offset + request.buffer.requestBytes;
    size += request.buffer.requestBytes;
  }
  return buffers;
}

void DirectCoalescedLoad::fillFromSources(bool useSharedAllocation) {
  size_t source{0};
  for (size_t i = 0; i < requests_.size(); ++i) {
    if (i == 0 || !readBySource(requests_[i - 1], requests_[i])) {
      source = i;
      continue;
    }
    fillFromSource(requests_[source], requests_[i], pool_, useSharedAllocation);
  }
}

LoadedBuffer DirectCoalescedLoad::getData(const Region& region) {
  // A failed read may have partially filled the request buffers. Only publish
  // them after the complete coalesced load has succeeded.
  if (state() != CoalescedLoad::State::kLoaded) {
    return {};
  }
  auto it = std::lower_bound(
      requests_.begin(),
      requests_.end(),
      region.offset,
      [](const auto& request, uint64_t targetOffset) {
        return request.region.offset < targetOffset;
      });
  for (; it != requests_.end() && it->region.offset == region.offset; ++it) {
    if (it->region.length != region.length || it->bufferConsumed) {
      continue;
    }
    // Streams of the region share a slice of the shared allocation.
    if (const auto* slice =
            std::get_if<LoadedBuffer::SharedSlice>(&it->buffer.data)) {
      return LoadedBuffer{
          .requestBytes = it->buffer.requestBytes,
          .data = *slice,
      };
    }
    it->bufferConsumed = true;
    return std::move(it->buffer);
  }
  return {};
}

} // namespace facebook::velox::dwio::common
