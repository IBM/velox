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

#include "velox/experimental/wave/dwio/CoalescedRead.h"

#include <algorithm>
#include <cstring>
#include <limits>

#include "velox/common/base/CoalesceIo.h"
#include "velox/common/base/Exceptions.h"
#include "velox/common/time/Timer.h"

namespace facebook::velox::wave {

namespace {

uint64_t endOffset(const StreamRead& read) {
  return read.fileOffset + read.size;
}

// Appends 'read' to 'pieces' as pieces of at most 'maxReadBytes'.
void addPieces(
    const StreamRead& read,
    int64_t maxReadBytes,
    std::vector<StreamRead>& pieces) {
  for (int64_t offset = 0; offset < read.size; offset += maxReadBytes) {
    pieces.push_back(
        {read.fileOffset + offset,
         std::min(maxReadBytes, read.size - offset),
         read.destination + offset});
  }
}

void runRead(const CoalescedReadParams& params, const FileRead& read) {
  uint64_t micros{0};
  uint64_t numRead{0};
  {
    MicrosecondWallTimer timer(&micros);
    numRead = params.file->preadv(read.offset, read.buffers, params.context);
  }
  VELOX_CHECK_EQ(
      numRead, read.size, "Short read of a stripe at offset {}", read.offset);
  auto& stats = *params.ioStatistics;
  stats.read().increment(read.size);
  stats.prefetch().increment(read.size);
  stats.incRawBytesRead(read.size - read.gapBytes);
  stats.incRawOverreadBytes(read.gapBytes);
  stats.incTotalScanTimeNs(static_cast<int64_t>(micros * 1'000));
  stats.storageReadLatencyUs().increment(micros);
}

void runCopies(const std::vector<ReadPlan::Copy>& copies) {
  for (const auto& copy : copies) {
    ::memcpy(copy.destination, copy.source, copy.size);
  }
}

} // namespace

ReadPlan
planReads(std::vector<StreamRead> reads, int32_t maxGap, int64_t maxReadBytes) {
  VELOX_CHECK_GT(maxReadBytes, 0);
  // Of streams that start at the same offset, the longest is first and
  // contains the others.
  std::sort(
      reads.begin(),
      reads.end(),
      [](const StreamRead& left, const StreamRead& right) {
        return left.fileOffset != right.fileOffset
            ? left.fileOffset < right.fileOffset
            : left.size > right.size;
      });

  ReadPlan plan;
  std::vector<StreamRead> pieces;
  pieces.reserve(reads.size());
  // The stream before the current one that ends last.
  const StreamRead* last{nullptr};
  for (const auto& read : reads) {
    if (read.size == 0) {
      continue;
    }
    if (last != nullptr && endOffset(read) <= endOffset(*last)) {
      plan.copies.push_back(
          {last->destination + (read.fileOffset - last->fileOffset),
           read.destination,
           read.size});
      continue;
    }
    // A stream that overlaps the end of the last one starts a new read, see
    // coalesceIo(), so the shared bytes are read for both.
    addPieces(read, maxReadBytes, pieces);
    last = &read;
  }
  if (pieces.empty()) {
    return plan;
  }

  uint64_t groupStart{pieces[0].fileOffset};
  int64_t gapBytes{0};
  const auto stats = coalesceIo<StreamRead, folly::Range<char*>>(
      pieces,
      maxGap,
      // The size limits a read, not the number of ranges.
      std::numeric_limits<int32_t>::max(),
      [&](int32_t index) { return pieces[index].fileOffset; },
      [&](int32_t index) { return pieces[index].size; },
      [&](int32_t index) {
        return endOffset(pieces[index]) - groupStart > maxReadBytes
            ? kNoCoalesce
            : 1;
      },
      [](const StreamRead& piece, std::vector<folly::Range<char*>>& ranges) {
        ranges.emplace_back(piece.destination, piece.size);
      },
      [&](int64_t gap, std::vector<folly::Range<char*>>& ranges) {
        ranges.emplace_back(static_cast<char*>(nullptr), gap);
        gapBytes += gap;
      },
      [&](const std::vector<StreamRead>& /*items*/,
          int32_t /*begin*/,
          int32_t end,
          uint64_t offset,
          const std::vector<folly::Range<char*>>& ranges) {
        plan.reads.push_back(
            {.offset = offset,
             .size = static_cast<int64_t>(endOffset(pieces[end - 1]) - offset),
             .gapBytes = gapBytes,
             .buffers = ranges});
        gapBytes = 0;
        if (end < pieces.size()) {
          groupStart = pieces[end].fileOffset;
        }
      });
  plan.gaps.merge(stats.gaps);
  return plan;
}

folly::SemiFuture<folly::Unit> readCoalesced(
    const CoalescedReadParams& params,
    std::vector<StreamRead> reads) {
  auto plan = planReads(std::move(reads), params.maxGap, params.maxReadBytes);
  params.ioStatistics->readGap().merge(plan.gaps);
  if (params.executor == nullptr) {
    return folly::makeSemiFutureWith([&]() {
      for (const auto& read : plan.reads) {
        runRead(params, read);
      }
      runCopies(plan.copies);
    });
  }
  auto shared = std::make_shared<const CoalescedReadParams>(params);
  std::vector<folly::Future<folly::Unit>> futures;
  futures.reserve(plan.reads.size());
  for (auto& read : plan.reads) {
    futures.push_back(
        folly::via(params.executor, [shared, read = std::move(read)]() {
          runRead(*shared, read);
        }));
  }
  return folly::collectAll(std::move(futures))
      .deferValue([copies = std::move(plan.copies)](
                      const std::vector<folly::Try<folly::Unit>>& results) {
        for (const auto& result : results) {
          result.throwUnlessValue();
        }
        runCopies(copies);
      });
}

} // namespace facebook::velox::wave
