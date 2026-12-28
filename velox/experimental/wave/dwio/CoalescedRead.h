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

#include <folly/Executor.h>
#include <folly/Range.h>
#include <folly/futures/Future.h>
#include <memory>
#include <vector>

#include "velox/common/file/File.h"
#include "velox/common/io/IoStatistics.h"
#include "velox/common/io/Options.h"

namespace facebook::velox::wave {

/// A range of a file to read to 'destination'.
struct StreamRead {
  /// Offset of the first byte in the file.
  uint64_t fileOffset;
  /// Bytes to read.
  int64_t size;
  /// Receives 'size' bytes.
  char* destination;
};

/// One vectored read of a file.
struct FileRead {
  /// Offset of the first byte in the file.
  uint64_t offset;
  /// Bytes from 'offset' to the end of the read, including gaps.
  int64_t size{0};
  /// Bytes of 'size' that are between streams and are dropped.
  int64_t gapBytes{0};
  /// Consecutive destinations. A gap has nullptr data.
  std::vector<folly::Range<char*>> buffers;
};

/// The file reads that get a set of streams.
struct ReadPlan {
  /// A stream that is inside another one and is copied from it.
  struct Copy {
    /// In the destination of the stream that has the bytes.
    const char* source;
    /// Destination of the copied stream.
    char* destination;
    /// Bytes to copy.
    int64_t size;
  };

  /// In file order.
  std::vector<FileRead> reads;
  /// To run after 'reads'.
  std::vector<Copy> copies;
  /// Distances between consecutive streams, joined or not.
  io::IoCounter gaps;
};

/// Groups 'reads', in any order, into file reads of at most 'maxReadBytes'
/// bytes. Streams with a gap below 'maxGap' bytes between them share a read.
/// Longer streams than 'maxReadBytes' are read in pieces.
ReadPlan
planReads(std::vector<StreamRead> reads, int32_t maxGap, int64_t maxReadBytes);

/// What the reads of the stripes of a split have in common.
struct CoalescedReadParams {
  /// The file of the split.
  std::shared_ptr<ReadFile> file;
  /// The pool must outlive the reads.
  FileIoContext context;
  /// Receives the bytes, latencies and gaps of the reads.
  std::shared_ptr<io::IoStatistics> ioStatistics;
  /// Owns 'context.ioStats'.
  std::shared_ptr<IoStats> ioStats;
  /// Runs the file reads. If nullptr, they run on the calling thread.
  folly::Executor* executor{nullptr};
  /// See planReads().
  int32_t maxGap{io::ReaderOptions::kDefaultCoalesceDistance};
  /// See planReads().
  int64_t maxReadBytes{io::ReaderOptions::kDefaultLoadQuantum};
};

/// Reads 'reads' with the file reads of planReads(), each a task on
/// 'params.executor'. The future completes after all of them have ended, also
/// if one fails, and then has the first error in file order. The destinations
/// must stay valid until then. No task waits for another, so this may be called
/// on a thread of the executor.
folly::SemiFuture<folly::Unit> readCoalesced(
    const CoalescedReadParams& params,
    std::vector<StreamRead> reads);

} // namespace facebook::velox::wave
