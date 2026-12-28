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

#include "velox/experimental/wave/serial/PageLayout.h"
#include "velox/experimental/wave/vector/WaveVector.h"

namespace facebook::velox::wave {

struct PageWriterOptions {
  /// Rows of a page.
  int32_t rowsPerPage{10'000};

  /// Segment table entries of a page. A thread block that appends rows to a
  /// page takes one. 0 means rowsPerPage / 4, at least 64.
  int32_t maxSegments{0};

  /// Bytes of a heap chunk.
  int32_t chunkBytes{1 << 20};

  /// Heap chunks that appends can take in one launch when the current chunk
  /// of a page is full.
  int32_t poolChunks{16};

  /// A page is closed after an append when its rows or segments pass this
  /// fraction of capacity.
  double closeFraction{0.9};
  /// A page is also closed after an append when its bytes, see
  /// SerializedPage::numBytes(), reach this. 0 means no limit.
  int64_t targetPageBytes{0};
};

/// Appends selected rows of Wave batches to pages, one open page per
/// destination. Pages are allocated from 'arena', which must be host
/// addressable: the host reads the page headers between launches. The order
/// of the rows of a destination is not kept across thread blocks.
class PageWriter {
 public:
  PageWriter(
      RowTypePtr type,
      int32_t numDestinations,
      PageWriterOptions options,
      GpuArena& arena);

  /// Appends the rows of 'input', a ROW vector of the type, whose entry in
  /// 'destinations' is >= 0 to the page of that destination. 'destinations'
  /// is device addressable and has an entry < numDestinations per row of
  /// 'input'. Rows that do not fit in the open page of their destination go
  /// to a new page. Waits for 'stream'.
  void
  append(const WaveVector& input, const int32_t* destinations, Stream& stream);

  /// Like append() of a vector, for the columns of a batch of 'numRows' rows
  /// as operands in device accessible memory, one per column of the type. A
  /// column may have top-level 'indices': the value of row r is then at
  /// indices[r / kBlockSize][r % kBlockSize], kNullIndex for a null.
  void append(
      const Operand* columns,
      int32_t numRows,
      const int32_t* destinations,
      Stream& stream);

  /// Closes the open pages that have rows.
  void flush();

  /// Returns and removes the closed pages of 'destination'.
  std::vector<SerializedPagePtr> takePages(int32_t destination);

  const PageLayout& layout() const {
    return layout_;
  }

  /// Number of launches by append(), more than one when rows did not fit.
  int64_t numLaunches() const {
    return numLaunches_;
  }

 private:
  // Makes a new open page for 'destination' with a first heap chunk of at
  // least 'minChunkBytes'.
  void openPage(int32_t destination, uint64_t minChunkBytes);

  // Moves the open page of 'destination' to the closed pages if it has rows.
  void closePage(int32_t destination);

  // True if the open page of 'destination' should be closed.
  bool isNearlyFull(const SerializedPage& page) const;

  // Gives the pages the pool chunks they took in the last launch and replaces
  // these in the pool.
  void adoptChunks();

  const PageWriterOptions options_;
  const int32_t numDestinations_;
  GpuArena& arena_;
  const PageLayout layout_;

  std::vector<SerializedPagePtr> openPages_;
  std::vector<std::vector<SerializedPagePtr>> closedPages_;

  // Current page of each destination, for the kernel.
  WaveBufferPtr pagePointers_;

  // PageChunkPool followed by the chunk pointers.
  WaveBufferPtr poolBuffer_;
  std::vector<WaveBufferPtr> poolChunks_;

  int64_t numLaunches_{0};
};

} // namespace facebook::velox::wave
