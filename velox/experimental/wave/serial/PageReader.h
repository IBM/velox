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

#include <deque>

#include "velox/experimental/wave/serial/PageLayout.h"
#include "velox/experimental/wave/vector/WaveVector.h"

namespace facebook::velox::wave {

/// Makes Wave batches from pages of serialized rows. Top-level values are
/// copied to vectors of the batch size. Strings and the elements of arrays
/// and maps stay in the heap chunks of the pages: string views point to the
/// bytes, and each array or map row points to an element operand of its
/// segment through Operand::childOverride. The batch keeps the pages alive.
/// Pages and buffers are host addressable: the host reads the page headers
/// and sets up the element operands.
class PageReader {
 public:
  PageReader(RowTypePtr type, GpuArena& arena);

  /// Adds 'page' after the pages added before. All pages have the capacity
  /// and number of segments of the first. Throws if the page does not have
  /// the row type of 'this' or its header or segments are not valid, see
  /// PageLayout::checkPage().
  void addPage(SerializedPagePtr page);

  /// Rows of the added pages not yet returned by next().
  int64_t numRowsLeft() const;

  /// Returns a ROW vector with the next up to 'maxRows' rows of the added
  /// pages, in order. A page whose rows do not all fit continues in the next
  /// batch. 'maxRows' must be positive. Returns nullptr if no rows are left.
  /// Waits for 'stream'.
  std::unique_ptr<WaveVector> next(int32_t maxRows, Stream& stream);

 private:
  // Rows [beginRow, endRow) of 'page' at output row outputBase + beginRow.
  struct Range {
    SerializedPagePtr page;
    int32_t beginRow;
    int32_t endRow;
    int32_t outputBase;
  };

  struct PendingPage {
    SerializedPagePtr page;
    int32_t nextRow;
  };

  std::vector<Range> takeRanges(int32_t maxRows);

  const RowTypePtr type_;
  GpuArena& arena_;
  std::deque<PendingPage> pages_;
  // Layout of the pages, from the header of the first.
  std::unique_ptr<PageLayout> layout_;
};

} // namespace facebook::velox::wave
