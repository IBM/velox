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

#include "velox/common/base/Exceptions.h"
#include "velox/exec/window/WindowPartitionAccessor.h"
#include "velox/vector/TypeAliases.h"

#include <algorithm>
#include <utility>

namespace facebook::velox::exec::window {

/// Computes peer group bounds over storage-specific window partition rows.
class PeerGroupComputation {
 public:
  struct Result {
    vector_size_t peerStart;
    vector_size_t peerEnd;
    bool previousRowConsumed;
  };

  /// Computes peer start and end bounds for rows in [start, end).
  /// 'prevPeerStart' and 'prevPeerEnd' must be the peer bounds returned by the
  /// preceding sequential call (or have prevPeerEnd <= start). If the previous
  /// row is consumed, the result sets previousRowConsumed=true and the caller
  /// remains responsible for clearing or releasing that state.
  template <WindowPartitionAccessor Rows>
  static Result compute(
      const Rows& rows,
      vector_size_t start,
      vector_size_t end,
      vector_size_t prevPeerStart,
      vector_size_t prevPeerEnd,
      vector_size_t* rawPeerStarts,
      vector_size_t* rawPeerEnds) {
    VELOX_CHECK_LE(start, rows.partitionEnd());
    VELOX_CHECK_LE(end, rows.partitionEnd());
    VELOX_CHECK_LE(prevPeerEnd, rows.partitionEnd());

    auto peerStart = prevPeerStart;
    auto peerEnd = prevPeerEnd;
    bool previousRowConsumed = false;

    if (rows.hasPreviousRow() && start < end) {
      previousRowConsumed = true;
      if (start < peerEnd || rows.previousRowEquals(start)) {
        // The cached interval is already known to tie. If it ended at the
        // old buffer boundary, only newly available rows can extend it.
        peerEnd = findEnd(rows, start, std::max(start + 1, peerEnd));
      }
    }

    vector_size_t index = 0;
    for (vector_size_t next = start; next < end; ++next, ++index) {
      if (next == 0 || next >= peerEnd) {
        peerStart = next;
        peerEnd = findEnd(rows, peerStart, peerStart + 1);
      }

      rawPeerStarts[index] = peerStart;
      rawPeerEnds[index] = peerEnd - 1;
    }

    VELOX_CHECK_EQ(index, end - start);
    return {peerStart, peerEnd, previousRowConsumed};
  }

 private:
  // Finds the exclusive end of the peer group containing 'peerStart'. Starts
  // comparing at 'firstUnknownRow'; rows in [peerStart, firstUnknownRow) must
  // already be known peers.
  template <WindowPartitionAccessor Rows>
  static vector_size_t findEnd(
      const Rows& rows,
      vector_size_t peerStart,
      vector_size_t firstUnknownRow) {
    const auto partitionEnd = rows.partitionEnd();
    auto peerEnd = firstUnknownRow;
    while (peerEnd < partitionEnd && rows.rowsEqual(peerStart, peerEnd)) {
      ++peerEnd;
    }
    return peerEnd;
  }
};

} // namespace facebook::velox::exec::window
