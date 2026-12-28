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

#include "velox/experimental/wave/vector/WaveVector.h"

namespace facebook::velox::wave {

/// A Wave vector to move to host and the rows to take from it.
struct TransferSource {
  const WaveVector* vector{nullptr};
  /// Device array of the row numbers of each block, from the Operand of the
  /// producing instruction. nullptr if the rows of each block are its first
  /// rows.
  int32_t* const* indices{nullptr};
};

/// Counts of transfers since process start.
struct TransferStats {
  int64_t numTransfers{0};
  int64_t numColumns{0};
  int64_t numBytes{0};
};

/// Copies Wave vectors to host memory. For each level of nesting, a kernel
/// counts the elements, string bytes and nulls of the selected rows and another
/// writes them as Velox buffers into a device staging buffer, which then goes
/// to pinned host memory in one copy. The host waits once for each level and
/// does not read the Wave vectors. See ToVeloxKernel.h.
class VeloxTransfer {
 public:
  /// Returns a flat Velox vector for each of 'sources' with the selected
  /// rows of each block in order: the first 'status[block].numRows' rows of
  /// the block, or the rows in 'indices'. All rows if 'status' is nullptr. The
  /// buffers are in pinned host memory and do not reference the sources. Runs
  /// on 'stream' and waits for it.
  static std::vector<VectorPtr> transfer(
      const std::vector<TransferSource>& sources,
      int32_t numBlocks,
      const BlockStatus* status,
      memory::MemoryPool& pool,
      Stream& stream);

  static TransferStats stats();
};

} // namespace facebook::velox::wave
