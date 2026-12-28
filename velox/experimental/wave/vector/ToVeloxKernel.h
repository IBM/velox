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

#include "velox/experimental/wave/vector/Operand.h"

/// Device side description of a transfer of Wave vectors to host memory laid
/// out as Velox buffers. Included by host and device code, independent of
/// Velox headers.
///
/// The type nodes of the columns are in levels. The fields of a struct are in
/// the level of the struct, the children of an ARRAY or MAP in the next one.
/// The kernels handle one level at a time: the first counts the nulls, string
/// bytes and elements of the rows, the second writes the output. Each thread
/// block has up to kBlockSize consecutive rows of one node. The kernels do not
/// recurse, so neither the depth nor the size of a type is limited.
namespace facebook::velox::wave {

class Stream;

/// The rows of a column.
struct TransferColumn {
  const Operand* operand;
  // Row numbers of the rows of each block if the column is wrapped. nullptr
  // or a nullptr entry means the rows of a block are its first rows.
  int32_t* const* indices;
  // Number of rows of each block.
  const int32_t* blockRows;
  // Output row of the first row of each block.
  const int32_t* blockFirstRow;
};

/// The elements of one row of an ARRAY or MAP.
struct ElementRun {
  // The operand of the elements or keys, followed by the one of the values.
  const Operand* elements;
  // First row in 'elements'.
  int32_t offset;
};

/// Counts of a block of rows of a node.
struct TransferCounts {
  int64_t numNulls;
  // Bytes of strings that are not inline, or elements of an ARRAY or MAP.
  int64_t numUnits;
};

/// A type node of a transferred column.
struct TransferNode {
  // WaveTypeKind.
  int32_t kind;
  // Bytes per value of a fixed width type, 0 for others.
  int32_t width;
  // The column if the node is in the first level. Else nullptr.
  const TransferColumn* column;
  // The ARRAY or MAP of the previous level whose elements the rows are.
  const TransferNode* parent;
  // 1 for the values of a MAP, else 0.
  int32_t elementChild;
  // The fields from the column or the elements of 'parent' to the node.
  int32_t numFields;
  const int32_t* fields;
  // Output rows.
  int32_t numRows;
  // First grid block of the node in the launch and number of blocks.
  int32_t firstGridBlock;
  int32_t numBlocks;
  // Output of the first kernel for each block. nullptr if not needed.
  TransferCounts* counts;

  // The members below are set for the second kernel. Units before each block.
  const int64_t* blockUnits;
  // Output in the staging buffer. nullptr if absent. 'values' has the values,
  // StringViews or offsets.
  uint32_t* nulls;
  char* values;
  int32_t* sizes;
  char* bytes;
  // Where 'bytes' will be in host memory. StringViews point there.
  const char* hostBytes;
  // For an ARRAY or MAP, one for each row, for the next level.
  ElementRun* runs;
};

/// Nodes handled by one launch, in ascending order of 'firstGridBlock'.
struct TransferParams {
  const TransferNode* nodes;
  int32_t numNodes;
};

/// Enqueues the kernel that sets the 'counts' of the nodes on 'stream'.
/// 'params' is in device memory.
void launchTransferSizing(
    const TransferParams* params,
    int32_t numGridBlocks,
    Stream& stream);

/// Enqueues the kernel that writes the output of the nodes.
void launchTransferGather(
    const TransferParams* params,
    int32_t numGridBlocks,
    Stream& stream);

} // namespace facebook::velox::wave
