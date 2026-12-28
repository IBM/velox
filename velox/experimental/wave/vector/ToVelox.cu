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

#include "velox/experimental/wave/common/Cuda.h"
#include "velox/experimental/wave/common/CudaUtil.cuh"
#include "velox/experimental/wave/vector/ToVeloxKernel.h"

namespace facebook::velox::wave {
namespace {

constexpr uint32_t kFullMask = 0xffffffff;
constexpr int32_t kWarps = kBlockSize / 32;

// Layout of a Velox and Wave StringView.
struct StringHead {
  uint32_t size;
  char prefix[4];
  const char* data;
};

constexpr uint32_t kInlineStringSize = 12;

__device__ int32_t laneId() {
  return threadIdx.x & 31;
}

__device__ int32_t warpId() {
  return threadIdx.x / 32;
}

__device__ bool isString(const TransferNode& node) {
  return node.kind == static_cast<int32_t>(WaveTypeKind::VARCHAR) ||
      node.kind == static_cast<int32_t>(WaveTypeKind::VARBINARY);
}

__device__ bool isArrayOrMap(const TransferNode& node) {
  return node.kind == static_cast<int32_t>(WaveTypeKind::ARRAY) ||
      node.kind == static_cast<int32_t>(WaveTypeKind::MAP);
}

// Returns the sum of 'value' over the lower lanes and sets 'total' to the sum
// over all lanes.
__device__ int64_t warpExclusiveSum(int64_t value, int64_t& total) {
  int64_t sum = value;
  for (int32_t offset = 1; offset < 32; offset *= 2) {
    const int64_t lower = __shfl_up_sync(kFullMask, sum, offset);
    if (laneId() >= offset) {
      sum += lower;
    }
  }
  total = __shfl_sync(kFullMask, sum, 31);
  return sum - value;
}

// Returns the sum of 'value' over the lower threads of the block and sets
// 'total' to the sum over all threads. 'warpSums' is in shared memory.
__device__ int64_t
blockExclusiveSum(int64_t value, int64_t* warpSums, int64_t& total) {
  int64_t warpTotal;
  const int64_t inWarp = warpExclusiveSum(value, warpTotal);
  if (laneId() == 0) {
    warpSums[warpId()] = warpTotal;
  }
  __syncthreads();
  int64_t before = 0;
  total = 0;
  for (int32_t warp = 0; warp < kWarps; ++warp) {
    before += warp < warpId() ? warpSums[warp] : 0;
    total += warpSums[warp];
  }
  __syncthreads();
  return before + inWarp;
}

// The value of a thread: row 'row' of 'operand'.
struct Item {
  // False for threads past the last row of the block.
  bool present;
  bool isNull;
  const Operand* operand;
  int32_t row;
  // Row in the output of the node.
  int32_t position;

  __device__ bool hasValue() const {
    return present && !isNull;
  }
};

__device__ const TransferNode& nodeOfBlock(const TransferParams& params) {
  int32_t low = 0;
  int32_t high = params.numNodes - 1;
  while (low < high) {
    const int32_t middle = (low + high + 1) / 2;
    if (params.nodes[middle].firstGridBlock <=
        static_cast<int32_t>(blockIdx.x)) {
      low = middle;
    } else {
      high = middle - 1;
    }
  }
  return params.nodes[low];
}

// Returns the last position in ['low', 'high'] of 'offsets' that is not above
// 'element'. This is the row that has 'element': the offset after an empty row
// is the same.
__device__ int32_t rowOfElement(
    const int32_t* offsets,
    int32_t low,
    int32_t high,
    int32_t element) {
  while (low < high) {
    const int32_t middle = low + (high - low + 1) / 2;
    if (offsets[middle] <= element) {
      low = middle;
    } else {
      high = middle - 1;
    }
  }
  return low;
}

// Follows the fields of 'node' from the row of 'item'.
__device__ void followFields(const TransferNode& node, Item& item) {
  for (int32_t i = 0; i < node.numFields; ++i) {
    if (item.operand->nulls != nullptr &&
        item.operand->nulls[item.row] == kNull) {
      item.isNull = true;
      return;
    }
    item.operand = &item.operand->children[node.fields[i]];
  }
  item.row &= item.operand->indexMask;
  // An operand without values, e.g. an all null column, has no buffer.
  item.isNull = (item.operand->nulls != nullptr &&
                 item.operand->nulls[item.row] == kNull) ||
      (item.operand->base == nullptr &&
       node.kind != static_cast<int32_t>(WaveTypeKind::ROW));
}

// Returns the value of the thread in 'block' of 'node'. 'parentRows' is in
// shared memory.
__device__ Item
itemOfThread(const TransferNode& node, int32_t block, int32_t* parentRows) {
  Item item{};
  if (node.column != nullptr) {
    const auto& column = *node.column;
    if (threadIdx.x >= column.blockRows[block]) {
      return item;
    }
    item.present = true;
    item.position = column.blockFirstRow[block] + threadIdx.x;
    item.operand = column.operand;
    item.row = block * kBlockSize + threadIdx.x;
    if (column.indices != nullptr && column.indices[block] != nullptr) {
      item.row = column.indices[block][threadIdx.x];
      if (item.row == kNullIndex) {
        item.isNull = true;
        return item;
      }
    }
  } else {
    const auto& parent = *node.parent;
    const auto* offsets = reinterpret_cast<const int32_t*>(parent.values);
    const int32_t first = block * kBlockSize;
    const int32_t last = min(first + kBlockSize, node.numRows) - 1;
    // The threads search between the rows of the first and last elements.
    if (threadIdx.x < 2) {
      parentRows[threadIdx.x] = rowOfElement(
          offsets, 0, parent.numRows - 1, threadIdx.x == 0 ? first : last);
    }
    __syncthreads();
    item.position = first + threadIdx.x;
    if (item.position > last) {
      return item;
    }
    item.present = true;
    const int32_t parentRow =
        rowOfElement(offsets, parentRows[0], parentRows[1], item.position);
    const auto& run = parent.runs[parentRow];
    item.operand = run.elements + node.elementChild;
    item.row = run.offset + item.position - offsets[parentRow];
  }
  item.row &= item.operand->indexMask;
  followFields(node, item);
  return item;
}

// Returns the string bytes or elements of 'item'.
__device__ int64_t unitsOf(const TransferNode& node, const Item& item) {
  if (!item.hasValue()) {
    return 0;
  }
  if (isString(node)) {
    const uint32_t size =
        static_cast<const StringHead*>(item.operand->base)[item.row].size;
    return size > kInlineStringSize ? size : 0;
  }
  return isArrayOrMap(node) ? item.operand->sizes[item.row] : 0;
}

// Sets bit 'position' of 'bits' for each lane with 'flag'. The positions of the
// lanes are consecutive.
__device__ void setBits(uint32_t* bits, int32_t position, bool flag) {
  const uint32_t mask = __ballot_sync(kFullMask, flag);
  if (laneId() != 0 || mask == 0) {
    return;
  }
  const int32_t shift = position & 31;
  auto* word = bits + position / 32;
  atomicOr(word, mask << shift);
  if (shift != 0 && (mask >> (32 - shift)) != 0) {
    atomicOr(word + 1, mask >> (32 - shift));
  }
}

template <typename T>
__device__ void copyAs(const Item& item, char* values) {
  reinterpret_cast<T*>(values)[item.position] =
      static_cast<const T*>(item.operand->base)[item.row];
}

__device__ void
copyValue(const TransferNode& node, const Item& item, char* values) {
  switch (node.width) {
    case 1:
      copyAs<int8_t>(item, values);
      break;
    case 2:
      copyAs<int16_t>(item, values);
      break;
    case 4:
      copyAs<int32_t>(item, values);
      break;
    case 8:
      copyAs<int64_t>(item, values);
      break;
    case 16:
      for (int32_t i = 0; i < 2; ++i) {
        reinterpret_cast<int64_t*>(values)[2 * item.position + i] =
            static_cast<const int64_t*>(item.operand->base)[2 * item.row + i];
      }
      break;
    default:
      break;
  }
}

// Copies the bytes of a string that is not inline to 'unit' and makes a
// StringView that points to their place in host memory.
__device__ void
copyString(const TransferNode& node, const Item& item, int64_t unit) {
  auto head = static_cast<const StringHead*>(item.operand->base)[item.row];
  if (head.size > kInlineStringSize) {
    char* destination = node.bytes + unit;
    for (uint32_t i = 0; i < head.size; ++i) {
      destination[i] = head.data[i];
    }
    head.data = node.hostBytes + unit;
  }
  reinterpret_cast<StringHead*>(node.values)[item.position] = head;
}

// Writes the offset and size of a row of an ARRAY or MAP and where its elements
// are.
__device__ void
copyRun(const TransferNode& node, const Item& item, int64_t unit) {
  const bool hasValue = item.hasValue();
  reinterpret_cast<int32_t*>(node.values)[item.position] =
      static_cast<int32_t>(unit);
  node.sizes[item.position] = hasValue ? item.operand->sizes[item.row] : 0;
  if (!hasValue) {
    return;
  }
  const auto* operand = item.operand;
  const Operand* elements = operand->children;
  if (operand->childOverride != nullptr &&
      operand->childOverride[item.row] != nullptr) {
    elements = operand->childOverride[item.row];
  }
  node.runs[item.position] = {
      elements, static_cast<const int32_t*>(operand->base)[item.row]};
}

__global__ void transferSizingKernel(const TransferParams* params) {
  __shared__ int64_t warpSums[kWarps];
  __shared__ int32_t parentRows[2];
  const auto& node = nodeOfBlock(*params);
  const auto block = blockIdx.x - node.firstGridBlock;
  const auto item = itemOfThread(node, block, parentRows);
  TransferCounts counts;
  blockExclusiveSum(unitsOf(node, item), warpSums, counts.numUnits);
  blockExclusiveSum(item.present && item.isNull, warpSums, counts.numNulls);
  if (threadIdx.x == 0) {
    node.counts[block] = counts;
  }
}

__global__ void transferGatherKernel(const TransferParams* params) {
  __shared__ int64_t warpSums[kWarps];
  __shared__ int32_t parentRows[2];
  const auto& node = nodeOfBlock(*params);
  const auto block = blockIdx.x - node.firstGridBlock;
  const auto item = itemOfThread(node, block, parentRows);
  // Lanes that are not present are after those that are, so the position of
  // lane 0 is right if any lane is present.
  if (node.nulls != nullptr) {
    setBits(node.nulls, item.position, item.hasValue());
  }
  if (node.kind == static_cast<int32_t>(WaveTypeKind::BOOLEAN)) {
    setBits(
        reinterpret_cast<uint32_t*>(node.values),
        item.position,
        item.hasValue() &&
            static_cast<const uint8_t*>(item.operand->base)[item.row] != 0);
    return;
  }
  if (!isString(node) && !isArrayOrMap(node)) {
    if (item.hasValue()) {
      copyValue(node, item, node.values);
    }
    return;
  }
  int64_t total;
  const int64_t unit = node.blockUnits[block] +
      blockExclusiveSum(unitsOf(node, item), warpSums, total);
  if (isString(node)) {
    if (item.hasValue()) {
      copyString(node, item, unit);
    }
  } else if (item.present) {
    copyRun(node, item, unit);
  }
}

} // namespace

void launchTransferSizing(
    const TransferParams* params,
    int32_t numGridBlocks,
    Stream& stream) {
  transferSizingKernel<<<
      numGridBlocks,
      kBlockSize,
      0,
      stream.stream()->stream>>>(params);
  CUDA_CHECK(cudaGetLastError());
}

void launchTransferGather(
    const TransferParams* params,
    int32_t numGridBlocks,
    Stream& stream) {
  transferGatherKernel<<<
      numGridBlocks,
      kBlockSize,
      0,
      stream.stream()->stream>>>(params);
  CUDA_CHECK(cudaGetLastError());
}

} // namespace facebook::velox::wave
