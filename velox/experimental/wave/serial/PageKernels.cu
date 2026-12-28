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

#include "velox/experimental/wave/serial/PageKernels.h"

#include "velox/experimental/wave/common/CudaUtil.cuh"
#include "velox/experimental/wave/common/StringView.h"

namespace facebook::velox::wave {

namespace {

constexpr int32_t kInactive = 0x7fffffff;

__device__ inline bool isNullAt(const Operand* op, int32_t row) {
  return op->nulls != nullptr && op->nulls[row] == kNull;
}

__device__ inline const Operand* elementsOf(const Operand* op, int32_t row) {
  if (op->childOverride != nullptr && op->childOverride[row] != nullptr) {
    return op->childOverride[row];
  }
  return op->children;
}

__device__ inline bool isString(WaveTypeKind kind) {
  return kind == WaveTypeKind::VARCHAR || kind == WaveTypeKind::VARBINARY;
}

__device__ inline bool isArrayOrMap(WaveTypeKind kind) {
  return kind == WaveTypeKind::ARRAY || kind == WaveTypeKind::MAP;
}

__device__ inline uint64_t alignStream(uint64_t bytes) {
  return (bytes + kPageStreamAlignment - 1) & ~(kPageStreamAlignment - 1);
}

// 'bytes' or, if larger, the largest uint32_t. A group with a stream of this
// size does not fit in a chunk.
__device__ inline uint32_t saturate(uint64_t bytes) {
  return bytes > 0xffffffffU ? 0xffffffffU : static_cast<uint32_t>(bytes);
}

template <typename T>
__device__ inline T volatileLoad(const T* address) {
  return *reinterpret_cast<const volatile T*>(address);
}

__device__ void copyValue(char* to, const char* from, int32_t width) {
  switch (width) {
    case 1:
      *to = *from;
      return;
    case 2:
      *reinterpret_cast<uint16_t*>(to) =
          *reinterpret_cast<const uint16_t*>(from);
      return;
    case 4:
      *reinterpret_cast<uint32_t*>(to) =
          *reinterpret_cast<const uint32_t*>(from);
      return;
    case 8:
      *reinterpret_cast<uint64_t*>(to) =
          *reinterpret_cast<const uint64_t*>(from);
      return;
    case 16:
      reinterpret_cast<uint64_t*>(to)[0] =
          reinterpret_cast<const uint64_t*>(from)[0];
      reinterpret_cast<uint64_t*>(to)[1] =
          reinterpret_cast<const uint64_t*>(from)[1];
      return;
    default:
      // PageLayout makes only the widths above. Fails the launch.
      __trap();
  }
}

__device__ void zeroValue(char* to, int32_t width) {
  for (int32_t i = 0; i < width; ++i) {
    to[i] = 0;
  }
}

// Returns the exclusive prefix sum of 'value' over the threads of the block
// and sets 'total' to the sum. All threads must call this.
template <typename T>
__device__ T blockExclusiveSum(T value, T* scratch, T& total) {
  const auto lane = threadIdx.x;
  __syncthreads();
  scratch[lane] = value;
  __syncthreads();
  for (int32_t offset = 1; offset < kPageBlockSize; offset <<= 1) {
    const T add = lane >= offset ? scratch[lane - offset] : 0;
    __syncthreads();
    scratch[lane] += add;
    __syncthreads();
  }
  total = scratch[kPageBlockSize - 1];
  return scratch[lane] - value;
}

// Returns the maximum of 'value' over the threads of the block up to and
// including the calling thread.
__device__ int32_t blockInclusiveMax(int32_t value, int32_t* scratch) {
  const auto lane = threadIdx.x;
  __syncthreads();
  scratch[lane] = value;
  __syncthreads();
  for (int32_t offset = 1; offset < kPageBlockSize; offset <<= 1) {
    const int32_t other = lane >= offset ? scratch[lane - offset] : value;
    __syncthreads();
    scratch[lane] = max(scratch[lane], other);
    __syncthreads();
  }
  return scratch[lane];
}

// Sorts 'keys', one per thread, ascending.
__device__ void blockSort(unsigned long long* keys) {
  const auto lane = threadIdx.x;
  for (int32_t size = 2; size <= kPageBlockSize; size <<= 1) {
    for (int32_t stride = size >> 1; stride > 0; stride >>= 1) {
      const int32_t partner = lane ^ stride;
      if (partner > lane) {
        const bool ascending = (lane & size) == 0;
        const auto first = keys[lane];
        const auto second = keys[partner];
        if ((first > second) == ascending) {
          keys[lane] = second;
          keys[partner] = first;
        }
      }
      __syncthreads();
    }
  }
}

struct WalkFrame {
  const Operand* op;
  int32_t node;
  // Rows [index, end) of 'op' remain to visit.
  int32_t index;
  int32_t end;
  int32_t forcedNull;
};

// Calls 'visitor' for row 'row' of 'op' as node 'nodeIndex' and for each
// value below it, depth first: a value, then its fields or elements, then the
// next value. This is the order of the values in each stream. The fields of
// a null struct are visited as null. Uses an explicit stack so that the
// kernel's stack size is known at compile time.
template <typename Visitor>
__device__ void walkValue(
    const PageNode* nodes,
    int32_t nodeIndex,
    const Operand* op,
    int32_t row,
    Visitor& visitor) {
  // A top-level column may be wrapped: its value for 'row' is at its index
  // for the row, and a wrap may add a null.
  int32_t index = row;
  if (op->indices != nullptr && op->indices[row / kBlockSize] != nullptr) {
    index = op->indices[row / kBlockSize][row % kBlockSize];
  }
  const int32_t forcedNull = index == kNullIndex;
  if (forcedNull) {
    index = 0;
  }
  WalkFrame stack[kMaxPageWalkFrames];
  int32_t top = 0;
  stack[0] = {op, nodeIndex, index, index + 1, forcedNull};
  while (top >= 0) {
    auto& frame = stack[top];
    if (frame.index == frame.end) {
      --top;
      continue;
    }
    const int32_t index = frame.index++;
    const Operand* current = frame.op;
    const int32_t currentNode = frame.node;
    const auto& node = nodes[currentNode];
    const bool isNull = frame.forcedNull || isNullAt(current, index);
    visitor(node, currentNode, current, index, isNull);
    if (node.kind == WaveTypeKind::ROW) {
      for (int32_t field = node.numChildren - 1; field >= 0; --field) {
        stack[++top] = {
            &current->children[field],
            node.firstChild + field,
            index,
            index + 1,
            isNull};
      }
    } else if (isArrayOrMap(node.kind) && !isNull) {
      const int32_t size = current->sizes[index];
      if (size > 0) {
        const auto* elements = elementsOf(current, index);
        const int32_t offset =
            reinterpret_cast<const int32_t*>(current->base)[index];
        for (int32_t child = node.numChildren - 1; child >= 0; --child) {
          stack[++top] = {
              &elements[child],
              node.firstChild + child,
              offset,
              offset + size,
              0};
        }
      }
    }
  }
}

// Adds the heap bytes of each value to 'counts', one entry per stream. A count
// stays at the largest uint32_t instead of wrapping around.
struct CountVisitor {
  uint32_t* counts;

  __device__ void operator()(
      const PageNode& node,
      int32_t /*nodeIndex*/,
      const Operand* op,
      int32_t index,
      bool isNull) {
    if (node.isHeap) {
      add(node.nullsStream, 1);
      if (node.valuesStream >= 0) {
        add(node.valuesStream, node.width);
      }
    }
    if (!isNull && isString(node.kind)) {
      add(node.bytesStream,
          reinterpret_cast<const StringView*>(op->base)[index].size());
    }
  }

  __device__ void add(int32_t stream, uint32_t bytes) {
    counts[stream] = saturate(static_cast<uint64_t>(counts[stream]) + bytes);
  }
};

// Writes each value to the fixed part of a page or to the heap streams of a
// chunk.
struct WriteVisitor {
  // Fixed part of the page.
  char* page;
  int32_t pageRow;
  char* chunk;
  // Next byte of each stream in 'chunk'.
  uint32_t* cursors;
  // Bit per node written as null.
  unsigned long long* sawNulls;

  __device__ void operator()(
      const PageNode& node,
      int32_t nodeIndex,
      const Operand* op,
      int32_t index,
      bool isNull) {
    if (isNull) {
      sawNulls[nodeIndex / 64] |= 1ULL << (nodeIndex % 64);
    }
    const uint8_t flag = isNull ? kNull : kNotNull;
    char* value = nullptr;
    if (node.isHeap) {
      chunk[cursors[node.nullsStream]++] = flag;
      if (node.valuesStream >= 0) {
        value = chunk + cursors[node.valuesStream];
        cursors[node.valuesStream] += node.width;
      }
    } else {
      page[node.nullsSection + pageRow] = flag;
      if (node.valuesSection >= 0) {
        value = page + node.valuesSection + node.width * pageRow;
      }
    }
    if (node.kind == WaveTypeKind::ROW) {
      return;
    }
    if (isArrayOrMap(node.kind)) {
      *reinterpret_cast<uint32_t*>(value) = isNull ? 0 : op->sizes[index];
      return;
    }
    if (isString(node.kind)) {
      uint32_t length = 0;
      if (!isNull) {
        const auto& string =
            reinterpret_cast<const StringView*>(op->base)[index];
        length = string.size();
        memcpy(chunk + cursors[node.bytesStream], string.data(), length);
        cursors[node.bytesStream] += length;
      }
      *reinterpret_cast<uint32_t*>(value) = length;
      return;
    }
    if (isNull) {
      zeroValue(value, node.width);
    } else {
      copyValue(
          value,
          reinterpret_cast<const char*>(op->base) + node.width * index,
          node.width);
    }
  }
};

// Makes chunk 'index' of 'page' available, taking it from 'pool' if no other
// appender did. Returns false if the pool is empty.
__device__ bool
claimChunk(PageHeader* page, PageChunkPool* pool, int32_t index) {
  int32_t* claim = &page->chunkClaim[index];
  int32_t state = atomicCAS(claim, 0, 1);
  if (state == 0) {
    const auto taken = atomicAdd(&pool->next, 1ULL);
    if (taken >= static_cast<unsigned long long>(pool->numChunks)) {
      __threadfence();
      atomicExch(claim, 3);
      return false;
    }
    page->chunks[index] = pool->chunks[taken];
    page->chunkCapacity[index] = pool->chunkBytes;
    __threadfence();
    atomicExch(claim, 2);
    return true;
  }
  while ((state = volatileLoad(claim)) == 1) {
  }
  __threadfence();
  return state == 2;
}

// Reserves 'bytes' of heap in the current chunk of 'page' or in the next one.
// Returns false if no chunk has space.
__device__ bool reserveHeap(
    PageHeader* page,
    PageChunkPool* pool,
    uint32_t bytes,
    int32_t& chunkIndex,
    uint32_t& offset) {
  for (;;) {
    const auto word = volatileLoad(&page->heapWord);
    // Pairs with the fence in claimChunk(): the pointer and capacity of the
    // chunk in 'word' must not be read before 'word'.
    __threadfence();
    const auto chunk = static_cast<int32_t>(word >> kHeapChunkShift);
    const auto fill = static_cast<uint32_t>(word & kHeapFillMask);
    const auto capacity = volatileLoad(&page->chunkCapacity[chunk]);
    if (static_cast<unsigned long long>(fill) + bytes <= capacity) {
      if (atomicCAS(&page->heapWord, word, word + bytes) == word) {
        chunkIndex = chunk;
        offset = fill;
        return true;
      }
      continue;
    }
    const int32_t next = chunk + 1;
    if (bytes > pool->chunkBytes || next >= kMaxPageChunks) {
      return false;
    }
    if (!claimChunk(page, pool, next)) {
      return false;
    }
    const auto nextWord =
        (static_cast<unsigned long long>(next) << kHeapChunkShift) | bytes;
    if (atomicCAS(&page->heapWord, word, nextWord) == word) {
      page->chunkFill[chunk] = fill;
      chunkIndex = next;
      offset = 0;
      return true;
    }
  }
}

// Reservation of a group of rows of a block for one destination.
struct Reservation {
  int32_t firstRow;
  int32_t numRows;
  char* chunk;
};

// Reserves a segment, heap for the streams of a group and rows. 'streamBytes'
// has the bytes of each stream and is set to the start of each in the chunk.
// A group with more bytes than a chunk can have is rejected with its size in
// maxRejectedBytes.
__device__ Reservation reserve(
    PageHeader* page,
    PageChunkPool* pool,
    int32_t numStreams,
    int32_t groupSize,
    uint32_t* streamBytes) {
  uint64_t totalBytes = 0;
  for (int32_t stream = 0; stream < numStreams; ++stream) {
    const auto start = static_cast<uint32_t>(totalBytes);
    totalBytes += alignStream(streamBytes[stream]);
    streamBytes[stream] = start;
  }
  const auto segment = atomicAdd(&page->segmentCounter, 1ULL);
  const bool hasEntry =
      segment < static_cast<unsigned long long>(page->maxSegments);
  bool fits = hasEntry;
  int32_t chunkIndex = 0;
  uint32_t heapOffset = 0;
  if (fits && totalBytes > 0) {
    fits = totalBytes <= kMaxPageChunkBytes &&
        reserveHeap(
               page,
               pool,
               static_cast<uint32_t>(totalBytes),
               chunkIndex,
               heapOffset);
    if (!fits) {
      atomicMax(
          &page->maxRejectedBytes, static_cast<unsigned long long>(totalBytes));
    }
  }
  Reservation result{0, 0, nullptr};
  if (fits) {
    result.firstRow = static_cast<int32_t>(atomicAdd(
        &page->rowCounter, static_cast<unsigned long long>(groupSize)));
    result.numRows = max(0, min(groupSize, page->capacity - result.firstRow));
    if (totalBytes > 0) {
      result.chunk = volatileLoad(&page->chunks[chunkIndex]);
    }
  }
  for (int32_t stream = 0; stream < numStreams; ++stream) {
    streamBytes[stream] += heapOffset;
  }
  if (hasEntry) {
    auto* entry =
        reinterpret_cast<uint32_t*>(
            reinterpret_cast<char*>(page) + page->segmentTableOffset) +
        segment * page->segmentStride;
    entry[kSegmentFirstRow] = result.firstRow;
    entry[kSegmentNumRows] = result.numRows;
    entry[kSegmentChunk] = chunkIndex;
    for (int32_t stream = 0; stream < numStreams; ++stream) {
      entry[kSegmentStreams + stream] = streamBytes[stream];
    }
  }
  if (result.numRows < groupSize) {
    atomicAdd(
        &page->numNoSpace,
        static_cast<unsigned long long>(groupSize - result.numRows));
  }
  return result;
}

__global__ void __launch_bounds__(kPageBlockSize)
    writePagesKernel(PageWriteParams params) {
  __shared__ unsigned long long keys[kPageBlockSize];
  __shared__ uint64_t scratch[kPageBlockSize];
  __shared__ int32_t intScratch[kPageBlockSize];
  __shared__ uint64_t exclusive[kPageBlockSize];
  // Values that the first thread of a group passes to the others, at the
  // index of the first thread.
  __shared__ uint32_t groupValue[kPageBlockSize];
  __shared__ Reservation groupReservation[kPageBlockSize];

  const auto lane = threadIdx.x;
  const auto blockBase = blockIdx.x * kPageBlockSize;
  {
    const int32_t row = blockBase + lane;
    int32_t destination = kInactive;
    if (row < params.numRows) {
      const int32_t candidate = params.destinations[row];
      if (candidate >= 0 &&
          (!params.isRetry || params.rowState[row] == kPageRowNoSpace)) {
        destination = candidate;
      }
    }
    keys[lane] = (static_cast<unsigned long long>(destination) << 32) | lane;
  }
  __syncthreads();
  // Rows of one destination become consecutive threads, in row order.
  blockSort(keys);
  const auto key = keys[lane];
  const auto destination = static_cast<int32_t>(key >> 32);
  const int32_t row = blockBase + static_cast<int32_t>(key & 0xffffffff);
  const bool active = destination != kInactive;
  const bool isFirst =
      lane == 0 || static_cast<int32_t>(keys[lane - 1] >> 32) != destination;
  const bool isLast = lane == kPageBlockSize - 1 ||
      static_cast<int32_t>(keys[lane + 1] >> 32) != destination;
  const int32_t leader = blockInclusiveMax(isFirst ? lane : 0, intScratch);
  const int32_t rank = lane - leader;
  const bool isLeader = active && isFirst;
  if (isLast) {
    groupValue[leader] = rank + 1;
  }
  __syncthreads();
  const int32_t groupSize = groupValue[leader];

  const auto& root = params.nodes[0];
  uint32_t starts[kMaxPageStreams];
  for (int32_t stream = 0; stream < params.numStreams; ++stream) {
    starts[stream] = 0;
  }
  if (active) {
    CountVisitor counter{starts};
    for (int32_t column = 0; column < root.numChildren; ++column) {
      walkValue(
          params.nodes,
          root.firstChild + column,
          &params.columns[column],
          row,
          counter);
    }
  }

  // Per stream: the start of each row in its group and the group's total.
  uint32_t groupBytes[kMaxPageStreams];
  for (int32_t stream = 0; stream < params.numStreams; ++stream) {
    uint64_t total;
    const uint64_t count = starts[stream];
    const uint64_t prefix = blockExclusiveSum(count, scratch, total);
    exclusive[lane] = prefix;
    __syncthreads();
    // Not used if the group is too large.
    starts[stream] = static_cast<uint32_t>(prefix - exclusive[leader]);
    if (isLast && active) {
      groupValue[leader] = saturate(prefix + count - exclusive[leader]);
    }
    __syncthreads();
    groupBytes[stream] = groupValue[lane];
    __syncthreads();
  }

  if (isLeader) {
    groupReservation[lane] = reserve(
        params.pages[destination],
        params.pool,
        params.numStreams,
        groupSize,
        groupBytes);
  }
  __syncthreads();
  for (int32_t stream = 0; stream < params.numStreams; ++stream) {
    if (isLeader) {
      groupValue[lane] = groupBytes[stream];
    }
    __syncthreads();
    starts[stream] += groupValue[leader];
    __syncthreads();
  }

  if (!active) {
    return;
  }
  const auto reservation = groupReservation[leader];
  if (rank >= reservation.numRows) {
    params.rowState[row] = kPageRowNoSpace;
    return;
  }
  params.rowState[row] = kPageRowDone;
  auto* page = params.pages[destination];
  unsigned long long sawNulls[kMaxPageNodes / 64] = {};
  WriteVisitor writer{
      reinterpret_cast<char*>(page),
      reservation.firstRow + rank,
      reservation.chunk,
      starts,
      sawNulls};
  for (int32_t column = 0; column < root.numChildren; ++column) {
    walkValue(
        params.nodes,
        root.firstChild + column,
        &params.columns[column],
        row,
        writer);
  }
  for (int32_t word = 0; word < kMaxPageNodes / 64; ++word) {
    if (sawNulls[word] != 0) {
      atomicOr(&page->nullNodes[word], sawNulls[word]);
    }
  }
}

// Returns the sum of the first 'count' of 'values'. All threads must call
// this.
__device__ uint32_t
blockSum(const uint32_t* values, int32_t count, uint32_t* scratch) {
  uint32_t sum = 0;
  for (auto i = threadIdx.x; i < count; i += kPageBlockSize) {
    sum += values[i];
  }
  uint32_t total;
  blockExclusiveSum(sum, scratch, total);
  return total;
}

__global__ void __launch_bounds__(kPageBlockSize)
    countElementsKernel(PageReadParams params) {
  __shared__ uint32_t scratch[kPageBlockSize];
  const auto& segment = params.segments[blockIdx.x];
  int32_t* counts = params.counts + blockIdx.x * params.numNodes;
  // Parents come before their children.
  for (int32_t nodeIndex = 1; nodeIndex < params.numNodes; ++nodeIndex) {
    const auto& node = params.nodes[nodeIndex];
    if (node.kind == WaveTypeKind::ROW) {
      if (node.isHeap && threadIdx.x == 0) {
        for (int32_t field = 0; field < node.numChildren; ++field) {
          counts[node.firstChild + field] = counts[nodeIndex];
        }
      }
      __syncthreads();
      continue;
    }
    if (!isArrayOrMap(node.kind)) {
      continue;
    }
    const uint32_t* sizes;
    int32_t numSizes;
    if (node.isHeap) {
      sizes = reinterpret_cast<const uint32_t*>(
          segment.chunk + segment.streamStarts[node.valuesStream]);
      numSizes = counts[nodeIndex];
    } else {
      sizes =
          reinterpret_cast<const uint32_t*>(segment.page + node.valuesSection) +
          segment.firstRow;
      numSizes = segment.numRows;
    }
    const uint32_t total = blockSum(sizes, numSizes, scratch);
    if (threadIdx.x == 0) {
      for (int32_t child = 0; child < node.numChildren; ++child) {
        counts[node.firstChild + child] = static_cast<int32_t>(total);
      }
    }
    __syncthreads();
  }
}

// Writes the top-level node 'nodeIndex' of the rows of 'segment'.
__device__ void readTopLevel(
    const PageReadParams& params,
    const PageReadSegment& segment,
    int32_t nodeIndex,
    Operand* elements,
    uint32_t* scratch) {
  const auto& node = params.nodes[nodeIndex];
  const auto& output = params.outputs[nodeIndex];
  const auto lane = threadIdx.x;
  const int32_t pageRow = segment.firstRow + lane;
  const bool inSegment = lane < segment.numRows;
  const bool selected =
      inSegment && pageRow >= segment.beginRow && pageRow < segment.endRow;
  const int32_t outputRow = segment.outputBase + pageRow;
  if (selected && output.nulls != nullptr) {
    output.nulls[outputRow] =
        static_cast<uint8_t>(segment.page[node.nullsSection + pageRow]);
  }
  if (node.kind == WaveTypeKind::ROW) {
    return;
  }
  const char* value = segment.page + node.valuesSection + node.width * pageRow;
  if (isString(node.kind) || isArrayOrMap(node.kind)) {
    const uint32_t length =
        inSegment ? *reinterpret_cast<const uint32_t*>(value) : 0;
    uint32_t total;
    const uint32_t start = blockExclusiveSum(length, scratch, total);
    if (!selected) {
      return;
    }
    if (isString(node.kind)) {
      reinterpret_cast<StringView*>(output.values)[outputRow].init(
          segment.chunk + segment.streamStarts[node.bytesStream] + start,
          length);
    } else {
      reinterpret_cast<int32_t*>(output.values)[outputRow] =
          static_cast<int32_t>(start);
      output.sizes[outputRow] = static_cast<int32_t>(length);
      output.overrides[outputRow] = &elements[node.firstChild];
    }
    return;
  }
  if (selected) {
    copyValue(
        reinterpret_cast<char*>(output.values) + node.width * outputRow,
        value,
        node.width);
  }
}

// Writes the string views or offsets of the elements of heap node
// 'nodeIndex' in 'segment'.
__device__ void readHeap(
    const PageReadParams& params,
    const PageReadSegment& segment,
    int32_t nodeIndex,
    int32_t count,
    Operand* elements,
    uint32_t* scratch) {
  const auto& node = params.nodes[nodeIndex];
  if (!isString(node.kind) && !isArrayOrMap(node.kind)) {
    return;
  }
  const auto* lengths = reinterpret_cast<const uint32_t*>(
      segment.chunk + segment.streamStarts[node.valuesStream]);
  uint32_t carry = 0;
  for (int32_t base = 0; base < count; base += kPageBlockSize) {
    const auto index = base + threadIdx.x;
    const uint32_t length = index < count ? lengths[index] : 0;
    uint32_t total;
    const uint32_t start = carry + blockExclusiveSum(length, scratch, total);
    carry += total;
    if (index >= count) {
      continue;
    }
    if (isString(node.kind)) {
      reinterpret_cast<StringView*>(elements[nodeIndex].base)[index].init(
          segment.chunk + segment.streamStarts[node.bytesStream] + start,
          length);
    } else {
      reinterpret_cast<int32_t*>(elements[nodeIndex].base)[index] =
          static_cast<int32_t>(start);
    }
  }
}

__global__ void __launch_bounds__(kPageBlockSize)
    readSegmentsKernel(PageReadParams params) {
  __shared__ uint32_t scratch[kPageBlockSize];
  const auto& segment = params.segments[blockIdx.x];
  const int32_t* counts = params.counts + blockIdx.x * params.numNodes;
  Operand* elements = params.elements + blockIdx.x * params.numNodes;
  for (int32_t nodeIndex = 1; nodeIndex < params.numNodes; ++nodeIndex) {
    if (params.nodes[nodeIndex].isHeap) {
      readHeap(
          params, segment, nodeIndex, counts[nodeIndex], elements, scratch);
    } else {
      readTopLevel(params, segment, nodeIndex, elements, scratch);
    }
  }
}

} // namespace

void launchPageWrite(const PageWriteParams& params, Stream& stream) {
  if (params.numRows == 0) {
    return;
  }
  const int32_t numBlocks =
      (params.numRows + kPageBlockSize - 1) / kPageBlockSize;
  writePagesKernel<<<numBlocks, kPageBlockSize, 0, stream.stream()->stream>>>(
      params);
  CUDA_CHECK(cudaGetLastError());
}

void launchPageCount(const PageReadParams& params, Stream& stream) {
  if (params.numSegments == 0) {
    return;
  }
  countElementsKernel<<<
      params.numSegments,
      kPageBlockSize,
      0,
      stream.stream()->stream>>>(params);
  CUDA_CHECK(cudaGetLastError());
}

void launchPageRead(const PageReadParams& params, Stream& stream) {
  if (params.numSegments == 0) {
    return;
  }
  readSegmentsKernel<<<
      params.numSegments,
      kPageBlockSize,
      0,
      stream.stream()->stream>>>(params);
  CUDA_CHECK(cudaGetLastError());
}

} // namespace facebook::velox::wave
