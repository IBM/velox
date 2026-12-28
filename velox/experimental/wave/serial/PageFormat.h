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

#include <stdint.h>

#include "velox/experimental/wave/vector/Operand.h"

/// Format of serialized Wave rows, shared by host and device code. A page
/// holds rows of one destination of a shuffle or spill. It has a fixed part
/// with a header, one section per top-level column sized for 'capacity' rows
/// and a segment table, plus heap chunks with the variable length data.
///
/// Columns are a tree of nodes. Node 0 is the row type of the page. Nodes
/// reached from it through ROW types only are top-level: their values are in
/// the fixed part at the row's position. Nodes below an ARRAY or MAP are heap
/// nodes: their data is in heap streams. The children of a node are
/// consecutive nodes.
///
/// Values are lengths, not offsets: a string has its length in its values and
/// its bytes in a bytes stream; an array or map has its size in its values and
/// its elements in the streams of its children. Each append of rows to a page
/// is a segment: its rows are consecutive in the page and the data of each
/// heap stream for these rows is contiguous in one chunk, in row order, at the
/// start the segment table records. A reader rebuilds offsets with prefix sums
/// over each segment.
namespace facebook::velox::wave {

inline constexpr uint32_t kPageMagic = 0x50564157;
inline constexpr uint32_t kPageVersion = 1;

/// Alignment of the sections of the fixed part.
inline constexpr int32_t kPageSectionAlignment = 64;

/// Alignment of the data of each heap stream of a segment. Element values are
/// read in place, so this is at least the widest value.
inline constexpr int32_t kPageStreamAlignment = 16;

inline constexpr int32_t kMaxPageChunks = 64;
inline constexpr int32_t kMaxPageNodes = 256;
inline constexpr int32_t kMaxPageStreams = 128;

/// Frames of the stack that walks the values of a column when appending.
inline constexpr int32_t kMaxPageWalkFrames = 64;

/// Number of rows a thread block appends. A segment has at most this many
/// rows.
inline constexpr int32_t kPageBlockSize = 256;

/// Words of a segment table entry before the stream starts.
inline constexpr int32_t kSegmentFirstRow = 0;
inline constexpr int32_t kSegmentNumRows = 1;
inline constexpr int32_t kSegmentChunk = 2;
inline constexpr int32_t kSegmentStreams = 3;

/// Row state of the input of an append, see PageWriteParams::rowState.
inline constexpr uint8_t kPageRowDone = 1;
inline constexpr uint8_t kPageRowNoSpace = 2;

/// A column or nested type of a page.
struct PageNode {
  WaveTypeKind kind;
  // Bytes of a fixed width value, 4 for the length of a string or the size of
  // an array or map, 0 for a ROW.
  uint8_t width;
  // True if the node is below an ARRAY or MAP.
  bool isHeap;
  int32_t firstChild;
  int32_t numChildren;
  // Top-level nodes: byte offsets of the values and null flags in the fixed
  // part, -1 if none.
  int32_t valuesSection;
  int32_t nullsSection;
  // Heap streams: values (fixed width values, string lengths, array sizes),
  // null flags and string bytes. -1 if none. A top-level string has a bytes
  // stream.
  int16_t valuesStream;
  int16_t nullsStream;
  int16_t bytesStream;
  int16_t pad;
};

/// Header at the start of the fixed part of a page. The counters are updated
/// with atomics by the thread blocks that append.
struct PageHeader {
  uint32_t magic;
  uint32_t version;
  // Hash of the row type.
  uint64_t typeFingerprint;
  // Rows the fixed sections have space for.
  int32_t capacity;
  int32_t maxSegments;
  int32_t numStreams;
  // 32 bit words of a segment table entry: kSegmentStreams + numStreams.
  int32_t segmentStride;
  // Byte offset of the segment table in the fixed part.
  int32_t segmentTableOffset;
  int32_t pad;
  // Rows reserved. Can exceed 'capacity' when appends did not fit. The page
  // has min(rowCounter, capacity) rows, all written.
  unsigned long long rowCounter;
  // Segment table entries reserved. Entries with 0 rows are unused.
  unsigned long long segmentCounter;
  // Index of the current heap chunk in the high 16 bits, its fill in the low
  // 48 bits.
  unsigned long long heapWord;
  // Largest heap reservation of an append that did not fit in a chunk.
  unsigned long long maxRejectedBytes;
  // Rows of appends that did not fit. Retried on another page.
  unsigned long long numNoSpace;
  // Bit per node set if a row or element of the node was written as null.
  unsigned long long nullNodes[kMaxPageNodes / 64];
  // Per chunk: 0 if unassigned, 1 while an appender gets the chunk, 2 when
  // assigned, 3 if no chunk was available.
  int32_t chunkClaim[kMaxPageChunks];
  uint32_t chunkCapacity[kMaxPageChunks];
  // Fill of each chunk before the current one, set when the next is started.
  uint32_t chunkFill[kMaxPageChunks];
  char* chunks[kMaxPageChunks];
};

/// Largest size of a heap chunk. The offsets in a chunk are 32 bits.
inline constexpr unsigned long long kMaxPageChunkBytes = 0xffffffffULL;

inline constexpr int32_t kHeapChunkShift = 48;
inline constexpr unsigned long long kHeapFillMask =
    (1ULL << kHeapChunkShift) - 1;

/// Heap chunks for appends to take when the current chunk of a page is full.
/// Filled by the host between launches.
struct PageChunkPool {
  char** chunks;
  int32_t numChunks;
  uint32_t chunkBytes;
  // Index of the next chunk to take.
  unsigned long long next;
};

/// Parameters of a launch that appends rows of a batch to pages.
struct PageWriteParams {
  const PageNode* nodes;
  int32_t numNodes;
  int32_t numStreams;
  // Operand of each child of node 0.
  const Operand* columns;
  // Destination of each row, < 0 for rows not appended.
  const int32_t* destinations;
  // Per row kPageRowDone or kPageRowNoSpace after a launch. On a retry only
  // rows with kPageRowNoSpace are appended.
  uint8_t* rowState;
  int32_t numRows;
  int32_t isRetry;
  // Current page of each destination.
  PageHeader** pages;
  PageChunkPool* pool;
};

/// A segment of a page that a read takes rows from.
struct PageReadSegment {
  // Fixed part of the page.
  const char* page;
  // Heap chunk of the segment, nullptr if the page has no heap.
  const char* chunk;
  // Start of each heap stream in 'chunk'.
  const uint32_t* streamStarts;
  // Page row of the segment's first row, and its number of rows.
  int32_t firstRow;
  int32_t numRows;
  // Page rows [beginRow, endRow) of the segment are read.
  int32_t beginRow;
  int32_t endRow;
  // Output row of page row 0. Page row r goes to output row outputBase + r.
  int32_t outputBase;
  int32_t pad;
};

/// Where a read puts a top-level node, see PageReadParams::outputs.
struct PageReadOutput {
  // Values: fixed width values, StringViews, or the offsets of an array or
  // map.
  void* values;
  // Null flags, nullptr if the output has no nulls.
  uint8_t* nulls;
  // Sizes of an array or map.
  int32_t* sizes;
  // Elements of an array or map per row.
  Operand** overrides;
};

/// Parameters of the launches of a read.
struct PageReadParams {
  const PageNode* nodes;
  int32_t numNodes;
  int32_t numStreams;
  const PageReadSegment* segments;
  int32_t numSegments;
  int32_t pad;
  // Number of elements of each heap node in each segment, numNodes per
  // segment. Set by the count launch.
  int32_t* counts;
  // Per top-level node.
  const PageReadOutput* outputs;
  // Operands of the heap nodes, numNodes per segment, indexed by node.
  Operand* elements;
};

} // namespace facebook::velox::wave
