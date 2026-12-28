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

#include "velox/experimental/wave/serial/PageReader.h"

#include <cstring>

#include "velox/common/base/BitUtil.h"
#include "velox/experimental/wave/common/StringView.h"
#include "velox/experimental/wave/serial/PageKernels.h"

namespace facebook::velox::wave {

namespace {

bool isString(const PageNode& node) {
  return node.kind == WaveTypeKind::VARCHAR ||
      node.kind == WaveTypeKind::VARBINARY;
}

bool isArrayOrMap(const PageNode& node) {
  return node.kind == WaveTypeKind::ARRAY || node.kind == WaveTypeKind::MAP;
}

// Bytes of the string views or offsets the reader makes for 'count' elements
// of 'node'.
int64_t auxiliaryBytes(const PageNode& node, int32_t count) {
  if (isString(node)) {
    return bits::roundUp(
        static_cast<int64_t>(sizeof(StringView)) * count, kPageStreamAlignment);
  }
  if (isArrayOrMap(node)) {
    return bits::roundUp(
        static_cast<int64_t>(sizeof(int32_t)) * count, kPageStreamAlignment);
  }
  return 0;
}

// State of one next() shared by the helpers that set up its outputs.
struct ReadState {
  const PageLayout& layout;
  GpuArena& arena;
  int32_t numRows;
  // True for nodes with a null in any page read.
  std::vector<bool> nullable;
  PageReadOutput* outputs;
  // Buffers that strings and elements of the batch reference.
  std::vector<WaveBufferPtr> pageBuffers;
};

std::unique_ptr<WaveVector> makeOutput(int32_t nodeIndex, ReadState& state) {
  VELOX_CHECK_LT(nodeIndex, state.nullable.size());
  const auto& node = state.layout.nodes()[nodeIndex];
  auto vector = std::make_unique<WaveVector>(
      state.layout.nodeType(nodeIndex), state.arena);
  vector->resize(state.numRows, state.nullable[nodeIndex]);
  auto& output = state.outputs[nodeIndex];
  output.nulls = vector->nulls();
  if (node.kind == WaveTypeKind::ROW) {
    std::vector<std::unique_ptr<WaveVector>> fields;
    fields.reserve(node.numChildren);
    for (int32_t field = 0; field < node.numChildren; ++field) {
      fields.push_back(makeOutput(node.firstChild + field, state));
    }
    vector->setChildren(std::move(fields));
    return vector;
  }
  output.values = vector->values<char>();
  if (isArrayOrMap(node)) {
    vector->ensureOverrides();
    Operand operand{};
    vector->toOperand(&operand);
    output.sizes = operand.sizes;
    output.overrides = operand.childOverride;
  }
  if (isString(node) || isArrayOrMap(node)) {
    for (const auto& buffer : state.pageBuffers) {
      vector->addStringBuffer(buffer);
    }
  }
  return vector;
}

} // namespace

PageReader::PageReader(RowTypePtr type, GpuArena& arena)
    : type_(std::move(type)), arena_(arena) {}

void PageReader::addPage(SerializedPagePtr page) {
  VELOX_CHECK_EQ(page->header().magic, kPageMagic);
  VELOX_CHECK_EQ(page->header().version, kPageVersion);
  pages_.push_back({std::move(page), 0});
}

int64_t PageReader::numRowsLeft() const {
  int64_t numRows = 0;
  for (const auto& pending : pages_) {
    numRows += pending.page->numRows() - pending.nextRow;
  }
  return numRows;
}

std::vector<PageReader::Range> PageReader::takeRanges(int32_t maxRows) {
  std::vector<Range> ranges;
  int32_t numRows = 0;
  while (!pages_.empty() && numRows < maxRows) {
    auto& pending = pages_.front();
    const int32_t numTaken =
        std::min(pending.page->numRows() - pending.nextRow, maxRows - numRows);
    if (numTaken > 0) {
      ranges.push_back(
          {pending.page,
           pending.nextRow,
           pending.nextRow + numTaken,
           numRows - pending.nextRow});
      numRows += numTaken;
      pending.nextRow += numTaken;
    }
    if (pending.nextRow == pending.page->numRows()) {
      pages_.pop_front();
    }
  }
  return ranges;
}

const PageLayout& PageReader::layoutFor(const std::vector<Range>& ranges) {
  const auto& first = ranges[0].page->header();
  if (!layout_ || layout_->capacity() != first.capacity ||
      layout_->maxSegments() != first.maxSegments) {
    layout_ =
        std::make_unique<PageLayout>(type_, first.capacity, first.maxSegments);
  }
  for (const auto& range : ranges) {
    const auto& header = range.page->header();
    VELOX_CHECK_EQ(
        header.typeFingerprint,
        layout_->fingerprint(),
        "Page of another row type");
    VELOX_CHECK_EQ(header.capacity, layout_->capacity());
    VELOX_CHECK_EQ(header.maxSegments, layout_->maxSegments());
  }
  return *layout_;
}

std::unique_ptr<WaveVector> PageReader::next(int32_t maxRows, Stream& stream) {
  VELOX_CHECK_GT(maxRows, 0);
  const auto ranges = takeRanges(maxRows);
  if (ranges.empty()) {
    return nullptr;
  }
  const auto& layout = layoutFor(ranges);
  const auto& nodes = layout.nodes();
  const auto numNodes = static_cast<int32_t>(nodes.size());
  const int32_t numRows = ranges.back().outputBase + ranges.back().endRow;

  std::vector<PageReadSegment> segments;
  std::vector<int32_t> segmentRanges;
  for (int32_t i = 0; i < ranges.size(); ++i) {
    const auto& range = ranges[i];
    const auto& page = *range.page;
    for (int32_t index = 0; index < page.numSegments(); ++index) {
      const auto* entry = page.segment(index);
      const auto firstRow = static_cast<int32_t>(entry[kSegmentFirstRow]);
      const auto segmentRows = static_cast<int32_t>(entry[kSegmentNumRows]);
      if (segmentRows == 0 || firstRow + segmentRows <= range.beginRow ||
          firstRow >= range.endRow) {
        continue;
      }
      VELOX_CHECK_LE(segmentRows, kPageBlockSize);
      PageReadSegment segment{};
      segment.page = page.fixed->as<char>();
      segment.chunk = page.chunks.empty()
          ? nullptr
          : page.chunks.at(entry[kSegmentChunk])->as<char>();
      segment.streamStarts = entry + kSegmentStreams;
      segment.firstRow = firstRow;
      segment.numRows = segmentRows;
      segment.beginRow = range.beginRow;
      segment.endRow = range.endRow;
      segment.outputBase = range.outputBase;
      segments.push_back(segment);
      segmentRanges.push_back(i);
    }
  }
  VELOX_CHECK_EQ(segmentRanges.size(), segments.size());
  const auto numSegments = static_cast<int32_t>(segments.size());
  auto segmentBuffer = arena_.allocate<PageReadSegment>(numSegments);
  memcpy(
      segmentBuffer->as<PageReadSegment>(),
      segments.data(),
      numSegments * sizeof(PageReadSegment));
  auto countBuffer = arena_.allocate<int32_t>(numSegments * numNodes);
  auto* counts = countBuffer->as<int32_t>();

  PageReadParams params{};
  params.nodes = layout.deviceNodes(arena_);
  params.numNodes = numNodes;
  params.numStreams = layout.numStreams();
  params.segments = segmentBuffer->as<PageReadSegment>();
  params.numSegments = numSegments;
  params.counts = counts;
  launchPageCount(params, stream);
  stream.wait();

  // Element operands of the heap nodes of each segment, over the streams in
  // the chunk of the segment.
  auto elementBuffer = arena_.allocate<Operand>(numSegments * numNodes);
  auto* elements = elementBuffer->as<Operand>();
  memset(elements, 0, sizeof(Operand) * numSegments * numNodes);
  int64_t numAuxiliaryBytes = 0;
  for (int32_t i = 0; i < numSegments * numNodes; ++i) {
    const auto& node = nodes[i % numNodes];
    if (node.isHeap) {
      numAuxiliaryBytes += auxiliaryBytes(node, counts[i]);
    }
  }
  auto auxiliaryBuffer =
      arena_.allocateBytes(std::max<int64_t>(numAuxiliaryBytes, 1));
  auto* auxiliary = auxiliaryBuffer->as<char>();
  for (int32_t i = 0; i < numSegments; ++i) {
    const auto& segment = segments[i];
    const auto& page = *ranges[segmentRanges[i]].page;
    Operand* segmentElements = elements + i * numNodes;
    for (int32_t nodeIndex = 1; nodeIndex < numNodes; ++nodeIndex) {
      const auto& node = nodes[nodeIndex];
      if (!node.isHeap) {
        continue;
      }
      const int32_t count = counts[i * numNodes + nodeIndex];
      auto& op = segmentElements[nodeIndex];
      const auto* starts = segment.streamStarts;
      op.indexMask = ~0;
      op.size = count;
      if (page.hasNulls(nodeIndex)) {
        op.nulls = reinterpret_cast<uint8_t*>(
            const_cast<char*>(segment.chunk) + starts[node.nullsStream]);
      }
      if (node.numChildren > 0) {
        op.children = segmentElements + node.firstChild;
      }
      if (isString(node) || isArrayOrMap(node)) {
        op.base = auxiliary;
        auxiliary += auxiliaryBytes(node, count);
        if (isArrayOrMap(node)) {
          op.sizes = reinterpret_cast<int32_t*>(
              const_cast<char*>(segment.chunk) + starts[node.valuesStream]);
        }
      } else if (node.valuesStream >= 0) {
        op.base = const_cast<char*>(segment.chunk) + starts[node.valuesStream];
      }
    }
  }

  auto outputBuffer = arena_.allocate<PageReadOutput>(numNodes);
  memset(outputBuffer->as<char>(), 0, sizeof(PageReadOutput) * numNodes);
  ReadState state{
      layout,
      arena_,
      numRows,
      std::vector<bool>(numNodes, false),
      outputBuffer->as<PageReadOutput>(),
      {elementBuffer, auxiliaryBuffer}};
  for (const auto& range : ranges) {
    for (int32_t nodeIndex = 1; nodeIndex < numNodes; ++nodeIndex) {
      if (range.page->hasNulls(nodeIndex)) {
        state.nullable[nodeIndex] = true;
      }
    }
    state.pageBuffers.push_back(range.page->fixed);
    for (const auto& chunk : range.page->chunks) {
      state.pageBuffers.push_back(chunk);
    }
  }
  std::vector<std::unique_ptr<WaveVector>> columns;
  columns.reserve(nodes[0].numChildren);
  for (int32_t column = 0; column < nodes[0].numChildren; ++column) {
    columns.push_back(makeOutput(nodes[0].firstChild + column, state));
  }

  params.outputs = outputBuffer->as<PageReadOutput>();
  params.elements = elements;
  launchPageRead(params, stream);
  stream.wait();
  return std::make_unique<WaveVector>(type_, arena_, std::move(columns));
}

} // namespace facebook::velox::wave
