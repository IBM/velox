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

#include "velox/experimental/wave/serial/PageLayout.h"

#include <cstring>

#include "velox/common/base/BitUtil.h"
#include "velox/common/base/Exceptions.h"

namespace facebook::velox::wave {

namespace {

// Bytes of the value of a node in its values section or stream.
uint8_t valueWidth(const Type& type) {
  switch (type.kind()) { // NOLINT(clang-diagnostic-switch-enum)
    case TypeKind::ROW:
      return 0;
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY:
    case TypeKind::ARRAY:
    case TypeKind::MAP:
      return sizeof(uint32_t);
    case TypeKind::BOOLEAN:
      return 1;
    case TypeKind::TINYINT:
    case TypeKind::SMALLINT:
    case TypeKind::INTEGER:
    case TypeKind::BIGINT:
    case TypeKind::REAL:
    case TypeKind::DOUBLE:
    case TypeKind::TIMESTAMP:
    case TypeKind::HUGEINT:
      return static_cast<uint8_t>(type.cppSizeInBytes());
    default:
      VELOX_NYI(
          "Serializing Wave rows of this type is not supported: {}",
          type.toString());
  }
}

bool isString(const PageNode& node) {
  return node.kind == WaveTypeKind::VARCHAR ||
      node.kind == WaveTypeKind::VARBINARY;
}

// Frames of the walk of a value of 'node', see kMaxPageWalkFrames: its own
// frame, the frames of the siblings of the child being walked and the frames
// of that child.
int32_t walkFrames(const std::vector<PageNode>& nodes, int32_t nodeIndex) {
  const auto& node = nodes[nodeIndex];
  int32_t childFrames = 0;
  for (int32_t child = 0; child < node.numChildren; ++child) {
    childFrames =
        std::max(childFrames, walkFrames(nodes, node.firstChild + child));
  }
  return 1 + (node.numChildren > 0 ? node.numChildren - 1 + childFrames : 0);
}

int32_t alignSection(int64_t bytes) {
  return static_cast<int32_t>(bits::roundUp(bytes, kPageSectionAlignment));
}

} // namespace

PageLayout::PageLayout(RowTypePtr type, int32_t capacity, int32_t maxSegments)
    : type_(std::move(type)), capacity_(capacity), maxSegments_(maxSegments) {
  VELOX_CHECK_GT(capacity_, 0);
  VELOX_CHECK_GT(maxSegments_, 0);
  addNodes();
  assignStreams();
  assignSections();
  fingerprint_ = std::hash<std::string>()(type_->toString());
}

void PageLayout::addNodes() {
  // Breadth first, so that the children of a node are consecutive.
  nodeTypes_.push_back(type_);
  nodes_.push_back(PageNode{});
  nodes_[0].kind = WaveTypeKind::ROW;
  for (size_t i = 0; i < nodes_.size(); ++i) {
    const auto type = nodeTypes_[i];
    const bool childIsHeap =
        nodes_[i].isHeap || type->isArray() || type->isMap();
    nodes_[i].firstChild = static_cast<int32_t>(nodes_.size());
    nodes_[i].numChildren = static_cast<int32_t>(type->size());
    for (uint32_t child = 0; child < type->size(); ++child) {
      const auto& childType = type->childAt(child);
      PageNode node{};
      node.kind = static_cast<WaveTypeKind>(childType->kind());
      node.width = valueWidth(*childType);
      node.isHeap = childIsHeap;
      nodes_.push_back(node);
      nodeTypes_.push_back(childType);
    }
    VELOX_USER_CHECK_LE(
        nodes_.size(),
        kMaxPageNodes,
        "Too many columns and nested types for a Wave page: {}",
        type_->toString());
  }
  for (int32_t column = 0; column < nodes_[0].numChildren; ++column) {
    VELOX_USER_CHECK_LE(
        walkFrames(nodes_, nodes_[0].firstChild + column),
        kMaxPageWalkFrames,
        "Too deeply nested type for a Wave page: {}",
        type_->toString());
  }
}

void PageLayout::assignStreams() {
  for (size_t i = 1; i < nodes_.size(); ++i) {
    auto& node = nodes_[i];
    node.valuesStream = -1;
    node.nullsStream = -1;
    node.bytesStream = -1;
    if (node.isHeap) {
      if (node.width > 0) {
        node.valuesStream = static_cast<int16_t>(numStreams_++);
      }
      node.nullsStream = static_cast<int16_t>(numStreams_++);
    }
    if (isString(node)) {
      node.bytesStream = static_cast<int16_t>(numStreams_++);
    }
  }
  VELOX_USER_CHECK_LE(
      numStreams_,
      kMaxPageStreams,
      "Too many variable length columns for a Wave page: {}",
      type_->toString());
}

void PageLayout::assignSections() {
  int64_t offset = alignSection(sizeof(PageHeader));
  nodes_[0].valuesSection = -1;
  nodes_[0].nullsSection = -1;
  for (size_t i = 1; i < nodes_.size(); ++i) {
    auto& node = nodes_[i];
    node.valuesSection = -1;
    node.nullsSection = -1;
    if (node.isHeap) {
      continue;
    }
    if (node.width > 0) {
      node.valuesSection = static_cast<int32_t>(offset);
      offset += alignSection(static_cast<int64_t>(node.width) * capacity_);
    }
    node.nullsSection = static_cast<int32_t>(offset);
    offset += alignSection(capacity_);
  }
  segmentTableOffset_ = static_cast<int32_t>(offset);
  offset += alignSection(
      static_cast<int64_t>(maxSegments_) * segmentStride() *
      static_cast<int64_t>(sizeof(uint32_t)));
  VELOX_CHECK_LE(offset, std::numeric_limits<int32_t>::max());
  fixedBytes_ = offset;
}

const PageNode* PageLayout::deviceNodes(GpuArena& arena) const {
  if (!deviceNodes_) {
    deviceNodes_ = arena.allocate<PageNode>(nodes_.size());
    memcpy(
        deviceNodes_->as<PageNode>(),
        nodes_.data(),
        nodes_.size() * sizeof(PageNode));
  }
  return deviceNodes_->as<PageNode>();
}

void PageLayout::initHeader(PageHeader& header) const {
  memset(&header, 0, sizeof(PageHeader));
  header.magic = kPageMagic;
  header.version = kPageVersion;
  header.typeFingerprint = fingerprint_;
  header.capacity = capacity_;
  header.maxSegments = maxSegments_;
  header.numStreams = numStreams_;
  header.segmentStride = segmentStride();
  header.segmentTableOffset = segmentTableOffset_;
}

void PageLayout::checkPage(const SerializedPage& page) const {
  VELOX_CHECK_GE(
      page.fixed->size(), sizeof(PageHeader), "Wave page without a header");
  const auto& header = page.header();
  VELOX_CHECK_EQ(header.magic, kPageMagic, "Not a Wave page");
  VELOX_CHECK_EQ(header.version, kPageVersion, "Wave page version");
  VELOX_CHECK_EQ(
      header.typeFingerprint, fingerprint_, "Page of another row type");
  VELOX_CHECK_EQ(header.capacity, capacity_, "Wave page capacity");
  VELOX_CHECK_EQ(header.maxSegments, maxSegments_, "Wave page segment count");
  VELOX_CHECK_EQ(header.numStreams, numStreams_, "Wave page stream count");
  VELOX_CHECK_EQ(
      header.segmentStride, segmentStride(), "Wave page segment stride");
  VELOX_CHECK_EQ(
      header.segmentTableOffset,
      segmentTableOffset_,
      "Wave page segment table offset");
  VELOX_CHECK_GE(
      static_cast<int64_t>(page.fixed->size()),
      fixedBytes_,
      "Fixed part of a Wave page too small");
  for (int32_t index = 0; index < page.numSegments(); ++index) {
    const auto* entry = page.segment(index);
    const int64_t numRows = entry[kSegmentNumRows];
    if (numRows == 0) {
      continue;
    }
    VELOX_CHECK_LE(numRows, kPageBlockSize);
    VELOX_CHECK_LE(
        entry[kSegmentFirstRow] + numRows,
        capacity_,
        "Rows of a segment outside of the Wave page");
    if (numStreams_ == 0) {
      continue;
    }
    VELOX_CHECK_LT(
        entry[kSegmentChunk],
        page.chunks.size(),
        "Segment in a missing chunk of a Wave page");
    const auto chunkBytes = page.chunks[entry[kSegmentChunk]]->size();
    for (int32_t stream = 0; stream < numStreams_; ++stream) {
      VELOX_CHECK_LE(
          entry[kSegmentStreams + stream],
          chunkBytes,
          "Stream outside of the chunk of a Wave page");
    }
  }
}

int32_t SerializedPage::numRows() const {
  return static_cast<int32_t>(std::min<unsigned long long>(
      header().rowCounter, static_cast<unsigned long long>(header().capacity)));
}

uint32_t SerializedPage::chunkFill(int32_t index) const {
  const auto& pageHeader = header();
  const auto current =
      static_cast<int32_t>(pageHeader.heapWord >> kHeapChunkShift);
  if (index < current) {
    return pageHeader.chunkFill[index];
  }
  if (index > current) {
    return 0;
  }
  // An append that did not fit may have reserved past the capacity.
  return static_cast<uint32_t>(std::min<unsigned long long>(
      pageHeader.heapWord & kHeapFillMask, pageHeader.chunkCapacity[index]));
}

int64_t SerializedPage::numBytes(const PageLayout& layout) const {
  int64_t bytes = layout.fixedBytes() * numRows() / layout.capacity();
  for (int32_t i = 0; i < chunks.size(); ++i) {
    bytes += chunkFill(i);
  }
  return bytes;
}

int32_t SerializedPage::numSegments() const {
  return static_cast<int32_t>(std::min<unsigned long long>(
      header().segmentCounter,
      static_cast<unsigned long long>(header().maxSegments)));
}

const uint32_t* SerializedPage::segment(int32_t index) const {
  return reinterpret_cast<const uint32_t*>(
             fixed->as<char>() + header().segmentTableOffset) +
      static_cast<int64_t>(index) * header().segmentStride;
}

} // namespace facebook::velox::wave
