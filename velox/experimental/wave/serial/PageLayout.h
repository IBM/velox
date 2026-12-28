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

#include <vector>

#include "velox/experimental/wave/common/Buffer.h"
#include "velox/experimental/wave/common/GpuArena.h"
#include "velox/experimental/wave/serial/PageFormat.h"
#include "velox/type/Type.h"

namespace facebook::velox::wave {

struct SerializedPage;

/// The nodes, streams and fixed part sections of pages of a row type with a
/// given row capacity. See PageFormat.h.
class PageLayout {
 public:
  PageLayout(RowTypePtr type, int32_t capacity, int32_t maxSegments);

  const RowTypePtr& type() const {
    return type_;
  }

  int32_t capacity() const {
    return capacity_;
  }

  int32_t maxSegments() const {
    return maxSegments_;
  }

  const std::vector<PageNode>& nodes() const {
    return nodes_;
  }

  /// Type of each node.
  const TypePtr& nodeType(int32_t node) const {
    return nodeTypes_[node];
  }

  int32_t numStreams() const {
    return numStreams_;
  }

  int32_t segmentStride() const {
    return kSegmentStreams + numStreams_;
  }

  /// Bytes of the fixed part of a page: header, sections and segment table.
  int64_t fixedBytes() const {
    return fixedBytes_;
  }

  uint64_t fingerprint() const {
    return fingerprint_;
  }

  /// Nodes in device memory from 'arena', allocated on first use.
  const PageNode* deviceNodes(GpuArena& arena) const;

  /// Initializes the header at the start of the fixed part of a page.
  void initHeader(PageHeader& header) const;

  /// Throws if the header, segment table or buffer sizes of 'page' do not fit
  /// this layout, e.g. in a page from another process. Does not check the
  /// values of the rows.
  void checkPage(const SerializedPage& page) const;

 private:
  void addNodes();
  void assignStreams();
  void assignSections();

  const RowTypePtr type_;
  const int32_t capacity_;
  const int32_t maxSegments_;
  std::vector<PageNode> nodes_;
  std::vector<TypePtr> nodeTypes_;
  int32_t numStreams_{0};
  int32_t segmentTableOffset_{0};
  int64_t fixedBytes_{0};
  uint64_t fingerprint_{0};
  mutable WaveBufferPtr deviceNodes_;
};

/// A page of serialized rows: the fixed part and the heap chunks, in the
/// order of their index in the segment table.
struct SerializedPage {
  WaveBufferPtr fixed;
  std::vector<WaveBufferPtr> chunks;

  const PageHeader& header() const {
    return *fixed->as<PageHeader>();
  }

  int32_t numRows() const;
  /// Bytes of the rows of the page with 'layout': the fixed part's share of
  /// the rows plus the used bytes of the heap chunks.
  int64_t numBytes(const PageLayout& layout) const;
  /// Used bytes of heap chunk 'index'.
  uint32_t chunkFill(int32_t index) const;

  /// Number of entries in the segment table, including unused ones with 0
  /// rows.
  int32_t numSegments() const;

  /// Returns the segment table entry 'index', see kSegmentFirstRow.
  const uint32_t* segment(int32_t index) const;

  /// True if a row or element of node 'node' is null.
  bool hasNulls(int32_t node) const {
    return (header().nullNodes[node / 64] >> (node % 64)) & 1;
  }
};

using SerializedPagePtr = std::shared_ptr<SerializedPage>;

} // namespace facebook::velox::wave
