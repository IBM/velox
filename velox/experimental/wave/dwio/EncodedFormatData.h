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

#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "velox/common/memory/MemoryPool.h"
#include "velox/experimental/wave/dwio/EncodedStream.h"
#include "velox/experimental/wave/dwio/FormatData.h"
#include "velox/experimental/wave/dwio/HostStripe.h"

namespace facebook::velox::wave {

/// FormatData of a column whose stream in a stripe is an EncodedStream: the
/// chunks and encoding trees that the device decodes. Adds the prepare ops of
/// the nodes that need aux data, evaluates the filter on the host where a node
/// has a single value and tests it on the alphabets of dictionaries. A format
/// that makes the EncodedStream from the stream bytes overrides encode().
class EncodedFormatData : public FormatData {
 public:
  /// 'filter' is the filter of the column or nullptr. 'isNested' is true
  /// below an array or map.
  EncodedFormatData(
      WaveTypeKind kind,
      const common::Filter* filter,
      ColumnRole role,
      bool isNested);

  /// Binds 'this' to the stream of a stripe of 'totalRows' rows. 'stream' is
  /// nullopt for a column without a data stream, e.g. the root struct.
  /// 'levels' are the nulls of the nullable structs between the column and
  /// the enclosing array or map or the top level that have nulls in the
  /// stripe. 'arrayLengths' is the stream of the lengths of the distinct
  /// arrays that the rows of a lengths column with offsets refer to, nullopt
  /// for other columns or a stripe without the stream. Memory for the
  /// encoding trees is from 'pool'.
  void bind(
      int32_t totalRows,
      std::optional<StreamBytes> stream,
      std::vector<const FormatData*> levels,
      std::optional<StreamBytes> arrayLengths,
      memory::MemoryPool& pool);

  void clear() override;

  /// True if the column has nulls in its stream or an enclosing struct has
  /// nulls.
  bool hasNulls() const override {
    return stream_.hasNulls || !levels_.empty() || nullBelowArray_;
  }

  bool nullBelowArray() const override {
    return nullBelowArray_;
  }

  /// Makes the column, which is below an array or map and bound without a
  /// stream, null. See FormatData::nullBelowArray().
  void setNullBelowArray() {
    nullBelowArray_ = true;
  }

  /// Number of rows in the stream.
  int32_t numEncodedRows() const override {
    return stream_.numRows;
  }

  int32_t totalRows() const override {
    return totalRows_;
  }

  /// Returns the sum of the lengths of an array or map, i.e. the number of
  /// rows of its elements. For lengths over the levels of a leaf, this is
  /// the number of entries of the leaf. A format whose lengths are encoded
  /// otherwise decodes them on the host.
  virtual int64_t sumOfLengths(memory::MemoryPool& pool) const;

  /// Adds a prepare op for each node that needs aux data: run ends, rank
  /// bitmaps of nulls and of MainlyConstant, and the alphabet filter bitmap.
  int32_t auxBytes() const override;

  void griddize(
      ColumnOp& op,
      int32_t blockSize,
      int32_t numBlocks,
      ResultStaging& deviceStaging,
      ResultStaging& resultStaging,
      SplitStaging& staging,
      DecodePrograms& programs,
      ReadStream& stream) override;

 protected:
  /// Sets 'stream_' to the encoding trees of the bytes in 'data_'. May
  /// replace 'data_' with bytes that also have decompressed payloads. The
  /// default takes the trees that the producer of the stripe made.
  virtual void encode(memory::MemoryPool& pool);

  void stage(ResultStaging& /*deviceStaging*/, SplitStaging& staging) override {
    stageBuffers(staging);
  }

  WaveTypeKind stepKind() const override {
    return role_ == ColumnRole::kLengths ? WaveTypeKind::INTEGER : kind_;
  }

  void setDecode(
      GpuDecode& step,
      ColumnOp& op,
      int32_t blockIdx,
      SplitStaging& staging) override;

  void setNestedDecode(GpuDecode& step, SplitStaging& staging) override;

  // The bytes copied to device, nullopt if the column has no stream in the
  // stripe.
  std::optional<StreamBytes> data_;
  // The chunks and encoding trees of 'data_'.
  EncodedStream stream_;
  // The lengths of the distinct arrays of a lengths column with offsets, e.g.
  // a Nimble ArrayWithOffsets. Set by the subclass for such a column, nullptr
  // for other columns.
  std::unique_ptr<EncodedFormatData> arrayLengths_;

 private:
  // Indices of the buffers in 'buffers_'. The data is in 'buffers_' only if it
  // is not in the pinned buffer of the stripe.
  static constexpr int32_t kDescriptors = 0;
  static constexpr int32_t kData = 1;

  // Stages the stripe's pinned buffer, if the data is there, and 'buffers_'.
  void stageBuffers(SplitStaging& staging);

  // Appends the prepare ops of the stream to 'program', using 'aux' as the
  // aux data. The ops run in one TB in order. A node may read the aux data of
  // the nodes below it, which are before it.
  void addPrepareSteps(
      ColumnOp& op,
      ResultStaging& deviceStaging,
      SplitStaging& staging,
      ReadStream& stream,
      char* aux,
      std::vector<std::unique_ptr<GpuDecode>>& program);

  // Appends the prepare op of node 'nodeIdx', or of one of the
  // GpuDecode::Encoded node constants, to 'program'.
  void addPrepareStep(
      ColumnOp& op,
      ResultStaging& deviceStaging,
      SplitStaging& staging,
      ReadStream& stream,
      int32_t nodeIdx,
      std::vector<std::unique_ptr<GpuDecode>>& program);

  // Returns the size of the aux data of the element starts, null flags and,
  // for an array with offsets, element ends of the rows of a lengths stream.
  int32_t lengthsAuxBytes() const;

  // True if the lengths have the end of the elements of each row: for an
  // array with offsets or lengths over the levels of a leaf.
  bool hasEnds() const {
    return arrayLengths_ != nullptr || stream_.levelLengths;
  }

  // Sets 'pointer' to the device address of the data of the stream.
  void setDataPointer(const char*& pointer, SplitStaging& staging) const;

  // Decides which part of 'filter_' is evaluated on the host for the stream
  // and which dictionaries get an alphabet filter prepare op.
  void setFilterPreparation();

  // Sets the device address of the bitmap or hash table of an IN or NOT IN
  // filter or of the strings of a string filter in 'step'.
  void setFilterValues(GpuDecode& step, SplitStaging& staging) const;

  // Sets the device addresses of the stream, the 'numChunks' chunks from
  // 'firstChunk', the nodes and the aux data in 'encoded'.
  void setPointers(
      GpuDecode::Encoded& encoded,
      int32_t firstChunk,
      int32_t numChunks,
      SplitStaging& staging) const;

  const WaveTypeKind kind_;
  const common::Filter* const filter_;
  const bool isNested_;
  int32_t totalRows_{0};
  // Nodes with a prepare op.
  std::vector<int32_t> prepareNodes_;
  // Dictionary nodes that share the alphabet filter of an earlier dictionary
  // node with the same alphabet, e.g. the pages of a Parquet column chunk, as
  // {node, node with the prepare op}.
  std::vector<std::pair<int32_t, int32_t>> sharedAlphabets_;
  // Total size of the aux data.
  int32_t auxSize_{0};
  // The chunks of 'stream_', the nodes and 'filterValues_', copied to device.
  std::string descriptors_;
  // Offset of the nodes in 'descriptors_'.
  int64_t nodesOffset_{0};
  // The bitmap or hash table of an IN or NOT IN filter on integers or the
  // strings of a string filter. Empty for other filters. The same for all
  // stripes.
  std::vector<int64_t> filterValues_;
  // Offset of 'filterValues_' in 'descriptors_'.
  int64_t filterValuesOffset_{0};
  int32_t accessorsId_{0};
  // The accessor list of 'accessorsId_'. Successive stripes mostly have the
  // same encodings, so this saves the lookup in the shared registry.
  std::string accessors_;
  // 'descriptors_' and 'data_' if 'data_' is not in the stripe's pinned
  // buffer.
  StagedBuffers buffers_;
  // Offset of the aux data of 'arrayLengths_' in the aux data of 'this'.
  int32_t arrayLengthsAux_{0};
  // See setNullBelowArray().
  bool nullBelowArray_{false};
};

} // namespace facebook::velox::wave
