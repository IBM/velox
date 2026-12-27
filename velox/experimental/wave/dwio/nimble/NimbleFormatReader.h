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

#include <folly/container/F14Map.h>

#include "velox/dwio/nimble/common/SchemaReader.h"
#include "velox/experimental/wave/dwio/ColumnReader.h"
#include "velox/experimental/wave/dwio/EncodedFormatData.h"
#include "velox/experimental/wave/dwio/HostStripe.h"
#include "velox/experimental/wave/dwio/nimble/NimbleStream.h"
#include "velox/type/Subfield.h"

namespace facebook::velox::wave {

/// EncodedFormatData of a column of a Nimble stripe, which parses the Nimble
/// stream of the column. A scalar column has one stream.
class NimbleFormatData : public EncodedFormatData {
 public:
  /// 'filter' is the filter of the column or nullptr. 'isNested' is true
  /// below an array or map. 'withOffsets' is true for an array with offsets
  /// (Nimble ArrayWithOffsets), which stores each distinct array once. Its
  /// offsets stream has the index of the distinct array of each row and its
  /// lengths stream has the length of each distinct array. For example, rows
  /// [1, 2], [1, 2], null, [3] have offsets 0, 0, null, 1 and lengths 2, 1.
  /// The offsets stream is the stream of 'this'.
  NimbleFormatData(
      WaveTypeKind kind,
      const common::Filter* filter,
      ColumnRole role,
      bool isNested,
      bool withOffsets);

  void clear() override;

  /// Returns the sum of the lengths of an array or map, i.e. the number of
  /// rows of its elements. For an array with offsets, these are the elements
  /// of the distinct arrays. Decodes the lengths on the host.
  int64_t sumOfLengths(memory::MemoryPool& pool) const override;

 protected:
  /// Parses the Nimble stream. The decompressed payloads of compressed
  /// leaves follow the stream in the bytes copied to device.
  void encode(memory::MemoryPool& pool) override;

 private:
  // The stream followed by the decompressed payloads of compressed leaves.
  std::string withDecompressed_;
};

/// FormatSlot of a Nimble column: where its stream is and what a stripe
/// without the stream has.
struct NimbleSlot : public FormatSlot {
  /// What the FormatData of a stripe without the stream of the column has.
  enum class Missing {
    /// No stream. The FormatData has no rows, e.g. the nulls of a struct
    /// without nulls in the stripe or a flat map key that is in all rows.
    kNoStream,
    /// A stream made on the host where all values are null.
    kNullValues,
    /// A stream of struct nulls made on the host where all rows are null.
    kNullStruct,
  };

  ColumnRole role{ColumnRole::kValues};
  /// Type of the values of a kValues column.
  WaveTypeKind kind{WaveTypeKind::UNKNOWN};
  const common::Filter* filter{nullptr};
  bool isNested{false};
  /// The stream of the column, nullopt for a column that is not in the file.
  /// For an array with offsets, the offsets stream.
  std::optional<uint32_t> streamId;
  /// The lengths stream of an array with offsets. nullopt for other columns.
  std::optional<uint32_t> arrayLengthsStreamId;
  Missing missing{Missing::kNoStream};
};

/// Makes the slots of a Nimble reader tree and binds them to stripes.
class NimbleFormatParams : public FormatParams {
 public:
  /// Value for setInMapStream() for a flat map key that is not in the file.
  static constexpr int32_t kMissingKey = -2;
  static constexpr int32_t kNoInMap = -1;

  /// Makes the slots of a tree.
  NimbleFormatParams(
      memory::MemoryPool& pool,
      dwio::common::ColumnRuntimeStats& stats)
      : FormatParams(pool, stats) {}

  /// Binds the slots of a tree to 'stripe'.
  NimbleFormatParams(
      memory::MemoryPool& pool,
      dwio::common::ColumnRuntimeStats& stats,
      HostStripe& stripe)
      : FormatParams(pool, stats), stripe_(&stripe) {}

  /// Sets the Nimble schema node of the column for the next addSlot().
  /// nullptr for a column that is not in the file. Its rows are null.
  void setNimbleType(const nimble::Type* type) {
    nimbleType_ = type;
  }

  /// Makes the next addSlot() use the in-map stream 'streamId' of a flat map
  /// key as the nulls of a struct. kMissingKey makes nulls without a stream,
  /// i.e. no nulls. kNoInMap returns to schema nodes.
  void setInMapStream(int32_t streamId) {
    inMapStream_ = streamId;
  }

  void bindSlot(
      const FormatSlot& slot,
      std::vector<const FormatData*> levels,
      const FormatData* nestedLengths,
      std::unique_ptr<FormatData>& data) override;

 protected:
  std::unique_ptr<FormatSlot> makeSlot(
      const std::shared_ptr<const dwio::common::TypeWithId>& type,
      const velox::common::ScanSpec& scanSpec,
      OperandId operand) override;

 private:
  // Returns the stream of 'slot' in the stripe, or the stream made on the
  // host for a stripe without it.
  std::optional<StreamBytes> stripeStream(
      const NimbleSlot& slot,
      const FormatData* nestedLengths);

  // Returns a stream made on the host where all rows are null, for a column
  // without a stream in the stripe. The number of rows is rowBound(). If
  // 'isNulls' is true, the stream is the bool nulls of a struct.
  StreamBytes nullStream(
      WaveDataType dataType,
      bool isNulls,
      const FormatData* nestedLengths);

  // Returns an upper bound for the number of rows of the stream of a column:
  // the rows of the stripe, or below an array or map with 'nestedLengths', the
  // number of elements.
  int32_t rowBound(const FormatData* nestedLengths);

  HostStripe* const stripe_{nullptr};
  const nimble::Type* nimbleType_{nullptr};
  // In-map stream for the next addSlot(), kNoInMap if none.
  int32_t inMapStream_{kNoInMap};
  // The number of elements of each array or map that encloses a column.
  folly::F14FastMap<const FormatData*, int64_t> numElements_;
};

class NimbleFormatReader {
 public:
  /// Makes the reader tree for the stripes of a file. 'nimbleType' is the
  /// Nimble schema node that corresponds to 'fileType'. nullptr for a column
  /// that is not in the file. Its rows are null.
  static std::unique_ptr<ColumnReader> build(
      const TypePtr& requestedType,
      const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
      const nimble::Type* nimbleType,
      NimbleFormatParams& params,
      common::ScanSpec& scanSpec,
      std::vector<std::unique_ptr<common::Subfield::PathElement>>& path,
      const DefinesMap& defines,
      bool isRoot = false);

  /// Appends the ids of the streams of 'type' that the scan reads to
  /// 'streamIds'. 'scanSpec' selects the struct fields and the flat map keys
  /// to read. nullptr selects all.
  static void addStreamIds(
      const nimble::Type& type,
      const common::ScanSpec* scanSpec,
      std::vector<uint32_t>& streamIds);

  /// Returns true if the scan reads key 'key' of a flat map with
  /// 'scanSpec'. A flat map read as a struct reads the keys that are fields
  /// of the struct. Otherwise, a filter on the keys selects the keys.
  static bool isKeySelected(
      const common::ScanSpec* scanSpec,
      const std::string& key);
};

} // namespace facebook::velox::wave
