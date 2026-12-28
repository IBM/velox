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

#include "velox/experimental/wave/dwio/nimble/NimbleFormatReader.h"

#include <algorithm>
#include <optional>

#include "velox/dwio/nimble/common/ChunkHeader.h"
#include "velox/dwio/nimble/encodings/common/EncodingFactory.h"
#include "velox/experimental/wave/dwio/StructColumnReader.h"

namespace facebook::velox::wave {

using common::Subfield;

NimbleFormatData::NimbleFormatData(
    WaveTypeKind kind,
    const common::Filter* filter,
    ColumnRole role,
    bool isNested,
    bool withOffsets)
    : EncodedFormatData(kind, filter, role, isNested) {
  if (withOffsets) {
    // The lengths of the distinct arrays are not rows of the stripe.
    arrayLengths_ = std::make_unique<NimbleFormatData>(
        WaveTypeKind::INTEGER,
        nullptr,
        ColumnRole::kLengths,
        /*isNested=*/true,
        /*withOffsets=*/false);
  }
}

void NimbleFormatData::clear() {
  EncodedFormatData::clear();
  withDecompressed_.clear();
}

void NimbleFormatData::encode(memory::MemoryPool& pool) {
  if (data_->deviceRanges != nullptr) {
    // The walk of the stripe on the device found the nodes. The stream has no
    // bytes in host memory.
    VELOX_CHECK_NOT_NULL(data_->encoded);
    stream_ = *data_->encoded;
    NimbleStream::finishDeviceTree(role_ == ColumnRole::kStructNulls, stream_);
    relocateToDevice();
    return;
  }
  if (data_->encoded != nullptr) {
    // A stream made on the host for a column without a stream in the stripe.
    EncodedFormatData::encode(pool);
    return;
  }
  NimbleStream::parse(
      data_->data,
      &pool,
      role_ == ColumnRole::kStructNulls,
      stream_,
      /*deferDecompression=*/false);
  if (stream_.decompressed.empty()) {
    return;
  }
  // The decompressed payloads follow the stream in one device buffer.
  withDecompressed_.reserve(
      stream_.decompressedOffset() + stream_.decompressed.size() +
      HostStripe::kStreamPadding);
  withDecompressed_.append(data_->data.data(), stream_.streamSize);
  withDecompressed_.resize(stream_.decompressedOffset(), 0);
  withDecompressed_.append(stream_.decompressed);
  withDecompressed_.resize(
      withDecompressed_.size() + HostStripe::kStreamPadding, 0);
  stream_.decompressed.clear();
  data_ = StreamBytes{
      .data =
          std::string_view(withDecompressed_)
              .substr(
                  0, withDecompressed_.size() - HostStripe::kStreamPadding)};
}

void NimbleFormatData::relocateToDevice() {
  VELOX_CHECK(
      stream_.decompressed.empty(),
      "A stream decompressed on the device must have no host decompressed area");
  const auto& ranges = *data_->deviceRanges;
  VELOX_CHECK(!ranges.empty());
  const auto base = reinterpret_cast<intptr_t>(
      data_->stripeBuffers->deviceAddress(0) + data_->stripeOffset);
  // An empty payload, e.g. of block metadata of one row, may end where a
  // compressed payload starts and has its offset. It reads nothing.
  std::vector<bool> referenced(ranges.size(), false);
  for (auto& node : stream_.nodes) {
    // The range that contains the offset. An offset at the end of the stream,
    // e.g. of an empty payload, is in the last range.
    auto it = std::upper_bound(
        ranges.begin(),
        ranges.end(),
        node.dataOffset,
        [](int64_t offset, const DeviceRange& range) {
          return offset < range.streamOffset;
        });
    VELOX_CHECK(it != ranges.begin());
    const auto index = it - ranges.begin() - 1;
    const auto& range = ranges[index];
    if (range.compressed) {
      VELOX_CHECK_EQ(
          node.dataOffset,
          range.streamOffset,
          "A node must refer to the start of a compressed payload");
      referenced[index] = true;
    }
    node.dataOffset = reinterpret_cast<intptr_t>(range.device) +
        (node.dataOffset - range.streamOffset) - base;
  }
  for (auto i = 0; i < ranges.size(); ++i) {
    if (ranges[i].compressed) {
      VELOX_CHECK(
          referenced[i],
          "A compressed payload found on the device has no node: {}",
          ranges[i].streamOffset);
    }
  }
}

StreamBytes NimbleFormatParams::nullStream(
    WaveDataType dataType,
    bool isNulls) {
  // A stream of 0 rows has no chunks. 1 row makes a chunk that is never read.
  const int32_t numRows = std::max<int32_t>(1, stripe_->numRows);
  // The nodes read no bytes. The padding is readable.
  const auto& bytes = stripe_->nullStreams.emplace_back(
      static_cast<size_t>(HostStripe::kStreamPadding), '\0');
  return StreamBytes{
      .data = std::string_view(bytes.data(), 0),
      .encoded = std::make_shared<const EncodedStream>(
          EncodedStream::allNull(dataType, isNulls, numRows))};
}

std::unique_ptr<FormatSlot> NimbleFormatParams::makeSlot(
    const std::shared_ptr<const dwio::common::TypeWithId>& type,
    const velox::common::ScanSpec& scanSpec,
    OperandId /*operand*/) {
  auto slot = std::make_unique<NimbleSlot>();
  slot->isNested = isNested();
  const auto kind = type->type()->kind();
  if (inMapStream_ != kNoInMap ||
      (nimbleType_ && (nimbleType_->isRow() || nimbleType_->isFlatMap())) ||
      (!nimbleType_ && kind == TypeKind::ROW)) {
    // The stripe has the nulls stream of a struct or flat map below the root
    // if it has nulls. A key of a flat map has an in-map stream unless the
    // key is in all rows. A struct that is not in the file is null.
    slot->role = ColumnRole::kStructNulls;
    if (inMapStream_ >= 0) {
      slot->streamId = inMapStream_;
    } else if (inMapStream_ == kMissingKey) {
      slot->missing = NimbleSlot::Missing::kNoStream;
    } else if (!nimbleType_) {
      slot->missing = NimbleSlot::Missing::kNullStruct;
    } else {
      slot->streamId = nimbleType_->isRow()
          ? nimbleType_->asRow().nullsDescriptor().offset()
          : nimbleType_->asFlatMap().nullsDescriptor().offset();
    }
    return slot;
  }
  if (kind == TypeKind::ARRAY || kind == TypeKind::MAP) {
    VELOX_CHECK(
        !nimbleType_ || nimbleType_->isArray() ||
            nimbleType_->isArrayWithOffsets() || nimbleType_->isMap(),
        "Only arrays and maps are supported in the Wave Nimble reader");
    slot->role = ColumnRole::kLengths;
    slot->kind = WaveTypeKind::INTEGER;
    if (nimbleType_ && nimbleType_->isArrayWithOffsets()) {
      const auto& array = nimbleType_->asArrayWithOffsets();
      slot->streamId = array.offsetsDescriptor().offset();
      slot->arrayLengthsStreamId = array.lengthsDescriptor().offset();
    } else if (nimbleType_) {
      slot->streamId = nimbleType_->isArray()
          ? nimbleType_->asArray().lengthsDescriptor().offset()
          : nimbleType_->asMap().lengthsDescriptor().offset();
    }
    // All rows are null in a stripe without the lengths.
    slot->missing = NimbleSlot::Missing::kNullValues;
    return slot;
  }
  const auto* filter = scanSpec.filter();
  if (slot->isNested) {
    // Keys of maps are not null. Other filters below arrays and maps are not
    // supported.
    VELOX_CHECK(
        !filter || filter->kind() == common::FilterKind::kIsNotNull,
        "Filters below arrays and maps are not supported in the Wave Nimble reader");
    filter = nullptr;
  }
  slot->kind = static_cast<WaveTypeKind>(kind);
  slot->filter = filter;
  if (nimbleType_) {
    slot->streamId = nimbleType_->asScalar().scalarDescriptor().offset();
  }
  // The column is not in the file or has no non-null value in the stripe.
  slot->missing = NimbleSlot::Missing::kNullValues;
  return slot;
}

std::optional<StreamBytes> NimbleFormatParams::stripeStream(
    const NimbleSlot& slot,
    bool isNested) {
  std::optional<StreamBytes> stream;
  if (slot.streamId.has_value()) {
    stream = stripe_->stream(*slot.streamId);
  }
  if (stream || isNested) {
    // A column below an array or map without a stream is null without a
    // stream. See FormatData::nullBelowArray().
    return stream;
  }
  switch (slot.missing) {
    case NimbleSlot::Missing::kNoStream:
      return std::nullopt;
    case NimbleSlot::Missing::kNullStruct:
      return nullStream(WaveDataType::kBool, true);
    case NimbleSlot::Missing::kNullValues:
      return nullStream(
          slot.role == ColumnRole::kLengths
              ? WaveDataType::kUint32
              : EncodedStream::nullDataType(static_cast<TypeKind>(slot.kind)),
          false);
  }
  VELOX_UNREACHABLE();
}

void NimbleFormatParams::bindSlot(
    const FormatSlot& slot,
    std::vector<const FormatData*> levels,
    const FormatData* nestedLengths,
    std::unique_ptr<FormatData>& data) {
  VELOX_CHECK_NOT_NULL(stripe_);
  const auto& nimbleSlot = static_cast<const NimbleSlot&>(slot);
  if (!data) {
    data = std::make_unique<NimbleFormatData>(
        nimbleSlot.kind,
        nimbleSlot.filter,
        nimbleSlot.role,
        nimbleSlot.isNested,
        nimbleSlot.arrayLengthsStreamId.has_value());
  }
  std::optional<StreamBytes> arrayLengths;
  if (nimbleSlot.arrayLengthsStreamId.has_value()) {
    arrayLengths = stripe_->stream(*nimbleSlot.arrayLengthsStreamId);
  }
  VELOX_CHECK_NOT_NULL(data);
  const bool isNested = nestedLengths != nullptr;
  auto stream = stripeStream(nimbleSlot, isNested);
  const bool nullBelowArray = isNested && !stream.has_value() &&
      nimbleSlot.missing != NimbleSlot::Missing::kNoStream;
  auto& nimbleData = static_cast<NimbleFormatData&>(*data);
  nimbleData.bind(
      stripe_->numRows,
      std::move(stream),
      std::move(levels),
      std::move(arrayLengths),
      pool());
  if (nullBelowArray) {
    nimbleData.setNullBelowArray();
  }
}

namespace {

// Returns the child 'name' of 'row', nullptr if 'row' is nullptr or has no
// child 'name'.
const nimble::Type* FOLLY_NULLABLE
nimbleChild(const nimble::Type* row, const std::string& name, int32_t index) {
  if (!row) {
    return nullptr;
  }
  const auto& names = row->asRow().names();
  // The file type has the children of the Nimble schema in the same order.
  if (index >= 0 && index < names.size() && names[index] == name) {
    return row->asRow().childAt(index).get();
  }
  auto it = std::find(names.begin(), names.end(), name);
  return it == names.end() ? nullptr
                           : row->asRow().childAt(it - names.begin()).get();
}

class NimbleStructColumnReader : public StructColumnReader {
 public:
  NimbleStructColumnReader(
      const TypePtr& requestedType,
      const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
      const nimble::Type* nimbleType,
      NimbleFormatParams& params,
      common::ScanSpec& scanSpec,
      Path& path,
      const DefinesMap& defines,
      bool isRoot)
      : StructColumnReader(
            requestedType,
            fileType,
            structOperand(defines, path, isRoot, params.isNested()),
            params,
            scanSpec,
            isRoot),
        nimbleType_(nimbleType),
        params_(params) {
    params.pushLevel(formatIndex_, LevelRule::kIfNulls);
    addChildren(scanSpec, path, defines);
    params.popLevel();
  }

 protected:
  std::unique_ptr<ColumnReader> makeChild(
      common::ScanSpec& childSpec,
      int32_t fileChildIdx,
      const TypePtr& requestedType,
      const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
      Path& path,
      const DefinesMap& defines) override {
    return NimbleFormatReader::build(
        requestedType,
        fileType,
        fileChildIdx < 0
            ? nullptr
            : nimbleChild(nimbleType_, childSpec.fieldName(), fileChildIdx),
        params_,
        childSpec,
        path,
        defines);
  }

 private:
  const nimble::Type* const nimbleType_;
  NimbleFormatParams& params_;
};

// Reads the values of one key of a flat map. The in-map stream of the key is
// the nulls of the reader. The only child is the value column.
class NimbleFlatMapKeyReader : public StructColumnReader {
 public:
  // 'keyIdx' is -1 for a key that is not in the file. Its values are null.
  NimbleFlatMapKeyReader(
      const TypePtr& valueType,
      const std::shared_ptr<const dwio::common::TypeWithId>& mapFileType,
      const nimble::FlatMapType& flatMap,
      int32_t keyIdx,
      NimbleFormatParams& params,
      common::ScanSpec& valuesSpec,
      std::vector<std::unique_ptr<Subfield::PathElement>>& path,
      const DefinesMap& defines)
      : StructColumnReader(
            valueType,
            mapFileType,
            nullptr,
            withInMap(
                params,
                keyIdx < 0 ? NimbleFormatParams::kMissingKey
                           : static_cast<int32_t>(
                                 flatMap.inMapDescriptorAt(keyIdx).offset())),
            valuesSpec,
            false) {
    params.setInMapStream(NimbleFormatParams::kNoInMap);
    params.pushLevel(formatIndex_, LevelRule::kIfRows);
    addChild(
        NimbleFormatReader::build(
            valueType,
            mapFileType->childAt(1),
            keyIdx < 0 ? nullptr : flatMap.childAt(keyIdx).get(),
            params,
            valuesSpec,
            path,
            defines));
    params.popLevel();
  }

 private:
  static NimbleFormatParams& withInMap(
      NimbleFormatParams& params,
      int32_t streamId) {
    params.setInMapStream(streamId);
    return params;
  }
};

// Returns the key of the map element at the end of 'path' and whether 'path'
// is 'prefix' followed by a subscript.
std::optional<int64_t> subscriptKey(
    const std::vector<std::unique_ptr<Subfield::PathElement>>& path,
    const std::vector<std::unique_ptr<Subfield::PathElement>>& prefix) {
  if (path.size() != prefix.size() + 1) {
    return std::nullopt;
  }
  for (auto i = 0; i < prefix.size(); ++i) {
    if (!(*path[i] == *prefix[i])) {
      return std::nullopt;
    }
  }
  auto* subscript =
      dynamic_cast<const Subfield::LongSubscript*>(path.back().get());
  if (!subscript) {
    return std::nullopt;
  }
  return subscript->index();
}

// Reads a flat map as the struct of the keys that the scan reads. For a flat
// map read as a struct, these are the fields of the requested struct.
// Otherwise these are the keys that the scan defines operands for, e.g.
// element_at(m, 12). The nulls of the flat map are the nulls of the struct.
class NimbleFlatMapColumnReader : public StructColumnReader {
 public:
  NimbleFlatMapColumnReader(
      const TypePtr& requestedType,
      const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
      const nimble::Type& nimbleType,
      NimbleFormatParams& params,
      common::ScanSpec& scanSpec,
      std::vector<std::unique_ptr<Subfield::PathElement>>& path,
      const DefinesMap& defines)
      : StructColumnReader(
            requestedType,
            fileType,
            requestedType->isRow()
                ? structOperand(defines, path, false, params.isNested())
                : nullptr,
            params,
            scanSpec,
            false) {
    const auto& flatMap = nimbleType.asFlatMap();
    params.pushLevel(formatIndex_, LevelRule::kIfRows);
    if (requestedType->isRow()) {
      addStructFields(
          flatMap, requestedType->asRow(), params, scanSpec, path, defines);
    } else {
      addSubscripts(flatMap, params, scanSpec, path, defines);
    }
    params.popLevel();
  }

 private:
  void addStructFields(
      const nimble::FlatMapType& flatMap,
      const RowType& requestedRow,
      NimbleFormatParams& params,
      common::ScanSpec& scanSpec,
      std::vector<std::unique_ptr<Subfield::PathElement>>& path,
      const DefinesMap& defines) {
    VELOX_CHECK(
        scanSpec.isFlatMapAsStruct(),
        "A map read as a struct must be a flat map as struct");
    const auto stableChildren = scanSpec.stableChildren();
    for (const auto& childSpec : *stableChildren) {
      const auto& name = childSpec->fieldName();
      auto childIdx = requestedRow.getChildIdxIfExists(name);
      VELOX_CHECK(
          childIdx.has_value(), "No field {} in flat map as struct", name);
      path.push_back(std::make_unique<Subfield::NestedField>(name));
      addChild(
          std::make_unique<NimbleFlatMapKeyReader>(
              requestedRow.childAt(childIdx.value()),
              fileType_,
              flatMap,
              findKey(flatMap, name),
              params,
              *childSpec,
              path,
              defines));
      path.pop_back();
      childSpec->setSubscript(static_cast<int64_t>(children_.size()) - 1);
    }
  }

  void addSubscripts(
      const nimble::FlatMapType& flatMap,
      NimbleFormatParams& params,
      common::ScanSpec& scanSpec,
      std::vector<std::unique_ptr<Subfield::PathElement>>& path,
      const DefinesMap& defines) {
    auto* valuesSpec =
        scanSpec.childByName(common::ScanSpec::kMapValuesFieldName);
    VELOX_CHECK_NOT_NULL(valuesSpec);
    const auto& valueType = requestedType_->childAt(1);
    for (const auto& [value, operand] : defines) {
      if (!value.subfield) {
        continue;
      }
      auto key = subscriptKey(value.subfield->path(), path);
      if (!key.has_value()) {
        continue;
      }
      const auto keyIdx = findKey(flatMap, std::to_string(*key));
      path.push_back(std::make_unique<Subfield::LongSubscript>(*key));
      addChild(
          std::make_unique<NimbleFlatMapKeyReader>(
              valueType,
              fileType_,
              flatMap,
              keyIdx,
              params,
              *valuesSpec,
              path,
              defines));
      path.pop_back();
    }
  }

  // Returns the index of 'key' in 'flatMap', -1 if the file has no 'key'.
  static int32_t findKey(
      const nimble::FlatMapType& flatMap,
      const std::string& key) {
    for (auto i = 0; i < flatMap.childrenCount(); ++i) {
      if (flatMap.nameAt(i) == key) {
        return i;
      }
    }
    return -1;
  }
};

// Reads an array or a map. The children read the elements of the selected
// rows.
class NimbleRepeatedColumnReader : public RepeatedColumnReader {
 public:
  NimbleRepeatedColumnReader(
      const TypePtr& requestedType,
      const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
      const nimble::Type* nimbleType,
      NimbleFormatParams& params,
      common::ScanSpec& scanSpec,
      Path& path,
      const DefinesMap& defines)
      : RepeatedColumnReader(
            requestedType,
            fileType,
            params,
            scanSpec,
            path,
            defines),
        nimbleType_(nimbleType),
        params_(params) {
    addElements(params, scanSpec, path, defines);
  }

 protected:
  std::unique_ptr<ColumnReader> makeChild(
      common::ScanSpec& childSpec,
      int32_t fileChildIdx,
      const TypePtr& requestedType,
      const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
      Path& path,
      const DefinesMap& defines) override {
    const nimble::Type* child = nullptr;
    if (nimbleType_ && nimbleType_->isArray()) {
      child = nimbleType_->asArray().elements().get();
    } else if (nimbleType_ && nimbleType_->isArrayWithOffsets()) {
      child = nimbleType_->asArrayWithOffsets().elements().get();
    } else if (nimbleType_) {
      const auto& map = nimbleType_->asMap();
      child = fileChildIdx == 0 ? map.keys().get() : map.values().get();
    }
    // NOLINTNEXTLINE(facebook-hte-NullableDereference)
    return NimbleFormatReader::build(
        requestedType, fileType, child, params_, childSpec, path, defines);
  }

 private:
  const nimble::Type* const nimbleType_;
  NimbleFormatParams& params_;
};

} // namespace

// static
std::unique_ptr<ColumnReader> NimbleFormatReader::build(
    const TypePtr& requestedType,
    const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
    const nimble::Type* nimbleType,
    NimbleFormatParams& params,
    common::ScanSpec& scanSpec,
    std::vector<std::unique_ptr<Subfield::PathElement>>& path,
    const DefinesMap& defines,
    bool isRoot) {
  params.setNimbleType(nimbleType);
  switch (fileType->type()->kind()) { // NOLINT(clang-diagnostic-switch-enum)
    case TypeKind::BOOLEAN:
    case TypeKind::TIMESTAMP:
    case TypeKind::HUGEINT:
    case TypeKind::TINYINT:
    case TypeKind::SMALLINT:
    case TypeKind::INTEGER:
    case TypeKind::BIGINT:
    case TypeKind::REAL:
    case TypeKind::DOUBLE:
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY:
      VELOX_CHECK(!nimbleType || nimbleType->isScalar());
      checkScalarType(*requestedType, *fileType->type(), scanSpec);
      return std::make_unique<ColumnReader>(
          requestedType,
          fileType,
          ColumnReader::scalarOperand(defines, path, params),
          params,
          scanSpec);
    case TypeKind::ARRAY:
      VELOX_CHECK(
          !nimbleType || nimbleType->isArray() ||
              nimbleType->isArrayWithOffsets(),
          "Only arrays and arrays with offsets are supported in the Wave Nimble reader");
      return std::make_unique<NimbleRepeatedColumnReader>(
          requestedType, fileType, nimbleType, params, scanSpec, path, defines);
    case TypeKind::ROW:
      VELOX_CHECK(!nimbleType || nimbleType->isRow());
      return std::make_unique<NimbleStructColumnReader>(
          requestedType,
          fileType,
          nimbleType,
          params,
          scanSpec,
          path,
          defines,
          isRoot);
    case TypeKind::MAP:
      if (!nimbleType || nimbleType->isMap()) {
        VELOX_CHECK(
            requestedType->isMap(),
            "Maps read as structs must be flat maps in the Wave Nimble reader");
        return std::make_unique<NimbleRepeatedColumnReader>(
            requestedType,
            fileType,
            nimbleType,
            params,
            scanSpec,
            path,
            defines);
      }
      VELOX_CHECK(
          nimbleType->isFlatMap(),
          "Only maps and flat maps are supported in the Wave Nimble reader");
      VELOX_CHECK(
          !params.isNested(),
          "Flat maps below arrays and maps are not supported in the Wave Nimble reader");
      return std::make_unique<NimbleFlatMapColumnReader>(
          requestedType,
          fileType,
          *nimbleType,
          params,
          scanSpec,
          path,
          defines);
    default:
      VELOX_NYI(
          "Type not supported in the Wave Nimble reader: {}",
          fileType->type()->toString());
  }
}

// static
bool NimbleFormatReader::isKeySelected(
    const common::ScanSpec* scanSpec,
    const std::string& key) {
  if (!scanSpec) {
    return true;
  }
  if (scanSpec->isFlatMapAsStruct()) {
    return scanSpec->childByName(key) != nullptr;
  }
  auto* keysSpec = scanSpec->childByName(common::ScanSpec::kMapKeysFieldName);
  if (!keysSpec || !keysSpec->filter()) {
    return true;
  }
  const auto* filter = keysSpec->filter();
  if (auto value = folly::tryTo<int64_t>(key); value.hasValue()) {
    return filter->testInt64(value.value());
  }
  return filter->testBytes(key.data(), static_cast<int32_t>(key.size()));
}

// static
void NimbleFormatReader::addStreamIds(
    const nimble::Type& type,
    const common::ScanSpec* scanSpec,
    std::vector<uint32_t>& streamIds) {
  auto child = [&](const std::string& name) -> const common::ScanSpec* {
    return scanSpec ? scanSpec->childByName(name) : nullptr;
  };
  if (type.isScalar()) {
    streamIds.push_back(type.asScalar().scalarDescriptor().offset());
    return;
  }
  if (type.isArray()) {
    streamIds.push_back(type.asArray().lengthsDescriptor().offset());
    addStreamIds(
        *type.asArray().elements(),
        child(common::ScanSpec::kArrayElementsFieldName),
        streamIds);
    return;
  }
  if (type.isArrayWithOffsets()) {
    const auto& array = type.asArrayWithOffsets();
    streamIds.push_back(array.offsetsDescriptor().offset());
    streamIds.push_back(array.lengthsDescriptor().offset());
    addStreamIds(
        *array.elements(),
        child(common::ScanSpec::kArrayElementsFieldName),
        streamIds);
    return;
  }
  if (type.isMap()) {
    streamIds.push_back(type.asMap().lengthsDescriptor().offset());
    addStreamIds(
        *type.asMap().keys(),
        child(common::ScanSpec::kMapKeysFieldName),
        streamIds);
    addStreamIds(
        *type.asMap().values(),
        child(common::ScanSpec::kMapValuesFieldName),
        streamIds);
    return;
  }
  if (type.isFlatMap()) {
    const auto& flatMap = type.asFlatMap();
    streamIds.push_back(flatMap.nullsDescriptor().offset());
    const bool asStruct = scanSpec && scanSpec->isFlatMapAsStruct();
    for (auto i = 0; i < flatMap.childrenCount(); ++i) {
      const auto& key = flatMap.nameAt(i);
      if (!isKeySelected(scanSpec, key)) {
        continue;
      }
      streamIds.push_back(flatMap.inMapDescriptorAt(i).offset());
      addStreamIds(
          *flatMap.childAt(i),
          asStruct ? child(key) : child(common::ScanSpec::kMapValuesFieldName),
          streamIds);
    }
    return;
  }
  VELOX_CHECK(
      type.isRow(),
      "Only scalars, structs, arrays and maps are supported in Wave Nimble");
  const auto& row = type.asRow();
  streamIds.push_back(row.nullsDescriptor().offset());
  for (auto i = 0; i < row.childrenCount(); ++i) {
    const common::ScanSpec* childSpec = nullptr;
    if (scanSpec) {
      childSpec = scanSpec->childByName(row.nameAt(i));
      if (!childSpec) {
        // The reader reads only the fields in the ScanSpec.
        continue;
      }
    }
    // NOLINTNEXTLINE(facebook-hte-NullableDereference)
    addStreamIds(*row.childAt(i), childSpec, streamIds);
  }
}

} // namespace facebook::velox::wave
