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

#include "velox/experimental/wave/dwio/parquet/ParquetFormatReader.h"

#include <algorithm>
#include <limits>

#include "velox/experimental/wave/dwio/StructColumnReader.h"

namespace facebook::velox::wave {

namespace {

// Returns true if 'type' is the keys of a map.
bool isMapKey(const dwio::common::TypeWithId& type) {
  const auto* parent = type.parent();
  return parent != nullptr && parent->type()->isMap() &&
      parent->childAt(0).get() == &type;
}

} // namespace

std::unique_ptr<FormatSlot> ParquetFormatParams::makeSlot(
    const std::shared_ptr<const dwio::common::TypeWithId>& type,
    const velox::common::ScanSpec& scanSpec,
    OperandId /*operand*/) {
  auto slot = std::make_unique<ParquetSlot>();
  slot->isNested = isNested();
  if (column_ >= 0) {
    slot->streamId = static_cast<uint32_t>(column_);
  }
  const auto kind = type->type()->kind();
  if (kind == TypeKind::ROW) {
    // A row group has the nulls stream of a struct below the root if the
    // scan reads it. A struct that is not in the file is null.
    slot->role = ColumnRole::kStructNulls;
    if (column_ < 0) {
      slot->missing = ParquetSlot::Missing::kNullStruct;
    }
    return slot;
  }
  if (kind == TypeKind::ARRAY || kind == TypeKind::MAP) {
    slot->role = ColumnRole::kLengths;
    slot->kind = WaveTypeKind::INTEGER;
    // All rows are null in a row group without the lengths.
    slot->missing = ParquetSlot::Missing::kNullValues;
    return slot;
  }
  const auto* filter = scanSpec.filter();
  if (slot->isNested) {
    // The keys of a valid map are not null, so IS NOT NULL on them selects all
    // rows. Other filters below arrays and maps are not supported.
    if (filter &&
        (filter->kind() != common::FilterKind::kIsNotNull ||
         !isMapKey(*type))) {
      VELOX_NYI(
          "Filters below arrays and maps are not supported in the Wave reader: {}",
          scanSpec.fieldName());
    }
    filter = nullptr;
  }
  slot->kind = static_cast<WaveTypeKind>(kind);
  slot->filter = filter;
  // The column is not in the file.
  slot->missing = ParquetSlot::Missing::kNullValues;
  return slot;
}

int32_t ParquetFormatParams::rowBound(const FormatData* nestedLengths) {
  if (!nestedLengths) {
    return stripe_->numRows;
  }
  auto [it, isNew] = numElements_.emplace(nestedLengths, 0);
  if (isNew) {
    it->second = static_cast<const EncodedFormatData*>(nestedLengths)
                     ->sumOfLengths(pool());
  }
  VELOX_CHECK_LE(it->second, std::numeric_limits<int32_t>::max());
  return static_cast<int32_t>(it->second);
}

std::optional<StreamBytes> ParquetFormatParams::stripeStream(
    const ParquetSlot& slot,
    const FormatData* nestedLengths) {
  std::optional<StreamBytes> stream;
  if (slot.streamId.has_value()) {
    stream = stripe_->stream(*slot.streamId);
  }
  if (stream || slot.missing == ParquetSlot::Missing::kNoStream) {
    return stream;
  }
  const bool isNulls = slot.missing == ParquetSlot::Missing::kNullStruct;
  const auto dataType = isNulls ? WaveDataType::kBool
      : slot.role == ColumnRole::kLengths
      ? WaveDataType::kUint32
      : EncodedStream::nullDataType(static_cast<TypeKind>(slot.kind));
  // A stream of 0 rows has no chunks. 1 row makes a chunk that is never read.
  const int32_t numRows = std::max<int32_t>(1, rowBound(nestedLengths));
  // The nodes read no bytes. The padding is readable.
  const auto& bytes = stripe_->nullStreams.emplace_back(
      static_cast<size_t>(HostStripe::kStreamPadding), '\0');
  return StreamBytes{
      .data = std::string_view(bytes.data(), 0),
      .encoded = std::make_shared<const EncodedStream>(
          EncodedStream::allNull(dataType, isNulls, numRows))};
}

void ParquetFormatParams::bindSlot(
    const FormatSlot& slot,
    std::vector<const FormatData*> levels,
    const FormatData* nestedLengths,
    std::unique_ptr<FormatData>& data) {
  VELOX_CHECK_NOT_NULL(stripe_);
  const auto& parquetSlot = static_cast<const ParquetSlot&>(slot);
  if (!data) {
    data = std::make_unique<EncodedFormatData>(
        parquetSlot.kind,
        parquetSlot.filter,
        parquetSlot.role,
        parquetSlot.isNested);
  }
  static_cast<EncodedFormatData&>(*data).bind(
      stripe_->numRows,
      stripeStream(parquetSlot, nestedLengths),
      std::move(levels),
      std::nullopt,
      pool());
}

namespace {

class ParquetStructColumnReader : public StructColumnReader {
 public:
  ParquetStructColumnReader(
      const TypePtr& requestedType,
      const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
      int32_t column,
      const ParquetSchema& schema,
      ParquetFormatParams& params,
      common::ScanSpec& scanSpec,
      Path& path,
      const DefinesMap& defines,
      bool isRoot)
      : StructColumnReader(
            requestedType,
            fileType,
            structOperand(defines, path, isRoot, params.isNested()),
            withColumn(params, column),
            scanSpec,
            isRoot),
        column_(column),
        schema_(schema),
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
    const auto childColumn = column_ < 0 || fileChildIdx < 0
        ? -1
        : schema_.columns()[column_].children[fileChildIdx];
    return ParquetFormatReader::build(
        requestedType,
        fileType,
        childColumn,
        schema_,
        params_,
        childSpec,
        path,
        defines);
  }

 private:
  static ParquetFormatParams& withColumn(
      ParquetFormatParams& params,
      int32_t column) {
    params.setColumn(column);
    return params;
  }

  // Index of the struct in ParquetSchema::columns(), -1 if not in the file.
  const int32_t column_;
  const ParquetSchema& schema_;
  ParquetFormatParams& params_;
};

// Reads an array or a map. The children read the elements of the selected
// rows.
class ParquetRepeatedColumnReader : public RepeatedColumnReader {
 public:
  ParquetRepeatedColumnReader(
      const TypePtr& requestedType,
      const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
      int32_t column,
      const ParquetSchema& schema,
      ParquetFormatParams& params,
      common::ScanSpec& scanSpec,
      Path& path,
      const DefinesMap& defines)
      : RepeatedColumnReader(
            requestedType,
            fileType,
            withColumn(params, column),
            scanSpec,
            path,
            defines),
        column_(column),
        schema_(schema),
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
    const auto childColumn = column_ < 0 || fileChildIdx < 0
        ? -1
        : schema_.columns()[column_].children[fileChildIdx];
    return ParquetFormatReader::build(
        requestedType,
        fileType,
        childColumn,
        schema_,
        params_,
        childSpec,
        path,
        defines);
  }

 private:
  static ParquetFormatParams& withColumn(
      ParquetFormatParams& params,
      int32_t column) {
    params.setColumn(column);
    return params;
  }

  // Index of the array or map in ParquetSchema::columns(), -1 if not in the
  // file.
  const int32_t column_;
  const ParquetSchema& schema_;
  ParquetFormatParams& params_;
};

} // namespace

// static
std::unique_ptr<ColumnReader> ParquetFormatReader::build(
    const TypePtr& requestedType,
    const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
    int32_t column,
    const ParquetSchema& schema,
    ParquetFormatParams& params,
    common::ScanSpec& scanSpec,
    std::vector<std::unique_ptr<common::Subfield::PathElement>>& path,
    const DefinesMap& defines,
    bool isRoot) {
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
      checkScalarType(*requestedType, *fileType->type(), scanSpec);
      params.setColumn(column);
      return std::make_unique<ColumnReader>(
          requestedType,
          fileType,
          ColumnReader::scalarOperand(defines, path, params),
          params,
          scanSpec);
    case TypeKind::ROW:
      return std::make_unique<ParquetStructColumnReader>(
          requestedType,
          fileType,
          column,
          schema,
          params,
          scanSpec,
          path,
          defines,
          isRoot);
    case TypeKind::MAP:
      if (!requestedType->isMap()) {
        VELOX_NYI(
            "Maps read as structs are not supported in the Wave Parquet reader: {}",
            scanSpec.fieldName());
      }
      [[fallthrough]];
    case TypeKind::ARRAY:
      return std::make_unique<ParquetRepeatedColumnReader>(
          requestedType,
          fileType,
          column,
          schema,
          params,
          scanSpec,
          path,
          defines);
    default:
      VELOX_NYI(
          "Type not supported in the Wave Parquet reader: {}",
          fileType->type()->toString());
  }
}

} // namespace facebook::velox::wave
