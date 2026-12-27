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
#include "velox/connectors/paimon/PaimonColumnsCaster.h"

#include "velox/common/base/BitUtil.h"
#include "velox/connectors/paimon/PaimonCast.h"
#include "velox/connectors/paimon/PaimonSpecialFields.h"
#include "velox/connectors/paimon/PaimonSplitReader.h"

namespace facebook::velox::connector::paimon {
namespace {

// Returns the type of the batches that the row reader returns when it reads
// 'columns' in their read types: 'outputType' with those columns in their
// read types, and then the columns of 'columns' that 'outputType' lacks, which
// the scan reads only to filter on.
RowTypePtr makeInputType(
    const std::vector<PaimonSchemaEvolution::CastColumn>& columns,
    const RowType& outputType) {
  auto names = outputType.names();
  auto types = outputType.children();
  for (const auto& column : columns) {
    const auto channel = outputType.getChildIdxIfExists(column.name);
    if (channel.has_value()) {
      // NOLINTNEXTLINE(facebook-hte-LocalUncheckedArrayBounds)
      types[*channel] = column.readType;
    } else {
      names.push_back(column.name);
      types.push_back(column.readType);
    }
  }
  return ROW(std::move(names), std::move(types));
}

} // namespace

PaimonColumnsCaster::PaimonColumnsCaster(
    std::vector<PaimonSchemaEvolution::CastColumn> columns,
    common::ScanSpec& scanSpec,
    const RowTypePtr& outputType)
    : outputType_(outputType),
      inputType_(makeInputType(columns, *outputType)),
      scanSpec_(scanSpec) {
  columns_.reserve(columns.size());
  for (auto& column : columns) {
    auto* spec = scanSpec.childByName(column.name);
    VELOX_CHECK_NOT_NULL(spec);
    spec->setFilterEnabled(false);
    // The two channels differ only for a column that the scan reads only to
    // filter on. The ScanSpec gives each column of the output type its position
    // there as its channel, and inputType() keeps the column at that position.
    // A column that only a filter uses has no channel and is not projected
    // out, so the row reader does not return it. Its filter must test the cast
    // values, so inputType() adds it after the output columns, and the reader
    // returns it there until the destructor restores its ScanSpec node.
    const auto originalChannel = spec->channel();
    const auto outputChannel = inputType_->getChildIdx(column.name);
    if (outputChannel >= outputType->size()) {
      VELOX_CHECK(!spec->projectOut());
      spec->setProjectOut(true);
      spec->setChannel(outputChannel);
    }
    columns_.push_back(
        {.column = std::move(column),
         .spec = spec,
         .outputChannel = outputChannel,
         .originalChannel = originalChannel});
  }
  // Each node of the ScanSpec caches whether it or a node below it has a
  // filter. The parents of the columns above can still cache that they have
  // one, and the readers would read them as filtered. The reset clears the
  // cache.
  scanSpec_.resetCachedValues(false);
}

PaimonColumnsCaster::~PaimonColumnsCaster() {
  for (const auto& column : columns_) {
    column.spec->setFilterEnabled(true);
    if (column.outputChannel >= outputType_->size()) {
      column.spec->setProjectOut(false);
      column.spec->setChannel(column.originalChannel);
    }
  }
  // Resets the cache again, so the next file of the scan tests the filters.
  scanSpec_.resetCachedValues(false);
}

RowTypePtr PaimonColumnsCaster::readType(const RowTypePtr& rowType) const {
  auto types = rowType->children();
  for (const auto& column : columns_) {
    const auto index = rowType->getChildIdxIfExists(column.column.name);
    VELOX_CHECK(index.has_value());
    // NOLINTNEXTLINE(facebook-hte-LocalUncheckedArrayBounds)
    types[*index] = column.column.readType;
  }
  return ROW(std::vector<std::string>(rowType->names()), std::move(types));
}

RowVectorPtr PaimonColumnsCaster::cast(
    const RowVector& input,
    memory::MemoryPool* pool) const {
  VELOX_CHECK_EQ(input.childrenSize(), inputType_->size());
  const auto numRows = input.size();
  std::vector<VectorPtr> children(
      input.children().begin(), input.children().begin() + outputType_->size());
  std::vector<uint64_t> passed(bits::nwords(numRows), ~0ULL);
  for (const auto& column : columns_) {
    auto values = column.column.name == PaimonSpecialFields::kRowKindColumn
        ? PaimonFileReader::rowKindStrings(
              *input.childAt(column.outputChannel), numRows, pool)
        : PaimonCast::cast(
              input.childAt(column.outputChannel),
              column.column.tableType,
              pool);
    column.spec->applyFilter(*values, numRows, passed.data());
    if (column.outputChannel < children.size()) {
      children[column.outputChannel] = std::move(values);
    }
  }
  const auto numPassed = bits::countBits(passed.data(), 0, numRows);
  if (numPassed < numRows) {
    auto indices = allocateIndices(numPassed, pool);
    auto* rawIndices = indices->asMutable<vector_size_t>();
    vector_size_t next{0};
    bits::forEachSetBit(passed.data(), 0, numRows, [&](vector_size_t row) {
      rawIndices[next++] = row;
    });
    for (auto& child : children) {
      child = BaseVector::wrapInDictionary(
          /*nulls=*/nullptr, indices, numPassed, std::move(child));
    }
  }
  return std::make_shared<RowVector>(
      pool, outputType_, /*nulls=*/nullptr, numPassed, std::move(children));
}

} // namespace facebook::velox::connector::paimon
