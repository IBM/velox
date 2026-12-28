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

#include "velox/dwio/nimble/selective/SelectiveNimbleIndexReader.h"

#include <folly/Conv.h>
#include <folly/coro/BlockingWait.h>
#include <algorithm>
#include <limits>
#include <optional>
#include <utility>

#include "velox/common/time/CpuWallTimer.h"
#include "velox/dwio/common/FlatMapHelper.h"
#include "velox/dwio/nimble/common/Exceptions.h"
#include "velox/dwio/nimble/common/SchemaReader.h"
#include "velox/dwio/nimble/common/SchemaUtils.h"
#include "velox/dwio/nimble/encodings/common/EncodingFactory.h"
#include "velox/dwio/nimble/index/ClusterIndex.h"
#include "velox/dwio/nimble/index/NimbleIndexProjector.h"
#include "velox/dwio/nimble/selective/ColumnReader.h"
#include "velox/dwio/nimble/selective/ReaderBase.h"
#include "velox/dwio/nimble/selective/RowSizeTracker.h"
#include "velox/dwio/nimble/tablet/DataInput.h"
#include "velox/serializers/KeyEncoder.h"
#include "velox/type/Filter.h"

namespace facebook::nimble {

using namespace facebook::velox;
using RuntimeCounter = velox::RuntimeCounter;

namespace detail {

// Where lookups through NimbleIndexProjector find one column of the output in
// the rows that the projector returns. The scan spec holds the rest: the
// constant columns and fields, and the fields that subfield pruning removes.
struct ProjectedColumn {
  // Name of the column in the file, which names it in the rows that the
  // projector returns. Empty for a constant column. The output can rename a
  // file column, as fileSchema() does.
  std::string fileName;

  // For a FlatMap column read as a struct, the key of each field of the output
  // struct in the struct that the projector returns, which names its fields
  // by the keys of the file: field "01" of an integer-keyed FlatMap is key "1".
  // Nullopt for a field that the scan spec makes constant or prunes. Empty for
  // other columns.
  std::vector<std::optional<std::string>> structFieldKeys;
};

} // namespace detail

namespace {

// Caps the stream bytes that a lookup through NimbleIndexProjector holds
// loaded at once, which would otherwise grow with the number of stripes that
// the keys of the lookup spread over. A load still takes at least one stripe.
constexpr uint64_t kMaxProjectorLoadBytes{256 << 20};

Encoding::Options encodingOptions(
    const TabletReader& tablet,
    const dwio::common::RowReaderOptions& rowOptions) {
  Encoding::Options options;
  options.useVarintRowCount = tablet.properties().compactRowCountEncoding();
  options.enableFsstDecodeCache = rowOptions.nimbleFsstDecodeRepeatedPayloads();
  return options;
}

// Converts nimble SortOrders to velox::core::SortOrders.
std::vector<velox::core::SortOrder> toVeloxSortOrders(
    const std::vector<SortOrder>& sortOrders,
    size_t numBoundColumns) {
  std::vector<velox::core::SortOrder> veloxSortOrders;
  veloxSortOrders.reserve(numBoundColumns);
  for (size_t i = 0; i < numBoundColumns; ++i) {
    veloxSortOrders.push_back(sortOrders[i].toVeloxSortOrder());
  }
  return veloxSortOrders;
}

// Returns an empty RowVector of 'type' for the column readers to read into. It
// holds a RowVector for each ROW field, recursively, since the struct readers
// fill the vector that they are given. The other fields get no vector: their
// readers set their own buffers, so empty vectors made up front would only add
// allocations that the read replaces. A FlatMap read as a struct has one field
// per key, so a lookup batch would make thousands of them per stripe fragment.
VectorPtr makeReadOutput(const TypePtr& type, memory::MemoryPool* pool) {
  const auto& rowType = type->asRow();
  std::vector<VectorPtr> children(rowType.size());
  for (size_t i = 0; i < children.size(); ++i) {
    if (rowType.childAt(i)->isRow()) {
      children[i] = makeReadOutput(rowType.childAt(i), pool);
    }
  }
  return std::make_shared<RowVector>(
      pool, type, /*nulls=*/nullptr, /*length=*/0, std::move(children));
}

// Returns true when 'spec' returns its own value as the file holds it, as
// encoding views do. Column readers apply pruning, element limits,
// transforms, extractions and delta updates, and encoding views do not. Leaves
// the filter and the nested specs of 'spec' to the caller.
bool returnsFileValue(const velox::common::ScanSpec& spec) {
  return spec.readFromFile() && spec.projectOut() && !spec.hasTransform() &&
      spec.extractionType() == velox::common::ScanSpec::ExtractionType::kNone &&
      spec.deltaUpdate() == nullptr &&
      spec.maxArrayElementsCount() == std::numeric_limits<vector_size_t>::max();
}

// Returns true when 'spec' and every spec nested in it return their values as
// the file holds them, with no filter. ScanSpec::hasFilter() skips filters on
// map keys, map values and array elements, which this does not.
bool returnsWholeFileValue(const velox::common::ScanSpec& spec) {
  if (spec.filter() != nullptr || !returnsFileValue(spec)) {
    return false;
  }
  for (const auto& child : spec.children()) {
    if (!returnsWholeFileValue(*child)) {
      return false;
    }
  }
  return true;
}

// Returns true when 'type', the type that a lookup reads a FlatMap of type
// 'map' as, is a struct of fields of the type of the values of the map, which
// is how NimbleIndexProjector returns a FlatMap read as a struct.
bool isStructOfMapValues(const velox::Type& type, const velox::Type& map) {
  if (!type.isRow()) {
    return false;
  }
  const auto& valueType = map.asMap().valueType();
  for (const auto& field : type.asRow().children()) {
    if (!(*field == *valueType)) {
      return false;
    }
  }
  return true;
}

// Returns the number of keys of 'flatMap'. The writer gives an empty FlatMap
// one child with an empty name, which is not a key of the map.
size_t numFlatMapKeys(const FlatMapType& flatMap) {
  if (flatMap.childrenCount() == 1 && flatMap.nameAt(0).empty()) {
    return 0;
  }
  return flatMap.childrenCount();
}

// Returns a subfield that projects the whole column 'name'.
Subfield columnSubfield(const std::string& name) {
  std::vector<std::unique_ptr<Subfield::PathElement>> path;
  path.emplace_back(std::make_unique<Subfield::NestedField>(name));
  return Subfield(std::move(path));
}

// Returns a subfield that projects the key 'key' of the FlatMap column 'name'.
Subfield flatMapKeySubfield(const std::string& name, const std::string& key) {
  std::vector<std::unique_ptr<Subfield::PathElement>> path;
  path.emplace_back(std::make_unique<Subfield::NestedField>(name));
  path.emplace_back(std::make_unique<Subfield::StringSubscript>(key));
  return Subfield(std::move(path));
}

// Returns true when 'key', a key of a FlatMap, passes 'filter', with the key
// parsed as a 'T', as column readers parse and test it.
template <typename T>
bool keyPassesFilter(
    const velox::common::Filter& filter,
    std::string_view key) {
  return velox::common::applyFilter(
      filter, dwio::common::flatmap::parseKeyValue<T>(key).get());
}

// Adds a subfield to 'subfields' for each key of 'flatMap', the FlatMap column
// 'name' that 'columnSpec' reads as a MAP with keys of 'keyKind', that passes
// the filter on its keys. Subfield pruning of a map, such as features[3],
// reaches the reader as that filter, and column readers read those keys only.
// Adds every key when no filter prunes them. Returns false when no key passes,
// or when 'columnSpec' prunes the values of the map, which encoding views do
// not.
bool addFlatMapKeySubfields(
    const std::string& name,
    const FlatMapType& flatMap,
    TypeKind keyKind,
    const velox::common::ScanSpec& columnSpec,
    std::vector<Subfield>& subfields) {
  const velox::common::Filter* keysFilter{nullptr};
  for (const auto& child : columnSpec.children()) {
    const auto& childName = child->fieldName();
    if (childName == velox::common::ScanSpec::kMapKeysFieldName) {
      if (!returnsFileValue(*child) || !child->children().empty()) {
        return false;
      }
      keysFilter = child->filter();
    } else if (
        childName != velox::common::ScanSpec::kMapValuesFieldName ||
        !returnsWholeFileValue(*child)) {
      return false;
    }
  }

  bool (*passes)(const velox::common::Filter&, std::string_view){nullptr};
  if (keysFilter != nullptr) {
    // The default case handles the kinds that FlatMap keys do not have.
    // @lint-ignore CLANGTIDY clang-diagnostic-switch-enum
    switch (keyKind) {
      case TypeKind::TINYINT:
        passes = keyPassesFilter<int8_t>;
        break;
      case TypeKind::SMALLINT:
        passes = keyPassesFilter<int16_t>;
        break;
      case TypeKind::INTEGER:
        passes = keyPassesFilter<int32_t>;
        break;
      case TypeKind::BIGINT:
        passes = keyPassesFilter<int64_t>;
        break;
      case TypeKind::VARCHAR:
      case TypeKind::VARBINARY:
        passes = keyPassesFilter<StringView>;
        break;
      default:
        return false;
    }
  }
  const auto numSubfields = subfields.size();
  const auto numKeys = numFlatMapKeys(flatMap);
  for (size_t i = 0; i < numKeys; ++i) {
    const auto& key = flatMap.nameAt(i);
    if (passes == nullptr || passes(*keysFilter, key)) {
      subfields.push_back(flatMapKeySubfield(name, key));
    }
  }
  return subfields.size() > numSubfields;
}

// Returns 'field', the name of a field of a struct that reads a FlatMap with
// integer keys, spelled as the file spells the key that column readers read
// for it: they parse the name, so field "01" reads key 1. Returns nullopt for
// a name that does not parse as a 'T'.
template <typename T>
std::optional<std::string> integerKey(std::string_view field) {
  const auto key = folly::tryTo<T>(field);
  if (key.hasError()) {
    return std::nullopt;
  }
  return folly::to<std::string>(static_cast<int64_t>(key.value()));
}

// Returns the key of a FlatMap with keys of 'keyKind' that column readers read
// for 'field', the name of a field of the struct that reads the FlatMap.
// Returns nullopt when column readers cannot read a key for the field.
std::optional<std::string> structFieldKey(
    std::string_view field,
    TypeKind keyKind) {
  // The default case handles the kinds that FlatMap keys do not have.
  // @lint-ignore CLANGTIDY clang-diagnostic-switch-enum
  switch (keyKind) {
    case TypeKind::TINYINT:
      return integerKey<int8_t>(field);
    case TypeKind::SMALLINT:
      return integerKey<int16_t>(field);
    case TypeKind::INTEGER:
      return integerKey<int32_t>(field);
    case TypeKind::BIGINT:
      return integerKey<int64_t>(field);
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY:
      return std::string(field);
    default:
      return std::nullopt;
  }
}

// Adds a subfield to 'subfields' for each key of the FlatMap column 'name' with
// keys of 'keyKind' that a field of 'fields', the struct that 'columnSpec'
// reads the column as, asks for. Sets 'structFieldKeys' to the key of each
// field, or to nullopt for a field that the scan spec makes constant or prunes.
// Returns false when a field prunes values nested in its key or names no key,
// or when no field reads a key.
bool addStructFieldSubfields(
    const std::string& name,
    TypeKind keyKind,
    const velox::RowType& fields,
    const velox::common::ScanSpec& columnSpec,
    std::vector<Subfield>& subfields,
    std::vector<std::optional<std::string>>& structFieldKeys) {
  folly::F14FastSet<std::string> keys;
  structFieldKeys.assign(fields.size(), std::nullopt);
  for (column_index_t i = 0; i < fields.size(); ++i) {
    const auto* fieldSpec = columnSpec.childByName(fields.nameOf(i));
    NIMBLE_CHECK_NOT_NULL(
        fieldSpec, "Struct field has no scan spec: {}", fields.nameOf(i));
    if (!fieldSpec->projectOut() || fieldSpec->isConstant()) {
      continue;
    }
    if (!returnsWholeFileValue(*fieldSpec)) {
      return false;
    }
    auto key = structFieldKey(fields.nameOf(i), keyKind);
    if (!key.has_value()) {
      return false;
    }
    if (keys.insert(*key).second) {
      subfields.push_back(flatMapKeySubfield(name, *key));
    }

    // The assign() above gives 'structFieldKeys' an entry for each field.
    // @lint-ignore CLANGTIDY facebook-hte-ParameterUncheckedArrayBounds
    structFieldKeys[i] = std::move(key);
  }
  return !keys.empty();
}

} // namespace

velox::RowTypePtr SelectiveNimbleIndexReader::adaptOutputTypeForReader(
    const velox::RowTypePtr& outputType,
    const velox::RowTypePtr& fileType,
    const velox::common::ScanSpec& scanSpec) {
  auto columnNames = outputType->names();
  auto columnTypes = outputType->children();
  bool adapted = false;
  for (size_t i = 0; i < outputType->size(); ++i) {
    const auto* childSpec = scanSpec.childByName(outputType->nameOf(i));
    // fileTypeIdx may be nullopt when the column exists in the output schema
    // but not in the file schema (schema evolution).
    const auto fileTypeIdx =
        fileType->getChildIdxIfExists(outputType->nameOf(i));
    if (childSpec != nullptr && childSpec->isFlatMapAsStruct() &&
        fileTypeIdx.has_value()) {
      // Flatmap-as-struct: use the file's MAP type so the column reader knows
      // the physical format. The ScanSpec's isFlatMapAsStruct flag tells the
      // reader to produce struct output.
      NIMBLE_CHECK(
          outputType->childAt(i)->isRow() &&
          fileType->childAt(*fileTypeIdx)->isMap());
      columnTypes[i] = fileType->childAt(*fileTypeIdx);
      adapted = true;
    }
  }

  // Adds the columns that 'scanSpec' reads only for their filters, with their
  // file types, so that the column readers can read them. An index lookup
  // leaves them out of its output type, as an index join does with a filter
  // on a column that the query does not return. Their specs have no output
  // channel, so the readers fill only the columns of 'outputType'.
  for (const auto& childSpec : scanSpec.children()) {
    if (childSpec->projectOut() || childSpec->isConstant() ||
        outputType->containsChild(childSpec->fieldName())) {
      continue;
    }
    const auto fileTypeIdx =
        fileType->getChildIdxIfExists(childSpec->fieldName());
    if (fileTypeIdx.has_value()) {
      columnNames.push_back(childSpec->fieldName());
      columnTypes.push_back(fileType->childAt(*fileTypeIdx));
      adapted = true;
    }
  }
  return adapted ? velox::ROW(std::move(columnNames), std::move(columnTypes))
                 : outputType;
}

void SelectiveNimbleIndexReader::RequestState::incPendingStripes() {
  ++pendingStripes;
}

void SelectiveNimbleIndexReader::RequestState::decPendingStripes() {
  NIMBLE_CHECK_GT(pendingStripes, 0);
  --pendingStripes;
}

std::string SelectiveNimbleIndexReader::ReadSegment::toString() const {
  std::string requestIndicesStr;
  for (size_t i = 0; i < requestIndices.size(); ++i) {
    if (i > 0) {
      requestIndicesStr += ", ";
    }
    requestIndicesStr += std::to_string(requestIndices[i]);
  }
  return fmt::format(
      "ReadSegment{{rowRange: {}, requestIndices: [{}]}}",
      rowRange.toString(),
      requestIndicesStr);
}

void SelectiveNimbleIndexReader::OutputChunk::dropRef() {
  NIMBLE_CHECK_GT(refCount, 0);
  if (--refCount == 0) {
    data.reset();
  }
}

void SelectiveNimbleIndexReader::ProjectionContext::clear() {
  rows.reset();
  requestRows.clear();
  nextRequest = 0;
  nextRow = 0;
  lastRequest = -1;
}

SelectiveNimbleIndexReader::SelectiveNimbleIndexReader(
    std::shared_ptr<ReaderBase> readerBase,
    const dwio::common::RowReaderOptions& options)
    : readerBase_(std::move(readerBase)),
      options_(options),
      encodingFactory_(
          std::make_unique<const EncodingFactory>(
              encodingOptions(readerBase_->tablet(), options))),
      rowSizeTracker_(
          std::make_unique<RowSizeTracker>(readerBase_->fileSchemaWithId())),
      hasFilters_(readerBase_->scanSpec()->hasFilter()),
      outputType_(
          options.requestedType() ? options.requestedType()
                                  : readerBase_->fileSchema()),
      fileOutputType_(adaptOutputTypeForReader(
          outputType_,
          readerBase_->fileSchema(),
          *readerBase_->scanSpec())),
      clusterIndex_{readerBase_->tablet().clusterIndex()},
      numStripes_{static_cast<int32_t>(readerBase_->tablet().stripeCount())},
      streams_{readerBase_},
      stats_{
          {std::string(dwio::common::IndexReader::kIndexStripeLoadWallNanos),
           velox::RuntimeMetric(velox::RuntimeCounter::Unit::kNanos)},
          {std::string(dwio::common::IndexReader::kIndexStripeLoadCpuNanos),
           velox::RuntimeMetric(velox::RuntimeCounter::Unit::kNanos)},
          {std::string(dwio::common::IndexReader::kIndexDataDecodeWallNanos),
           velox::RuntimeMetric(velox::RuntimeCounter::Unit::kNanos)},
          {std::string(dwio::common::IndexReader::kIndexDataDecodeCpuNanos),
           velox::RuntimeMetric(velox::RuntimeCounter::Unit::kNanos)},
      } {
  initIndexProjector();
}

SelectiveNimbleIndexReader::~SelectiveNimbleIndexReader() {
  columnReader_.reset();
}

void SelectiveNimbleIndexReader::startLookup(
    const velox::serializer::IndexBounds& indexBounds,
    const Options& options) {
  reset();

  numRequests_ = indexBounds.numRows();
  // Encode the index bounds.
  encodedKeyBounds_ = encodeIndexBounds(indexBounds);
  NIMBLE_CHECK_EQ(
      encodedKeyBounds_.size(),
      numRequests_,
      "Encoded key bounds size mismatch");

  // Cache options for use during output tracking.
  requestOptions_ = options;
  if (projector_ != nullptr) {
    addStat(
        dwio::common::IndexReader::kNumIndexLookupRequests,
        static_cast<int64_t>(numRequests_));
    projectLookup();
    return;
  }

  // Build stripe to request mapping.
  resolveRequestStripes();

  // Initialize request output tracking.
  nextOutputRequest_ = 0;
  lastReadyOutputRequest_ = -1;
  readyOutputRows_ = 0;

  // Report lookup stats.
  addStat(dwio::common::IndexReader::kNumIndexLookupRequests, numRequests_);
  addStat(dwio::common::IndexReader::kNumIndexLookupStripes, stripes_.size());
}

bool SelectiveNimbleIndexReader::hasNext() const {
  if (projector_ != nullptr) {
    return numRequests_ > 0 &&
        projectionContext_.nextRequest <= projectionContext_.lastRequest;
  }
  return numRequests_ > 0 &&
      (stripeIndex_ < stripes_.size() || readyOutputRows_ > 0 ||
       nextOutputRequest_ <= lastReadyOutputRequest_);
}

std::unique_ptr<connector::IndexSource::Result>
SelectiveNimbleIndexReader::next(vector_size_t maxOutputRows) {
  NIMBLE_CHECK_GT(numRequests_, 0, "No lookup in progress");
  if (projector_ != nullptr) {
    return nextWithProjector(maxOutputRows);
  }

  // Process stripes until we can produce output or finish.
  while (stripeIndex_ < stripes_.size() && !canProduceOutput(maxOutputRows)) {
    if (!loadStripe()) {
      continue;
    }
    NIMBLE_CHECK(stripeLoaded_);

    // Process segments within this stripe.
    while (readSegmentIndex_ < readSegments_.size() &&
           !canProduceOutput(maxOutputRows)) {
      auto& segment = readSegments_[readSegmentIndex_];
      RowVectorPtr segmentOutput;
      const uint64_t readRows = readStripeFragment(segmentOutput);
      NIMBLE_CHECK_EQ(readRows, segment.rowRange.numRows());
      addStripeSegmentOutput(segment, segmentOutput);
      advanceStripeReadSegment();
    }

    advanceStripe();
  }

  return produceOutput();
}

std::vector<velox::serializer::EncodedKeyBounds>
SelectiveNimbleIndexReader::encodeIndexBounds(
    const velox::serializer::IndexBounds& indexBounds) {
  NIMBLE_CHECK_NOT_NULL(clusterIndex_);
  if (keyEncoder_ == nullptr) {
    const auto& sortOrders = clusterIndex_->sortOrders();
    keyEncoder_ = velox::serializer::KeyEncoder::create(
        indexBounds.indexColumns,
        asRowType(indexBounds.type()),
        toVeloxSortOrders(sortOrders, indexBounds.indexColumns.size()),
        readerBase_->pool());
  }
  return keyEncoder_->encodeIndexBounds(indexBounds);
}

void SelectiveNimbleIndexReader::resolveRequestStripes() {
  NIMBLE_CHECK(stripes_.empty());
  NIMBLE_CHECK(stripeToRequests_.empty());
  requestStates_.resize(numRequests_);

  const auto& tablet = readerBase_->tablet();

  // Batch lookup all requests at once.
  const auto result = clusterIndex_->lookup(
      *index::IndexLookup::LookupRequest::rangeScan(encodedKeyBounds_));

  uint64_t numMatchedRows = 0;
  for (size_t requestIdx = 0; requestIdx < numRequests_; ++requestIdx) {
    const auto locations = result[requestIdx];
    if (locations.empty()) {
      continue;
    }

    NIMBLE_CHECK_EQ(
        locations.size(),
        1,
        "Cluster index returned multiple ranges for one request");
    numMatchedRows += locations[0].numRows();
    requestStates_[requestIdx].rowRange = locations[0];

    const auto startStripe =
        static_cast<int32_t>(tablet.rowToStripe(locations[0].startRow));
    const auto endStripe =
        static_cast<int32_t>(tablet.rowToStripe(locations[0].endRow - 1) + 1);
    NIMBLE_CHECK_LE(endStripe, numStripes_);
    NIMBLE_CHECK_LT(startStripe, endStripe);

    // Add stripes to the mapping.
    // For no-filter case, we can prune stripes based on exact row counts
    // since input rows == output rows. We compute the exact row count per
    // stripe by intersecting the file-level row range with the stripe
    // boundaries. For filter case, we cannot prune stripes since we don't
    // know output rows ahead of time. Instead, truncation based on actual
    // output rows happens during output tracking in
    // trackStripeSegmentOutputRefs().
    const auto& rowRange = requestStates_[requestIdx].rowRange;
    uint64_t accumulatedRows = 0;
    for (uint32_t stripe = startStripe; stripe < endStripe; ++stripe) {
      stripeToRequests_[stripe].push_back(requestIdx);
      requestStates_[requestIdx].incPendingStripes();

      if (!hasFilters_ && requestOptions_.maxRowsPerRequest > 0) {
        NIMBLE_CHECK_LT(accumulatedRows, requestOptions_.maxRowsPerRequest);
        accumulatedRows += stripeRowRange(stripe, rowRange).numRows();
        if (accumulatedRows >= requestOptions_.maxRowsPerRequest) {
          break;
        }
      }
    }
  }

  // Collect and sort unique stripes.
  stripes_.reserve(stripeToRequests_.size());
  uint64_t numScannedRows = 0;
  for (const auto& [stripe, _] : stripeToRequests_) {
    stripes_.push_back(stripe);
    numScannedRows += stripeRowCount(stripe);
  }
  std::sort(stripes_.begin(), stripes_.end());

  addStat(dwio::common::IndexReader::kNumIndexScannedRows, numScannedRows);
  addStat(dwio::common::IndexReader::kNumIndexMatchedRows, numMatchedRows);
}

bool SelectiveNimbleIndexReader::loadStripe() {
  if (stripeLoaded_) {
    return true;
  }
  // Skip stripes if all requests have been removed due to stripe pruning.
  while (stripeIndex_ < stripes_.size()) {
    const uint32_t stripeIndex = stripes_[stripeIndex_];
    auto it = stripeToRequests_.find(stripeIndex);
    NIMBLE_CHECK(it != stripeToRequests_.end());
    if (it->second.empty()) {
      ++stripeIndex_;
      continue;
    }
    prepareStripeReading(stripeIndex);
    NIMBLE_CHECK(!readSegments_.empty());
    stripeLoaded_ = true;
    return true;
  }
  return false;
}

void SelectiveNimbleIndexReader::prepareStripeReading(uint32_t stripeIndex) {
  readSegments_.clear();
  readSegmentIndex_ = 0;

  auto it = stripeToRequests_.find(stripeIndex);
  NIMBLE_CHECK(it != stripeToRequests_.end());
  NIMBLE_CHECK(!it->second.empty());

  auto& requestIndices = it->second;

  // Load the stripe and build column reader.
  initStripeColumnReader(stripeIndex);

  // Compute stripe-relative row ranges from cached file-level row ranges.
  std::vector<RowRange> stripeRowRanges;
  stripeRowRanges.reserve(requestIndices.size());
  for (vector_size_t requestIndex : requestIndices) {
    stripeRowRanges.emplace_back(
        stripeRowRange(stripeIndex, requestStates_[requestIndex].rowRange));
  }

  // Filter out empty ranges and store per-request row ranges.
  // For no-filter case, also truncate row ranges based on
  // requestOptions_.maxRowsPerRequest since input rows == output rows.
  std::vector<std::pair<vector_size_t, RowRange>> requestRanges;
  requestRanges.reserve(requestIndices.size());
  for (size_t i = 0; i < requestIndices.size(); ++i) {
    auto& state = requestStates_[requestIndices[i]];
    NIMBLE_CHECK_GT(state.pendingStripes, 0);
    state.stripeRowRange = stripeRowRanges[i];
    NIMBLE_CHECK(
        !state.stripeRowRange.empty(),
        "Stripe row range should not be empty for a mapped request");

    // For no-filter case, truncate row range if accumulated output would
    // exceed requestOptions_.maxRowsPerRequest. This avoids reading
    // unnecessary data.
    if (!hasFilters_ && requestOptions_.maxRowsPerRequest > 0) {
      NIMBLE_CHECK_GT(requestOptions_.maxRowsPerRequest, state.outputRows);
      const auto remainingRows =
          requestOptions_.maxRowsPerRequest - state.outputRows;
      if (state.stripeRowRange.numRows() >=
          static_cast<vector_size_t>(remainingRows)) {
        state.stripeRowRange.endRow =
            state.stripeRowRange.startRow + remainingRows;
      }
    }

    requestRanges.emplace_back(requestIndices[i], state.stripeRowRange);
  }
  buildStripeReadSegments(requestRanges);
}

void SelectiveNimbleIndexReader::buildStripeReadSegments(
    const std::vector<std::pair<vector_size_t, RowRange>>& requestRanges) {
  if (!hasFilters_) {
    mergeStripeRowRanges(requestRanges);
  } else {
    splitStripeRowRanges(requestRanges);
  }
  NIMBLE_CHECK(!readSegments_.empty());
  addStat(
      dwio::common::IndexReader::kNumIndexLookupReadSegments,
      readSegments_.size());

  readSegmentIndex_ = 0;
  prepareStripeSegmentRead();
}

void SelectiveNimbleIndexReader::mergeStripeRowRanges(
    const std::vector<std::pair<vector_size_t, RowRange>>& requestRanges) {
  NIMBLE_CHECK(!hasFilters_);
  // No filter case: merge row ranges for efficient reading with seek.
  // Each request will reference the appropriate portion of the merged read.

  // Sort ranges by start row.
  std::vector<RowRange> sortedRanges;
  sortedRanges.reserve(requestRanges.size());
  for (const auto& [_, range] : requestRanges) {
    sortedRanges.push_back(range);
  }
  std::sort(
      sortedRanges.begin(),
      sortedRanges.end(),
      [](const auto& a, const auto& b) { return a.startRow < b.startRow; });

  // Merge overlapping ranges.
  std::vector<RowRange> mergedRanges;
  RowRange current = sortedRanges[0];
  for (size_t i = 1; i < sortedRanges.size(); ++i) {
    const auto& range = sortedRanges[i];
    if (range.startRow <= current.endRow) {
      current.endRow = std::max(current.endRow, range.endRow);
    } else {
      mergedRanges.push_back(current);
      current = range;
    }
  }
  mergedRanges.push_back(current);

  // Create one read segment per merged range.
  // Each segment references all requests that overlap with it.
  for (const auto& mergedRange : mergedRanges) {
    ReadSegment segment;
    segment.rowRange = mergedRange;
    for (const auto& [requestIdx, range] : requestRanges) {
      // Check if merged range contains the request range.
      if (mergedRange.contains(range)) {
        segment.requestIndices.push_back(requestIdx);
      }
    }
    // Each merged range must have at least one contained request.
    NIMBLE_CHECK(
        !segment.requestIndices.empty(),
        "Merged range [{}, {}) has no contained requests",
        mergedRange.startRow,
        mergedRange.endRow);
    readSegments_.push_back(std::move(segment));
  }
}

void SelectiveNimbleIndexReader::splitStripeRowRanges(
    const std::vector<std::pair<vector_size_t, RowRange>>& requestRanges) {
  NIMBLE_CHECK(hasFilters_);
  // Filter case: split overlapping ranges into non-overlapping segments.
  // Example: [0,100) and [50,150) -> [0,50), [50,100), [100,150)
  // Each segment is read separately, and requests reference their segments.

  // Collect all unique boundary points.
  std::vector<uint32_t> boundaries;
  boundaries.reserve(requestRanges.size() * 2);
  for (const auto& [_, range] : requestRanges) {
    boundaries.push_back(range.startRow);
    boundaries.push_back(range.endRow);
  }
  std::sort(boundaries.begin(), boundaries.end());
  boundaries.erase(
      std::unique(boundaries.begin(), boundaries.end()), boundaries.end());

  // Create segments from consecutive boundary points.
  for (size_t i = 0; i + 1 < boundaries.size(); ++i) {
    RowRange segmentRange{boundaries[i], boundaries[i + 1]};
    NIMBLE_CHECK(!segmentRange.empty());

    // Find which requests contain this segment.
    std::vector<vector_size_t> segmentRequestIndices;
    for (const auto& [requestIdx, range] : requestRanges) {
      if (range.contains(segmentRange)) {
        segmentRequestIndices.push_back(requestIdx);
      }
    }

    // Skip segments in gaps between non-overlapping request ranges.
    if (segmentRequestIndices.empty()) {
      continue;
    }
    ReadSegment segment;
    segment.rowRange = segmentRange;
    segment.requestIndices = std::move(segmentRequestIndices);
    readSegments_.push_back(std::move(segment));
  }
}

void SelectiveNimbleIndexReader::initStripeColumnReader(uint32_t stripeIndex) {
  // advanceStripe() and reset() destroy the tree of the earlier stripe, which
  // puts its FlatMap key readers in 'flatMapKeyNodePool_' for this tree to
  // rebind.
  NIMBLE_CHECK_NULL(
      columnReader_, "The tree of the earlier stripe must be destroyed first.");
  addStat(dwio::common::RowReader::kNumStripeLoads, 1);
  loadedStripes_.insert(stripeIndex);

  CpuWallTiming timing;
  {
    CpuWallTimer timer(timing);

    // buildColumnReader() rebinds the kept FlatMap key readers to the stripe
    // that 'streams_' reads, so move 'streams_' there first.
    streams_.setStripe(stripeIndex);
    NimbleParams params(
        *readerBase_->pool(),
        splitStats_,
        readerBase_->nimbleSchema(),
        streams_,
        options_.trackRowSize() ? rowSizeTracker_.get() : nullptr,
        *encodingFactory_,
        options_.preserveFlatMapsInMemory(),
        /*nimblePreserveDictionaryEncoding=*/false,
        /*lazyIoColumns=*/nullptr,
        /*lazyColumnIo=*/false,
        /*dictionaryAwareReads=*/options_.nimbleDictionaryAwareReads(),
        /*scanFastPath=*/options_.nimbleScanFastPath(),
        &flatMapKeyNodePool_,
        // produceOutput() copies every row right away, so fields read eagerly.
        /*generateLazyChildren=*/false,
        /*deferredDecoding=*/options_.nimbleDeferredDecoding());

    columnReader_ = buildColumnReader(
        fileOutputType_,
        readerBase_->fileSchemaWithId(),
        params,
        *readerBase_->scanSpec(),
        true);
    rowSizeTracker_->finalizeProjection();
    columnReader_->setIsTopLevel();

    streams_.load();
  }
  addStat(
      dwio::common::IndexReader::kIndexStripeLoadWallNanos, timing.wallNanos);
  addStat(dwio::common::IndexReader::kIndexStripeLoadCpuNanos, timing.cpuNanos);
}

uint64_t SelectiveNimbleIndexReader::readStripeFragment(RowVectorPtr& output) {
  if (readSegmentIndex_ >= readSegments_.size()) {
    return 0;
  }

  const auto& segment = readSegments_[readSegmentIndex_];
  const auto rowsToRead = segment.rowRange.endRow - segment.rowRange.startRow;
  NIMBLE_CHECK_GT(rowsToRead, 0);

  VectorPtr readOutput = makeReadOutput(outputType_, readerBase_->pool());
  CpuWallTiming timing;
  {
    CpuWallTimer timer(timing);
    columnReader_->next(rowsToRead, readOutput, /*mutation=*/nullptr);
  }
  addStat(
      dwio::common::IndexReader::kIndexDataDecodeWallNanos, timing.wallNanos);
  addStat(dwio::common::IndexReader::kIndexDataDecodeCpuNanos, timing.cpuNanos);
  if (readOutput->size() > 0) {
    readOutput->loadedVector();
  }
  output = checkedPointerCast<RowVector>(readOutput);
  return rowsToRead;
}

void SelectiveNimbleIndexReader::advanceStripeReadSegment() {
  ++readSegmentIndex_;
  prepareStripeSegmentRead();
}

void SelectiveNimbleIndexReader::prepareStripeSegmentRead() {
  if (readSegmentIndex_ < readSegments_.size()) {
    columnReader_->seekTo(
        readSegments_[readSegmentIndex_].rowRange.startRow,
        /*readsNullsOnly=*/false);
  }
}

void SelectiveNimbleIndexReader::advanceStripe() {
  if (readSegmentIndex_ >= readSegments_.size()) {
    ++stripeIndex_;
    stripeLoaded_ = false;
    readSegments_.clear();
    readSegmentIndex_ = 0;
    columnReader_.reset();
  }
}

bool SelectiveNimbleIndexReader::canProduceOutput(
    vector_size_t maxOutputRows) const {
  return readyOutputRows_ >= maxOutputRows;
}

void SelectiveNimbleIndexReader::addStripeSegmentOutput(
    const ReadSegment& segment,
    RowVectorPtr output) {
  NIMBLE_CHECK_NOT_NULL(output);
  const auto outputRows = output->size();
  if (outputRows == 0) {
    updatePendingStripes(segment);
  } else {
    outputSegments_.emplace_back(std::move(output));
    const size_t outputIndex = outputSegments_.size() - 1;
    trackStripeSegmentOutputRefs(segment, outputIndex, outputRows);
    NIMBLE_CHECK_GT(outputSegments_[outputIndex].refCount, 0);
  }
  updateReadyOutputRequests();
}

void SelectiveNimbleIndexReader::trackStripeSegmentOutputRefs(
    const ReadSegment& segment,
    size_t outputIndex,
    vector_size_t outputRows) {
  NIMBLE_CHECK_GT(outputRows, 0);
  const auto startRow = segment.rowRange.startRow;
  const auto readRows = segment.rowRange.numRows();

  if (!hasFilters_) {
    // No filter: outputRows == readRows. Each request extracts its portion
    // based on its row range. Row range truncation is already done in
    // prepareStripeReading.
    NIMBLE_CHECK_EQ(outputRows, readRows);
    const auto readEndRow = segment.rowRange.endRow;
    for (vector_size_t requestIdx : segment.requestIndices) {
      auto& state = requestStates_[requestIdx];
      const auto& stripeRange = state.stripeRowRange;
      const auto overlapStart = std::max(startRow, stripeRange.startRow);
      const auto overlapEnd = std::min(readEndRow, stripeRange.endRow);
      const auto overlapRows = overlapEnd - overlapStart;

      state.outputRefs.emplace_back(
          RequestState::OutputReference{
              outputIndex,
              RowRange{overlapStart - startRow, overlapEnd - startRow}});
      outputSegments_[outputIndex].addRef();
      state.outputRows += overlapRows;
      VELOX_DCHECK(
          requestOptions_.maxRowsPerRequest == 0 ||
              state.outputRows <= requestOptions_.maxRowsPerRequest,
          "Output rows {} exceeds maxRowsPerRequest {} for request {}",
          state.outputRows,
          requestOptions_.maxRowsPerRequest,
          requestIdx);
    }
  } else {
    // With filter: outputRows <= readRows. Each request in the segment
    // gets the filtered output. Apply truncation if
    // requestOptions_.maxRowsPerRequest is set.
    NIMBLE_CHECK_LE(outputRows, readRows);

    for (vector_size_t requestIdx : segment.requestIndices) {
      auto& state = requestStates_[requestIdx];

      // Calculate how many rows to add, respecting the limit.
      auto rowsToAdd = outputRows;
      if (requestOptions_.maxRowsPerRequest > 0) {
        if (requestOptions_.maxRowsPerRequest == state.outputRows) {
          continue;
        }
        const auto remainingRows =
            requestOptions_.maxRowsPerRequest - state.outputRows;
        if (outputRows >= static_cast<vector_size_t>(remainingRows)) {
          rowsToAdd = remainingRows;
          removeRequestFromSubsequentStripes(requestIdx, stripeIndex_ + 1);
        }
      }

      state.outputRefs.emplace_back(
          RequestState::OutputReference{
              outputIndex, RowRange{0, static_cast<uint32_t>(rowsToAdd)}});
      outputSegments_[outputIndex].addRef();
      state.outputRows += rowsToAdd;
    }
  }
  updatePendingStripes(segment);
}

void SelectiveNimbleIndexReader::updatePendingStripes(
    const ReadSegment& segment) {
  for (vector_size_t requestIdx : segment.requestIndices) {
    const auto& stripeRange = requestStates_[requestIdx].stripeRowRange;
    if (segment.rowRange.endRow >= stripeRange.endRow) {
      --requestStates_[requestIdx].pendingStripes;
    }
  }
}

void SelectiveNimbleIndexReader::updateReadyOutputRequests() {
  for (auto i = lastReadyOutputRequest_ + 1;
       i < static_cast<vector_size_t>(numRequests_);
       ++i) {
    if (requestStates_[i].pendingStripes != 0) {
      break;
    }
    lastReadyOutputRequest_ = i;
    readyOutputRows_ += requestStates_[i].outputRows;
    // Skip empty output request.
    if (requestStates_[i].empty() && i == nextOutputRequest_) {
      ++nextOutputRequest_;
    }
  }
}

std::unique_ptr<connector::IndexSource::Result>
SelectiveNimbleIndexReader::produceOutput() {
  if (readyOutputRows_ == 0) {
    NIMBLE_CHECK_EQ(stripeIndex_, stripes_.size());
    reset();
    return nullptr;
  }

  NIMBLE_CHECK_LE(nextOutputRequest_, lastReadyOutputRequest_);

  // Count total output rows from all ready requests.
  vector_size_t totalOutputRows = 0;
  for (auto i = nextOutputRequest_; i <= lastReadyOutputRequest_; ++i) {
    totalOutputRows += requestStates_[i].outputRows;
  }
  NIMBLE_CHECK_EQ(totalOutputRows, readyOutputRows_);

  // Allocate output buffers for all ready requests.
  RowVectorPtr output = BaseVector::create<RowVector>(
      outputType_, totalOutputRows, readerBase_->pool());
  auto inputHits = AlignedBuffer::allocate<vector_size_t>(
      totalOutputRows, readerBase_->pool());
  auto* rawInputHits = inputHits->asMutable<vector_size_t>();

  // Build output for all ready requests. Collects the rows that each output
  // chunk gives, indexed like 'outputSegments_', so that one copyRanges() call
  // per chunk grows the nested children of 'output' once instead of once per
  // request.
  std::vector<std::vector<BaseVector::CopyRange>> chunkRanges(
      outputSegments_.size());
  vector_size_t outputOffset = 0;
  for (auto requestIdx = nextOutputRequest_;
       requestIdx <= lastReadyOutputRequest_;
       ++requestIdx) {
    const auto& state = requestStates_[requestIdx];
    if (state.empty()) {
      continue;
    }

    for (const auto& ref : state.outputRefs) {
      const auto numRows = static_cast<vector_size_t>(
          ref.rowRange.endRow - ref.rowRange.startRow);
      chunkRanges[ref.chunkIndex].push_back({
          static_cast<vector_size_t>(ref.rowRange.startRow),
          outputOffset,
          numRows,
      });

      // Fill inputHits with the request index for each output row.
      std::fill(
          rawInputHits + outputOffset,
          rawInputHits + outputOffset + numRows,
          requestIdx);

      outputOffset += numRows;
    }
  }
  NIMBLE_CHECK_EQ(outputOffset, totalOutputRows);

  for (size_t chunkIndex = 0; chunkIndex < chunkRanges.size(); ++chunkIndex) {
    const auto& ranges = chunkRanges[chunkIndex];
    if (ranges.empty()) {
      continue;
    }
    auto& chunk = outputSegments_[chunkIndex];
    output->copyRanges(chunk.data.get(), ranges);
    for (size_t i = 0; i < ranges.size(); ++i) {
      chunk.dropRef();
    }
  }

  nextOutputRequest_ = lastReadyOutputRequest_ + 1;
  readyOutputRows_ = 0;
  return std::make_unique<connector::IndexSource::Result>(
      std::move(inputHits), std::move(output));
}

void SelectiveNimbleIndexReader::removeRequestFromSubsequentStripes(
    velox::vector_size_t requestIdx,
    size_t startStripeIdx) {
  auto& state = requestStates_[requestIdx];
  // We must have at least one pending stripe (the current stripe) that will
  // be processed. We only remove from subsequent stripes.
  NIMBLE_CHECK_GE(state.pendingStripes, 1);
  for (size_t i = startStripeIdx;
       i < stripes_.size() && state.pendingStripes > 1;
       ++i) {
    const auto stripe = stripes_[i];
    auto& requests = stripeToRequests_[stripe];
    auto it = std::find(requests.begin(), requests.end(), requestIdx);
    NIMBLE_CHECK(
        it != requests.end(),
        "Request {} must exist in stripe {} as stripes are contiguous",
        requestIdx,
        stripe);
    requests.erase(it);
    state.decPendingStripes();
  }
}

void SelectiveNimbleIndexReader::reset() {
  numRequests_ = 0;
  requestOptions_ = {};
  encodedKeyBounds_.clear();
  stripes_.clear();
  stripeToRequests_.clear();
  stripeIndex_ = 0;
  stripeLoaded_ = false;
  readSegments_.clear();
  readSegmentIndex_ = 0;
  requestStates_.clear();
  outputSegments_.clear();
  nextOutputRequest_ = 0;
  lastReadyOutputRequest_ = -1;
  readyOutputRows_ = 0;
  columnReader_.reset();
  projectionContext_.clear();
}

folly::F14FastMap<std::string, velox::RuntimeMetric>
SelectiveNimbleIndexReader::stats() const {
  folly::F14FastMap<std::string, velox::RuntimeMetric> result;
  // Only emit metrics that received at least one addValue() call.
  // Pre-initialized timing entries that were never written are skipped.
  for (const auto& [name, metric] : stats_) {
    if (metric.count > 0) {
      result.emplace(name, metric);
    }
  }
  if (!loadedStripes_.empty()) {
    result[std::string(
        dwio::common::IndexReader::kNumIndexDistinctStripesLoaded)] =
        RuntimeMetric(static_cast<int64_t>(loadedStripes_.size()));
  }
  const auto numReusedKeyNodes = projector_ != nullptr
      ? projector_->stats().numReusedFlatMapKeyNodes
      : flatMapKeyNodePool_.numReusedKeyNodes();
  if (numReusedKeyNodes > 0) {
    result[std::string(kNumReusedFlatMapKeyNodes)] =
        RuntimeMetric(static_cast<int64_t>(numReusedKeyNodes));
  }
  return result;
}

void SelectiveNimbleIndexReader::initIndexProjector() {
  if (!options_.nimbleIndexLookupEncodingView()) {
    return;
  }
  const auto& tablet = readerBase_->tablet();

  // TODO: Read shared dictionaries through NimbleIndexProjector, which rejects
  // a file that has any. StreamReader reads them given the alphabet of each
  // stream. The projector would build these from the stripe dictionary
  // streams, and resolve the file and external ones from the tablet. Until
  // then, such a file keeps column readers, which read them.
  if (hasFilters_ || tablet.hasStripeDictionaries() ||
      tablet.hasFileOrExternalDictionaries()) {
    addStat(kNumEncodingViewIneligibleReaders, 1);
    return;
  }

  // Projects each column that lookups read. Matches the output columns to the
  // file by name in fileSchema(), whose names can differ from those of
  // nimbleSchema(), and projects the column of nimbleSchema() at the same
  // position, under its name in the file. The projector returns the types of
  // the file.
  const auto& nimbleSchema = readerBase_->nimbleSchema()->asRow();
  const auto& fileType = readerBase_->fileSchema();
  const auto& scanSpec = *readerBase_->scanSpec();
  std::vector<Subfield> subfields;
  folly::F14FastSet<std::string> readFlatMapFieldAsStruct;
  std::vector<detail::ProjectedColumn> columns(outputType_->size());
  bool eligible{true};
  for (column_index_t i = 0; eligible && i < outputType_->size(); ++i) {
    const auto& name = outputType_->nameOf(i);

    // Every output column has a scan spec: the connector builds the spec from
    // the output type, and column readers fill a column only through its spec.
    const auto* columnSpec = scanSpec.childByName(name);
    NIMBLE_CHECK_NOT_NULL(
        columnSpec, "Output column has no scan spec: {}", name);
    if (columnSpec->isConstant()) {
      continue;
    }

    // The file lacks a column that the table added after the file was written,
    // or renamed when columns match by name. Unlike scans, index lookups do not
    // read such a column as nulls: column readers fail on it at the first
    // stripe that a lookup reads. Leaves the lookup to them, so that it fails
    // as it does without encoding views.
    const auto fileIndex = fileType->getChildIdxIfExists(name);
    if (!returnsFileValue(*columnSpec) || !fileIndex.has_value()) {
      eligible = false;
      break;
    }
    const auto& fileName = nimbleSchema.nameAt(fileIndex.value());
    const auto& fileColumn = *nimbleSchema.childAt(fileIndex.value());
    const auto& fileColumnType = fileType->childAt(fileIndex.value());
    const auto& outputColumnType = outputType_->childAt(i);
    columns[i].fileName = fileName;
    if (columnSpec->isFlatMapAsStruct()) {
      eligible = fileColumn.isFlatMap() &&
          isStructOfMapValues(*outputColumnType, *fileColumnType) &&
          addStructFieldSubfields(
                     fileName,
                     fileColumnType->asMap().keyType()->kind(),
                     outputColumnType->asRow(),
                     *columnSpec,
                     subfields,
                     columns[i].structFieldKeys);
      readFlatMapFieldAsStruct.insert(fileName);
    } else if (!(*outputColumnType == *fileColumnType)) {
      // Column readers also convert a column to the requested type, such as an
      // INTEGER column read as BIGINT or as DATE. The projector returns the
      // type of the file.
      eligible = false;
    } else if (fileColumn.isFlatMap()) {
      eligible = addFlatMapKeySubfields(
          fileName,
          fileColumn.asFlatMap(),
          fileColumnType->asMap().keyType()->kind(),
          *columnSpec,
          subfields);
    } else {
      eligible = returnsWholeFileValue(*columnSpec);
      subfields.push_back(columnSubfield(fileName));
    }
  }

  // No subfield means that the lookup reads no column of the file: each output
  // column is a constant, such as a partition key, or there is none. The
  // projector has nothing to project then. Column readers build no reader for
  // a constant column, and return the constants for the rows that the index
  // matches.
  if (!eligible || subfields.empty()) {
    addStat(kNumEncodingViewIneligibleReaders, 1);
    return;
  }

  auto projection =
      std::make_shared<const NimbleTypeProjection>(buildProjectedNimbleType(
          readerBase_->nimbleSchema().get(), subfields, readerBase_->pool()));
  const auto& readerOptions = readerBase_->options();
  const auto& file = readerBase_->input().getReadFile();
  DirectDataInput::Options inputOptions;
  inputOptions.pool = &readerOptions.memoryPool();
  inputOptions.ioStats = readerOptions.dataIoStats();
  inputOptions.maxCoalesceDistance = readerOptions.maxCoalesceDistance();
  inputOptions.maxCoalesceBytes = readerOptions.maxCoalesceBytes();

  // This reader keeps the tablet alive for 'projector_'. The projector takes a
  // shared pointer, which shares the ownership of 'readerBase_' here.
  projector_ = NimbleIndexProjector::create(
      std::shared_ptr<const TabletReader>(readerBase_, &readerBase_->tablet()),
      file,
      std::make_unique<DirectDataInput>(file, inputOptions),
      std::move(projection),
      std::move(readFlatMapFieldAsStruct),
      readerOptions);
  projectedColumns_ = std::move(columns);
}

namespace {

// Adds what a NimbleIndexProjector reads while this object lives to the stats
// of the index reader that reads through it. The stats of the projector count
// every lookup since it was built, so the reader adds their growth in each
// lookup.
class ScopedProjectorStats {
 public:
  ScopedProjectorStats(
      const NimbleIndexProjector& projector,
      folly::F14FastMap<std::string, RuntimeMetric>& stats)
      : projector_{projector}, statsBefore_{projector.stats()}, stats_{stats} {}

  ScopedProjectorStats(const ScopedProjectorStats&) = delete;
  ScopedProjectorStats& operator=(const ScopedProjectorStats&) = delete;
  ScopedProjectorStats(ScopedProjectorStats&&) = delete;
  ScopedProjectorStats& operator=(ScopedProjectorStats&&) = delete;

  ~ScopedProjectorStats() {
    const auto statsAfter = projector_.stats();
    addGrowth(
        dwio::common::IndexReader::kNumIndexLookupStripes,
        statsBefore_.numReadStripes,
        statsAfter.numReadStripes);
    addGrowth(
        SelectiveNimbleIndexReader::kNumEncodingViewStripes,
        statsBefore_.numReadStripes,
        statsAfter.numReadStripes);
    addGrowth(
        dwio::common::RowReader::kNumStripeLoads,
        statsBefore_.numLoadedStripes,
        statsAfter.numLoadedStripes);
    addGrowth(
        dwio::common::IndexReader::kNumIndexScannedRows,
        statsBefore_.numReadRows,
        statsAfter.numReadRows);
    addGrowth(
        dwio::common::IndexReader::kNumIndexMatchedRows,
        statsBefore_.numProjectedRows,
        statsAfter.numProjectedRows);
    addGrowth(
        dwio::common::IndexReader::kIndexStripeLoadWallNanos,
        statsBefore_.scanTiming.wallNanos,
        statsAfter.scanTiming.wallNanos);
    addGrowth(
        dwio::common::IndexReader::kIndexStripeLoadCpuNanos,
        statsBefore_.scanTiming.cpuNanos,
        statsAfter.scanTiming.cpuNanos);
    addGrowth(
        dwio::common::IndexReader::kIndexDataDecodeWallNanos,
        statsBefore_.projectionTiming.wallNanos,
        statsAfter.projectionTiming.wallNanos);
    addGrowth(
        dwio::common::IndexReader::kIndexDataDecodeCpuNanos,
        statsBefore_.projectionTiming.cpuNanos,
        statsAfter.projectionTiming.cpuNanos);
  }

 private:
  // Adds to the stat 'name' the growth of a counter of 'projector_' from
  // 'before' to 'after'.
  void addGrowth(std::string_view name, uint64_t before, uint64_t after) {
    stats_[std::string(name)].addValue(static_cast<int64_t>(after - before));
  }

  // Projector whose stats grow while this object lives.
  const NimbleIndexProjector& projector_;

  // Stats of 'projector_' when this object was created.
  const NimbleIndexProjector::Stats statsBefore_;

  // Stats of the index reader, which the growth adds to.
  folly::F14FastMap<std::string, RuntimeMetric>& stats_;
};

} // namespace

void SelectiveNimbleIndexReader::projectLookup() {
  const ScopedProjectorStats projectorStats{*projector_, stats_};
  const auto request =
      index::IndexLookup::LookupRequest::rangeScan(encodedKeyBounds_);
  NimbleIndexProjector::Options projectorOptions;
  projectorOptions.maxRowsPerRequest = requestOptions_.maxRowsPerRequest;
  projectorOptions.maxLoadBytes = kMaxProjectorLoadBytes;

  // The projector has no prefetch or decode executor here, so the coroutine
  // runs on this thread and the wait blocks on nothing but its own reads, as
  // StreamReader::read() does.
  auto result = folly::coro::blockingWait(
      projector_->co_projectRows(*request, projectorOptions));
  NIMBLE_CHECK_EQ(
      result.responses.size(),
      numRequests_,
      "The projector must return one response per request");

  // The projector returns the rows of the requests in request order, one after
  // another.
  projectionContext_.requestRows.resize(numRequests_);
  vector_size_t numRows{0};
  for (size_t i = 0; i < numRequests_; ++i) {
    const auto& response = result.responses[i];
    NIMBLE_CHECK_EQ(
        response.offset,
        numRows,
        "The projector must return the rows of the requests in request order");
    projectionContext_.requestRows[i] = response.size;
    numRows += response.size;
    if (response.size > 0) {
      projectionContext_.lastRequest = static_cast<vector_size_t>(i);
    }
  }
  projectionContext_.rows = std::move(result.values);
}

std::unique_ptr<connector::IndexSource::Result>
SelectiveNimbleIndexReader::nextWithProjector(vector_size_t maxOutputRows) {
  // Returns whole requests until their rows reach maxOutputRows, as the column
  // reader path does.
  const auto firstRequest = projectionContext_.nextRequest;
  auto endRequest = firstRequest;
  vector_size_t numOutputRows{0};
  while (endRequest <= projectionContext_.lastRequest &&
         (numOutputRows == 0 || numOutputRows < maxOutputRows)) {
    numOutputRows += projectionContext_.requestRows[endRequest];
    ++endRequest;
  }
  // While hasNext() is true, the loop reaches 'projectionContext_.lastRequest',
  // which has rows. So no rows means a call after hasNext() turned false, such
  // as for a lookup that matches no row. Returns null then, as the column
  // reader path does.
  if (numOutputRows == 0) {
    return nullptr;
  }

  auto inputHits = AlignedBuffer::allocate<vector_size_t>(
      numOutputRows, readerBase_->pool());
  auto* rawInputHits = inputHits->asMutable<vector_size_t>();
  vector_size_t row{0};
  for (auto request = firstRequest; request < endRequest; ++request) {
    std::fill(
        rawInputHits + row,
        rawInputHits + row + projectionContext_.requestRows[request],
        request);
    row += projectionContext_.requestRows[request];
  }
  auto rows = numOutputRows == projectionContext_.rows->size()
      ? projectionContext_.rows
      : std::static_pointer_cast<RowVector>(projectionContext_.rows->slice(
            projectionContext_.nextRow, numOutputRows));
  projectionContext_.nextRequest = endRequest;
  projectionContext_.nextRow += numOutputRows;
  return std::make_unique<connector::IndexSource::Result>(
      std::move(inputHits), buildOutput(rows));
}

RowVectorPtr SelectiveNimbleIndexReader::buildOutput(
    const RowVectorPtr& rows) const {
  auto* pool = readerBase_->pool();
  const auto size = rows->size();
  const auto& rowType = rows->type()->asRow();
  const auto& scanSpec = *readerBase_->scanSpec();
  std::vector<VectorPtr> children(outputType_->size());
  for (column_index_t i = 0; i < outputType_->size(); ++i) {
    const auto& column = projectedColumns_[i];
    if (column.fileName.empty()) {
      children[i] = BaseVector::wrapInConstant(
          size,
          /*index=*/0,
          scanSpec.childByName(outputType_->nameOf(i))->constantValue());
      continue;
    }
    auto child = rows->childAt(rowType.getChildIdx(column.fileName));
    if (!column.structFieldKeys.empty()) {
      // Takes the fields of the struct in output order. The projector names
      // the fields of the struct by key and sorts them by name.
      const auto* keys = child->asChecked<RowVector>();
      const auto& keysType = keys->type()->asRow();
      const auto& type = outputType_->childAt(i);
      const auto& fieldTypes = type->asRow();
      const auto* columnSpec = scanSpec.childByName(outputType_->nameOf(i));
      std::vector<VectorPtr> fields(column.structFieldKeys.size());
      for (column_index_t field = 0; field < fields.size(); ++field) {
        const auto& key = column.structFieldKeys[field];
        if (key.has_value()) {
          fields[field] = keys->childAt(keysType.getChildIdx(key.value()));
          continue;
        }
        const auto* fieldSpec =
            columnSpec->childByName(fieldTypes.nameOf(field));
        fields[field] = fieldSpec->projectOut() && fieldSpec->isConstant()
            ? BaseVector::wrapInConstant(
                  size, /*index=*/0, fieldSpec->constantValue())
            : BaseVector::createNullConstant(
                  fieldTypes.childAt(field), size, pool);
      }
      child = std::make_shared<RowVector>(
          pool, type, keys->nulls(), size, std::move(fields));
    }
    children[i] = std::move(child);
  }
  return std::make_shared<RowVector>(
      pool, outputType_, rows->nulls(), size, std::move(children));
}

} // namespace facebook::nimble
