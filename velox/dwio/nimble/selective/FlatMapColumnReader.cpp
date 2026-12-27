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

#include "velox/dwio/nimble/selective/FlatMapColumnReader.h"

#include <utility>

#include "velox/dwio/common/FlatMapHelper.h"
#include "velox/dwio/common/SelectiveFlatMapColumnReader.h"
#include "velox/dwio/nimble/common/SchemaReader.h"
#include "velox/dwio/nimble/selective/ChunkedDecoder.h"
#include "velox/dwio/nimble/selective/ColumnReader.h"
#include "velox/dwio/nimble/selective/FlatMapKeyNode.h"
#include "velox/dwio/nimble/selective/StructColumnReader.h"

namespace facebook::nimble {

using namespace facebook::velox;

namespace {

// Readers of one key of a FlatMap column in the current stripe.
template <typename T>
struct KeyNode : FlatMapKeyNodeBase {
  KeyNode(dwio::common::flatmap::KeyValue<T> key, uint32_t inMapStream)
      : inMapStream(inMapStream), key(std::move(key)) {}

  KeyNode(KeyNode&& other) noexcept
      : FlatMapKeyNodeBase(std::move(other)),
        inMapStream(other.inMapStream),
        key(std::move(other.key)),
        pool(std::exchange(other.pool, nullptr)) {}

  KeyNode& operator=(KeyNode&& other) = delete;

  ~KeyNode() {
    if (pool == nullptr) {
      return;
    }

    // A node gets a pool only once it has a reader that can rebind, and the
    // move constructor clears the pool of the moved-from node.
    NIMBLE_CHECK_NOT_NULL(reader);
    pool->put(inMapStream, *this);
  }

  // The key's in-map stream, by which 'pool' keeps its readers.
  const uint32_t inMapStream;
  dwio::common::flatmap::KeyValue<T> key;

  // Takes the readers of this node when it is destroyed, so that a later
  // stripe can rebind them. Null if they are not kept.
  FlatMapKeyNodePool* pool{nullptr};
};

// Binds the in-map decoder of 'node' to 'inMapStream' in the current stripe of
// 'params'. Creates the decoder if 'node' has none yet, e.g. when the earlier
// stripes had no in-map stream for the key.
void bindInMapDecoder(
    FlatMapKeyNodeBase& node,
    uint32_t inMapStream,
    NimbleParams& params) {
  auto inMapInput =
      params.streams().enqueue(inMapStream, params.lazyColumnIo());
  if (node.inMap != nullptr) {
    node.inMap->rebindStream(
        std::move(inMapInput),
        /*streamIndex=*/nullptr,
        /*dictionaryAlphabetLoader=*/nullptr);
    return;
  }
  node.inMap = std::make_unique<ChunkedDecoder>(
      std::move(inMapInput),
      /*streamIndex=*/nullptr,
      /*decodeValuesWithNulls=*/false,
      &params.encodingFactory(),
      &params.pool());
}

// Rebinds the in-map decoder and the reader of 'node', which an earlier stripe
// built for child 'childIndex' of the FlatMap column of 'params', to the
// stripe that 'params' reads. 'hasInMap' tells whether that stripe has the
// key's in-map stream. Returns false, having enqueued no stream, if they
// cannot read that stripe.
bool rebindKeyNode(
    FlatMapKeyNodeBase& node,
    int childIndex,
    bool hasInMap,
    NimbleParams& params) {
  const auto& flatMapType = params.nimbleType()->asFlatMap();
  auto childParams = params.makeChildParams(flatMapType.childAt(childIndex));

  // Rebinds the reader before the in-map decoder, since a reader that fails to
  // rebind enqueues no stream.
  if (!rebindColumnReader(*node.reader, childParams)) {
    return false;
  }

  // With skipConstantFlatMapInMapStreams, a key has no in-map stream in the
  // stripes where every row has it, and its in-map decoder stays unbound there.
  // Sets the decoder on the reader every time, since bindInMapDecoder() may
  // have just created it.
  if (hasInMap) {
    bindInMapDecoder(
        node, flatMapType.inMapDescriptorAt(childIndex).offset(), params);
  }
  node.reader->formatData().as<NimbleData>().setInMapDecoder(
      hasInMap ? node.inMap.get() : nullptr);
  return true;
}

template <typename T>
std::vector<KeyNode<T>> makeKeyNodes(
    const TypePtr& requestedType,
    const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
    NimbleParams& params,
    common::ScanSpec& scanSpec,
    dwio::common::flatmap::FlatMapOutput outputType) {
  using namespace dwio::common::flatmap;
  std::vector<KeyNode<T>> keyNodes;
  auto& requestedValueType = requestedType->childAt(1);
  auto& fileValueType = fileType->childAt(1);
  common::ScanSpec* valuesSpec = nullptr;

  // The filter on the map keys of a kMap or kFlatMap output. Null if the reader
  // reads every key.
  const common::Filter* keysFilter = nullptr;

  folly::F14FastMap<KeyValue<T>, common::ScanSpec*, KeyValueHash<T>> childSpecs;

  auto& nimbleType = params.nimbleType()->asFlatMap();
  int childrenCount = nimbleType.childrenCount();

  // When flatmap is empty, writer creates dummy child with empty name to
  // carry schema information. We need to capture actual children count.
  if (childrenCount == 1 && nimbleType.nameAt(0).empty()) {
    childrenCount = 0;
  }

  // Adjust the scan spec according to the output type.
  switch (outputType) {
    // For a kMap and kFlatMap output, just need a scan spec for map keys and
    // one for map values.
    case FlatMapOutput::kMap:
    case FlatMapOutput::kFlatMap: {
      auto* keysSpec = scanSpec.getOrCreateChild(
          common::Subfield(common::ScanSpec::kMapKeysFieldName));
      valuesSpec = scanSpec.getOrCreateChild(
          common::Subfield(common::ScanSpec::kMapValuesFieldName));
      VELOX_CHECK(!valuesSpec->hasFilter());
      keysSpec->setProjectOut(true);
      valuesSpec->setProjectOut(true);
      keysFilter = keysSpec->filter();
      break;
    }
    // For a kStruct output, the streams to be read are part of the scan spec
    // already.
    case FlatMapOutput::kStruct: {
      for (auto& c : scanSpec.children()) {
        T key;
        if constexpr (std::is_same_v<T, StringView>) {
          key = StringView(c->fieldName());
        } else {
          key = folly::to<T>(c->fieldName());
        }
        childSpecs[KeyValue<T>(key)] = c.get();
      }
      break;
    }
  }

  auto* keyNodePool = params.flatMapKeyNodePool();

  // Create column readers for each stream and populate the keyNodes vector.
  for (int i = 0; i < childrenCount; ++i) {
    KeyNode<T> node(
        parseKeyValue<T>(nimbleType.nameAt(i)),
        nimbleType.inMapDescriptorAt(i).offset());
    common::ScanSpec* childSpec{valuesSpec};
    if (outputType == FlatMapOutput::kStruct) {
      // Skips the keys that 'scanSpec' does not select or reads as constants.
      const auto it = childSpecs.find(node.key);
      if (it == childSpecs.end() || it->second->isConstant()) {
        continue;
      }
      childSpec = it->second;
    } else if (
        keysFilter != nullptr &&
        !common::applyFilter(*keysFilter, node.key.get())) {
      continue; // Subfield pruning
    }
    const auto inMapStream = node.inMapStream;
    const bool hasInMap = params.streams().hasStream(inMapStream);

    // Missing in-map stream: either the writer skipped it because all rows
    // are in-map (value streams exist), or the key has no data in this
    // stripe (value streams also absent). Check value streams to distinguish.
    if (!hasInMap &&
        !visitValueStreamLeaves(
            *nimbleType.childAt(i),
            [&streams = params.streams()](offset_size offset) {
              return streams.hasStream(offset);
            })) {
      continue;
    }
    if (keyNodePool != nullptr && keyNodePool->take(inMapStream, node)) {
      if (rebindKeyNode(node, i, hasInMap, params)) {
        node.pool = keyNodePool;
        keyNodePool->addReusedKeyNodes();
        keyNodes.push_back(std::move(node));
        continue;
      }

      // Drops the readers that failed to rebind.
      static_cast<FlatMapKeyNodeBase&>(node) = FlatMapKeyNodeBase{};
    }
    if (hasInMap) {
      bindInMapDecoder(node, inMapStream, params);
    }
    auto childParams = params.makeChildParams(nimbleType.childAt(i));
    childParams.setInMapDecoder(node.inMap.get());
    node.reader = buildColumnReader(
        requestedValueType, fileValueType, childParams, *childSpec, false);

    // Keeps only the readers that a later stripe can rebind.
    if (keyNodePool != nullptr && node.reader->rebindable()) {
      node.pool = keyNodePool;
    }
    keyNodes.push_back(std::move(node));
  }
  return keyNodes;
}

template <typename T>
class FlatMapAsStructColumnReader : public StructColumnReaderBase {
 public:
  FlatMapAsStructColumnReader(
      const TypePtr& requestedType,
      const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
      NimbleParams& params,
      common::ScanSpec& scanSpec)
      : StructColumnReaderBase(
            requestedType,
            fileType,
            params,
            scanSpec,
            false),
        keyNodes_(
            makeKeyNodes<T>(
                requestedType,
                fileType,
                params,
                scanSpec,
                dwio::common::flatmap::FlatMapOutput::kStruct)) {
    children_.resize(keyNodes_.size());
    for (auto& childSpec : scanSpec.children()) {
      childSpec->setSubscript(kConstantChildSpecSubscript);
    }
    for (int i = 0; i < keyNodes_.size(); ++i) {
      keyNodes_[i].reader->scanSpec()->setSubscript(i);
      children_[i] = keyNodes_[i].reader.get();
    }
  }

  bool estimateMaterializedSize(size_t& byteSize, size_t& rowCount)
      const final {
    auto* nulls = formatData().template as<NimbleData>().nullsDecoder();
    auto* inMap = formatData().template as<NimbleData>().inMapDecoder();
    if (nulls) {
      auto nullsRowCount = nulls->estimateRowCount();
      if (!nullsRowCount.has_value()) {
        return false;
      }
      rowCount = *nullsRowCount;
    } else if (inMap) {
      auto inMapRowCount = inMap->estimateRowCount();
      if (!inMapRowCount.has_value()) {
        return false;
      }
      rowCount = *inMapRowCount;
    } else {
      rowCount = 0;
    }
    size_t rowSize = 0;
    for (auto& child : children_) {
      size_t childByteSize, childRowCount;
      if (!child->estimateMaterializedSize(childByteSize, childRowCount)) {
        return false;
      }
      if (!nulls && !inMap) {
        rowCount = childRowCount;
      }
      if (childRowCount > 0) {
        rowSize += childByteSize / childRowCount;
      }
    }
    byteSize = rowSize * rowCount;
    if (nulls || inMap) {
      byteSize += rowCount / 8;
    }
    return true;
  }

 private:
  std::vector<KeyNode<T>> keyNodes_;
};

template <typename T>
class FlatMapColumnReader
    : public velox::dwio::common::SelectiveFlatMapColumnReader {
 public:
  FlatMapColumnReader(
      const TypePtr& requestedType,
      const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
      NimbleParams& params,
      common::ScanSpec& scanSpec)
      : SelectiveFlatMapColumnReader(
            dwio::common::ColumnReaderOptions{},
            requestedType,
            fileType,
            params,
            scanSpec),
        keyNodes_(
            makeKeyNodes<T>(
                requestedType,
                fileType,
                params,
                scanSpec,
                dwio::common::flatmap::FlatMapOutput::kFlatMap)) {
    // Instantiate and populate distinct keys vector.
    keysVector_ = BaseVector::create(
        CppToType<T>::create(),
        (vector_size_t)keyNodes_.size(),
        &params.pool());
    auto rawKeys = keysVector_->values()->asMutable<T>();
    children_.resize(keyNodes_.size());

    for (int i = 0; i < keyNodes_.size(); ++i) {
      keyNodes_[i].reader->scanSpec()->setSubscript(i);
      children_[i] = keyNodes_[i].reader.get();
      rawKeys[i] = keyNodes_[i].key.get();
    }
  }

  const BufferPtr& inMapBuffer(column_index_t childIndex) const override {
    return children_[childIndex]
        ->formatData()
        .template as<NimbleData>()
        .inMapBuffer();
  }

  // Same as FlatMapAsStructColumnReader.
  bool estimateMaterializedSize(size_t& byteSize, size_t& rowCount)
      const final {
    auto* nulls = formatData().template as<NimbleData>().nullsDecoder();
    auto* inMap = formatData().template as<NimbleData>().inMapDecoder();
    if (nulls) {
      auto nullsRowCount = nulls->estimateRowCount();
      if (!nullsRowCount.has_value()) {
        return false;
      }
      rowCount = *nullsRowCount;
    } else if (inMap) {
      auto inMapRowCount = inMap->estimateRowCount();
      if (!inMapRowCount.has_value()) {
        return false;
      }
      rowCount = *inMapRowCount;
    } else {
      rowCount = 0;
    }
    size_t rowSize = 0;
    for (auto& child : children_) {
      size_t childByteSize, childRowCount;
      if (!child->estimateMaterializedSize(childByteSize, childRowCount)) {
        return false;
      }
      if (!nulls && !inMap) {
        rowCount = childRowCount;
      }
      if (childRowCount > 0) {
        rowSize += childByteSize / childRowCount;
      }
    }
    byteSize = rowSize * rowCount;
    if (nulls || inMap) {
      byteSize += rowCount / 8;
    }
    return true;
  }

  void seekToRowGroup(int64_t /*index*/) final {
    VELOX_UNREACHABLE();
  }

  void advanceFieldReader(SelectiveColumnReader* /*reader*/, int64_t /*offset*/)
      final {
    // No-op, there is no index for fast skipping and we need to skip in the
    // decoders.
  }

  // Same as FlatMapAsMapColumnReader.
  void read(int64_t offset, const RowSet& rows, const uint64_t* incomingNulls)
      override {
    numReads_ = scanSpec_->newRead();
    prepareRead<char>(offset, rows, incomingNulls);
    VELOX_DCHECK(!hasDeletion());
    auto activeRows = rows;
    auto* mapNulls =
        nullsInReadRange_ ? nullsInReadRange_->as<uint64_t>() : nullptr;
    if (scanSpec_->filter()) {
      auto kind = scanSpec_->filter()->kind();
      VELOX_CHECK(
          kind == velox::common::FilterKind::kIsNull ||
          kind == velox::common::FilterKind::kIsNotNull);
      filterNulls<int32_t>(
          rows, kind == velox::common::FilterKind::kIsNull, false);
      if (outputRows_.empty()) {
        for (auto* child : children_) {
          child->addParentNulls(offset, mapNulls, rows);
        }
        readOffset_ = offset + rows.back() + 1;
        return;
      }
      activeRows = outputRows_;
    }
    // Separate the loop to be cache friendly.
    for (auto* child : children_) {
      advanceFieldReader(child, offset);
    }
    for (auto* child : children_) {
      child->read(offset, activeRows, mapNulls);
      child->addParentNulls(offset, mapNulls, rows);
    }
    readOffset_ = offset + rows.back() + 1;
  }

 private:
  std::vector<KeyNode<T>> keyNodes_;
};

template <typename T>
class FlatMapAsMapColumnReader : public StructColumnReaderBase {
 public:
  FlatMapAsMapColumnReader(
      const TypePtr& requestedType,
      const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
      NimbleParams& params,
      common::ScanSpec& scanSpec)
      : StructColumnReaderBase(
            requestedType,
            fileType,
            params,
            scanSpec,
            false),
        flatMap_(
            *this,
            makeKeyNodes<T>(
                requestedType,
                fileType,
                params,
                scanSpec,
                dwio::common::flatmap::FlatMapOutput::kMap)) {}

  void read(int64_t offset, const RowSet& rows, const uint64_t* incomingNulls)
      override {
    flatMap_.read(offset, rows, incomingNulls);
  }

  void getValues(const RowSet& rows, VectorPtr* result) override {
    flatMap_.getValues(rows, result);
  }

  void setIsTopLevel() override {
    // Children are not considered top level since this is materialized as MAP.
    SelectiveColumnReader::setIsTopLevel();
  }

  bool estimateMaterializedSize(size_t& byteSize, size_t& rowCount)
      const final {
    auto* nulls = formatData().template as<NimbleData>().nullsDecoder();
    auto* inMap = formatData().template as<NimbleData>().inMapDecoder();
    if (nulls) {
      auto nullsRowCount = nulls->estimateRowCount();
      if (!nullsRowCount.has_value()) {
        return false;
      }
      rowCount = *nullsRowCount;
    } else if (inMap) {
      auto inMapRowCount = inMap->estimateRowCount();
      if (!inMapRowCount.has_value()) {
        return false;
      }
      rowCount = *inMapRowCount;
    } else {
      rowCount = 0;
    }
    size_t rowSize = 8;
    for (auto& child : children_) {
      size_t childByteSize, childRowCount;
      if (!child->estimateMaterializedSize(childByteSize, childRowCount)) {
        return false;
      }
      if (!nulls && !inMap) {
        rowCount = childRowCount;
      }
      if (childRowCount > 0) {
        rowSize += childByteSize / childRowCount;
        rowSize += sizeof(T);
      }
    }
    byteSize = rowSize * rowCount;
    if (nulls || inMap) {
      byteSize += rowCount / 8;
    }
    return true;
  }

 private:
  dwio::common::SelectiveFlatMapColumnReaderHelper<T, KeyNode<T>, NimbleData>
      flatMap_;
};

template <typename T>
std::unique_ptr<dwio::common::SelectiveColumnReader> createReader(
    const TypePtr& requestedType,
    const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
    NimbleParams& params,
    common::ScanSpec& scanSpec) {
  if (scanSpec.isFlatMapAsStruct()) {
    return std::make_unique<FlatMapAsStructColumnReader<T>>(
        requestedType, fileType, params, scanSpec);
  } else if (params.preserveFlatMapsInMemory()) {
    return std::make_unique<FlatMapColumnReader<T>>(
        requestedType, fileType, params, scanSpec);
  } else {
    return std::make_unique<FlatMapAsMapColumnReader<T>>(
        requestedType, fileType, params, scanSpec);
  }
}

} // namespace

std::unique_ptr<velox::dwio::common::SelectiveColumnReader>
createFlatMapColumnReader(
    const TypePtr& requestedType,
    const std::shared_ptr<const velox::dwio::common::TypeWithId>& fileType,
    NimbleParams& params,
    velox::common::ScanSpec& scanSpec) {
  VELOX_DCHECK(requestedType->isMap());
  auto kind = requestedType->childAt(0)->kind();
  switch (kind) {
    case TypeKind::TINYINT:
      return createReader<int8_t>(requestedType, fileType, params, scanSpec);
    case TypeKind::SMALLINT:
      return createReader<int16_t>(requestedType, fileType, params, scanSpec);
    case TypeKind::INTEGER:
      return createReader<int32_t>(requestedType, fileType, params, scanSpec);
    case TypeKind::BIGINT:
      return createReader<int64_t>(requestedType, fileType, params, scanSpec);
    case TypeKind::VARBINARY:
    case TypeKind::VARCHAR:
      return createReader<StringView>(
          requestedType, fileType, params, scanSpec);
    default:
      VELOX_UNSUPPORTED("Not supported key type: {}", kind);
  }
}

} // namespace facebook::nimble
