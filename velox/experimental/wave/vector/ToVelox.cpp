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

#include "velox/experimental/wave/vector/ToVelox.h"

#include <algorithm>
#include <atomic>
#include <limits>

#include "velox/experimental/wave/common/Cuda.h"
#include "velox/experimental/wave/common/ResultStaging.h"
#include "velox/experimental/wave/vector/ToVeloxKernel.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::wave {
namespace {

std::atomic<int64_t> numTransfers{0};
std::atomic<int64_t> numTransferColumns{0};
std::atomic<int64_t> numTransferBytes{0};

// Staging buffers and parameters on the device.
GpuArena& deviceArena() {
  static auto* arena =
      new GpuArena(64UL << 20, getDeviceAllocator(getDevice()), 64UL << 20);
  return *arena;
}

// Destinations of transfers. Velox vectors keep their allocation.
GpuArena& pinnedArena() {
  static auto* arena =
      new GpuArena(64UL << 20, getHostAllocator(getDevice()), 64UL << 20);
  return *arena;
}

constexpr int64_t kRegionAlignment = 64;

int32_t valueWidth(TypeKind kind) {
  switch (kind) { // NOLINT(clang-diagnostic-switch-enum)
    case TypeKind::TINYINT:
      return 1;
    case TypeKind::SMALLINT:
      return 2;
    case TypeKind::INTEGER:
    case TypeKind::REAL:
      return 4;
    case TypeKind::BIGINT:
    case TypeKind::DOUBLE:
      return 8;
    case TypeKind::TIMESTAMP:
    case TypeKind::HUGEINT:
      return 16;
    default:
      return 0;
  }
}

bool isArrayOrMap(TypeKind kind) {
  return kind == TypeKind::ARRAY || kind == TypeKind::MAP;
}

bool isString(TypeKind kind) {
  return kind == TypeKind::VARCHAR || kind == TypeKind::VARBINARY;
}

// Host and device copies of the parameters of a kernel.
class ParamBlock {
 public:
  // Returns the offset of 'count' elements.
  template <typename T>
  int64_t reserve(int64_t count) {
    const int64_t offset = size_;
    size_ = bits::roundUp(size_ + count * sizeof(T), 16);
    return offset;
  }

  void allocate() {
    host_ = getSmallTransferArena().allocateBytes(std::max<int64_t>(16, size_));
    device_ = deviceArena().allocateBytes(std::max<int64_t>(16, size_));
  }

  template <typename T>
  T* host(int64_t offset) const {
    return reinterpret_cast<T*>(host_->as<char>() + offset);
  }

  template <typename T>
  T* device(int64_t offset) const {
    return reinterpret_cast<T*>(device_->as<char>() + offset);
  }

  int64_t deviceOffset() const {
    return device_->as<char>() - host_->as<char>();
  }

  void toDevice(Stream& stream) const {
    stream.hostToDeviceAsync(device_->as<char>(), host_->as<char>(), size_);
  }

 private:
  int64_t size_{0};
  WaveBufferPtr host_;
  WaveBufferPtr device_;
};

// A column of a transfer.
struct Column {
  const WaveVector* vector;
  int32_t* const* indices;
  std::vector<int32_t> blockRows;
  std::vector<int32_t> blockFirstRow;
  int32_t numRows{0};
  // Index of the node of the column's type.
  int32_t node{0};
  // On the host, with device addresses.
  const Operand* operand{nullptr};
  const TransferColumn* device{nullptr};
};

Column makeColumn(
    const TransferSource& source,
    int32_t numBlocks,
    const BlockStatus* status) {
  Column column{};
  column.vector = source.vector;
  column.indices = source.indices;
  const int32_t size = source.vector->size();
  if (status == nullptr) {
    numBlocks = bits::divRoundUp(size, kBlockSize);
  } else if (source.indices != nullptr) {
    // A wrap references rows of the vector only.
    numBlocks = std::min(numBlocks, bits::divRoundUp(size, kBlockSize));
  }
  for (auto block = 0; block < numBlocks; ++block) {
    const int32_t rows = status != nullptr
        ? status[block].numRows
        : std::min(kBlockSize, size - block * kBlockSize);
    column.blockFirstRow.push_back(column.numRows);
    column.blockRows.push_back(rows);
    column.numRows += rows;
  }
  return column;
}

// A type node of a column on the host.
struct Node {
  TypePtr type;
  int32_t column;
  // Index of the ARRAY or MAP whose elements the rows are, -1 in the first
  // level.
  int32_t parent;
  int32_t elementChild;
  std::vector<int32_t> fields;
  // Indices of the nodes of the children of 'type'.
  std::vector<int32_t> children;
  int64_t numRows{0};
  int32_t numBlocks{0};
  // False if there are no nulls, strings or elements to count.
  bool needsSizing{true};
  int64_t numNulls{0};
  int64_t numUnits{0};
  std::vector<int64_t> blockUnits;
  // Offsets in the output of the level. -1 if absent.
  int64_t nulls{-1};
  int64_t values{-1};
  int64_t sizes{-1};
  int64_t bytes{-1};
  WaveBufferPtr runs;
  // The node in device memory after the output is laid out.
  const TransferNode* device{nullptr};
};

// The state of one call of VeloxTransfer::transfer().
class Transfer {
 public:
  Transfer(
      const std::vector<TransferSource>& sources,
      int32_t numBlocks,
      const BlockStatus* status,
      memory::MemoryPool& pool,
      Stream& stream)
      : pool_(pool), stream_(stream) {
    for (const auto& source : sources) {
      auto column = makeColumn(source, numBlocks, status);
      const auto index = static_cast<int32_t>(columns_.size());
      column.node = addNode(source.vector->type(), index, 0, -1, 0, {});
      columns_.push_back(std::move(column));
    }
  }

  std::vector<VectorPtr> run() {
    setupColumns();
    for (auto level = 0; level < levels_.size(); ++level) {
      setRows(level);
      size(level);
      gather(level);
    }
    stream_.wait();
    ++numTransfers;
    numTransferColumns += static_cast<int64_t>(columns_.size());
    std::vector<VectorPtr> result;
    result.reserve(columns_.size());
    for (const auto& column : columns_) {
      result.push_back(makeVector(column.node, 0));
    }
    return result;
  }

 private:
  // The nodes of a level and its output in host memory.
  struct Level {
    std::vector<int32_t> nodes;
    WaveBufferPtr pinned;
  };

  // Adds the nodes of 'type' and returns the index of the first.
  int32_t addNode(
      const TypePtr& type,
      int32_t column,
      int32_t level,
      int32_t parent,
      int32_t elementChild,
      const std::vector<int32_t>& fields) {
    const auto index = static_cast<int32_t>(nodes_.size());
    nodes_.push_back(
        {.type = type,
         .column = column,
         .parent = parent,
         .elementChild = elementChild,
         .fields = fields});
    if (levels_.size() <= level) {
      levels_.resize(level + 1);
    }
    levels_.at(level).nodes.push_back(index);
    if (type->isPrimitiveType()) {
      return index;
    }
    std::vector<int32_t> children;
    for (auto i = 0; i < type->size(); ++i) {
      if (type->isRow()) {
        auto path = fields;
        path.push_back(i);
        children.push_back(addNode(
            type->childAt(i), column, level, parent, elementChild, path));
      } else {
        children.push_back(
            addNode(type->childAt(i), column, level + 1, index, i, {}));
      }
    }
    nodes_.at(index).children = std::move(children);
    return index;
  }

  // The host copy of 'operand', which has a device address.
  const Operand* hostOperand(const Operand* operand) const {
    return reinterpret_cast<const Operand*>(
        reinterpret_cast<const char*>(operand) - columnParams_.deviceOffset());
  }

  // Fails if the kernels cannot read values of 'type' from 'operand'.
  void checkOperand(const Type& type, const Operand& operand) const {
    const auto kind = type.kind();
    VELOX_CHECK(
        isString(kind) || isArrayOrMap(kind) || valueWidth(kind) > 0 ||
            kind == TypeKind::BOOLEAN || kind == TypeKind::ROW ||
            kind == TypeKind::UNKNOWN,
        "Wave cannot make a Velox vector of the type: {}",
        type.toString());
    if (type.isPrimitiveType()) {
      return;
    }
    VELOX_CHECK_NE(
        operand.indexMask,
        0,
        "Wave cannot make a Velox vector from a constant of the type: {}",
        type.toString());
    if (operand.children == nullptr) {
      // The elements of an ARRAY or MAP can be in the child overrides.
      VELOX_CHECK(
          !type.isRow() || type.size() == 0 || operand.size == 0,
          "The fields of a Wave struct are not in its vector: {}",
          type.toString());
      return;
    }
    const auto* children = hostOperand(operand.children);
    for (auto i = 0; i < type.size(); ++i) {
      checkOperand(*type.childAt(i), children[i]);
    }
  }

  // Copies the columns to the device.
  void setupColumns() {
    const auto columnsOffset = columnParams_.reserve<TransferColumn>(
        static_cast<int64_t>(columns_.size()));
    std::vector<int64_t> operands;
    std::vector<int64_t> blockRows;
    std::vector<int64_t> blockFirstRow;
    for (const auto& column : columns_) {
      operands.push_back(columnParams_.reserve<Operand>(
          1 + WaveVector::numChildOperands(*column.vector->type())));
      blockRows.push_back(columnParams_.reserve<int32_t>(
          static_cast<int64_t>(column.blockRows.size())));
      blockFirstRow.push_back(columnParams_.reserve<int32_t>(
          static_cast<int64_t>(column.blockRows.size())));
    }
    columnParams_.allocate();
    for (auto i = 0; i < columns_.size(); ++i) {
      auto& column = columns_.at(i);
      auto* operand = columnParams_.host<Operand>(operands[i]);
      auto* children = operand + 1;
      column.vector->toOperand(
          operand, &children, columnParams_.deviceOffset());
      operand->indices = nullptr;
      checkOperand(*column.vector->type(), *operand);
      column.operand = operand;
      std::copy(
          column.blockRows.begin(),
          column.blockRows.end(),
          columnParams_.host<int32_t>(blockRows[i]));
      std::copy(
          column.blockFirstRow.begin(),
          column.blockFirstRow.end(),
          columnParams_.host<int32_t>(blockFirstRow[i]));
      columnParams_.host<TransferColumn>(columnsOffset)[i] = {
          .operand = columnParams_.device<Operand>(operands[i]),
          .indices = column.indices,
          .blockRows = columnParams_.device<int32_t>(blockRows[i]),
          .blockFirstRow = columnParams_.device<int32_t>(blockFirstRow[i])};
      column.device = columnParams_.device<TransferColumn>(columnsOffset) + i;
    }
    columnParams_.toDevice(stream_);
  }

  // True if a row of 'node', which is in the first level, can be null.
  bool mayHaveNulls(const Node& node) const {
    const auto& column = columns_.at(node.column);
    const auto* operand = column.operand;
    if (column.indices != nullptr || operand->nulls != nullptr) {
      return true;
    }
    for (const auto field : node.fields) {
      if (operand->children == nullptr) {
        return true;
      }
      operand = hostOperand(operand->children) + field;
      if (operand->nulls != nullptr) {
        return true;
      }
    }
    return !node.type->isRow() && operand->base == nullptr;
  }

  // Sets the numbers of rows of the nodes of 'level' from the previous level.
  void setRows(int32_t level) {
    for (const auto index : levels_.at(level).nodes) {
      auto& node = nodes_.at(index);
      if (level == 0) {
        const auto& column = columns_.at(node.column);
        node.numRows = column.numRows;
        node.numBlocks = column.numRows == 0
            ? 0
            : static_cast<int32_t>(column.blockRows.size());
      } else {
        node.numRows = nodes_.at(node.parent).numUnits;
        VELOX_CHECK_LE(
            node.numRows,
            std::numeric_limits<vector_size_t>::max(),
            "Too many elements in a Wave result: {}",
            node.type->toString());
        node.numBlocks =
            static_cast<int32_t>(bits::divRoundUp(node.numRows, kBlockSize));
      }
      const auto kind = node.type->kind();
      if (kind == TypeKind::UNKNOWN) {
        // All null, made on the host.
        node.numBlocks = 0;
      }
      node.needsSizing = level > 0 || isString(kind) || isArrayOrMap(kind) ||
          mayHaveNulls(node);
    }
  }

  // Launches a kernel on the nodes of 'level' for which 'isIncluded' is true.
  // 'setNode' completes the TransferNode of a node.
  template <typename IsIncluded, typename SetNode, typename Launch>
  void launchNodes(
      int32_t level,
      IsIncluded isIncluded,
      SetNode setNode,
      Launch launch) {
    std::vector<int32_t> included;
    ParamBlock params;
    const auto paramsOffset = params.reserve<TransferParams>(1);
    int64_t numFields = 0;
    int64_t numBlocks = 0;
    for (const auto index : levels_.at(level).nodes) {
      const auto& node = nodes_.at(index);
      if (node.numBlocks > 0 && isIncluded(node)) {
        included.push_back(index);
        numFields += static_cast<int64_t>(node.fields.size());
        numBlocks += node.numBlocks;
      }
    }
    if (included.empty()) {
      return;
    }
    const auto nodesOffset =
        params.reserve<TransferNode>(static_cast<int64_t>(included.size()));
    const auto fieldsOffset = params.reserve<int32_t>(numFields);
    const auto unitsOffset = params.reserve<int64_t>(numBlocks);
    params.allocate();
    int32_t firstBlock = 0;
    int64_t firstField = 0;
    for (auto i = 0; i < included.size(); ++i) {
      auto& node = nodes_[included[i]];
      auto& target = params.host<TransferNode>(nodesOffset)[i];
      target = {};
      target.kind = static_cast<int32_t>(node.type->kind());
      target.width = valueWidth(node.type->kind());
      if (node.parent < 0) {
        target.column = columns_.at(node.column).device;
      } else {
        target.parent = nodes_.at(node.parent).device;
      }
      target.elementChild = node.elementChild;
      target.numFields = static_cast<int32_t>(node.fields.size());
      std::copy(
          node.fields.begin(),
          node.fields.end(),
          params.host<int32_t>(fieldsOffset) + firstField);
      target.fields = params.device<int32_t>(fieldsOffset) + firstField;
      target.numRows = static_cast<int32_t>(node.numRows);
      target.firstGridBlock = firstBlock;
      target.numBlocks = node.numBlocks;
      std::copy(
          node.blockUnits.begin(),
          node.blockUnits.end(),
          params.host<int64_t>(unitsOffset) + firstBlock);
      target.blockUnits = params.device<int64_t>(unitsOffset) + firstBlock;
      setNode(node, target);
      node.device = params.device<TransferNode>(nodesOffset) + i;
      firstBlock += node.numBlocks;
      firstField += static_cast<int64_t>(node.fields.size());
    }
    *params.host<TransferParams>(paramsOffset) = {
        params.device<TransferNode>(nodesOffset),
        static_cast<int32_t>(included.size())};
    params.toDevice(stream_);
    launch(params.device<TransferParams>(paramsOffset), firstBlock, stream_);
    // Used until the stream is done.
    params_.push_back(std::move(params));
  }

  // Counts the nulls and units of the nodes of 'level'.
  void size(int32_t level) {
    int64_t numCounts = 0;
    for (const auto index : levels_.at(level).nodes) {
      const auto& node = nodes_.at(index);
      numCounts += node.needsSizing ? node.numBlocks : 0;
    }
    if (numCounts == 0) {
      return;
    }
    auto deviceCounts = deviceArena().allocate<TransferCounts>(numCounts);
    auto hostCounts =
        getSmallTransferArena().allocate<TransferCounts>(numCounts);
    int64_t first = 0;
    launchNodes(
        level,
        [](const Node& node) { return node.needsSizing; },
        [&](const Node& node, TransferNode& target) {
          target.counts = deviceCounts->as<TransferCounts>() + first;
          first += node.numBlocks;
        },
        launchTransferSizing);
    stream_.deviceToHostAsync(
        hostCounts->as<TransferCounts>(),
        deviceCounts->as<TransferCounts>(),
        numCounts * sizeof(TransferCounts));
    stream_.wait();
    const auto* counts = hostCounts->as<TransferCounts>();
    for (const auto index : levels_.at(level).nodes) {
      auto& node = nodes_.at(index);
      if (!node.needsSizing) {
        continue;
      }
      node.blockUnits.resize(node.numBlocks);
      for (auto block = 0; block < node.numBlocks; ++block, ++counts) {
        node.blockUnits[block] = node.numUnits;
        node.numUnits += counts->numUnits;
        node.numNulls += counts->numNulls;
      }
    }
  }

  // Writes the output of the nodes of 'level' and enqueues its copy to host.
  void gather(int32_t level) {
    int64_t size = 0;
    auto region = [&](int64_t bytes) {
      const int64_t start = bits::roundUp(size, kRegionAlignment);
      size = start + bytes;
      return start;
    };
    for (const auto index : levels_.at(level).nodes) {
      auto& node = nodes_.at(index);
      if (node.numBlocks == 0) {
        continue;
      }
      const auto kind = node.type->kind();
      const auto bitmapBytes = static_cast<int64_t>(
          bits::nwords(static_cast<int32_t>(node.numRows)) * sizeof(uint64_t));
      if (node.numNulls > 0) {
        node.nulls = region(bitmapBytes);
      }
      if (kind == TypeKind::BOOLEAN) {
        node.values = region(bitmapBytes);
      } else if (isString(kind)) {
        node.values =
            region(node.numRows * static_cast<int64_t>(sizeof(StringView)));
        node.bytes = region(node.numUnits);
      } else if (isArrayOrMap(kind)) {
        node.values =
            region(node.numRows * static_cast<int64_t>(sizeof(int32_t)));
        node.sizes =
            region(node.numRows * static_cast<int64_t>(sizeof(int32_t)));
        node.runs = deviceArena().allocate<ElementRun>(node.numRows);
      } else if (!node.type->isRow()) {
        node.values = region(node.numRows * valueWidth(kind));
      }
    }
    if (size == 0) {
      return;
    }
    auto staging = deviceArena().allocateBytes(size);
    auto& pinned = levels_.at(level).pinned;
    pinned = pinnedArena().allocateBytes(size);
    stream_.memset(staging->as<char>(), 0, size);
    auto at = [&](int64_t offset) {
      return offset < 0 ? nullptr : staging->as<char>() + offset;
    };
    launchNodes(
        level,
        [](const Node& node) { return node.nulls >= 0 || node.values >= 0; },
        [&](const Node& node, TransferNode& target) {
          target.nulls = reinterpret_cast<uint32_t*>(at(node.nulls));
          target.values = at(node.values);
          target.sizes = reinterpret_cast<int32_t*>(at(node.sizes));
          target.bytes = at(node.bytes);
          target.hostBytes = pinned->as<char>() + node.bytes;
          target.runs = node.runs ? node.runs->as<ElementRun>() : nullptr;
        },
        launchTransferGather);
    stream_.deviceToHostAsync(pinned->as<char>(), staging->as<char>(), size);
    numTransferBytes += size;
    // The next level reads the offsets.
    staging_.push_back(std::move(staging));
  }

  // Returns the Velox vector of node 'index' on the output of 'level'.
  VectorPtr makeVector(int32_t index, int32_t level) const {
    const auto& node = nodes_.at(index);
    const auto& type = node.type;
    const auto rows = static_cast<vector_size_t>(node.numRows);
    if (rows == 0) {
      return BaseVector::create(type, 0, &pool_);
    }
    const auto& pinned = levels_.at(level).pinned;
    auto view = [&](int64_t offset, int64_t bytes) -> BufferPtr {
      return offset < 0 ? nullptr
                        : VeloxWaveBufferView::create(pinned, offset, bytes);
    };
    auto nulls = view(node.nulls, static_cast<int64_t>(bits::nbytes(rows)));
    const auto kind = type->kind();
    switch (kind) { // NOLINT(clang-diagnostic-switch-enum)
      case TypeKind::UNKNOWN:
        return BaseVector::createNullConstant(type, rows, &pool_);
      case TypeKind::VARCHAR:
      case TypeKind::VARBINARY: {
        std::vector<BufferPtr> stringBuffers;
        if (node.numUnits > 0) {
          stringBuffers.push_back(view(node.bytes, node.numUnits));
        }
        return std::make_shared<FlatVector<velox::StringView>>(
            &pool_,
            type,
            std::move(nulls),
            rows,
            view(node.values, rows * static_cast<int64_t>(sizeof(StringView))),
            std::move(stringBuffers));
      }
      case TypeKind::ARRAY:
      case TypeKind::MAP: {
        auto offsets =
            view(node.values, rows * static_cast<int64_t>(sizeof(int32_t)));
        auto sizes =
            view(node.sizes, rows * static_cast<int64_t>(sizeof(int32_t)));
        auto first = makeVector(node.children[0], level + 1);
        if (kind == TypeKind::ARRAY) {
          return std::make_shared<ArrayVector>(
              &pool_,
              type,
              std::move(nulls),
              rows,
              std::move(offsets),
              std::move(sizes),
              std::move(first));
        }
        return std::make_shared<MapVector>(
            &pool_,
            type,
            std::move(nulls),
            rows,
            std::move(offsets),
            std::move(sizes),
            std::move(first),
            makeVector(node.children[1], level + 1));
      }
      case TypeKind::ROW: {
        std::vector<VectorPtr> fields;
        fields.reserve(node.children.size());
        for (const auto child : node.children) {
          fields.push_back(makeVector(child, level));
        }
        return std::make_shared<RowVector>(
            &pool_, type, std::move(nulls), rows, std::move(fields));
      }
      default: {
        const int64_t bytes = kind == TypeKind::BOOLEAN
            ? static_cast<int64_t>(bits::nbytes(rows))
            : static_cast<int64_t>(rows) * valueWidth(kind);
        return VELOX_DYNAMIC_SCALAR_TYPE_DISPATCH_ALL(
            makeFlat,
            kind, // NOLINT(clang-diagnostic-switch-enum)
            type,
            std::move(nulls),
            rows,
            view(node.values, bytes));
      }
    }
  }

  template <TypeKind Kind>
  VectorPtr makeFlat(
      const TypePtr& type,
      BufferPtr nulls,
      vector_size_t rows,
      BufferPtr values) const {
    using T = typename TypeTraits<Kind>::NativeType;
    return std::make_shared<FlatVector<T>>(
        &pool_,
        type,
        std::move(nulls),
        rows,
        std::move(values),
        std::vector<BufferPtr>());
  }

  memory::MemoryPool& pool_;
  Stream& stream_;
  std::vector<Column> columns_;
  std::vector<Node> nodes_;
  std::vector<Level> levels_;
  ParamBlock columnParams_;
  // Parameters and output of the launches.
  std::vector<ParamBlock> params_;
  std::vector<WaveBufferPtr> staging_;
};

} // namespace

// static
std::vector<VectorPtr> VeloxTransfer::transfer(
    const std::vector<TransferSource>& sources,
    int32_t numBlocks,
    const BlockStatus* status,
    memory::MemoryPool& pool,
    Stream& stream) {
  return Transfer(sources, numBlocks, status, pool, stream).run();
}

// static
TransferStats VeloxTransfer::stats() {
  return {numTransfers, numTransferColumns, numTransferBytes};
}

} // namespace facebook::velox::wave
