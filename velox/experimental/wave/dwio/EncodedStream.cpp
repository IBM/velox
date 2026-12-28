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

#include "velox/experimental/wave/dwio/EncodedStream.h"

#include <fmt/format.h>
#include <folly/Synchronized.h>
#include <array>
#include <memory>

#include "velox/common/base/Exceptions.h"

namespace facebook::velox::wave {

namespace {

bool isEncoding(const EncodingNode& node, WaveEncoding encoding) {
  return node.encoding == static_cast<uint8_t>(encoding);
}

// Returns the type that alphabet values of 'dataType' are read as and the
// type they are tested as, e.g. "int8_t, int64_t". Floats and doubles are
// tested as their bits.
const char* alphabetTypes(uint8_t dataType) {
  // NOLINTNEXTLINE(clang-diagnostic-switch-enum)
  switch (static_cast<WaveDataType>(dataType)) {
    case WaveDataType::kInt8:
      return "int8_t, int64_t";
    case WaveDataType::kUint8:
      return "uint8_t, int64_t";
    case WaveDataType::kInt16:
      return "int16_t, int64_t";
    case WaveDataType::kUint16:
      return "uint16_t, int64_t";
    case WaveDataType::kInt32:
      return "int32_t, int64_t";
    case WaveDataType::kUint32:
      return "uint32_t, int64_t";
    case WaveDataType::kFloat:
      return "int32_t, int32_t";
    case WaveDataType::kDouble:
    case WaveDataType::kInt64:
      return "int64_t, int64_t";
    case WaveDataType::kString:
      return "StringView, StringView";
    default:
      return "uint64_t, int64_t";
  }
}

using FormatEncodings = std::array<std::shared_ptr<const FormatEncoding>, 256>;

folly::Synchronized<FormatEncodings>& formatEncodings() {
  static folly::Synchronized<FormatEncodings> encodings;
  return encodings;
}

// Returns an EncodingNode with no children, aux data or extra.
EncodingNode makeNode(WaveEncoding encoding, WaveDataType dataType) {
  EncodingNode node{};
  node.encoding = static_cast<uint8_t>(encoding);
  node.dataType = static_cast<uint8_t>(dataType);
  node.children[0] = -1;
  node.children[1] = -1;
  node.aux = -1;
  node.extra = -1;
  return node;
}

} // namespace

void registerFormatEncoding(uint8_t code, FormatEncoding encoding) {
  VELOX_CHECK_GE(code, kFirstFormatEncoding);
  auto shared = std::make_shared<const FormatEncoding>(std::move(encoding));
  formatEncodings().withWLock([&](auto& encodings) {
    if (encodings[code] == nullptr) {
      encodings[code] = std::move(shared);
    }
  });
}

const FormatEncoding* FOLLY_NULLABLE formatEncoding(uint8_t code) {
  if (code < kFirstFormatEncoding) {
    return nullptr;
  }
  // Entries are never removed or replaced, so the pointer stays valid.
  return formatEncodings().withRLock(
      [&](const auto& encodings) { return encodings[code].get(); });
}

std::string EncodedStream::prepareFunction(int32_t nodeIdx) const {
  if (nodeIdx == GpuDecode::Encoded::kLengths) {
    if (!lengthsPrepareFunction.empty()) {
      return lengthsPrepareFunction;
    }
    return fmt::format("prepareLengths, {}", accessorList());
  }
  if (nodeIdx == GpuDecode::Encoded::kArrayOffsets) {
    return fmt::format("prepareArrayOffsets, {}", accessorList());
  }
  if (nodeIdx == GpuDecode::Encoded::kStructNulls) {
    if (!structNullsPrepareFunction.empty()) {
      return structNullsPrepareFunction;
    }
    return "prepareStructNulls";
  }
  VELOX_CHECK_LT(nodeIdx, nodes.size());
  const auto& node = nodes[nodeIdx];
  if (const auto* encoding = formatEncoding(node.encoding)) {
    VELOX_CHECK(
        encoding->prepareFunction != nullptr,
        "Encoding has no prepare op: {}",
        static_cast<int32_t>(node.encoding));
    return encoding->prepareFunction(*this, nodeIdx);
  }
  // NOLINTNEXTLINE(clang-diagnostic-switch-enum)
  switch (static_cast<WaveEncoding>(node.encoding)) {
    case WaveEncoding::kTrivial:
      return fmt::format(
          "prepareStringOffsets, {}", nodeAccessors[node.children[0]]);
    case WaveEncoding::kNullable:
      return fmt::format(
          "prepareRankBitmap, true, {}", nodeAccessors[node.children[1]]);
    case WaveEncoding::kMainlyConstant:
      return fmt::format(
          "prepareRankBitmap, false, {}", nodeAccessors[node.children[0]]);
    case WaveEncoding::kRle:
      if (node.flags & EncodingNodeFlags::kRunFilter) {
        return fmt::format(
            "prepareRunFilter, {}, {}, {}",
            alphabetTypes(nodes[node.children[1]].dataType),
            nodeAccessors[node.children[0]],
            nodeAccessors[node.children[1]]);
      }
      return fmt::format("prepareRunEnds, {}", nodeAccessors[node.children[0]]);
    case WaveEncoding::kVarint:
      return "prepareVarintOffsets";
    case WaveEncoding::kDelta:
      return fmt::format(
          "prepareDelta, {}, {}, {}",
          nodeAccessors[node.children[0]],
          nodeAccessors[node.children[1]],
          nodeAccessors[node.extra]);
    case WaveEncoding::kDeltaBlock:
      return "prepareDeltaBlock";
    case WaveEncoding::kDictionary: {
      const auto alphabet = node.children[0];
      return fmt::format(
          "prepareAlphabet, {}, {}",
          alphabetTypes(nodes[alphabet].dataType),
          nodeAccessors[alphabet]);
    }
    default:
      VELOX_UNREACHABLE(
          "Encoding has no prepare op: {}",
          static_cast<int32_t>(node.encoding));
  }
}

// static
int32_t EncodedStream::rankBitmapSize(int32_t numRows) {
  constexpr int32_t kWindow = 256;
  const int32_t numWindows = bits::divRoundUp(numRows, kWindow);
  return static_cast<int32_t>(
      bits::roundUp(numWindows * sizeof(int32_t), sizeof(int64_t)) +
      numWindows * kWindow / 8);
}

int32_t EncodedStream::auxBytes(const EncodingNode& node) const {
  if (const auto* encoding = formatEncoding(node.encoding)) {
    VELOX_CHECK(
        encoding->auxBytes != nullptr,
        "Encoding has no aux data: {}",
        static_cast<int32_t>(node.encoding));
    return encoding->auxBytes(*this, node);
  }
  if (isEncoding(node, WaveEncoding::kRle)) {
    const int32_t numRuns = nodes[node.children[0]].numRows;
    const auto ends =
        static_cast<int32_t>(bits::roundUp(numRuns * sizeof(int32_t), 8));
    if (node.flags & EncodingNodeFlags::kRunFilter) {
      // A bit per run that passes the filter, written 32 bits per warp.
      return ends + bits::roundUp(numRuns, 256) / 8;
    }
    return ends;
  }
  if (isEncoding(node, WaveEncoding::kDelta)) {
    // The values, a number per restatement and a bitmap of restatements.
    return static_cast<int32_t>(
        (node.numRows + nodes[node.children[1]].numRows +
         bits::nwords(node.numRows)) *
        sizeof(uint64_t));
  }
  if (isEncoding(node, WaveEncoding::kDeltaBlock)) {
    // The values, a number per block, then the base, payload offset and bit
    // width of each block.
    return static_cast<int32_t>(
        (node.numRows + 4 * static_cast<int64_t>(node.extra)) *
        sizeof(uint64_t));
  }
  if (isEncoding(node, WaveEncoding::kDictionary)) {
    // A bit per alphabet entry, written 32 bits per warp.
    return bits::roundUp(nodes[node.children[0]].numRows, 256) / 8;
  }
  if (isEncoding(node, WaveEncoding::kTrivial)) {
    // Strings: the offset of each string and the end of the last.
    return static_cast<int32_t>((node.numRows + 1) * sizeof(int32_t));
  }
  if (isEncoding(node, WaveEncoding::kVarint)) {
    // The offset of each value.
    return static_cast<int32_t>(node.numRows * sizeof(int32_t));
  }
  return rankBitmapSize(node.numRows);
}

std::string EncodedStream::accessorList() const {
  std::string result;
  for (const auto& accessor : accessors) {
    if (!result.empty()) {
      result += ", ";
    }
    result += accessor;
  }
  return result;
}

// static
WaveDataType EncodedStream::nullDataType(TypeKind kind) {
  switch (kind) { // NOLINT(clang-diagnostic-switch-enum)
    case TypeKind::BOOLEAN:
      return WaveDataType::kBool;
    case TypeKind::TINYINT:
      return WaveDataType::kInt8;
    case TypeKind::SMALLINT:
      return WaveDataType::kInt16;
    case TypeKind::INTEGER:
      return WaveDataType::kInt32;
    case TypeKind::BIGINT:
    // The values of a column without a stream are never read, so a 64-bit
    // type stands for the HUGEINT and TIMESTAMP ones.
    case TypeKind::HUGEINT:
    case TypeKind::TIMESTAMP:
      return WaveDataType::kInt64;
    case TypeKind::REAL:
      return WaveDataType::kFloat;
    case TypeKind::DOUBLE:
      return WaveDataType::kDouble;
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY:
      return WaveDataType::kString;
    default:
      VELOX_NYI(
          "Type of a missing column is not supported in the Wave reader: {}",
          kind);
  }
}

// static
EncodedStream
EncodedStream::allNull(WaveDataType dataType, bool isNulls, int32_t numRows) {
  EncodedStream stream;
  // The non-null flags of the rows, all false.
  auto nulls = makeNode(WaveEncoding::kConstant, WaveDataType::kBool);
  nulls.numRows = numRows;
  if (isNulls) {
    stream.nodes.push_back(nulls);
    stream.nodeAccessors.emplace_back("NBoolConstant");
  } else {
    auto nullable = makeNode(WaveEncoding::kNullable, dataType);
    nullable.numRows = numRows;
    nullable.children[0] = 1;
    nullable.children[1] = 2;
    // No values.
    auto values = makeNode(WaveEncoding::kConstant, dataType);
    std::string valuesAccessor = dataType == WaveDataType::kString
        ? "NConstantString"
        : dataType == WaveDataType::kBool ? "NBoolConstant"
                                          : "NConstant";
    auto accessor = fmt::format("NNullable<{}>", valuesAccessor);
    stream.nodes = {nullable, values, nulls};
    stream.nodeAccessors = {
        accessor, std::move(valuesAccessor), "NBoolConstant"};
    stream.accessors.push_back(std::move(accessor));
    stream.prepareNodes.push_back(0);
  }
  stream.chunks.push_back(
      ChunkDesc{.firstRow = 0, .root = 0, .shape = 0, .padding = 0});
  stream.numRows = numRows;
  stream.hasNulls = true;
  stream.allNullValues = !isNulls;
  return stream;
}

} // namespace facebook::velox::wave
