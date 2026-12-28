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

#include "velox/experimental/wave/dwio/nimble/NimbleExtract.h"

#include "velox/experimental/openzl/FrameHeader.h"
#include "velox/experimental/openzl/PieceSize.h"
#include "velox/experimental/wave/common/CudaUtil.cuh"

namespace facebook::velox::wave::nimble_extract {

namespace {

// Tablet encodings start with the encoding, the data type and a uint32 row
// count. A chunk starts with a uint32 length and a compression byte.
constexpr int64_t kPrefixSize = 6;
constexpr int64_t kChunkHeaderSize = 5;
constexpr int32_t kMaxDepth = 32;

// Nimble compression types, as in velox/dwio/nimble.
constexpr uint8_t kUncompressed = 0;
constexpr uint8_t kZstd = 1;
constexpr uint8_t kMetaInternal = 2;
constexpr uint8_t kOpenZl = 4;

// How the parent reads an encoding, which decides how it is parsed. As in
// TreeParser of NimbleStream.cpp: kValue for parse(), kBool for parseBool()
// and kLeaf for parseLeaf() with or without BlockBitPacking.
enum class Role : uint8_t {
  kValue,
  kBool,
  kLeaf,
  kLeafNoBlockBits,
};

// Where the node index of a child goes in its parent.
enum class Field : uint8_t {
  kChild0,
  kChild1,
  kExtra,
};

// An encoding of 'size' bytes at 'offset' in the stream to parse, and where
// its node index goes: the record of the parent at 'parentSlot', -1 for the
// root of a chunk.
struct Frame {
  int64_t offset;
  int64_t size;
  int32_t parentSlot;
  Field field;
  Role role;
};

__device__ uint32_t readU32(const uint8_t* data) {
  return data[0] | (data[1] << 8) | (data[2] << 16) |
      (static_cast<uint32_t>(data[3]) << 24);
}

// Width in bits of the physical type of a Nimble data type, 0 if not numeric.
__device__ int32_t physicalBits(uint8_t dataType) {
  switch (static_cast<WaveDataType>(dataType)) {
    case WaveDataType::kInt8:
    case WaveDataType::kUint8:
      return 8;
    case WaveDataType::kInt16:
    case WaveDataType::kUint16:
      return 16;
    case WaveDataType::kInt32:
    case WaveDataType::kUint32:
    case WaveDataType::kFloat:
      return 32;
    case WaveDataType::kInt64:
    case WaveDataType::kUint64:
    case WaveDataType::kDouble:
      return 64;
    default:
      return 0;
  }
}

__device__ bool isSignedInteger(uint8_t dataType) {
  const auto type = static_cast<WaveDataType>(dataType);
  return type == WaveDataType::kInt8 || type == WaveDataType::kInt16 ||
      type == WaveDataType::kInt32 || type == WaveDataType::kInt64;
}

__device__ bool isBlockBitPacking(WaveEncoding encoding) {
  return encoding == WaveEncoding::kBlockBitPacking ||
      encoding == WaveEncoding::kBlockBitPackingV2;
}

// Walks the encodings of one stream and writes their nodes and payloads.
class StreamWalker {
 public:
  __device__ StreamWalker(const ExtractParams& params, int32_t streamIndex)
      : params_(params),
        streamIndex_(streamIndex),
        stream_(
            reinterpret_cast<const uint8_t*>(params.stripe) +
            params.streams[streamIndex].offset),
        streamSize_(params.streams[streamIndex].size) {}

  __device__ ExtractError walk() {
    int64_t position = 0;
    int32_t chunk = 0;
    while (position < streamSize_ && error_ == ExtractError::kNone) {
      if (position + kChunkHeaderSize > streamSize_) {
        fail(ExtractError::kCorrupt, 0);
        break;
      }
      const int64_t length = readU32(stream_ + position);
      if (stream_[position + 4] != kUncompressed) {
        fail(ExtractError::kChunkCompression, 0);
        break;
      }
      if (position + kChunkHeaderSize + length > streamSize_) {
        fail(ExtractError::kCorrupt, 0);
        break;
      }
      walkChunk(chunk++, position + kChunkHeaderSize, length);
      position += kChunkHeaderSize + length;
    }
    return error_;
  }

  __device__ uint8_t errorEncoding() const {
    return errorEncoding_;
  }

 private:
  // Parses the encodings of a chunk in depth first order, a parent before
  // its children and the children in the order of their fields, so that the
  // node indices are those of TreeParser.
  __device__ void walkChunk(int32_t chunk, int64_t offset, int64_t size) {
    chunk_ = chunk;
    numChunkNodes_ = 0;
    depth_ = 0;
    push({offset, size, -1, Field::kChild0, Role::kValue});
    while (depth_ > 0 && error_ == ExtractError::kNone) {
      // A copy, since the pushes of the children reuse the slot.
      const Frame frame = stack_[--depth_];
      parse(frame);
    }
  }

  __device__ void fail(ExtractError error, uint8_t encoding) {
    if (error_ == ExtractError::kNone) {
      error_ = error;
      errorEncoding_ = encoding;
    }
  }

  __device__ void push(const Frame& frame) {
    if (depth_ == kMaxDepth) {
      fail(ExtractError::kTooDeep, 0);
      return;
    }
    stack_[depth_++] = frame;
  }

  // True if [position, position + size) is inside 'frame'.
  __device__ bool inside(const Frame& frame, int64_t position, int64_t size) {
    if (position < 0 || size < 0 || position + size > frame.size) {
      fail(ExtractError::kCorrupt, 0);
      return false;
    }
    return true;
  }

  __device__ uint8_t readU8(const Frame& frame, int64_t position) {
    return inside(frame, position, 1) ? stream_[frame.offset + position] : 0;
  }

  __device__ int64_t readSize(const Frame& frame, int64_t position) {
    return inside(frame, position, 4)
        ? readU32(stream_ + frame.offset + position)
        : 0;
  }

  // Reads a value of 'bits' bits, zero extended, as readPhysical() does.
  __device__ int64_t
  readPhysical(const Frame& frame, int64_t position, int32_t bits) {
    if (!inside(frame, position, bits / 8)) {
      return 0;
    }
    uint64_t value = 0;
    for (int32_t i = 0; i < bits / 8; ++i) {
      value |= static_cast<uint64_t>(stream_[frame.offset + position + i])
          << (8 * i);
    }
    return static_cast<int64_t>(value);
  }

  // Reads the varint of up to 'maxBits' bits at 'position' in 'frame' and
  // advances 'position'.
  __device__ uint64_t
  readVarint(const Frame& frame, int64_t& position, int32_t maxBits = 35) {
    uint64_t value = 0;
    for (int32_t shift = 0; shift < maxBits; shift += 7) {
      if (position >= frame.size) {
        break;
      }
      const uint8_t byte = stream_[frame.offset + position++];
      value |= static_cast<uint64_t>(byte & 0x7f) << shift;
      if ((byte & 0x80) == 0) {
        return value;
      }
    }
    fail(ExtractError::kCorrupt, 0);
    return 0;
  }

  // Returns the slot of the record of a new node of the chunk with the
  // prefix of 'frame' and writes its index to its parent.
  __device__ int32_t addNode(const Frame& frame, EncodingNode& node) {
    const uint8_t* data = stream_ + frame.offset;
    node = EncodingNode{};
    node.encoding = data[0];
    node.dataType = data[1];
    node.numRows = static_cast<int32_t>(readU32(data + 2));
    if (node.numRows < 0) {
      fail(ExtractError::kCorrupt, node.encoding);
    }
    node.children[0] = -1;
    node.children[1] = -1;
    node.aux = -1;
    node.extra = -1;
    const int32_t index = numChunkNodes_++;
    const int32_t slot = atomicAdd(&params_.counts->numNodes, 1);
    if (slot < params_.maxNodes) {
      auto& record = params_.nodes[slot];
      record.stream = streamIndex_;
      record.chunk = chunk_;
      record.index = index;
      record.padding = 0;
    }
    if (frame.parentSlot >= 0 && frame.parentSlot < params_.maxNodes) {
      auto& parent = params_.nodes[frame.parentSlot].node;
      switch (frame.field) {
        case Field::kChild0:
          parent.children[0] = index;
          break;
        case Field::kChild1:
          parent.children[1] = index;
          break;
        case Field::kExtra:
          parent.extra = index;
          break;
      }
    }
    return slot;
  }

  __device__ void writeNode(int32_t slot, const EncodingNode& node) {
    if (slot < params_.maxNodes) {
      // The children's indices are written by the children, after this.
      auto& record = params_.nodes[slot].node;
      record = node;
    }
  }

  // The children of the node being parsed, pushed after it is written so
  // that the first child is parsed first.
  struct Children {
    Frame frames[3];
    int32_t count{0};
  };

  __device__ void addChild(
      Children& children,
      const Frame& parent,
      int64_t position,
      int64_t size,
      Field field,
      Role role) {
    if (!inside(parent, position, size)) {
      return;
    }
    children.frames[children.count++] = {
        parent.offset + position, size, -1, field, role};
  }

  __device__ void pushChildren(Children& children, int32_t slot) {
    for (int32_t i = children.count - 1; i >= 0; --i) {
      children.frames[i].parentSlot = slot;
      push(children.frames[i]);
    }
  }

  __device__ void parse(const Frame& frame) {
    if (frame.size < kPrefixSize) {
      fail(ExtractError::kCorrupt, 0);
      return;
    }
    const uint8_t* data = stream_ + frame.offset;
    const auto encoding = static_cast<WaveEncoding>(data[0]);
    const uint8_t dataType = data[1];
    EncodingNode node;
    Children children;
    int32_t slot;
    switch (frame.role) {
      case Role::kValue:
        if (static_cast<WaveDataType>(dataType) == WaveDataType::kBool &&
            encoding != WaveEncoding::kNullable) {
          slot = addNode(frame, node);
          parseBool(frame, node, children);
        } else {
          slot = addNode(frame, node);
          parseValue(frame, node, children);
        }
        break;
      case Role::kBool:
        if (static_cast<WaveDataType>(dataType) != WaveDataType::kBool) {
          fail(ExtractError::kUnknownEncoding, data[0]);
          return;
        }
        slot = addNode(frame, node);
        parseBool(frame, node, children);
        break;
      case Role::kLeaf:
      case Role::kLeafNoBlockBits: {
        const bool allowBlockBits = frame.role == Role::kLeaf;
        if (encoding == WaveEncoding::kDelta ||
            encoding == WaveEncoding::kDeltaBlock ||
            encoding == WaveEncoding::kVarint) {
          slot = addNode(frame, node);
          parseValue(frame, node, children);
        } else if (encoding == WaveEncoding::kDictionary) {
          if (!allowBlockBits) {
            fail(ExtractError::kUnknownEncoding, data[0]);
            return;
          }
          slot = addNode(frame, node);
          const int64_t alphabetSize = readSize(frame, kPrefixSize);
          const int64_t indices = kPrefixSize + 4 + alphabetSize;
          addChild(
              children,
              frame,
              kPrefixSize + 4,
              alphabetSize,
              Field::kChild0,
              Role::kLeaf);
          addChild(
              children,
              frame,
              indices,
              frame.size - indices,
              Field::kChild1,
              Role::kLeaf);
        } else {
          if (!allowBlockBits && isBlockBitPacking(encoding)) {
            fail(ExtractError::kUnknownEncoding, data[0]);
            return;
          }
          slot = addNode(frame, node);
          setLeaf(frame, node, children);
        }
        break;
      }
    }
    writeNode(slot, node);
    pushChildren(children, slot);
  }

  // As TreeParser::parse() for an encoding that is not a bool of values.
  __device__ void
  parseValue(const Frame& frame, EncodingNode& node, Children& children) {
    const auto encoding = static_cast<WaveEncoding>(node.encoding);
    const bool isString =
        static_cast<WaveDataType>(node.dataType) == WaveDataType::kString;
    const int32_t bits = physicalBits(node.dataType);
    const int64_t position = kPrefixSize;
    if (isString &&
        (encoding == WaveEncoding::kTrivial ||
         encoding == WaveEncoding::kConstant)) {
      parseString(frame, node, children);
      return;
    }
    // Dictionary, RLE and Delta of values that are not numbers or strings
    // are not decoded.
    const bool valueType = isString || bits != 0;
    switch (encoding) {
      case WaveEncoding::kTrivial:
      case WaveEncoding::kFixedBitWidth:
      case WaveEncoding::kConstant:
      case WaveEncoding::kVarint:
      case WaveEncoding::kSimdForBitpack:
      case WaveEncoding::kBlockBitPacking:
      case WaveEncoding::kBlockBitPackingV2:
        setLeaf(frame, node, children);
        break;
      case WaveEncoding::kDictionary:
      case WaveEncoding::kRle: {
        if (!valueType) {
          fail(ExtractError::kUnknownEncoding, node.encoding);
          return;
        }
        // The size of the first child, the first child, then the second.
        const int64_t firstSize = readSize(frame, position);
        const int64_t second = position + 4 + firstSize;
        addChild(
            children,
            frame,
            position + 4,
            firstSize,
            Field::kChild0,
            Role::kValue);
        addChild(
            children,
            frame,
            second,
            frame.size - second,
            Field::kChild1,
            Role::kValue);
        break;
      }
      case WaveEncoding::kMainlyConstant: {
        // The isCommon flags and the others, each after its size, then the
        // common value.
        const int64_t isCommonSize = readSize(frame, position);
        addChild(
            children,
            frame,
            position + 4,
            isCommonSize,
            Field::kChild0,
            Role::kBool);
        const int64_t othersOffset = position + 4 + isCommonSize;
        const int64_t othersSize = readSize(frame, othersOffset);
        addChild(
            children,
            frame,
            othersOffset + 4,
            othersSize,
            Field::kChild1,
            Role::kValue);
        const int64_t commonOffset = othersOffset + 4 + othersSize;
        if (isString) {
          // The common string is its size and bytes.
          node.value = readSize(frame, commonOffset);
          node.dataOffset = frame.offset + commonOffset + 4;
        } else if (bits == 0) {
          fail(ExtractError::kUnknownEncoding, node.encoding);
        } else {
          node.value = readPhysical(frame, commonOffset, bits);
        }
        break;
      }
      case WaveEncoding::kDelta: {
        if (!valueType) {
          fail(ExtractError::kUnknownEncoding, node.encoding);
          return;
        }
        // The sizes of the deltas and the restatements, then these and the
        // is-restatement flags.
        const int64_t deltasSize = readSize(frame, position);
        const int64_t restatementsSize = readSize(frame, position + 4);
        const int64_t deltas = position + 8;
        const int64_t restatements = deltas + deltasSize;
        const int64_t flags = restatements + restatementsSize;
        addChild(
            children, frame, deltas, deltasSize, Field::kChild0, Role::kValue);
        addChild(
            children,
            frame,
            restatements,
            restatementsSize,
            Field::kChild1,
            Role::kValue);
        addChild(
            children,
            frame,
            flags,
            frame.size - flags,
            Field::kExtra,
            Role::kBool);
        break;
      }
      case WaveEncoding::kDeltaBlock:
        setDeltaBlock(frame, node, bits);
        break;
      case WaveEncoding::kNullable: {
        const int64_t valuesSize = readSize(frame, position);
        const int64_t nulls = position + 4 + valuesSize;
        addChild(
            children,
            frame,
            position + 4,
            valuesSize,
            Field::kChild0,
            Role::kValue);
        addChild(
            children,
            frame,
            nulls,
            frame.size - nulls,
            Field::kChild1,
            Role::kBool);
        break;
      }
      default:
        fail(ExtractError::kUnknownEncoding, node.encoding);
    }
  }

  // Compression byte, size of the lengths, lengths, then the string bytes.
  // A Constant string is its size and bytes.
  __device__ void
  parseString(const Frame& frame, EncodingNode& node, Children& children) {
    const int64_t position = kPrefixSize;
    if (static_cast<WaveEncoding>(node.encoding) == WaveEncoding::kConstant) {
      node.value = readSize(frame, position);
      node.dataOffset = frame.offset + position + 4;
      return;
    }
    const int64_t lengthsSize = readSize(frame, position + 1);
    const int64_t blob = position + 5 + lengthsSize;
    addChild(
        children,
        frame,
        position + 5,
        lengthsSize,
        Field::kChild0,
        Role::kValue);
    node.dataOffset = frame.offset + blob;
    addPayload(frame, blob, readU8(frame, position));
  }

  // As TreeParser::parseBool().
  __device__ void
  parseBool(const Frame& frame, EncodingNode& node, Children& children) {
    const int64_t position = kPrefixSize;
    switch (static_cast<WaveEncoding>(node.encoding)) {
      case WaveEncoding::kTrivial:
        node.bitWidth = 1;
        node.dataOffset = frame.offset + position + 1;
        addPayload(frame, position + 1, readU8(frame, position));
        break;
      case WaveEncoding::kConstant:
        node.value = readU8(frame, position);
        break;
      case WaveEncoding::kSparseBool:
        node.value = readU8(frame, position);
        addChild(
            children,
            frame,
            position + 1,
            frame.size - position - 1,
            Field::kChild0,
            Role::kLeaf);
        break;
      case WaveEncoding::kRle: {
        const int64_t lengthsSize = readSize(frame, position);
        addChild(
            children,
            frame,
            position + 4,
            lengthsSize,
            Field::kChild0,
            Role::kLeaf);
        node.value = readU8(frame, position + 4 + lengthsSize);
        break;
      }
      default:
        fail(ExtractError::kUnknownEncoding, node.encoding);
    }
  }

  // As TreeParser::setLeaf() for a node of integers read by row number.
  __device__ void
  setLeaf(const Frame& frame, EncodingNode& node, Children& children) {
    const int64_t position = kPrefixSize;
    const int32_t bits = physicalBits(node.dataType);
    if (bits == 0) {
      fail(ExtractError::kUnknownEncoding, node.encoding);
      return;
    }
    switch (static_cast<WaveEncoding>(node.encoding)) {
      case WaveEncoding::kTrivial:
        node.bitWidth = bits;
        node.dataOffset = frame.offset + position + 1;
        addPayload(frame, position + 1, readU8(frame, position));
        break;
      case WaveEncoding::kFixedBitWidth: {
        node.value = readPhysical(frame, position + 1, bits);
        node.bitWidth = readU8(frame, position + 1 + bits / 8);
        const int64_t payload = position + 2 + bits / 8;
        node.dataOffset = frame.offset + payload;
        addPayload(frame, payload, readU8(frame, position));
        break;
      }
      case WaveEncoding::kConstant:
        node.value = readPhysical(frame, position, bits);
        break;
      case WaveEncoding::kVarint: {
        // Baseline, then the varints.
        node.value = readPhysical(frame, position, bits);
        const int64_t payload = position + bits / 8;
        if (!inside(frame, payload, 0)) {
          return;
        }
        node.dataOffset = frame.offset + payload;
        node.extra = static_cast<int32_t>(frame.size - payload);
        addPayload(frame, payload, kUncompressed);
        break;
      }
      case WaveEncoding::kSimdForBitpack: {
        // Baseline, bit width, rows of the first group, then the groups.
        node.value = readPhysical(frame, position, bits);
        node.bitWidth = readU8(frame, position + bits / 8);
        int64_t payload = position + bits / 8 + 1;
        node.extra = static_cast<int32_t>(readVarint(frame, payload));
        node.dataOffset = frame.offset + payload;
        addPayload(frame, payload, kUncompressed);
        break;
      }
      case WaveEncoding::kBlockBitPacking:
      case WaveEncoding::kBlockBitPackingV2:
        setBlockBits(frame, node, children, bits);
        break;
      default:
        fail(ExtractError::kUnknownEncoding, node.encoding);
    }
  }

  // Compression byte, varint rows per block, varint number of blocks, three
  // metadata encodings each after its varint size, for the first layout the
  // varint rows of the first block, then the payload.
  __device__ void setBlockBits(
      const Frame& frame,
      EncodingNode& node,
      Children& children,
      int32_t bits) {
    int64_t position = kPrefixSize + 1;
    const auto blockSize = readVarint(frame, position);
    readVarint(frame, position);
    if (blockSize == 0) {
      fail(ExtractError::kCorrupt, node.encoding);
      return;
    }
    constexpr Field kFields[] = {Field::kChild0, Field::kChild1, Field::kExtra};
    for (const auto field : kFields) {
      const int64_t size = readVarint(frame, position);
      addChild(children, frame, position, size, field, Role::kLeafNoBlockBits);
      position += size;
    }
    uint64_t firstBlockRows = blockSize;
    if (static_cast<WaveEncoding>(node.encoding) ==
        WaveEncoding::kBlockBitPacking) {
      firstBlockRows = readVarint(frame, position);
    }
    node.value = static_cast<int64_t>(blockSize) |
        (static_cast<int64_t>(firstBlockRows) << 32);
    node.bitWidth = bits;
    node.dataOffset = frame.offset + position;
    addPayload(frame, position, readU8(frame, kPrefixSize));
  }

  // Varint rows per block, varint number of blocks, the varint base of each
  // block, the bit width of each block, the varint payload offset of each
  // block, then the payloads. The prepare op reads the header from
  // 'dataOffset' into a table of the blocks. Checks here that the header is
  // inside the encoding.
  __device__ void
  setDeltaBlock(const Frame& frame, EncodingNode& node, int32_t bits) {
    if (bits == 0) {
      fail(ExtractError::kUnknownEncoding, node.encoding);
      return;
    }
    int64_t position = kPrefixSize;
    const auto blockSize = readVarint(frame, position, 70);
    const auto numBlocks = readVarint(frame, position, 70);
    if (blockSize == 0 ||
        numBlocks !=
            (static_cast<uint64_t>(node.numRows) + blockSize - 1) / blockSize ||
        // Each block has a base, a bit width and an offset of at least a byte.
        // Bounds the loops below by the size of the frame.
        numBlocks > static_cast<uint64_t>(frame.size - position) / 3) {
      fail(ExtractError::kCorrupt, node.encoding);
      return;
    }
    for (uint64_t i = 0; i < numBlocks && error_ == ExtractError::kNone; ++i) {
      readVarint(frame, position, 70);
    }
    position += static_cast<int64_t>(numBlocks);
    for (uint64_t i = 0; i < numBlocks && error_ == ExtractError::kNone; ++i) {
      readVarint(frame, position, 70);
    }
    if (!inside(frame, position, 0)) {
      return;
    }
    node.dataOffset = frame.offset + kPrefixSize;
    node.value = static_cast<int64_t>(blockSize);
    node.extra = static_cast<int32_t>(numBlocks);
    node.bitWidth = bits;
    if (isSignedInteger(node.dataType)) {
      node.flags |= EncodingNodeFlags::kSignedBases;
    }
  }

  // Reports the payload from 'position' to the end of 'frame', compressed
  // with 'compression'.
  __device__ void
  addPayload(const Frame& frame, int64_t position, uint8_t compression) {
    if (!inside(frame, position, 0)) {
      return;
    }
    ExtractedPayload payload{};
    payload.offset = frame.offset + position;
    payload.size = frame.size - position;
    payload.stream = streamIndex_;
    payload.headerOffset = -1;
    payload.compression = compression;
    const uint8_t* bytes = stream_ + payload.offset;
    if (compression == kZstd) {
      // The decompressed size, then a zstd frame.
      if (payload.size < 4) {
        fail(ExtractError::kFrame, 0);
        return;
      }
      payload.decompressedSize = readU32(bytes);
    } else if (compression == kOpenZl) {
      if (!setOpenZl(bytes, payload)) {
        return;
      }
    } else if (compression == kMetaInternal) {
      if (!setMetaInternal(bytes, payload)) {
        return;
      }
    } else if (compression != kUncompressed) {
      fail(ExtractError::kCodec, compression);
      return;
    }
    const int32_t index = atomicAdd(&params_.counts->numPayloads, 1);
    if (index < params_.maxPayloads) {
      params_.payloads[index] = payload;
    }
  }

  // Sets up the MetaInternal payload at 'bytes'. MetaInternal is managed
  // compression: the payload is a bare OpenZL frame, which is then decoded
  // as an OpenZL payload, a bare zstd frame, which keeps kMetaInternal
  // because, unlike a Zstd payload, it has no size prefix, or stored bytes
  // after a 0xFF byte. Returns false and fails the stream for anything else.
  __device__ bool setMetaInternal(
      const uint8_t* bytes,
      ExtractedPayload& payload) {
    if (payload.size >= 1 && bytes[0] == kMetaInternalStored) {
      payload.compression = kMetaInternalStored;
      payload.decompressedSize = payload.size - 1;
      return true;
    }
    switch (openzl::pieceKind(bytes, payload.size)) {
      case openzl::PieceKind::kOpenZl:
        payload.compression = kOpenZl;
        return setOpenZl(bytes, payload);
      case openzl::PieceKind::kZstd: {
        uint64_t decompressedSize = 0;
        if (openzl::pieceDecompressedSize(
                bytes, payload.size, decompressedSize) !=
            openzl::PieceSizeStatus::kOk) {
          fail(ExtractError::kFrame, 0);
          return false;
        }
        payload.decompressedSize = static_cast<int64_t>(decompressedSize);
        return true;
      }
      case openzl::PieceKind::kUnknown:
        break;
    }
    fail(ExtractError::kCodec, kMetaInternal);
    return false;
  }

  // Sets the decompressed size and shape of the OpenZL frame at 'bytes'.
  // Copies the frame and chunk headers out if the shape table does not have
  // the shape. Returns false and fails the stream if the frame cannot be
  // decompressed on the device.
  __device__ bool setOpenZl(const uint8_t* bytes, ExtractedPayload& payload) {
    uint64_t decompressedSize = 0;
    if (openzl::pieceDecompressedSize(bytes, payload.size, decompressedSize) !=
        openzl::PieceSizeStatus::kOk) {
      fail(ExtractError::kFrame, 0);
      return false;
    }
    payload.decompressedSize = static_cast<int64_t>(decompressedSize);
    openzl::setup::HeaderParse header{};
    uint16_t shape = 0;
    const auto status = openzl::setup::findShape(
        bytes, payload.size, params_.shapeTable, nullptr, header, shape);
    // A frame of a shape that the GPU does not decode stays: the
    // decompressor decodes it on the CPU.
    payload.shapeStatus = static_cast<uint8_t>(status);
    if (status == openzl::setup::FrameStatus::Corrupt ||
        status == openzl::setup::FrameStatus::TooSmall) {
      fail(ExtractError::kFrame, 0);
      return false;
    }
    payload.trailerSize =
        static_cast<uint32_t>(payload.size - header.frameSize);
    if (status != openzl::setup::FrameStatus::NewShape) {
      return true;
    }
    payload.headerSize = header.chunkOffset + header.chunkHeaderSize;
    if (payload.headerSize > payload.size) {
      fail(ExtractError::kFrame, 0);
      return false;
    }
    payload.headerOffset = atomicAdd(
        &params_.counts->numHeaderBytes,
        static_cast<int32_t>(payload.headerSize));
    if (payload.headerOffset + payload.headerSize <= params_.maxHeaderBytes) {
      memcpy(params_.headers + payload.headerOffset, bytes, payload.headerSize);
    }
    return true;
  }

  const ExtractParams& params_;
  const int32_t streamIndex_;
  const uint8_t* const stream_;
  const int64_t streamSize_;
  ExtractError error_{ExtractError::kNone};
  uint8_t errorEncoding_{0};
  int32_t chunk_{0};
  int32_t numChunkNodes_{0};
  int32_t depth_{0};
  Frame stack_[kMaxDepth];
};

__global__ void extractKernel(ExtractParams params) {
  const auto streamIndex = blockIdx.x * blockDim.x + threadIdx.x;
  if (streamIndex >= params.numStreams) {
    return;
  }
  StreamWalker walker(params, streamIndex);
  params.errors[streamIndex] = static_cast<uint8_t>(walker.walk());
  params.errorEncodings[streamIndex] = walker.errorEncoding();
}

} // namespace

void launchExtract(const ExtractParams& params, cudaStream_t stream) {
  constexpr int32_t kBlockSize = 64;
  if (params.numStreams == 0) {
    return;
  }
  const int32_t numBlocks = (params.numStreams + kBlockSize - 1) / kBlockSize;
  extractKernel<<<numBlocks, kBlockSize, 0, stream>>>(params);
  CUDA_CHECK(cudaGetLastError());
}

} // namespace facebook::velox::wave::nimble_extract
