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

#include "velox/experimental/openzl/DeviceSetup.h"

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#include "velox/experimental/openzl/BatchCopy.h"
#include "velox/experimental/openzl/FrameHeader.h"
#include "velox/experimental/openzl/FusedRun.cuh"
#include "velox/experimental/openzl/LegacyEntropyFormat.h"
#include "velox/experimental/openzl/OpenZlFormat.h"
#include "velox/experimental/openzl/ZstdFrame.h"

namespace facebook::velox::openzl::setup {
namespace {

using fused_run::Fused;
using run_block_kernel_detail::GraphNode;
using run_block_kernel_detail::GraphTable;

constexpr int kSetupThreads = 128;
constexpr int kScanThreads = 1024;

enum Member : uint8_t {
  kEntropy,
  kFieldLz,
  kQuantize,
  kTranspose,
  kDelta,
  kTokenize,
  kBitpack,
  kRangePack,
  kConstant,
  kEntropyV2,
  kConcat,
};

/// One stream of the frame being set up.
struct Stream {
  uint8_t* data_d;
  uint64_t numElts;
  uint64_t bytes;
  uint32_t eltWidth;
  uint32_t type;
};

/// The frame's state while the setup or emit kernel walks its runs.
struct FrameWalk {
  const ShapeProgram& prog;
  const FrameSetupIn& in;
  const uint32_t* trhSizes;
  const uint32_t* storedSizes;
  uint32_t headerStart[kMaxShapeNodes];
  Stream streams[kMaxShapeStreams];
  /// Leaf blocks of each run's entropy input, by run index (0 for others).
  uint16_t leaves[kMaxShapeRuns];
};

/// Entropy inputs of this many output bytes or more, with several leaf
/// blocks, decode as pieces of at least kLeavesPerPiece leaves each, in
/// parallel CTAs: the leaves are independent.
constexpr uint64_t kEntropyPieceMinBytes = 64 << 10;
constexpr uint32_t kMaxEntropyPieces = 16;
constexpr uint32_t kLeavesPerPiece = 1;

__device__ uint32_t entropyPieces(const FrameWalk& w, uint32_t r) {
  const ShapeRun& run = w.prog.runs[r];
  const uint32_t leaves = w.leaves[r];
  if (run.kind != RunKind::Fused || leaves < 2) {
    return 1;
  }
  const Stream& out = w.streams[w.prog.io[run.firstIo + run.numInputs]];
  if (out.bytes < kEntropyPieceMinBytes) {
    return 1;
  }
  return min(
      kMaxEntropyPieces, (leaves + kLeavesPerPiece - 1) / kLeavesPerPiece);
}

__device__ uint64_t maxU64(uint64_t a, uint64_t b) {
  return a > b ? a : b;
}

__device__ uint64_t minU64(uint64_t a, uint64_t b) {
  return a < b ? a : b;
}

/// Runs of these members decode each output element on its own, so a large
/// run decodes as pieces of consecutive elements, one per kPieceBytes of
/// output, in parallel CTAs.
constexpr uint64_t kPieceBytes = 128 << 10;
constexpr uint32_t kMaxPieces = 16;
__device__ uint32_t gMaxPieces = kMaxPieces;

/// field_lz without tokens copies its literals.
__device__ bool splitsByElement(const FrameWalk& w, const ShapeRun& run) {
  const uint8_t m = run.member;
  return m == kTranspose || m == kTokenize || m == kRangePack ||
      m == kConstant ||
      (m == kFieldLz && w.streams[w.prog.io[run.firstIo + 1]].numElts == 0);
}

/// The pieces that fused run @p r decodes as.
__device__ uint32_t runPieces(const FrameWalk& w, uint32_t r) {
  const ShapeRun& run = w.prog.runs[r];
  if (run.kind != RunKind::Fused || !splitsByElement(w, run)) {
    return entropyPieces(w, r);
  }
  const Stream& out = w.streams[w.prog.io[run.firstIo + run.numInputs]];
  const uint64_t n = minU64(out.bytes / kPieceBytes, gMaxPieces);
  return n < 2 ? 1 : static_cast<uint32_t>(n);
}

__device__ bool isNumericWidth(uint32_t w) {
  return w == 1 || w == 2 || w == 4 || w == 8;
}

__device__ void
setOutput(Stream& out, uint32_t type, uint64_t numElts, uint32_t eltWidth) {
  out.type = type;
  out.numElts = numElts;
  out.eltWidth = eltWidth;
  out.bytes = numElts * eltWidth;
}

/// The output of a conversion, which views its input.
__device__ bool sizeConversion(
    uint32_t trid,
    const uint8_t* h,
    uint32_t hSize,
    const Stream& in,
    Stream& out) {
  const uint64_t bytes = in.numElts * in.eltWidth;
  bool ok = in.eltWidth != 0;
  switch (trid) {
    case codec::kConvertSerialToStruct:
      ok = ok && in.type == kTypeStruct;
      setOutput(out, kTypeSerial, bytes, 1);
      break;
    case codec::kConvertStructToSerial: {
      const uint8_t* p = h;
      const uint64_t width = readVarint(p, h + hSize, ok);
      ok = ok && in.type == kTypeSerial && p == h + hSize && width != 0 &&
          bytes % width == 0;
      setOutput(out, kTypeStruct, ok ? bytes / width : 0, width);
      break;
    }
    case codec::kConvertStructToNumLe:
      ok = ok && in.type == kTypeNumeric && isNumericWidth(in.eltWidth);
      setOutput(out, kTypeStruct, in.numElts, in.eltWidth);
      break;
    case codec::kConvertNumToStructLe:
      ok = ok && in.type == kTypeStruct && isNumericWidth(in.eltWidth);
      setOutput(out, kTypeNumeric, in.numElts, in.eltWidth);
      break;
    case codec::kConvertSerialToNumLe:
      ok = ok && in.type == kTypeNumeric && isNumericWidth(in.eltWidth);
      setOutput(out, kTypeSerial, bytes, 1);
      break;
    case codec::kConvertNumToSerialLe: {
      ok = ok && in.type == kTypeSerial && hSize == 1 && h[0] <= 3;
      const uint32_t width = 1u << (ok ? h[0] : 0);
      ok = ok && bytes % width == 0;
      setOutput(out, kTypeNumeric, bytes / width, width);
      break;
    }
    default:
      return false;
  }
  out.bytes = bytes;
  return ok;
}

__device__ bool sizeBitpack(
    bool serial,
    const uint8_t* h,
    uint32_t hSize,
    const Stream& packed,
    Stream& out) {
  if (hSize == 0 || hSize > 2 || packed.eltWidth != 1) {
    return false;
  }
  const uint32_t eltWidth = 1u << ((h[0] >> 6) & 3);
  const uint32_t nbBits = 1 + (h[0] & 0x3F);
  if (nbBits > eltWidth * 8 || (serial && eltWidth != 1)) {
    return false;
  }
  const uint64_t maxElts = packed.numElts * 8 / nbBits;
  const uint64_t extra = hSize > 1 ? h[1] : 0;
  if (extra > maxElts) {
    return false;
  }
  const uint64_t numElts = maxElts - extra;
  if ((numElts * nbBits + 7) / 8 != packed.numElts) {
    return false;
  }
  setOutput(out, serial ? kTypeSerial : kTypeNumeric, numElts, eltWidth);
  return true;
}

/// The widths of a legacy entropy run, or false for a header the GPU
/// kernel does not take.
__device__ bool entropyWidths(
    uint32_t trid,
    uint32_t version,
    const uint8_t* h,
    uint32_t hSize,
    uint32_t& eltWidth,
    uint32_t& entropyWidth,
    uint32_t& type) {
  eltWidth = 1;
  entropyWidth = 1;
  type = kTypeSerial;
  if (trid == codec::kFseDeprecated) {
    return hSize == 0 || (hSize == 1 && (h[0] == 2 || h[0] == 4));
  }
  if (trid == codec::kHuffmanDeprecated) {
    return true;
  }
  if (hSize < 2) {
    return false;
  }
  const bool transposed = h[0] != 0;
  const uint8_t* p = h + 1;
  bool ok = true;
  const uint64_t width = readVarint(p, h + hSize, ok);
  if (!ok || p != h + hSize || width == 0 || (version >= 11 && width > 2)) {
    return false;
  }
  eltWidth = static_cast<uint32_t>(width);
  entropyWidth = transposed ? 1 : eltWidth;
  type = kTypeStruct;
  return entropyWidth == 1 || entropyWidth == 2;
}

/// False for blocks that the entropy member does not decode.
__device__ bool entropyBlocksSupported(
    const uint8_t* src,
    uint64_t size,
    uint32_t width,
    const legacy_entropy::LeafBlock* blocks,
    int numBlocks) {
  for (int b = 0; b < numBlocks; ++b) {
    const legacy_entropy::BlockHeader& h = blocks[b].header;
    const bool coded =
        h.type == legacy_entropy::kHuf || h.type == legacy_entropy::kFse;
    if ((coded && h.format != 0) ||
        (h.type == legacy_entropy::kFse && width != 1)) {
      return false;
    }
    if (h.type == legacy_entropy::kHuf && width == 2) {
      const uint64_t at = blocks[b].srcOffset + h.headerBytes;
      if (at + 4 > size) {
        return false;
      }
      if (src[at] == 0 &&
          (src[at + 1] > 13 ||
           (src[at + 2] | (src[at + 3] << 8)) + 1u > 4096)) {
        return false;
      }
    }
  }
  return true;
}

__device__ bool sizeEntropy(
    uint32_t trid,
    uint32_t version,
    const uint8_t* h,
    uint32_t hSize,
    const Stream& in,
    Stream& out,
    uint16_t& leaves) {
  uint32_t eltWidth = 0;
  uint32_t width = 0;
  uint32_t type = 0;
  if (in.eltWidth != 1 ||
      !entropyWidths(trid, version, h, hSize, eltWidth, width, type)) {
    return false;
  }
  constexpr uint32_t kWindow = 16;
  legacy_entropy::LeafBlock blocks[kWindow];
  uint64_t decoded = 0;
  int numLeaves = 1;
  for (int first = 0; first < numLeaves; first += kWindow) {
    numLeaves = legacy_entropy::walkBlocks(
        in.data_d,
        in.numElts,
        in.numElts,
        width,
        blocks,
        first,
        kWindow,
        decoded);
    if (numLeaves < 0) {
      return false;
    }
    const int inWindow = min(numLeaves - first, static_cast<int>(kWindow));
    if (!entropyBlocksSupported(
            in.data_d, in.numElts, width, blocks, inWindow)) {
      return false;
    }
  }
  const uint32_t ratio = eltWidth / width;
  if (decoded % ratio != 0) {
    return false;
  }
  leaves = static_cast<uint16_t>(min(numLeaves, 0xFFFF));
  setOutput(out, type, decoded / ratio, eltWidth);
  return true;
}

/// The zstd frame of an OpenZL zstd stream: the element-width varint, then
/// a frame whose header gives the content size.
struct ZstdStream {
  uint64_t frameOffset;
  uint64_t contentSize;
};

__device__ bool
parseZstdStream(const Stream& in, uint32_t version, ZstdStream& z) {
  const uint8_t* p = in.data_d;
  const uint8_t* const end = p + in.bytes;
  bool ok = true;
  const uint64_t width = readVarint(p, end, ok);
  if (!ok || width != 1) {
    return false;
  }
  z.frameOffset = static_cast<uint64_t>(p - in.data_d);
  if (version < 9) {
    if (end - p < 4 || p[0] != 0x28 || p[1] != 0xB5 || p[2] != 0x2F ||
        p[3] != 0xFD) {
      return false;
    }
    p += 4;
  }
  if (p >= end) {
    return false;
  }
  const uint8_t fhd = *p++;
  const uint32_t fcsFlag = fhd >> 6;
  const bool singleSegment = (fhd >> 5) & 1;
  const uint32_t dictIdFlag = fhd & 3;
  const uint32_t dictIdBytes = dictIdFlag == 3 ? 4 : dictIdFlag;
  const uint32_t fcsBytes =
      fcsFlag == 0 ? (singleSegment ? 1 : 0) : (1u << fcsFlag);
  p += singleSegment ? 0 : 1;
  if (dictIdBytes != 0 || fcsBytes == 0 || end - p < fcsBytes) {
    return false;
  }
  uint64_t fcs = 0;
  for (uint32_t i = 0; i < fcsBytes; ++i) {
    fcs |= static_cast<uint64_t>(p[i]) << (8 * i);
  }
  z.contentSize = fcsBytes == 2 ? fcs + 256 : fcs;
  return true;
}

/// The output of huffman_v2 or fse_v2: the header is a flags byte (Huffman:
/// four streams; FSE: the states) and the output size in 1 to 8 bytes.
__device__ bool sizeEntropyV2(
    uint32_t trid,
    const uint8_t* h,
    uint32_t hSize,
    const Stream& table,
    Stream& out) {
  if (hSize < 2 || hSize > 9 || table.numElts < 2 || table.numElts > 256) {
    return false;
  }
  if (trid == codec::kFseV2 ? table.eltWidth != 2 || (h[0] != 2 && h[0] != 4)
                            : table.eltWidth != 1) {
    return false;
  }
  uint64_t size = 0;
  for (uint32_t i = 1; i < hSize; ++i) {
    size |= static_cast<uint64_t>(h[i]) << (8 * (i - 1));
  }
  setOutput(out, kTypeSerial, size, 1);
  return size >= 2;
}

/// The counts of an FSE count header, which must be in the frame.
__device__ bool sizeFseNcount(const Stream& in, Stream& out) {
  if (in.data_d == nullptr) {
    return false;
  }
  int16_t norm[256];
  int lastSymbol = 0;
  int tableLog = 0;
  const size_t consumed = fse::readNCount(
      in.data_d,
      in.bytes,
      norm,
      255,
      legacy_entropy_run::kFseMaxTableLog,
      &lastSymbol,
      &tableLog);
  setOutput(out, kTypeNumeric, static_cast<uint64_t>(lastSymbol) + 1, 2);
  return consumed != 0 && consumed == in.bytes;
}

/// Bits per flatpack index for an alphabet of @p size symbols.
__device__ uint32_t flatpackBits(uint64_t size) {
  return size <= 1 ? static_cast<uint32_t>(size)
                   : 1 + highbit32(static_cast<uint32_t>(size - 1));
}

/// The output of flatpack: the indices end with a 1 bit after the last one,
/// and the packed bytes must be in the frame.
__device__ bool
sizeFlatpack(const Stream& alphabet, const Stream& packed, Stream& out) {
  if (alphabet.numElts > 256 || alphabet.eltWidth != 1 ||
      packed.eltWidth != 1 || (packed.bytes != 0 && packed.data_d == nullptr)) {
    return false;
  }
  uint64_t numElts = 0;
  const uint32_t nbBits = flatpackBits(alphabet.numElts);
  if (packed.bytes != 0 && nbBits != 0) {
    const uint32_t last = packed.data_d[packed.bytes - 1] | 1;
    const uint32_t padding = __clz(last << 24) + 1;
    numElts = (8 * packed.bytes - padding) / nbBits;
  }
  setOutput(out, kTypeSerial, numElts, 1);
  return true;
}

/// Sizes the outputs of @p run from its inputs and codec header.
__device__ bool sizeRun(FrameWalk& w, const ShapeRun& run) {
  const uint16_t* io = w.prog.io + run.firstIo;
  Stream& out = w.streams[io[run.numInputs]];
  const Stream& in0 = w.streams[io[0]];
  const uint32_t trid = run.trid;
  const uint8_t* h =
      w.in.chunk_d + w.in.headersOffset + w.headerStart[run.node];
  const uint32_t hSize = w.trhSizes[run.node];
  if (run.numOutputs != 1) {
    return false;
  }
  switch (trid) {
    case codec::kConvertSerialToStruct:
    case codec::kConvertStructToSerial:
    case codec::kConvertStructToNumLe:
    case codec::kConvertNumToStructLe:
    case codec::kConvertSerialToNumLe:
    case codec::kConvertNumToSerialLe:
      return run.numInputs == 1 && sizeConversion(trid, h, hSize, in0, out);
    case codec::kConstantSerial:
    case codec::kConstantFixed: {
      const uint8_t* p = h;
      bool ok = in0.numElts == 1 && in0.eltWidth != 0;
      const uint64_t count = readVarint(p, h + hSize, ok);
      setOutput(out, in0.type, count, in0.eltWidth);
      return ok && p == h + hSize && count >= 1;
    }
    case codec::kTransposeSplit:
      for (uint32_t i = 1; i < run.numInputs; ++i) {
        if (w.streams[io[i]].numElts != in0.numElts) {
          return false;
        }
      }
      setOutput(out, kTypeStruct, in0.numElts, run.numInputs);
      return true;
    case codec::kQuantizeOffsets:
    case codec::kQuantizeLengths:
      setOutput(out, kTypeNumeric, in0.numElts, 4);
      return run.numInputs == 2 && in0.eltWidth == 1;
    case codec::kDeltaInt: {
      uint64_t numElts = in0.numElts;
      if (w.prog.formatVersion >= 13) {
        if (hSize == 0 ? numElts != 0 : hSize != in0.eltWidth) {
          return false;
        }
        numElts += hSize == 0 ? 0 : 1;
      }
      setOutput(out, kTypeNumeric, numElts, in0.eltWidth);
      return isNumericWidth(in0.eltWidth);
    }
    case codec::kTokenizeFixed:
    case codec::kTokenizeNumeric: {
      const Stream& indices = w.streams[io[1]];
      const bool numeric = trid == codec::kTokenizeNumeric;
      setOutput(
          out,
          numeric ? kTypeNumeric : kTypeStruct,
          indices.numElts,
          in0.eltWidth);
      return isNumericWidth(indices.eltWidth) &&
          (numeric ? isNumericWidth(in0.eltWidth) : in0.eltWidth != 0) &&
          (in0.numElts != 0 || indices.numElts == 0);
    }
    case codec::kBitpackSerial:
    case codec::kBitpackInt:
      return sizeBitpack(trid == codec::kBitpackSerial, h, hSize, in0, out);
    case codec::kRangePack: {
      const uint32_t dstWidth = hSize == 0 ? 0 : h[0];
      setOutput(out, kTypeNumeric, in0.numElts, dstWidth);
      return isNumericWidth(dstWidth) && dstWidth >= in0.eltWidth &&
          (hSize == 1 || hSize == dstWidth + 1);
    }
    case codec::kFieldLz: {
      const uint8_t* p = h;
      bool ok = run.numInputs == 5;
      const uint64_t numElts = readVarint(p, h + hSize, ok);
      setOutput(out, kTypeStruct, numElts, in0.eltWidth);
      return ok && p == h + hSize && isNumericWidth(in0.eltWidth);
    }
    case codec::kFseDeprecated:
    case codec::kHuffmanDeprecated:
    case codec::kHuffmanFixedDeprecated:
      return sizeEntropy(
          trid,
          w.prog.formatVersion,
          h,
          hSize,
          in0,
          out,
          w.leaves[&run - w.prog.runs]);
    case codec::kZstd: {
      ZstdStream z;
      if (!parseZstdStream(in0, w.prog.formatVersion, z)) {
        return false;
      }
      setOutput(out, kTypeSerial, z.contentSize, 1);
      return true;
    }
    case codec::kHuffmanV2:
    case codec::kFseV2:
      return run.numInputs == 2 && sizeEntropyV2(trid, h, hSize, in0, out);
    case codec::kFseNcount:
      return run.numInputs == 1 && sizeFseNcount(in0, out);
    case codec::kFlatpack:
      return run.numInputs == 2 && sizeFlatpack(in0, w.streams[io[1]], out);
    case codec::kSplitN:
    case codec::kSplitNStruct:
    case codec::kSplitNNum: {
      uint64_t numElts = 0;
      for (uint32_t i = 0; i < run.numInputs; ++i) {
        const Stream& input = w.streams[io[i]];
        if (input.eltWidth != in0.eltWidth || input.type != in0.type) {
          return false;
        }
        numElts += input.numElts;
      }
      setOutput(out, in0.type, numElts, in0.eltWidth);
      return run.numInputs <= concat_run::kMaxInputs && out.bytes <= UINT32_MAX;
    }
    default:
      return false;
  }
}

__device__ uint64_t alignUp(uint64_t x, uint64_t a) {
  return (x + a - 1) & ~(a - 1);
}

/// Sizes the frame's streams in run order. With @p workspace_d, also gives
/// each stream its address. Returns the frame status.
__device__ FrameStatus
walkFrame(FrameWalk& w, std::byte* workspace_d, FrameSetupOut& out) {
  const ShapeProgram& prog = w.prog;
  uint32_t start = 0;
  for (uint32_t n = 0; n < prog.numNodes; ++n) {
    w.headerStart[n] = start;
    start += w.trhSizes[n];
  }
  uint64_t storedAt = w.in.storedOffset;
  uint8_t* stored[kMaxShapeStreams];
  for (uint32_t k = 0; k < prog.numStored; ++k) {
    stored[k] = const_cast<uint8_t*>(w.in.chunk_d) + storedAt;
    storedAt += w.storedSizes[k];
  }
  for (uint32_t s = 0; s < prog.numStreams; ++s) {
    const ShapeStream& ss = prog.streams[s];
    Stream& st = w.streams[s];
    st = Stream{};
    if (ss.kind == StreamKind::Stored) {
      st.data_d = stored[ss.ref];
      st.bytes = w.storedSizes[ss.ref];
      st.eltWidth = ss.eltWidth;
      st.type = ss.type;
      if (ss.eltWidth == 0 || st.bytes % ss.eltWidth != 0) {
        return FrameStatus::Corrupt;
      }
      st.numElts = st.bytes / ss.eltWidth;
    }
  }
  uint64_t workspace = 0;
  out = FrameSetupOut{};
  uint32_t extraEarly = 0;
  uint32_t extraLate = 0;
  for (uint32_t r = 0; r < prog.numRuns; ++r) {
    const ShapeRun& run = prog.runs[r];
    w.leaves[r] = 0;
    if (!sizeRun(w, run)) {
      out.reason = kRejectedCodec + run.trid;
      return FrameStatus::Unsupported;
    }
    const uint16_t o = prog.io[run.firstIo + run.numInputs];
    const ShapeStream& os = prog.streams[o];
    Stream& st = w.streams[o];
    if (os.kind == StreamKind::View) {
      st.data_d = w.streams[os.ref].data_d;
    } else if (os.kind == StreamKind::Destination) {
      st.data_d = w.in.dst_d;
    } else if (os.kind == StreamKind::Arena) {
      workspace = alignUp(workspace, kArenaAlignment);
      st.data_d = workspace_d == nullptr
          ? nullptr
          : reinterpret_cast<uint8_t*>(workspace_d + workspace);
      workspace += st.bytes;
    }
    const uint32_t pieces = runPieces(w, r);
    (run.late ? extraLate : extraEarly) += pieces - 1;
    if (run.kind == RunKind::Zstd) {
      ++out.numZstd;
      out.maxZstdDst = maxU64(out.maxZstdDst, st.bytes);
      out.zstdDstBytes += st.bytes;
    }
  }
  const Stream& fin = w.streams[prog.finalStream];
  out.outputSize = fin.bytes;
  out.workspaceBytes = alignUp(workspace, kArenaAlignment);
  out.numFused = prog.numFused + extraEarly + extraLate;
  out.numEarly = prog.numEarly + extraEarly;
  out.numCopyPieces = prog.finalCopy
      ? static_cast<uint32_t>(
            (fin.bytes + kBatchCopyPieceBytes - 1) / kBatchCopyPieceBytes)
      : 0;
  if (w.in.declaredSize != ~uint64_t{0} && fin.bytes != w.in.declaredSize) {
    return FrameStatus::SizeMismatch;
  }
  return fin.bytes > w.in.dstCapacity ? FrameStatus::TooSmall : FrameStatus::Ok;
}

/// One thread per frame: parses its headers and finds its shape.
__global__ void __launch_bounds__(kSetupThreads) parseKernel(ParseArgs a) {
  const uint32_t f = blockIdx.x * blockDim.x + threadIdx.x;
  if (f >= a.numFrames) {
    return;
  }
  const FrameRef ref = a.refs_d[f];
  FrameSetupIn in{};
  in.dst_d = ref.dst_d;
  in.dstCapacity = ref.dstCapacity;
  in.sizes = f * kSizesPerFrame;
  HeaderParse h{};
  uint16_t shape = 0;
  const FrameStatus status = findShape(
      ref.src_d, ref.srcSize, a.table, a.sizes_d + in.sizes, h, shape);
  if (status == FrameStatus::Ok || status == FrameStatus::Unsupported) {
    in.shape = shape;
  }
  in.frame_d = ref.src_d;
  in.chunk_d = ref.src_d + h.chunkOffset;
  in.declaredSize = h.declaredSize;
  in.headersOffset = h.chunkHeaderSize;
  in.storedOffset = static_cast<uint32_t>(h.chunkHeaderSize + h.totalTHSize);
  in.status = static_cast<uint32_t>(status);
  a.frames_d[f] = in;
}

__global__ void __launch_bounds__(kSetupThreads) setupKernel(SetupArgs a) {
  const uint32_t f = blockIdx.x * blockDim.x + threadIdx.x;
  if (f >= a.numFrames) {
    return;
  }
  const FrameSetupIn in = a.frames_d[f];
  if (in.status != static_cast<uint32_t>(FrameStatus::Ok)) {
    FrameSetupOut out{};
    out.status = in.status;
    out.reason = in.shape;
    a.outs_d[f] = out;
    return;
  }
  const ShapeProgram& prog = a.shapes_d[in.shape];
  FrameWalk w{
      prog, in, a.sizes_d + in.sizes, a.sizes_d + in.sizes + prog.numNodes};
  FrameSetupOut out;
  const FrameStatus status = walkFrame(w, nullptr, out);
  if (status != FrameStatus::Ok) {
    const uint64_t size = out.outputSize;
    const uint32_t reason = out.reason;
    out = FrameSetupOut{};
    out.outputSize = size;
    out.reason = reason;
  }
  out.status = static_cast<uint32_t>(status);
  a.outs_d[f] = out;
}

struct ScanSums {
  uint64_t workspace;
  uint64_t zstdDst;
  uint32_t early;
  uint32_t late;
  uint32_t zstd;
  uint32_t pieces;
};

__device__ ScanSums add(const ScanSums& a, const ScanSums& b) {
  return {
      a.workspace + b.workspace,
      a.zstdDst + b.zstdDst,
      a.early + b.early,
      a.late + b.late,
      a.zstd + b.zstd,
      a.pieces + b.pieces};
}

__device__ ScanSums sumsOf(const FrameSetupOut& o) {
  return {
      o.workspaceBytes,
      o.zstdDstBytes,
      o.numEarly,
      o.numFused - o.numEarly,
      o.numZstd,
      o.numCopyPieces};
}

/// One block: each thread takes a contiguous range of frames.
__global__ void __launch_bounds__(kScanThreads) scanKernel(SetupArgs a) {
  __shared__ ScanSums sums[kScanThreads];
  __shared__ uint64_t maxDst[kScanThreads];
  __shared__ uint32_t bad[kScanThreads];
  const uint32_t t = threadIdx.x;
  const uint32_t per = (a.numFrames + kScanThreads - 1) / kScanThreads;
  const uint32_t begin = min(a.numFrames, t * per);
  const uint32_t end = min(a.numFrames, begin + per);
  ScanSums local{};
  uint64_t localMax = 0;
  uint32_t localBad = 0;
  for (uint32_t f = begin; f < end; ++f) {
    const FrameSetupOut& o = a.outs_d[f];
    local = add(local, sumsOf(o));
    localMax = maxU64(localMax, o.maxZstdDst);
    localBad += o.status != static_cast<uint32_t>(FrameStatus::Ok);
  }
  sums[t] = local;
  maxDst[t] = localMax;
  bad[t] = localBad;
  __syncthreads();
  for (uint32_t d = 1; d < kScanThreads; d <<= 1) {
    const ScanSums prev = t >= d ? sums[t - d] : ScanSums{};
    __syncthreads();
    sums[t] = add(sums[t], prev);
    __syncthreads();
  }
  ScanSums run = t == 0 ? ScanSums{} : sums[t - 1];
  for (uint32_t f = begin; f < end; ++f) {
    a.offsets_d[f] = {run.workspace, run.early, run.late, run.zstd, run.pieces};
    run = add(run, sumsOf(a.outs_d[f]));
  }
  for (uint32_t d = kScanThreads / 2; d > 0; d >>= 1) {
    if (t < d) {
      maxDst[t] = maxU64(maxDst[t], maxDst[t + d]);
      bad[t] += bad[t + d];
    }
    __syncthreads();
  }
  if (t == 0) {
    const ScanSums& all = sums[kScanThreads - 1];
    *a.totals_d = {
        all.workspace,
        maxDst[0],
        all.zstdDst,
        all.early + all.late,
        all.early,
        all.zstd,
        all.pieces,
        bad[0],
        0};
  }
}

template <typename T>
__device__ void packMember(Fused::Desc& d, Member m, const T& member) {
  d.member = m;
  memcpy(d.payload, &member, sizeof(member));
}

/// The fused descriptor of @p run.
__device__ Fused::Desc describe(
    const FrameWalk& w,
    const ShapeRun& run,
    uint32_t leafBegin = 0,
    uint32_t leafEnd = 0) {
  const uint16_t* io = w.prog.io + run.firstIo;
  const Stream& in0 = w.streams[io[0]];
  const Stream& out = w.streams[io[run.numInputs]];
  const uint8_t* h =
      w.in.chunk_d + w.in.headersOffset + w.headerStart[run.node];
  const uint32_t hSize = w.trhSizes[run.node];
  Fused::Desc d{};
  switch (run.member) {
    case kEntropy: {
      legacy_entropy_run::LegacyEntropyKernel::Desc m{};
      uint32_t eltWidth = 0;
      uint32_t width = 0;
      uint32_t type = 0;
      entropyWidths(
          run.trid, w.prog.formatVersion, h, hSize, eltWidth, width, type);
      m.src_d = in0.data_d;
      m.dst_d = out.data_d;
      m.srcBytes = in0.numElts;
      m.entropyEltWidth = width;
      m.numEntropyElts = out.bytes / width;
      m.fseStates = run.trid == codec::kFseDeprecated && hSize == 1 ? h[0] : 2;
      m.leafBegin = leafBegin;
      m.leafEnd = leafEnd;
      packMember(d, kEntropy, m);
      break;
    }
    case kFieldLz: {
      field_lz_run::FieldLzKernel::Desc m{};
      m.literals_d = in0.data_d;
      m.tokens_d = w.streams[io[1]].data_d;
      m.offsets_d = w.streams[io[2]].data_d;
      m.extraLiteralLengths_d = w.streams[io[3]].data_d;
      m.extraMatchLengths_d = w.streams[io[4]].data_d;
      m.dst_d = out.data_d;
      m.numLiterals = in0.numElts;
      m.numTokens = w.streams[io[1]].numElts;
      m.numOffsets = w.streams[io[2]].numElts;
      m.numExtraLiteralLengths = w.streams[io[3]].numElts;
      m.numExtraMatchLengths = w.streams[io[4]].numElts;
      m.numElts = out.numElts;
      const uint32_t e = in0.eltWidth;
      m.eltBits = e == 1 ? 0 : e == 2 ? 1 : e == 4 ? 2 : 3;
      packMember(d, kFieldLz, m);
      break;
    }
    case kQuantize: {
      quantize_run::QuantizeKernel::Desc m{};
      m.codes_d = in0.data_d;
      m.bits_d = w.streams[io[1]].data_d;
      m.dst_d = reinterpret_cast<uint32_t*>(out.data_d);
      m.numElts = in0.numElts;
      m.bitsBytes = w.streams[io[1]].numElts;
      m.lengths = run.trid == codec::kQuantizeLengths;
      packMember(d, kQuantize, m);
      break;
    }
    case kTranspose: {
      transpose_run::TransposeSplitKernel::Desc m{};
      m.width = run.numInputs;
      m.numElts = out.numElts;
      for (uint32_t p = 0; p < run.numInputs; ++p) {
        m.planes_d[p] = w.streams[io[p]].data_d;
      }
      m.dst_d = out.data_d;
      packMember(d, kTranspose, m);
      break;
    }
    case kDelta: {
      delta_run::DeltaKernel::Desc m{};
      m.width = in0.eltWidth;
      m.dst_d = out.data_d;
      if (out.numElts != 0) {
        m.deltas_d = in0.data_d;
        m.numDeltas = out.numElts - 1;
        if (w.prog.formatVersion < 13) {
          m.firstInInput = 1;
        } else {
          memcpy(&m.first, h, m.width);
        }
      }
      packMember(d, kDelta, m);
      break;
    }
    case kTokenize: {
      tokenize_run::TokenizeKernel::Desc m{};
      m.alphabet_d = in0.data_d;
      m.indices_d = w.streams[io[1]].data_d;
      m.dst_d = out.data_d;
      m.numElts = w.streams[io[1]].numElts;
      m.alphabetSize = in0.numElts;
      m.width = in0.eltWidth;
      m.indexWidth = w.streams[io[1]].eltWidth;
      packMember(d, kTokenize, m);
      break;
    }
    case kBitpack: {
      bitpack_run::BitpackKernel::Desc m{};
      m.src_d = in0.data_d;
      m.dst_d = out.data_d;
      m.srcBytes = in0.numElts;
      m.numElts = out.numElts;
      m.nbBits = 1 + (h[0] & 0x3F);
      m.width = out.eltWidth;
      packMember(d, kBitpack, m);
      break;
    }
    case kRangePack: {
      range_pack_run::RangePackKernel::Desc m{};
      m.src_d = in0.data_d;
      m.dst_d = out.data_d;
      m.numElts = out.numElts;
      m.srcWidth = in0.eltWidth;
      m.dstWidth = out.eltWidth;
      for (uint32_t i = 1; i < hSize; ++i) {
        m.minValue |= static_cast<uint64_t>(h[i]) << (8 * (i - 1));
      }
      packMember(d, kRangePack, m);
      break;
    }
    case kConstant: {
      constant_run::ConstantKernel::Desc m{};
      m.src_d = in0.data_d;
      m.dst_d = out.data_d;
      m.width = in0.eltWidth;
      m.numBytes = out.numElts * m.width;
      packMember(d, kConstant, m);
      break;
    }
    case kEntropyV2: {
      entropy_v2_run::EntropyV2Kernel::Desc m{};
      m.dst_d = out.data_d;
      m.dstSize = out.bytes;
      if (run.trid == codec::kFseNcount) {
        m.mode = entropy_v2_run::kFseNcount;
        m.src_d = in0.data_d;
        m.srcBytes = in0.bytes;
      } else {
        const Stream& coded = w.streams[io[1]];
        m.lo_d = w.in.frame_d;
        m.src_d = coded.data_d;
        m.srcBytes = coded.bytes;
        m.table_d = in0.data_d;
        m.tableElts = static_cast<uint32_t>(in0.numElts);
        if (run.trid == codec::kHuffmanV2) {
          m.mode = entropy_v2_run::kHuffman;
          m.param = h[0] & 1;
        } else if (run.trid == codec::kFseV2) {
          m.mode = entropy_v2_run::kFse;
          m.param = h[0];
        } else {
          m.mode = entropy_v2_run::kFlatpack;
          m.param = flatpackBits(in0.numElts);
        }
      }
      packMember(d, kEntropyV2, m);
      break;
    }
    case kConcat: {
      concat_run::ConcatKernel::Desc m{};
      uint64_t end = 0;
      for (uint32_t i = 0; i < run.numInputs; ++i) {
        const Stream& input = w.streams[io[i]];
        m.inputs_d[i] = input.data_d;
        end += input.bytes;
        m.ends[i] = static_cast<uint32_t>(end);
      }
      m.dst_d = out.data_d;
      m.numInputs = run.numInputs;
      packMember(d, kConcat, m);
      break;
    }
    default:
      break;
  }
  return d;
}

template <typename T>
__device__ T unpackMember(const Fused::Desc& d) {
  T member;
  memcpy(&member, d.payload, sizeof(member));
  return member;
}

/// Piece @p k of the @p count pieces of @p run: a share of its @p leaves
/// entropy leaf blocks, or of its output elements.
__device__ Fused::Desc describePiece(
    const FrameWalk& w,
    const ShapeRun& run,
    uint32_t leaves,
    uint32_t k,
    uint32_t count) {
  if (!splitsByElement(w, run)) {
    return describe(w, run, leaves * k / count, leaves * (k + 1) / count);
  }
  Fused::Desc d = describe(w, run);
  const Stream& out = w.streams[w.prog.io[run.firstIo + run.numInputs]];
  const uint64_t b = out.numElts * k / count;
  const uint64_t e = out.numElts * (k + 1) / count;
  switch (run.member) {
    case kTranspose: {
      auto m = unpackMember<transpose_run::TransposeSplitKernel::Desc>(d);
      for (uint32_t p = 0; p < m.width; ++p) {
        m.planes_d[p] += b;
      }
      m.dst_d += b * m.width;
      m.numElts = e - b;
      packMember(d, kTranspose, m);
      break;
    }
    case kTokenize: {
      auto m = unpackMember<tokenize_run::TokenizeKernel::Desc>(d);
      m.indices_d += b * m.indexWidth;
      m.dst_d += b * m.width;
      m.numElts = e - b;
      packMember(d, kTokenize, m);
      break;
    }
    case kFieldLz: {
      auto m = unpackMember<field_lz_run::FieldLzKernel::Desc>(d);
      m.literals_d += b << m.eltBits;
      m.dst_d += b << m.eltBits;
      m.numLiterals = e - b;
      m.numElts = e - b;
      packMember(d, kFieldLz, m);
      break;
    }
    case kRangePack: {
      auto m = unpackMember<range_pack_run::RangePackKernel::Desc>(d);
      m.src_d += b * m.srcWidth;
      m.dst_d += b * m.dstWidth;
      m.numElts = e - b;
      packMember(d, kRangePack, m);
      break;
    }
    default: {
      auto m = unpackMember<constant_run::ConstantKernel::Desc>(d);
      m.dst_d += b * m.width;
      m.numBytes = (e - b) * m.width;
      packMember(d, kConstant, m);
      break;
    }
  }
  return d;
}

/// The zstd done marks that the late run @p run waits for: those of the
/// frames that write its inputs, the frame's first zstd at @p firstZstd. A
/// run that reads through the read-only data cache, or reads too many zstd
/// outputs, waits for the mark after the whole pipeline, at @p numZstd.
__device__ void setZstdWaits(
    GraphNode& node,
    const ShapeRun& run,
    const Fused::Desc& desc,
    uint32_t firstZstd,
    uint32_t numZstd) {
  if (!run.late) {
    return;
  }
  if (run.numZstdWaits == kWaitAllZstd || !Fused::readsInputsCoherently(desc)) {
    node.numZstdWaits = 1;
    node.zstdWaits[0] = numZstd;
    return;
  }
  node.numZstdWaits = run.numZstdWaits;
  for (uint32_t k = 0; k < run.numZstdWaits; ++k) {
    node.zstdWaits[k] = firstZstd + run.zstdWaits[k];
  }
}

__global__ void
planKernel(SetupArgs a, PlanCapacity capacity, DevicePlan* plan) {
  const SetupTotals totals = *a.totals_d;
  const bool fits = totals.workspaceBytes <= capacity.workspaceBytes &&
      totals.numFused <= capacity.numFused &&
      totals.numZstd <= capacity.numZstd &&
      totals.maxZstdDst <= capacity.maxZstdDst &&
      totals.zstdDstBytes <= capacity.zstdDstBytes &&
      totals.numCopyPieces <= capacity.numCopyPieces;
  *plan = {
      .zero = 0,
      .numEarly = fits ? totals.numEarly : 0,
      .numFused = fits ? totals.numFused : 0,
      .numZstd = fits ? totals.numZstd : 0,
      .numCopyPieces = fits ? totals.numCopyPieces : 0,
      .fits = fits ? 1u : 0u,
      .zstdFailed = 0,
      .unused = 0};
}

__global__ void
padZstdKernel(ZstdFrame* zstd, const DevicePlan* plan, uint32_t numFrames) {
  for (uint32_t i = plan->numZstd + blockIdx.x * blockDim.x + threadIdx.x;
       i < numFrames;
       i += gridDim.x * blockDim.x) {
    zstd[i] = ZstdFrame{nullptr, 0, nullptr, 0, false};
  }
}

__global__ void checkZstdKernel(const uint32_t* statuses, DevicePlan* plan) {
  const uint32_t numZstd = plan->numZstd;
  for (uint32_t i = blockIdx.x * blockDim.x + threadIdx.x; i < numZstd;
       i += gridDim.x * blockDim.x) {
    if (statuses[i] != 0) {
      atomicOr(&plan->zstdFailed, 1u);
    }
  }
}

__global__ void __launch_bounds__(kSetupThreads) emitKernel(EmitArgs a) {
  const uint32_t f = blockIdx.x * blockDim.x + threadIdx.x;
  if (a.plan_d != nullptr && a.plan_d->fits == 0) {
    return;
  }
  if (f >= a.setup.numFrames ||
      a.setup.outs_d[f].status != static_cast<uint32_t>(FrameStatus::Ok)) {
    return;
  }
  const FrameSetupIn in = a.setup.frames_d[f];
  const FrameOffsets at = a.setup.offsets_d[f];
  const ShapeProgram& prog = a.setup.shapes_d[in.shape];
  FrameWalk w{
      prog,
      in,
      a.setup.sizes_d + in.sizes,
      a.setup.sizes_d + in.sizes + prog.numNodes};
  FrameSetupOut out;
  walkFrame(w, a.workspace_d + at.workspace, out);
  // The early runs of the batch, then the late. Consumer indexes are
  // within the run's launch.
  const uint32_t numEarly = a.setup.totals_d->numEarly;
  const uint32_t numZstd = a.setup.totals_d->numZstd;
  auto* const descs = static_cast<Fused::Desc*>(a.fusedDescs_d);
  auto* const nodes = static_cast<GraphNode*>(a.graphNodes_d);
  uint32_t zstd = at.zstd;
  // Pieces of each fused run, and the extra slots that the runs before it
  // in its launch take, by fused index.
  uint8_t pieces[kMaxShapeRuns];
  uint16_t shift[kMaxShapeRuns];
  for (uint32_t r = 0; r < prog.numRuns; ++r) {
    if (prog.runs[r].kind == RunKind::Fused) {
      pieces[prog.runs[r].fusedIndex] = (uint8_t)runPieces(w, r);
    }
  }
  uint32_t extra = 0;
  for (uint32_t fi = 0; fi < prog.numFused; ++fi) {
    if (fi == prog.numEarly) {
      extra = 0;
    }
    shift[fi] = (uint16_t)extra;
    extra += pieces[fi] - 1;
  }
  for (uint32_t r = 0; r < prog.numRuns; ++r) {
    const ShapeRun& run = prog.runs[r];
    if (run.kind == RunKind::Fused) {
      // In the launch: the early runs at.early, the late at.late.
      const uint32_t base = run.late ? at.late - prog.numEarly : at.early;
      const uint32_t local = base + run.fusedIndex + shift[run.fusedIndex];
      const uint32_t slot = (run.late ? numEarly : 0) + local;
      const uint32_t count = pieces[run.fusedIndex];
      GraphNode node{};
      node.pending = run.numProducers;
      node.numConsumers = run.numConsumers;
      for (uint32_t c = 0; c < run.numConsumers; ++c) {
        const uint32_t consumer = run.consumers[c];
        node.consumers[c] = base + consumer + shift[consumer];
      }
      if (count == 1) {
        descs[slot] = describe(w, run);
        setZstdWaits(node, run, descs[slot], at.zstd, numZstd);
        nodes[slot] = node;
      } else {
        const uint32_t leaves = w.leaves[r];
        node.groupHead = local + 1;
        node.groupSize = count;
        node.groupLeft = (int32_t)count;
        for (uint32_t k = 0; k < count; ++k) {
          descs[slot + k] = describePiece(w, run, leaves, k, count);
          if (k == 0) {
            setZstdWaits(node, run, descs[slot], at.zstd, numZstd);
            nodes[slot] = node;
          } else {
            GraphNode piece{};
            piece.pending = 1;
            piece.groupHead = local + 1;
            nodes[slot + k] = piece;
          }
        }
      }
    } else if (run.kind == RunKind::Zstd) {
      const Stream& src = w.streams[prog.io[run.firstIo]];
      const Stream& dst = w.streams[prog.io[run.firstIo + 1]];
      ZstdStream z;
      parseZstdStream(src, prog.formatVersion, z);
      a.zstd_d[zstd++] = ZstdFrame{
          .src_d = src.data_d + z.frameOffset,
          .srcSize = src.bytes - z.frameOffset,
          .dst_d = dst.data_d,
          .dstSize = dst.bytes,
          .magicless = prog.formatVersion >= 9,
      };
    }
  }
  if (prog.finalCopy) {
    const Stream& fin = w.streams[prog.finalStream];
    for (uint32_t p = 0; p < out.numCopyPieces; ++p) {
      const uint64_t offset = p * kBatchCopyPieceBytes;
      a.copies_d[at.copyPieces + p] = BatchCopyPiece{
          .dst_d = reinterpret_cast<std::byte*>(in.dst_d) + offset,
          .src_d = reinterpret_cast<const std::byte*>(fin.data_d) + offset,
          .size = minU64(kBatchCopyPieceBytes, fin.bytes - offset),
      };
    }
  }
}

uint32_t gridFor(uint32_t n) {
  return std::max<uint32_t>(1, (n + kSetupThreads - 1) / kSetupThreads);
}

} // namespace

cudaError_t launchParse(const ParseArgs& args, cudaStream_t stream) {
  if (args.numFrames == 0) {
    return cudaSuccess;
  }
  parseKernel<<<
      (args.numFrames + kSetupThreads - 1) / kSetupThreads,
      kSetupThreads,
      0,
      stream>>>(args);
  return cudaGetLastError();
}

cudaError_t launchFrameSetup(const SetupArgs& args, cudaStream_t stream) {
  setupKernel<<<gridFor(args.numFrames), kSetupThreads, 0, stream>>>(args);
  return cudaGetLastError();
}

cudaError_t launchSetupScan(const SetupArgs& args, cudaStream_t stream) {
  scanKernel<<<1, kScanThreads, 0, stream>>>(args);
  return cudaGetLastError();
}

cudaError_t launchPlan(
    const SetupArgs& args,
    const PlanCapacity& capacity,
    DevicePlan* plan_d,
    cudaStream_t stream) {
  planKernel<<<1, 1, 0, stream>>>(args, capacity, plan_d);
  return cudaGetLastError();
}

cudaError_t launchPadZstd(
    ZstdFrame* zstd_d,
    const DevicePlan* plan_d,
    uint32_t numFrames,
    cudaStream_t stream) {
  if (numFrames == 0) {
    return cudaSuccess;
  }
  padZstdKernel<<<
      std::min<uint32_t>(32, (numFrames + 255) / 256),
      256,
      0,
      stream>>>(zstd_d, plan_d, numFrames);
  return cudaGetLastError();
}

cudaError_t launchCheckZstd(
    const uint32_t* statuses_d,
    DevicePlan* plan_d,
    cudaStream_t stream) {
  checkZstdKernel<<<32, 256, 0, stream>>>(statuses_d, plan_d);
  return cudaGetLastError();
}

cudaError_t launchEmit(const EmitArgs& args, cudaStream_t stream) {
  emitKernel<<<gridFor(args.setup.numFrames), kSetupThreads, 0, stream>>>(args);
  return cudaGetLastError();
}

size_t fusedDescBytes() {
  return sizeof(Fused::Desc);
}

size_t graphNodeBytes() {
  return sizeof(GraphNode);
}

namespace {

// Appends one CSV line per run of a graph launch to the file named by
// OPENZL_GPU_GRAPH_TIMING_FILE: the launch number, the run, its codec, when
// its block took it, when its inputs were ready and when it ended (ns from
// the first run taken), and for field_lz its tokens, elements and element
// width. The header line is written when the file is empty.
void appendGraphTimingFile(
    const char* path,
    const std::vector<uint64_t>& t,
    const std::vector<Fused::Desc>& descs,
    uint64_t first,
    const char* const* names,
    size_t numNames) {
  static uint32_t launch = 0;
  FILE* file = fopen(path, "a");
  if (file == nullptr) {
    return;
  }
  if (ftell(file) == 0) {
    fprintf(
        file,
        "launch,run,codec,taken_ns,ready_ns,end_ns,tokens,elements,"
        "element_bytes\n");
  }
  for (size_t r = 0; r < descs.size(); ++r) {
    const uint32_t m = std::min<uint32_t>(descs[r].member, numNames - 1);
    uint64_t tokens = 0;
    uint64_t elements = 0;
    uint32_t elementBytes = 0;
    if (descs[r].member == 1) {
      field_lz_run::FieldLzKernel::Desc d;
      memcpy(&d, descs[r].payload, sizeof(d));
      tokens = d.numTokens;
      elements = d.numElts;
      elementBytes = 1u << d.eltBits;
    }
    fprintf(
        file,
        "%u,%zu,%s,%llu,%llu,%llu,%llu,%llu,%u\n",
        launch,
        r,
        names[m],
        (unsigned long long)(t[3 * r] - first),
        (unsigned long long)(t[3 * r + 1] - first),
        (unsigned long long)(t[3 * r + 2] - first),
        (unsigned long long)tokens,
        (unsigned long long)elements,
        elementBytes);
  }
  fclose(file);
  ++launch;
}

/// Prints where the time of a graph launch went (OPENZL_GPU_GRAPH_TIMING=1):
/// its span, the run time per codec, and the slowest runs with the time
/// they waited for producers. With OPENZL_GPU_GRAPH_TIMING_FILE also appends
/// every run to that file. Synchronizes @p stream and frees @p timing_d.
void printGraphTiming(
    const void* descs_d,
    uint64_t* timing_d,
    uint32_t numRuns,
    cudaStream_t stream) {
  static const char* const kNames[] = {
      "entropy",
      "field_lz",
      "quantize",
      "transpose",
      "delta",
      "tokenize",
      "bitpack",
      "range_pack",
      "constant",
      "entropy_v2",
      "concat"};
  constexpr size_t kNumMembers = sizeof(kNames) / sizeof(kNames[0]);
  std::vector<uint64_t> t(3 * (size_t)numRuns);
  std::vector<Fused::Desc> descs(numRuns);
  cudaMemcpyAsync(
      t.data(),
      timing_d,
      t.size() * sizeof(uint64_t),
      cudaMemcpyDeviceToHost,
      stream);
  cudaMemcpyAsync(
      descs.data(),
      descs_d,
      descs.size() * sizeof(Fused::Desc),
      cudaMemcpyDeviceToHost,
      stream);
  cudaFreeAsync(timing_d, stream);
  if (cudaStreamSynchronize(stream) != cudaSuccess || numRuns == 0) {
    return;
  }
  uint64_t first = UINT64_MAX;
  uint64_t last = 0;
  double sum[kNumMembers] = {};
  double worst[kNumMembers] = {};
  uint32_t count[kNumMembers] = {};
  std::vector<uint32_t> order(numRuns);
  for (uint32_t r = 0; r < numRuns; ++r) {
    order[r] = r;
    first = std::min(first, t[3 * r]);
    last = std::max(last, t[3 * r + 2]);
    const uint32_t m = std::min<uint32_t>(descs[r].member, kNumMembers - 1);
    const double us = (t[3 * r + 2] - t[3 * r + 1]) / 1e3;
    sum[m] += us;
    worst[m] = std::max(worst[m], us);
    ++count[m];
  }
  const size_t k = std::min<size_t>(6, numRuns);
  std::partial_sort(
      order.begin(),
      order.begin() + k,
      order.end(),
      [&](uint32_t a, uint32_t b) {
        return t[3 * a + 2] - t[3 * a + 1] > t[3 * b + 2] - t[3 * b + 1];
      });
  std::string text;
  for (size_t m = 0; m < kNumMembers; ++m) {
    if (count[m] != 0) {
      text += std::string(" ") + kNames[m] + " " + std::to_string(count[m]) +
          "/" + std::to_string((int)sum[m]) + "/" +
          std::to_string((int)worst[m]);
    }
  }
  text += "; slowest (codec run us, waited us, ends at us):";
  for (size_t i = 0; i < k; ++i) {
    const uint32_t r = order[i];
    text += std::string(" ") +
        kNames[std::min<uint32_t>(descs[r].member, kNumMembers - 1)] + " " +
        std::to_string((t[3 * r + 2] - t[3 * r + 1]) / 1000) + "/" +
        std::to_string((t[3 * r + 1] - t[3 * r]) / 1000) + "/" +
        std::to_string((t[3 * r + 2] - first) / 1000);
    if (descs[r].member == 1) {
      field_lz_run::FieldLzKernel::Desc d;
      memcpy(&d, descs[r].payload, sizeof(d));
      text += " [" + std::to_string(d.numTokens) + " tokens, " +
          std::to_string(d.numElts) + " x " + std::to_string(1u << d.eltBits) +
          " B]";
    } else if (descs[r].member == 0) {
      legacy_entropy_run::LegacyEntropyKernel::Desc d;
      memcpy(&d, descs[r].payload, sizeof(d));
      text += " [" + std::to_string(d.srcBytes) + " B in, " +
          std::to_string(d.numEntropyElts) + " x " +
          std::to_string(d.entropyEltWidth) + " B, states " +
          std::to_string(d.fseStates) + "]";
    }
  }
  fprintf(
      stderr,
      "graph timing: %u runs, span %d us; per codec runs/sum us/max us:%s\n",
      numRuns,
      (int)((last - first) / 1000),
      text.c_str());
  if (const char* path = getenv("OPENZL_GPU_GRAPH_TIMING_FILE")) {
    appendGraphTimingFile(path, t, descs, first, kNames, kNumMembers);
  }
}

} // namespace

cudaError_t setMaxPieces(uint32_t maxPieces) {
  const uint32_t value = maxPieces < kMaxPieces ? maxPieces : kMaxPieces;
  return cudaMemcpyToSymbol(gMaxPieces, &value, sizeof(value));
}

namespace {

// Launches the fused graph kernel on the runs of @p table. @p numRuns is the
// number of runs, or a bound of it if they are counted on the device.
cudaError_t launchGraph(
    GraphTable& table,
    uint32_t numRuns,
    bool persistent,
    cudaStream_t stream) {
  const auto kernel = &run_block_kernel_detail::decodeGraph<Fused>;
  static const uint32_t residentBlocks = [&] {
    if constexpr (Fused::kSharedBytes > 48 * 1024) {
      cudaFuncSetAttribute(
          kernel,
          cudaFuncAttributeMaxDynamicSharedMemorySize,
          static_cast<int>(Fused::kSharedBytes));
    }
    int perSm = 0;
    int device = 0;
    int numSms = 0;
    cudaOccupancyMaxActiveBlocksPerMultiprocessor(
        &perSm, kernel, Fused::kThreads, Fused::kSharedBytes);
    cudaGetDevice(&device);
    cudaDeviceGetAttribute(&numSms, cudaDevAttrMultiProcessorCount, device);
    return static_cast<uint32_t>(std::max(1, perSm * numSms));
  }();
  // Runs that wait for zstd frames leave a block's room on every SM, so
  // that the zstd kernels they wait for always find one.
  static const uint32_t sharedBlocks = [&] {
    int device = 0;
    int numSms = 0;
    cudaGetDevice(&device);
    cudaDeviceGetAttribute(&numSms, cudaDevAttrMultiProcessorCount, device);
    return std::max<uint32_t>(1, residentBlocks - (uint32_t)numSms);
  }();
  table.oneRunPerBlock = !persistent;
  const char* timingEnv = getenv("OPENZL_GPU_GRAPH_TIMING");
  const bool timed =
      timingEnv != nullptr && timingEnv[0] == '1' && table.range == nullptr;
  if (timed &&
      cudaMallocAsync(
          reinterpret_cast<void**>(&table.timing),
          3 * sizeof(uint64_t) * numRuns,
          stream) != cudaSuccess) {
    table.timing = nullptr;
  }
  kernel<<<
      persistent
          ? std::min(
                numRuns,
                table.zstdDone != nullptr ? sharedBlocks : residentBlocks)
          : numRuns,
      Fused::kThreads,
      Fused::kSharedBytes,
      stream>>>(table);
  const cudaError_t err = cudaGetLastError();
  if (table.timing != nullptr) {
    printGraphTiming(table.descs[0], table.timing, numRuns, stream);
  }
  return err;
}

} // namespace

cudaError_t launchFusedGraph(
    const void* descs_d,
    void* nodes_d,
    uint32_t* ticket_d,
    uint32_t numRuns,
    bool persistent,
    const uint32_t* zstdDone_d,
    cudaStream_t stream) {
  if (numRuns == 0) {
    return cudaSuccess;
  }
  GraphTable table{};
  table.numBatches = 1;
  table.begin[0] = 0;
  table.begin[1] = numRuns;
  table.descs[0] = descs_d;
  table.nodes[0] = static_cast<GraphNode*>(nodes_d);
  table.ticket = ticket_d;
  table.zstdDone = zstdDone_d;
  return launchGraph(table, numRuns, persistent, stream);
}

cudaError_t launchFusedGraphCounted(
    const void* descs_d,
    void* nodes_d,
    uint32_t* ticket_d,
    const uint32_t* range_d,
    uint32_t maxRuns,
    bool persistent,
    const uint32_t* zstdDone_d,
    const uint32_t* abort_d,
    cudaStream_t stream) {
  if (maxRuns == 0) {
    return cudaSuccess;
  }
  GraphTable table{};
  table.numBatches = 1;
  table.begin[0] = 0;
  table.begin[1] = UINT32_MAX;
  table.descs[0] = descs_d;
  table.nodes[0] = static_cast<GraphNode*>(nodes_d);
  table.ticket = ticket_d;
  table.zstdDone = zstdDone_d;
  table.range = range_d;
  table.abort = abort_d;
  return launchGraph(table, maxRuns, persistent, stream);
}

} // namespace facebook::velox::openzl::setup
