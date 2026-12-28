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

// The device setup path. The host plans one frame of each distinct frame
// shape (codec graph) and records the decisions that do not depend on the
// data in a ShapeProgram. A parse kernel reads every frame's headers and
// finds its shape in a table of the known shapes, a setup kernel sizes every
// stream of every frame, and an emit kernel writes the decode instructions.

#include <cstddef>
#include <cstdint>

#include "velox/experimental/openzl/OpenZlFormat.h"

namespace facebook::velox::openzl::setup {

constexpr uint32_t kMaxShapeStreams = 128;
constexpr uint32_t kMaxShapeRuns = 96;
constexpr uint32_t kMaxShapeIo = 384;
constexpr uint32_t kMaxShapeNodes = 96;
constexpr uint32_t kMaxShapeConsumers = 6;
/// zstd runs of a frame whose output a late run can wait for one by one.
constexpr uint32_t kMaxShapeZstdWaits = 2;
/// ShapeRun::numZstdWaits of a late run that waits for every zstd frame.
constexpr uint8_t kWaitAllZstd = 0xFF;
constexpr uint16_t kNone = 0xFFFF;
/// Arena streams start at this alignment in a frame's workspace.
constexpr uint64_t kArenaAlignment = 256;
/// Size pool entries of each frame that the parse kernel fills: the node
/// header sizes, then the stored stream sizes.
constexpr uint32_t kSizesPerFrame = kMaxShapeNodes + kMaxShapeStreams;
/// Slots of the shape table, a power of two; it takes up to half as many
/// shapes.
constexpr uint32_t kShapeTableSlots = 4096;

/// The shape key of a frame is a sequence of 32-bit words, which the host
/// and the parse kernel both make from the frame and chunk headers:
///   format version, nodes, stored streams, checksum flags (content 1,
///   compressed 2), outputs, ZL_Type of output 0,
///   then for each node in order its codec type (0 standard, 1 custom),
///   then each node's codec id, then each node's variable outputs, then
///   each node's regenerated streams, then each node's dictionary index,
///   then every regenerated stream distance.
/// Equal keys have equal shape programs.
constexpr uint32_t kShapeKeyHeaderWords = 6;

/// Folds @p word into the key hash @p hash (FNV-1a over the words).
ZLGPU_HD inline uint64_t hashKeyWord(uint64_t hash, uint32_t word) {
  return (hash ^ word) * 0x100000001b3ull;
}

constexpr uint64_t kKeyHashSeed = 0xcbf29ce484222325ull;

/// ShapeTableSlot::shape of the keys whose frames the GPU path does not
/// decode starts here: kUnsupportedShape + the host's index of the reason.
constexpr uint16_t kUnsupportedShape = 0x8000;

/// FrameSetupOut::reason of a frame whose codec run the setup kernel does not
/// size: kRejectedCodec + the codec id.
constexpr uint32_t kRejectedCodec = 0x10000;

/// One slot of the shape table. A slot with @c keyWords 0 is empty.
struct ShapeTableSlot {
  uint64_t hash; ///< hashKeyWord() over the key
  uint32_t keyOffset; ///< in ShapeTable::keys_d
  uint16_t keyWords; ///< length of the key
  uint16_t shape; ///< shape index, or see kUnsupportedShape
};

struct ShapeTable {
  const ShapeTableSlot* slots_d; ///< kShapeTableSlots slots
  const uint32_t* keys_d; ///< words of the keys of all slots
};

/// One frame of the call, as the caller gives it.
struct FrameRef {
  const uint8_t* src_d; ///< the compressed frame
  uint64_t srcSize; ///< bytes at src_d
  uint8_t* dst_d; ///< receives the output
  uint64_t dstCapacity; ///< bytes at dst_d
};

enum class StreamKind : uint8_t {
  Stored, ///< bytes in the frame; ref = stored stream index
  Arena, ///< written by a run into the frame's workspace
  Destination, ///< written by a run straight into the caller's buffer
  View, ///< the bytes of stream ref (a conversion's output)
  Unused,
};

enum class RunKind : uint8_t {
  Fused, ///< one instruction of the fused graph kernel
  Zstd, ///< one frame of the zstd pipeline
  View, ///< no kernel: the output views the input
};

struct ShapeStream {
  StreamKind kind; ///< where the bytes of the stream are
  uint8_t type; ///< ZL_Type
  uint16_t eltWidth; ///< bytes of an element
  uint16_t ref; ///< stored stream or viewed stream, see StreamKind
  uint16_t producer; ///< run index, or kNone
};

struct ShapeRun {
  uint16_t trid; ///< codec id
  RunKind kind; ///< how the run is executed
  uint8_t member; ///< fused member index
  uint16_t node; ///< node index in the chunk header (codec header)
  uint8_t numInputs; ///< streams the run reads
  uint8_t numOutputs; ///< streams the run writes
  uint16_t firstIo; ///< inputs, then outputs, in ShapeProgram::io
  /// Index among the frame's fused runs: the early runs, then the late.
  uint16_t fusedIndex;
  /// The run reads what a zstd run writes, directly or not, so it runs in
  /// the graph launch after the zstd pipeline.
  uint8_t late;
  /// Late fused run: the zstd runs that write its inputs, by their order
  /// among the frame's zstd runs; kWaitAllZstd if there are too many.
  uint8_t numZstdWaits;
  /// Fused consumers and producers in this frame and in the same graph
  /// launch (early or late).
  uint8_t numConsumers;
  uint8_t numProducers; ///< see numConsumers
  uint16_t consumers[kMaxShapeConsumers]; ///< fused indexes
  uint8_t zstdWaits[kMaxShapeZstdWaits]; ///< the first numZstdWaits are set
};

struct ShapeProgram {
  uint32_t formatVersion; ///< OpenZL format version of the frames
  uint16_t numStreams; ///< used entries of streams
  uint16_t numRuns; ///< used entries of runs
  uint16_t numNodes; ///< codec nodes in the chunk header
  uint16_t numStored; ///< streams stored in the frame
  uint16_t numFused; ///< runs of kind Fused, early and late
  uint16_t numEarly; ///< fused runs that do not wait for zstd
  uint16_t numZstd; ///< runs of kind Zstd
  uint16_t finalStream; ///< stream with the output of the frame
  /// The final output is stored in the frame and must be copied.
  uint8_t finalCopy;
  uint8_t unused; ///< padding
  ShapeStream streams[kMaxShapeStreams]; ///< inputs and outputs of the runs
  ShapeRun runs[kMaxShapeRuns]; ///< in the order of the nodes
  uint16_t io[kMaxShapeIo]; ///< stream indexes, see ShapeRun::firstIo
};

/// What the parse kernel finds of one frame, which the setup kernel reads.
struct FrameSetupIn {
  const uint8_t* frame_d; ///< the compressed frame
  const uint8_t* chunk_d; ///< first byte of the frame's only chunk
  uint8_t* dst_d; ///< receives the output
  uint64_t dstCapacity; ///< bytes at dst_d
  uint64_t declaredSize; ///< output size in the frame header
  uint32_t shape; ///< index of the shape program
  uint32_t headersOffset; ///< transform headers, from chunk_d
  uint32_t storedOffset; ///< first stored stream, from chunk_d
  /// Index in the size pool: the node header sizes, then the stored
  /// stream sizes.
  uint32_t sizes;
  uint32_t status; ///< FrameStatus of the parse
};

enum class FrameStatus : uint32_t {
  Ok,
  Corrupt,
  Unsupported,
  TooSmall, ///< the caller's buffer is smaller than the output
  SizeMismatch, ///< the output size differs from the frame header's
  NewShape, ///< the shape is not in the shape table
};

/// What the setup kernel finds for one frame.
struct FrameSetupOut {
  uint64_t outputSize; ///< bytes of the output
  uint64_t workspaceBytes; ///< bytes of the arena streams
  uint64_t maxZstdDst; ///< output bytes of the largest zstd run
  uint64_t zstdDstBytes; ///< content bytes of the frame's zstd runs
  uint32_t numFused; ///< fused runs
  uint32_t numEarly; ///< fused runs that do not wait for zstd
  uint32_t numZstd; ///< zstd runs
  uint32_t numCopyPieces; ///< pieces of the copy of a stored output
  uint32_t status; ///< FrameStatus of the setup
  /// Why the status is Unsupported: the shape (kUnsupportedShape and up) or
  /// kRejectedCodec + the codec id.
  uint32_t reason;
};

/// Where a frame's pieces go, from the device scan.
struct FrameOffsets {
  uint64_t workspace; ///< byte offset in the workspace of the batch
  uint32_t early; ///< among the early fused runs of the batch
  uint32_t late; ///< among the late fused runs of the batch
  uint32_t zstd; ///< among the zstd runs of the batch
  uint32_t copyPieces; ///< among the copy pieces of the batch
};

/// Totals over the batch, from the device scan.
struct SetupTotals {
  uint64_t workspaceBytes; ///< size of the workspace of the batch
  uint64_t maxZstdDst; ///< largest over the frames
  uint64_t zstdDstBytes; ///< sizes the zstd scratch
  /// The early fused runs of every frame come first, then the late.
  uint32_t numFused;
  uint32_t numEarly; ///< fused runs that do not wait for zstd
  uint32_t numZstd; ///< zstd runs
  uint32_t numCopyPieces; ///< pieces of the copies of stored outputs
  uint32_t numBad; ///< frames whose status is not Ok
  uint32_t unused; ///< padding
};

} // namespace facebook::velox::openzl::setup
