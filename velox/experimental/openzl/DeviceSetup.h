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

#include <cuda_runtime_api.h>

#include <cstddef>
#include <cstdint>

#include "velox/experimental/openzl/ShapeProgram.h"

namespace facebook::velox::openzl {
struct ZstdFrame;
struct BatchCopyPiece;
} // namespace facebook::velox::openzl

namespace facebook::velox::openzl::setup {

/// The device arrays of one batch that the setup and scan kernels read and
/// write.
struct SetupArgs {
  /// The shape programs that the frames' shapes index.
  const ShapeProgram* shapes_d;
  /// The parsed header of each frame.
  const FrameSetupIn* frames_d;
  /// kSizesPerFrame stream sizes for each frame, from the parse.
  const uint32_t* sizes_d;
  /// Frames of the batch.
  uint32_t numFrames;
  /// The status, output size and work of each frame.
  FrameSetupOut* outs_d;
  /// Where the work of each frame starts in the batch, from 'outs_d'.
  FrameOffsets* offsets_d;
  /// The sums of 'outs_d' over the frames.
  SetupTotals* totals_d;
};

/// What the parse kernel reads and writes.
struct ParseArgs {
  /// The source and destination of each frame.
  const FrameRef* refs_d;
  /// Frames of the batch.
  uint32_t numFrames;
  /// The shapes known so far, to find the shape of each frame in.
  ShapeTable table;
  /// The parsed header of each frame.
  FrameSetupIn* frames_d;
  /// kSizesPerFrame stream sizes for each frame.
  uint32_t* sizes_d;
};

/// The room of the decode block of a call whose plan is made on the device:
/// the host allocates it before it knows the totals.
struct PlanCapacity {
  /// Bytes of decode workspace.
  uint64_t workspaceBytes;
  /// Bounds of the largest zstd output and of their sum, by which the zstd
  /// decode is launched and its scratch sized.
  uint64_t maxZstdDst;
  uint64_t zstdDstBytes;
  /// Fused decode runs.
  uint32_t numFused;
  /// The zstd frames of the launch: the frames of the plan, then empty
  /// frames that the decoder rejects without reading.
  uint32_t numZstd;
  /// Pieces of the batch copy.
  uint32_t numCopyPieces;
  /// Pads the struct to 8 bytes.
  uint32_t unused;
};

/// What the plan kernel decides from the totals and the capacity. The run
/// counts are laid out so that {zero, numEarly} and {numEarly, numFused} are
/// the run ranges of the early and late fused launches.
struct DevicePlan {
  /// Always 0: the start of the early run range.
  uint32_t zero;
  /// Early fused runs, which do not wait for zstd.
  uint32_t numEarly;
  /// Early and late fused runs.
  uint32_t numFused;
  /// Zstd frames to decode.
  uint32_t numZstd;
  /// Pieces of the batch copy.
  uint32_t numCopyPieces;
  /// 1 if the totals fit the capacity. If 0, the counts are 0 and nothing is
  /// emitted or decoded.
  uint32_t fits;
  /// Not 0 if a zstd frame of the call failed. The late runs then do not run.
  uint32_t zstdFailed;
  /// Pads the struct to 8 bytes.
  uint32_t unused;
};

/// Where the emit kernel writes, after the host allocated by the totals.
struct EmitArgs {
  /// The frames and the results of their setup.
  SetupArgs setup;
  /// Decode workspace of SetupTotals::workspaceBytes.
  std::byte* workspace_d;
  /// SetupTotals::numFused fused descriptors.
  void* fusedDescs_d;
  /// SetupTotals::numFused graph nodes.
  void* graphNodes_d;
  /// SetupTotals::numZstd frames.
  ZstdFrame* zstd_d;
  /// SetupTotals::numCopyPieces pieces.
  BatchCopyPiece* copies_d;
  /// Null, or the plan made on the device. Nothing is emitted unless it fits.
  const DevicePlan* plan_d;
};

/// Parses the headers of every frame and finds its shape in the table:
/// fills @c frames_d and @c sizes_d.
cudaError_t launchParse(const ParseArgs& args, cudaStream_t stream);

/// Sizes every stream of every frame: fills @c outs_d.
cudaError_t launchFrameSetup(const SetupArgs& args, cudaStream_t stream);

/// Places the frames' pieces back to back: fills @c offsets_d and
/// @c totals_d from @c outs_d.
cudaError_t launchSetupScan(const SetupArgs& args, cudaStream_t stream);

/// Compares the totals of @p args with @p capacity and writes the counts of
/// the launches to @p plan_d. One thread.
cudaError_t launchPlan(
    const SetupArgs& args,
    const PlanCapacity& capacity,
    DevicePlan* plan_d,
    cudaStream_t stream);

/// Writes empty frames to zstd_d[plan_d->numZstd, @p numFrames), after the
/// plan's frames, so that the zstd decode can be launched for @p numFrames.
cudaError_t launchPadZstd(
    ZstdFrame* zstd_d,
    const DevicePlan* plan_d,
    uint32_t numFrames,
    cudaStream_t stream);

/// Sets DevicePlan::zstdFailed if one of the plan's zstd statuses at
/// @p statuses_d is not ok.
cudaError_t launchCheckZstd(
    const uint32_t* statuses_d,
    DevicePlan* plan_d,
    cudaStream_t stream);

/// Writes the fused descriptors, their graph nodes, the zstd frames and the
/// copy pieces of every frame whose status is Ok.
cudaError_t launchEmit(const EmitArgs& args, cudaStream_t stream);

/// Bytes of one fused descriptor and of one graph node.
size_t fusedDescBytes();
size_t graphNodeBytes();

/// Caps the pieces that a data-parallel run decodes as (1 to 16).
cudaError_t setMaxPieces(uint32_t maxPieces);

/// Decodes the @p numRuns fused instructions at @p descs_d, in their order,
/// each after the producers that @p nodes_d counts. @p ticket_d is a zeroed
/// word. Persistent: as many blocks as fit, each decoding runs until none
/// is left. Else a block per run, so that other streams' kernels get SMs as
/// the runs end. Runs also wait for the zstd done marks at @p zstdDone_d
/// that their nodes name; a persistent launch then leaves room on every SM
/// for the zstd kernels.
cudaError_t launchFusedGraph(
    const void* descs_d,
    void* nodes_d,
    uint32_t* ticket_d,
    uint32_t numRuns,
    bool persistent,
    const uint32_t* zstdDone_d,
    cudaStream_t stream);

/// Like launchFusedGraph for runs counted on the device: decodes the runs
/// [range_d[0], range_d[1]) of @p descs_d and @p nodes_d. @p maxRuns bounds
/// their number and sizes the launch. Decodes nothing if @p abort_d is not
/// null and the word there is not 0.
cudaError_t launchFusedGraphCounted(
    const void* descs_d,
    void* nodes_d,
    uint32_t* ticket_d,
    const uint32_t* range_d,
    uint32_t maxRuns,
    bool persistent,
    const uint32_t* zstdDone_d,
    const uint32_t* abort_d,
    cudaStream_t stream);

} // namespace facebook::velox::openzl::setup
