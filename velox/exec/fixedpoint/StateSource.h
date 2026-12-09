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

#include "velox/core/FixedPointPlanNodes.h"
#include "velox/exec/Operator.h"

namespace facebook::velox::exec {

class FixedPointLoop;

/// Emits, from each batch of a Vector persistent state entry, the columns a
/// StateSourceNode reads (every column for a FixedPointNode leaf). The batches
/// are snapshotted when the operator is created so later writes to the same
/// entry do not affect this read.  A delta source reads what an iteration
/// consumes -- an append entry's latest delta (the frontier) or a replace
/// entry's full contents; a non-delta source reads the entry's whole contents
/// (the fixed point's output, an append entry's whole accumulation).  The
/// drivers of a pipeline split the batches between them, so together they emit
/// each batch once.
class StateSource : public SourceOperator {
 public:
  /// Reads the entry 'node' names in the state of the loop that created this
  /// sub-task.
  StateSource(
      int32_t operatorId,
      DriverCtx* driverCtx,
      const core::StateSourceNodePtr& node);

  /// Reads the output entry of 'node' as the leaf of the loop's owning task:
  /// waits for the task's loop to finish, then reads the loop's output entry.
  StateSource(
      int32_t operatorId,
      DriverCtx* driverCtx,
      const core::FixedPointNodePtr& node);

  void initialize() override;

  RowVectorPtr getOutput() override;

  BlockingReason isBlocked(ContinueFuture* future) override;

  bool isFinished() override;

  void close() override;

 private:
  // A Vector state entry's schema and the batches a read takes from it.
  struct Entry {
    RowTypePtr schema;
    std::vector<RowVectorPtr> batches;
  };

  // The entry 'node' reads, from the state of 'driverCtx's task.
  static Entry readEntry(
      const DriverCtx* driverCtx,
      const core::StateSourceNode& node);

  // Emits the columns 'node' reads of 'entry'.
  StateSource(
      int32_t operatorId,
      DriverCtx* driverCtx,
      const core::StateSourceNode& node,
      Entry entry);

  // Emits 'channels' of 'batches', rows of 'entryType'. With 'loop' set,
  // 'batches' is empty, and this reads the loop's output once it finishes,
  // or, with 'emits' false, waits for it and then emits nothing.
  StateSource(
      int32_t operatorId,
      DriverCtx* driverCtx,
      const core::PlanNodeId& planNodeId,
      std::string stateName,
      RowTypePtr outputType,
      const RowType& entryType,
      std::vector<column_index_t> channels,
      std::vector<RowVectorPtr> batches,
      FixedPointLoop* loop,
      bool emits);

  // The channels of the entry's batches that make up an output batch, in
  // output order.
  const std::vector<column_index_t> channels_;

  // Whether 'channels_' are every column of the entry, in order, so a batch is
  // emitted as is.
  const bool readsWholeEntry_;

  const std::string stateName_;

  // Snapshot of the state entry, taken at construction or, for a loop's
  // output, once the loop finishes.
  std::vector<RowVectorPtr> batches_;
  bool snapshotTaken_{false};

  // The loop whose output this reads, if it is a FixedPointNode leaf.
  FixedPointLoop* const loop_;

  // False when this worker emits none of the loop's output (see
  // core::FixedPointNode::outputOnWorkerZero).
  const bool emits_;

  // This driver emits batches driverIndex_, driverIndex_ + numDrivers_, and so
  // on.
  const uint32_t driverIndex_;
  uint32_t numDrivers_{1};

  // Index of the next batch to emit.
  size_t nextBatch_{0};
};

} // namespace facebook::velox::exec
