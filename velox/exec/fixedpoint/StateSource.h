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

/// Emits the batches of a Vector persistent state entry, snapshotted when the
/// operator is created so later writes to the same entry do not affect this
/// read.  A delta source reads what an iteration consumes -- an append entry's
/// latest delta (the frontier) or a replace entry's full contents; a non-delta
/// source reads the entry's whole contents (the fixed point's output, an append
/// entry's whole accumulation).  The drivers of a pipeline split the batches
/// between them, so together they emit each batch once.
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
  // With 'loop' set, reads the loop's output once it finishes, or, with
  // 'emits' false, waits for it and then emits nothing.
  StateSource(
      int32_t operatorId,
      DriverCtx* driverCtx,
      const core::PlanNodeId& planNodeId,
      std::string stateName,
      RowTypePtr outputType,
      bool delta,
      FixedPointLoop* loop,
      bool emits);

  const std::string stateName_;

  // Whether to read the per-iteration delta (an append entry's frontier) or the
  // entry's full contents (the output).
  const bool delta_;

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
