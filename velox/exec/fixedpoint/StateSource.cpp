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
#include "velox/exec/fixedpoint/StateSource.h"

#include "velox/exec/OperatorType.h"
#include "velox/exec/Task.h"
#include "velox/exec/fixedpoint/FixedPointLoop.h"
#include "velox/exec/fixedpoint/PersistentState.h"

namespace facebook::velox::exec {
namespace {

// The loop of this driver's task, whose output a FixedPointNode leaf reads.
FixedPointLoop* loopOf(const DriverCtx* driverCtx) {
  auto* loop = driverCtx->task->fixedPoint();
  VELOX_CHECK_NOT_NULL(loop, "A FixedPointNode leaf needs its task's loop");
  return loop;
}

} // namespace

StateSource::StateSource(
    int32_t operatorId,
    DriverCtx* driverCtx,
    const core::StateSourceNodePtr& node)
    : StateSource(
          operatorId,
          driverCtx,
          node->id(),
          node->stateName(),
          node->outputType(),
          node->delta(),
          /*loop=*/nullptr,
          /*emits=*/true) {}

StateSource::StateSource(
    int32_t operatorId,
    DriverCtx* driverCtx,
    const core::FixedPointNodePtr& node)
    : StateSource(
          operatorId,
          driverCtx,
          node->id(),
          node->outputStateEntry(),
          node->outputType(),
          /*delta=*/false,
          loopOf(driverCtx),
          /*emits=*/!node->outputOnWorkerZero() ||
              driverCtx->task->destination() == 0) {}

StateSource::StateSource(
    int32_t operatorId,
    DriverCtx* driverCtx,
    const core::PlanNodeId& planNodeId,
    std::string stateName,
    RowTypePtr outputType,
    bool delta,
    FixedPointLoop* loop,
    bool emits)
    : SourceOperator(
          driverCtx,
          std::move(outputType),
          operatorId,
          planNodeId,
          OperatorType::kFixedPointStateSource),
      stateName_{std::move(stateName)},
      delta_{delta},
      loop_{loop},
      emits_{emits},
      driverIndex_{driverCtx->partitionId} {
  if (loop_ != nullptr) {
    return;
  }
  const auto state = PersistentState::ofSubTask(*driverCtx->task);
  VELOX_CHECK(
      state->hasVector(stateName_),
      "The fixed point declares no vector state entry '{}'",
      stateName_);
  batches_ =
      delta_ ? state->readVector(stateName_) : state->getVector(stateName_);
  snapshotTaken_ = true;
}

void StateSource::initialize() {
  Operator::initialize();
  numDrivers_ =
      operatorCtx_->task()->numDrivers(operatorCtx_->driverCtx()->driver);
  VELOX_CHECK_LT(driverIndex_, numDrivers_);
  nextBatch_ = driverIndex_;
}

RowVectorPtr StateSource::getOutput() {
  while (nextBatch_ < batches_.size()) {
    auto batch = batches_[nextBatch_];
    nextBatch_ += numDrivers_;
    if (batch != nullptr && batch->size() > 0) {
      return std::make_shared<RowVector>(
          batch->pool(),
          outputType_,
          batch->nulls(),
          batch->size(),
          batch->children(),
          batch->getNullCount());
    }
  }
  return nullptr;
}

BlockingReason StateSource::isBlocked(ContinueFuture* future) {
  if (snapshotTaken_) {
    return BlockingReason::kNotBlocked;
  }
  auto finished = loop_->finishedFuture();
  if (!finished.isReady()) {
    *future = std::move(finished);
    return BlockingReason::kWaitForProducer;
  }
  // A failed loop fails the task, which stops this driver.
  VELOX_CHECK(loop_->succeeded(), "The fixed point failed");
  if (emits_) {
    batches_ = loop_->state()->getVector(stateName_);
  }
  snapshotTaken_ = true;
  return BlockingReason::kNotBlocked;
}

bool StateSource::isFinished() {
  return snapshotTaken_ && nextBatch_ >= batches_.size();
}

void StateSource::close() {
  SourceOperator::close();
  // The operator is destroyed only with its driver, which can be well after
  // it closes, and the batches may be the last references to what an
  // iteration has since overwritten.
  batches_.clear();
}

} // namespace facebook::velox::exec
