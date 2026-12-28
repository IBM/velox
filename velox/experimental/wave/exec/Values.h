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
#include "velox/core/PlanNode.h"
#include "velox/experimental/wave/exec/WaveOperator.h"
#include "velox/experimental/wave/exec/WaveTransport.h"

namespace facebook::velox::wave {

class Values : public WaveSourceOperator {
 public:
  Values(CompileState& state, const core::ValuesNode& values);

  std::vector<AdvanceResult> canAdvance(WaveStream& stream) override;

  bool isStreaming() const override {
    return true;
  }

  void schedule(WaveStream& stream, int32_t maxRows = 0) override;

  bool isFinished() const override {
    return roundsLeft_ == (current_ == values_.size());
  }

  std::string toString() const override;

 private:
  std::vector<RowVectorPtr> values_;
  int32_t current_ = 0;
  size_t roundsLeft_ = 1;
};

/// Source of a Wave pipeline that takes its batches from a WaveBatchSource,
/// e.g. the pages of an exchange, already in device memory. Blocks the
/// stream while the source has no batch.
class ProvidedSource : public WaveSourceOperator {
 public:
  ProvidedSource(
      CompileState& state,
      const RowTypePtr& outputType,
      const std::string& planNodeId,
      std::unique_ptr<WaveBatchSource> source);

  exec::BlockingReason isBlocked(WaveStream& stream, ContinueFuture* future)
      override;

  std::vector<AdvanceResult> canAdvance(WaveStream& stream) override;

  bool isStreaming() const override {
    return true;
  }

  void schedule(WaveStream& stream, int32_t maxRows = 0) override;

  bool isFinished() const override {
    return atEnd_ && batch_ == nullptr;
  }

  std::string toString() const override;

 private:
  // Rows of the batches taken from the source.
  static constexpr int32_t kMaxBatchRows = 10'000;

  const std::unique_ptr<WaveBatchSource> source_;
  // The next batch, taken from the source by isBlocked().
  std::unique_ptr<WaveVector> batch_;
  bool atEnd_{false};
  // For the source's device work.
  std::unique_ptr<Stream> stream_;
};

} // namespace facebook::velox::wave
