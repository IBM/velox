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

#include "velox/experimental/wave/exec/Values.h"
#include "velox/experimental/wave/exec/Vectors.h"
#include "velox/experimental/wave/exec/WaveDriver.h"

namespace facebook::velox::wave {

Values::Values(CompileState& state, const core::ValuesNode& values)
    : WaveSourceOperator(state, values.outputType(), values.id()),
      values_(values.values()),
      roundsLeft_(values.repeatTimes()) {
  // A launch needs at least one row.
  std::erase_if(values_, [](const auto& rv) { return rv->size() == 0; });
  if (values_.empty()) {
    roundsLeft_ = 1;
  }
  for (auto& rv : values_) {
    auto v = std::static_pointer_cast<BaseVector>(rv);
    BaseVector::flattenVector(v);
  }
}

std::vector<AdvanceResult> Values::canAdvance(WaveStream& stream) {
  std::vector<AdvanceResult> results;
  if (current_ < values_.size()) {
    auto& result = results.emplace_back();
    result.numRows = values_[current_]->size();
  } else if (roundsLeft_ > 1) {
    auto& result = results.emplace_back();
    result.numRows = values_[0]->size();
  }
  return results;
}

void Values::schedule(WaveStream& stream, int32_t maxRows) {
  RowVectorPtr data;
  if (current_ == values_.size()) {
    VELOX_CHECK_GE(roundsLeft_, 1);
    current_ = 1;
    data = values_[0];
    --roundsLeft_;

  } else {
    data = values_[current_++];
  }
  VELOX_CHECK_LE(data->size(), maxRows);

  std::vector<const BaseVector*> sources;
  for (auto i = 0; i < outputIds_.size(); ++i) {
    sources.push_back(data->childAt(i).get());
  }
  int32_t counter = 0;
  outputIds_.forEach([&](auto id) {
    stream.setNullable(*stream.operandAt(id), sources[counter]->mayHaveNulls());
    ++counter;
  });
  folly::Range<Executable**> empty(nullptr, nullptr);
  auto numBlocks = bits::roundUp(data->size(), kBlockSize) / kBlockSize;
  stream.setNumRows(data->size());
  stream.prepareProgramLaunch(
      id_, 0, data->size(), empty, numBlocks, nullptr, nullptr);
  vectorsToDevice(
      folly::Range(sources.data(), sources.size()), outputIds_, stream);
}

std::string Values::toString() const {
  return "Values";
}

ProvidedSource::ProvidedSource(
    CompileState& state,
    const RowTypePtr& outputType,
    const std::string& planNodeId,
    std::unique_ptr<WaveBatchSource> source)
    : WaveSourceOperator(state, outputType, planNodeId),
      source_(std::move(source)) {}

exec::BlockingReason ProvidedSource::isBlocked(
    WaveStream& stream,
    ContinueFuture* future) {
  if (batch_ != nullptr || atEnd_) {
    return exec::BlockingReason::kNotBlocked;
  }
  if (!stream_) {
    stream_ = std::make_unique<Stream>();
  }
  batch_ =
      source_->next(kMaxBatchRows, stream.arena(), *stream_, atEnd_, future);
  if (batch_ != nullptr || atEnd_) {
    return exec::BlockingReason::kNotBlocked;
  }
  return exec::BlockingReason::kWaitForProducer;
}

std::vector<AdvanceResult> ProvidedSource::canAdvance(WaveStream& /*stream*/) {
  std::vector<AdvanceResult> results;
  if (batch_ != nullptr) {
    results.emplace_back().numRows = batch_->size();
  }
  return results;
}

void ProvidedSource::schedule(WaveStream& stream, int32_t maxRows) {
  auto batch = std::move(batch_);
  VELOX_CHECK_NOT_NULL(batch);
  const auto numRows = batch->size();
  VELOX_CHECK_LE(numRows, maxRows);
  // The output operands are the columns used downstream, in operand id order,
  // named after their columns.
  auto columns = batch->takeChildren();
  std::vector<WaveVectorPtr> onDevice;
  outputIds_.forEach([&](auto id) {
    const auto& name = driver_->operands()[id]->label;
    const auto column = outputType_->getChildIdxIfExists(name);
    VELOX_CHECK(
        column.has_value(),
        "A Wave batch source gives only top-level columns: {}",
        name);
    VELOX_CHECK_NOT_NULL(
        columns[*column], "A column of a Wave batch used twice: {}", name);
    onDevice.push_back(std::move(columns[*column]));
  });
  int32_t counter = 0;
  outputIds_.forEach([&](auto id) {
    stream.setNullable(
        *stream.operandAt(static_cast<int32_t>(id)),
        onDevice[counter]->nulls() != nullptr);
    ++counter;
  });
  folly::Range<Executable**> empty(nullptr, nullptr);
  const auto numBlocks = bits::roundUp(numRows, kBlockSize) / kBlockSize;
  stream.setNumRows(numRows);
  stream.prepareProgramLaunch(
      id_, 0, numRows, empty, numBlocks, nullptr, nullptr);
  Executable::startTransfer(outputIds_, std::move(onDevice), {}, stream);
}

std::string ProvidedSource::toString() const {
  return "ProvidedSource";
}

} // namespace facebook::velox::wave
