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

#pragma once

#include "velox/common/future/VeloxPromise.h"
#include "velox/exec/Operator.h"
#include "velox/experimental/wave/common/GpuArena.h"
#include "velox/experimental/wave/vector/WaveVector.h"

/// Interfaces through which Velox operators of a transport, e.g. the
/// PartitionedOutput and Exchange of a shuffle, hand their work to a Wave
/// pipeline, so that the batches stay on the device.
namespace facebook::velox::wave {

class Stream;
struct WaveDeviceResult;

/// Takes the device batches at the end of a Wave pipeline in place of the
/// Velox operator after the pipeline, e.g. a PartitionedOutput.
class WaveOutputSink {
 public:
  virtual ~WaveOutputSink() = default;

  /// Takes a batch with the columns of the input type of the replaced
  /// operator. The batch is valid until the call returns.
  virtual void addBatch(const WaveDeviceResult& batch) = 0;

  /// Returns the reason and sets 'future' if no batch can be added now.
  virtual exec::BlockingReason isBlocked(ContinueFuture* future) = 0;

  /// Called once after the last batch.
  virtual void finish() = 0;
};

/// A Velox operator, the last of its driver, that a Wave pipeline before it
/// can replace with a WaveOutputSink.
class WaveSinkProvider {
 public:
  virtual ~WaveSinkProvider() = default;

  /// Returns the sink for the batches of the operator's input, or nullptr if
  /// the operator stays on the CPU.
  virtual std::unique_ptr<WaveOutputSink> makeWaveSink() = 0;
};

/// Gives device batches to a Wave pipeline in place of a Velox source
/// operator, e.g. an Exchange.
class WaveBatchSource {
 public:
  virtual ~WaveBatchSource() = default;

  /// Returns a ROW vector of the output type of the replaced operator with at
  /// most 'maxRows' rows. If there is none, returns nullptr and sets 'atEnd'
  /// if no more come, or sets 'future' to wait for one. The vector's buffers
  /// are device memory from 'arena' or kept alive by the vector.
  virtual std::unique_ptr<WaveVector> next(
      int32_t maxRows,
      GpuArena& arena,
      Stream& stream,
      bool& atEnd,
      ContinueFuture* future) = 0;
};

/// A Velox source operator, the first of its driver, that a Wave pipeline can
/// replace with a WaveBatchSource.
class WaveSourceProvider {
 public:
  virtual ~WaveSourceProvider() = default;

  /// Returns the source of the operator's output batches, or nullptr if the
  /// operator stays on the CPU.
  virtual std::unique_ptr<WaveBatchSource> makeWaveSource() = 0;
};

} // namespace facebook::velox::wave
