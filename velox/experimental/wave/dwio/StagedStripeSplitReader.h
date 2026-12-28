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

#include <folly/futures/Future.h>
#include <memory>

#include "velox/dwio/common/Options.h"
#include "velox/dwio/common/Statistics.h"
#include "velox/experimental/wave/dwio/CoalescedRead.h"
#include "velox/experimental/wave/dwio/HostStripe.h"
#include "velox/experimental/wave/dwio/StripedSplitReader.h"

namespace facebook::velox::wave {

/// A StripedSplitReader of a format whose stripes are read into a HostStripe
/// in host memory, e.g. Nimble stripes or Parquet row groups. Reads the next
/// stripe on the executor of the split while the current one is scanned and,
/// once the driver is set, also binds it there. The decoding runs on the
/// device.
class StagedStripeSplitReader : public StripedSplitReader {
 public:
  StagedStripeSplitReader(
      const SplitReaderParams& params,
      const DefinesMap* defines);

  StagedStripeSplitReader(const StagedStripeSplitReader&) = delete;
  StagedStripeSplitReader& operator=(const StagedStripeSplitReader&) = delete;
  StagedStripeSplitReader(StagedStripeSplitReader&&) = delete;
  StagedStripeSplitReader& operator=(StagedStripeSplitReader&&) = delete;

  ~StagedStripeSplitReader() override;

  bool emptySplit() override {
    return numStripes() == 0;
  }

  /// Starts reading the first stripe. A preloaded split calls this on the IO
  /// executor, so the read overlaps the scan of the previous split.
  void prepareSplit(
      std::shared_ptr<common::MetadataFilter> metadataFilter,
      dwio::common::RuntimeStats& runtimeStats) override;

 protected:
  /// Reads stripe 'index' of the split into host memory, on params_.executor
  /// or on the calling thread if there is no executor.
  virtual folly::Future<std::unique_ptr<HostStripe>> readStripe(
      int32_t index) = 0;

  /// Sets up readStreams() for 'file' with the limits of 'options'. Call in the
  /// constructor of the split reader, when the ConnectorQueryCtx is valid.
  void setReadParams(
      std::shared_ptr<ReadFile> file,
      const dwio::common::ReaderOptions& options);

  /// Reads 'reads' from the file without a cache. See readCoalesced(). The
  /// continuations of the future run on params_.executor if there is one.
  folly::Future<folly::Unit> readStreams(std::vector<StreamRead> reads);

  /// Returns the future that 'load' returns. Runs 'load' on params_.executor or
  /// on the calling thread if there is no executor.
  template <typename Load>
  folly::Future<std::unique_ptr<HostStripe>> startLoad(Load load) {
    if (params_.executor == nullptr) {
      return folly::makeFutureWith(std::move(load));
    }
    return folly::via(params_.executor, std::move(load));
  }

  /// Returns the FormatParams that bind the slots of the reader tree to
  /// 'stripe'.
  virtual std::unique_ptr<FormatParams> makeStripeParams(
      HostStripe& stripe) = 0;

  std::shared_ptr<StripeBinding> bindStripe(int32_t index, int32_t& numRows)
      override;

  /// Reads the stripe on the executor. If the driver is set, also binds it
  /// there.
  void prefetchStripe(int32_t index) override;

  void driverSet() override;

  /// Makes a ReadStream that does not count the bytes copied to the device.
  /// The BufferedInput counts the bytes read from the file.
  std::unique_ptr<ReadStream> makeReadStream(
      std::shared_ptr<StripeBinding> binding,
      WaveStream& waveStream) override;

  /// Waits for the read of a stripe in the background. A subclass whose
  /// readStripe() uses its members calls this in its destructor.
  void waitForPrefetch();

  // Memory pool of the query for host memory of the reader trees. A preloaded
  // split outlives the ConnectorQueryCtx it is made with, the pool does not.
  memory::MemoryPool* const pool_;
  // Statistics of the column readers.
  dwio::common::ColumnRuntimeStats readerStats_{TypeKind::ROW};

 private:
  // A stripe read in the background and, if bound there, its binding.
  struct Prefetch {
    std::shared_ptr<HostStripe> stripe;
    std::shared_ptr<StripeBinding> binding;
  };

  // Makes 'prefetch_' also bind the stripe on the executor.
  void bindAhead();

  // Binds 'binding' to 'stripe'.
  void bindTo(
      StripeBinding& binding,
      const std::shared_ptr<HostStripe>& stripe);

  CoalescedReadParams readParams_;
  // Read of stripe 'prefetchIndex_', if valid().
  folly::Future<Prefetch> prefetch_{folly::Future<Prefetch>::makeEmpty()};
  int32_t prefetchIndex_{-1};
};

} // namespace facebook::velox::wave
