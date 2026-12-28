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

#include "velox/experimental/wave/dwio/StagedStripeSplitReader.h"

#include <folly/executors/InlineExecutor.h>
#include <algorithm>

namespace facebook::velox::wave {

StagedStripeSplitReader::StagedStripeSplitReader(
    const SplitReaderParams& params,
    const DefinesMap* defines)
    : StripedSplitReader(params, defines),
      pool_(params.connectorQueryCtx->memoryPool()) {}

StagedStripeSplitReader::~StagedStripeSplitReader() {
  waitForPrefetch();
}

void StagedStripeSplitReader::waitForPrefetch() {
  // The read uses the memory pool of the query.
  if (prefetch_.valid()) {
    std::move(prefetch_).wait();
  }
}

void StagedStripeSplitReader::setReadParams(
    std::shared_ptr<ReadFile> file,
    const dwio::common::ReaderOptions& options) {
  readParams_ = {
      .file = std::move(file),
      .context =
          {.ioStats = params_.ioStats.get(),
           .pool = pool_,
           .cancellationToken = params_.connectorQueryCtx->cancellationToken()},
      .ioStatistics = params_.ioStatistics,
      .ioStats = params_.ioStats,
      .executor = params_.executor,
      .maxGap = options.maxCoalesceDistance(),
      .maxReadBytes =
          std::min<int64_t>(options.loadQuantum(), options.maxCoalesceBytes())};
}

folly::Future<folly::Unit> StagedStripeSplitReader::readStreams(
    std::vector<StreamRead> reads) {
  folly::Executor* executor = params_.executor;
  if (executor == nullptr) {
    executor = &folly::InlineExecutor::instance();
  }
  return readCoalesced(readParams_, std::move(reads)).via(executor);
}

void StagedStripeSplitReader::prepareSplit(
    std::shared_ptr<common::MetadataFilter> /*metadataFilter*/,
    dwio::common::RuntimeStats& /*runtimeStats*/) {
  if (numStripes() > 0) {
    prefetchStripe(0);
  }
}

void StagedStripeSplitReader::prefetchStripe(int32_t index) {
  VELOX_CHECK(!prefetch_.valid());
  prefetchIndex_ = index;
  prefetch_ = readStripe(index).thenValue([](auto stripe) {
    return Prefetch{std::shared_ptr<HostStripe>(std::move(stripe)), nullptr};
  });
  if (hasDriver()) {
    bindAhead();
  }
}

void StagedStripeSplitReader::driverSet() {
  // A preloaded split reads its first stripe before it knows its driver.
  if (prefetch_.valid()) {
    bindAhead();
  }
}

void StagedStripeSplitReader::bindAhead() {
  ensureTree();
  auto bind = [this, binding = newBinding()](Prefetch prefetch) mutable {
    if (!prefetch.binding) {
      bindTo(*binding, prefetch.stripe);
      prefetch.binding = std::move(binding);
    }
    return prefetch;
  };
  if (params_.executor) {
    prefetch_ =
        std::move(prefetch_).via(params_.executor).thenValue(std::move(bind));
  } else {
    prefetch_ = std::move(prefetch_).thenValue(std::move(bind));
  }
}

void StagedStripeSplitReader::bindTo(
    StripeBinding& binding,
    const std::shared_ptr<HostStripe>& stripe) {
  auto formatParams = makeStripeParams(*stripe);
  binding.bind(*formatParams, stripe);
}

std::shared_ptr<StripeBinding> StagedStripeSplitReader::bindStripe(
    int32_t index,
    int32_t& numRows) {
  Prefetch prefetch;
  if (prefetch_.valid() && prefetchIndex_ == index) {
    prefetch = std::move(prefetch_).get();
  } else {
    prefetch.stripe = readStripe(index).get();
  }
  VELOX_CHECK_NOT_NULL(prefetch.stripe);
  numRows = prefetch.stripe->numRows;
  if (!prefetch.binding) {
    prefetch.binding = newBinding();
    VELOX_CHECK_NOT_NULL(prefetch.binding);
    bindTo(*prefetch.binding, prefetch.stripe);
  }
  return std::move(prefetch.binding);
}

namespace {

class StagedReadStream : public ReadStream {
 public:
  using ReadStream::ReadStream;

  bool countBytesToDevice() const override {
    return false;
  }
};

} // namespace

std::unique_ptr<ReadStream> StagedStripeSplitReader::makeReadStream(
    std::shared_ptr<StripeBinding> binding,
    WaveStream& waveStream) {
  return std::make_unique<StagedReadStream>(
      std::move(binding), waveStream, params_.ioStatistics.get(), fileInfo_);
}

} // namespace facebook::velox::wave
