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

#include "velox/dwio/nimble/selective/ReaderBase.h"
#include "velox/experimental/wave/dwio/ColumnReader.h"
#include "velox/experimental/wave/dwio/StagedStripeSplitReader.h"
#include "velox/experimental/wave/dwio/nimble/NimbleFormatReader.h"

namespace facebook::velox::wave {

/// A WaveSplitReader that decodes Nimble files on the GPU. Reads the stripes
/// that start in the split, one stripe at a time. The encoded streams of a
/// stripe are read to pinned memory, through a BufferedInput of the stripe if
/// there is a cache, and parsed on the host.
class NimbleSplitReader : public StagedStripeSplitReader {
 public:
  NimbleSplitReader(
      const std::shared_ptr<connector::ConnectorSplit>& split,
      const SplitReaderParams& params,
      const DefinesMap* defines);

  NimbleSplitReader(const NimbleSplitReader&) = delete;
  NimbleSplitReader& operator=(const NimbleSplitReader&) = delete;
  NimbleSplitReader(NimbleSplitReader&&) = delete;
  NimbleSplitReader& operator=(NimbleSplitReader&&) = delete;

  ~NimbleSplitReader() override;

  /// Registers a factory for splits of Nimble files.
  static void registerFactory();

 protected:
  int32_t numStripes() const override {
    return static_cast<int32_t>(stripes_.size());
  }

  std::string treeKey() override;

  std::shared_ptr<const ReaderTree> makeTree() override;

  // Reads the streams of the scanned columns of stripe 'index', with a new
  // BufferedInput if there is a cache. Finds the stream locations on the
  // calling thread and loads the streams on params_.executor, or on the calling
  // thread if there is no executor.
  folly::Future<std::unique_ptr<HostStripe>> readStripe(int32_t index) override;

  std::unique_ptr<FormatParams> makeStripeParams(HostStripe& stripe) override;

 private:
  // Returns the ids of the streams of the scanned columns. They are the same
  // for all stripes.
  const std::vector<uint32_t>& streamIds();

  FileHandleCachedPtr fileHandle_;
  std::shared_ptr<nimble::ReaderBase> readerBase_;
  // Stripes that start in the split.
  std::vector<uint32_t> stripes_;
  std::vector<uint32_t> streamIds_;
  bool streamIdsInitialized_{false};
};

} // namespace facebook::velox::wave
