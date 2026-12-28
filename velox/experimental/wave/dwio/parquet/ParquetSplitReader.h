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

#include "velox/common/caching/FileHandle.h"
#include "velox/dwio/parquet/reader/ParquetReader.h"
#include "velox/experimental/wave/dwio/StagedStripeSplitReader.h"
#include "velox/experimental/wave/dwio/parquet/ParquetSchema.h"

namespace facebook::velox::wave {

/// A WaveSplitReader that decodes Parquet files on the GPU. The stripes are
/// the row groups that start in the split. The column chunks that a scan
/// needs are read to pinned memory, through a BufferedInput of the row group if
/// there is a cache, and laid out with their decompressed pages as the streams
/// of ParquetSchema, whose encoding trees the device decodes. See
/// ParquetDeviceChunk.
class ParquetSplitReader : public StagedStripeSplitReader {
 public:
  ParquetSplitReader(
      const std::shared_ptr<connector::ConnectorSplit>& split,
      const SplitReaderParams& params,
      const DefinesMap* defines);

  ParquetSplitReader(const ParquetSplitReader&) = delete;
  ParquetSplitReader& operator=(const ParquetSplitReader&) = delete;
  ParquetSplitReader(ParquetSplitReader&&) = delete;
  ParquetSplitReader& operator=(ParquetSplitReader&&) = delete;

  ~ParquetSplitReader() override;

  /// Registers a factory for splits of Parquet files.
  static void registerFactory();

  /// Number of column chunks whose pages were decoded on the device since
  /// the process started, for tests and diagnostics.
  static int64_t numDeviceChunks();

  /// Number of row groups whose statistics showed that no row passes the
  /// filters, since the process started, for tests and diagnostics.
  static int64_t numPrunedRowGroups();

  /// Number of rows of the row groups that are read, which are not read
  /// because the page index shows that their pages have no rows that pass
  /// the filters, since the process started.
  static int64_t numSkippedRows();

  /// Number of row groups whose column chunks were read from the file directly
  /// to pinned memory, since the process started.
  static int64_t numDirectRowGroups();

 protected:
  int32_t numStripes() const override {
    return static_cast<int32_t>(rowGroups_.size());
  }

  std::pair<int32_t, int32_t>
  rowRange(int32_t index, int32_t row, int32_t numRows) const override;

  std::string treeKey() override;

  std::shared_ptr<const ReaderTree> makeTree() override;

  folly::Future<std::unique_ptr<HostStripe>> readStripe(int32_t index) override;

  std::unique_ptr<FormatParams> makeStripeParams(HostStripe& stripe) override;

 private:
  // Returns the ids of the streams of the scanned columns.
  const std::vector<uint32_t>& streamIds();

  // Returns the plan of the streams of streamIds().
  const ParquetStreamPlan& plan();

  FileHandleCachedPtr fileHandle_;
  std::unique_ptr<parquet::ParquetReader> reader_;
  // Input for the column chunks. Each row group reads with a clone.
  std::unique_ptr<dwio::common::BufferedInput> input_;
  std::unique_ptr<ParquetSchema> schema_;
  // Row groups that start in the split.
  std::vector<int32_t> rowGroups_;
  // The rows of each of 'rowGroups_' that are read: those of the pages that
  // may have rows that pass the filters according to the page index.
  std::vector<std::vector<std::pair<int32_t, int32_t>>> rowRanges_;
  std::vector<uint32_t> streamIds_;
  bool streamIdsInitialized_{false};
  std::optional<ParquetStreamPlan> plan_;
};

} // namespace facebook::velox::wave
