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

#include <folly/container/F14Map.h>
#include <folly/dynamic.h>
#include <atomic>
#include <string>
#include "velox/common/file/File.h"
#include "velox/common/file/FileSystems.h"
#include "velox/exec/ExchangeSource.h"
#include "velox/exec/FileExchangeFormat.h"

namespace facebook::velox::exec {

/// ExchangeSource of the file test transport, which reads the files of one
/// file_exchange::ExchangeSplit in order, verifying each against its committed
/// size and checksum.
class FileExchangeSource : public ExchangeSource {
 public:
  /// Creates a source for the serialized file_exchange::ExchangeSplit
  /// 'taskId'.
  FileExchangeSource(
      const std::string& taskId,
      int32_t destination,
      std::shared_ptr<ExchangeQueue> queue,
      memory::MemoryPool* pool);

  /// Claims the next request while the source remains open.
  bool shouldRequestLocked() override;

  /// Reads and enqueues pages up to the requested byte budget.
  folly::SemiFuture<Response> request(
      uint32_t maxBytes,
      std::chrono::microseconds maxWait) override;

  void pause() override {}

  /// Prevents new requests from starting.
  void close() override;

  folly::SemiFuture<Response> requestDataSizes(
      std::chrono::microseconds maxWait) override {
    return request(0, maxWait);
  }

  folly::F14FastMap<std::string, RuntimeMetric> metrics() const override {
    return {};
  }

  bool supportsMetrics() const override {
    return true;
  }

  folly::dynamic toJson() override {
    return folly::dynamic::object("taskId", taskId_);
  }

 private:
  // Returns the file being read.
  const file_exchange::ExchangeOutputFile& file() const {
    return files_.at(fileIndex_);
  }

  // Opens the current file if it is not open.
  void openFile();

  // Reads the next page, or returns null after the last file.
  std::unique_ptr<SerializedPageBase> readPage();

  // Enqueues a page and wakes waiting consumers.
  void enqueuePage(std::unique_ptr<SerializedPageBase> page);

  // Publishes the end of stream once every file has been read.
  void enqueueEnd();

  // Verifies the completed current file against its committed checksum.
  void verifyChecksum() const;

  // The files of the split, read in order.
  std::vector<file_exchange::ExchangeOutputFile> files_;
  // The index in 'files_' of the file being read.
  size_t fileIndex_{0};
  // Number of physical bytes of the current file consumed so far.
  uint64_t fileBytesRead_{0};
  // Incremental CRC32C of the current file's bytes consumed so far.
  uint32_t fileChecksum_{~0U};
  // Filesystem that owns the input file implementation.
  std::shared_ptr<filesystems::FileSystem> fileSystem_;
  // Lazily opened input file retained until this source is destroyed.
  std::unique_ptr<ReadFile> file_;
  // True after close prevents further reads.
  std::atomic_bool closed_{false};
  // True after the terminal queue marker has been emitted. Guarded by the
  // exchange queue mutex together with ExchangeSource::atEnd_.
  bool endEnqueued_{false};
};

/// Factory that creates FileExchangeSource instances for serialized file
/// exchange locations.
class FileExchangeSourceFactory {
 public:
  std::shared_ptr<ExchangeSource> operator()(
      const std::string& taskId,
      int32_t destination,
      std::shared_ptr<ExchangeQueue> queue,
      memory::MemoryPool* pool);

  /// Returns a factory function for registration with
  /// velox::exec::ExchangeSource::registerFactory().
  static ExchangeSource::Factory toFactory() {
    return [](const std::string& taskId,
              int32_t destination,
              std::shared_ptr<ExchangeQueue> queue,
              memory::MemoryPool* pool) -> std::shared_ptr<ExchangeSource> {
      FileExchangeSourceFactory f;
      return f(taskId, destination, std::move(queue), pool);
    };
  }
};

} // namespace facebook::velox::exec
