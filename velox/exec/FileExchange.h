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

#include <string>
#include <vector>

#include "velox/exec/ExchangeSink.h"

namespace facebook::velox::exec {

/// An exchange of the file test transport, which works the way a production
/// shuffle service does, so tests exercise the protocol such a service
/// requires. The object is the exchange's owner:
///  - The owner hands outputOptions() to the exchange's producers, which
///    write with them and report commit records to the owner.
///  - finish() turns the commit records into the splits FileExchangeSource
///    reads, and ends writes. Only finish() makes commit records readable.
///  - FileExchangeSink requires a live exchange, from construction until
///    finish() or close(), when the sink is created and when it commits.
///  - finish() is free to combine the files of several producers into one
///    split. A split of a sorted exchange must be sorted, so combining sorted
///    files means merging them; this transport keeps each sorted file a split
///    of its own instead.
///
///   FileExchange exchange(directory, numPartitions, /*sorted=*/false);
///   // Producers write with exchange.outputOptions() and report commit
///   // records to the owner.
///   const auto splits = exchange.finish(commits);
///   // Consumers read their partition's splits.
///   exchange.close();
class FileExchange {
 public:
  /// Makes 'directory' a live exchange of 'numPartitions' partitions.
  /// 'sorted' for producers that write sorted output, which the exchange's
  /// splits must keep sorted. Requires a directory that isn't a live exchange
  /// yet, so each exchange has one owner.
  FileExchange(std::string directory, int32_t numPartitions, bool sorted);

  FileExchange(const FileExchange&) = delete;
  FileExchange& operator=(const FileExchange&) = delete;

  /// The output transport options the exchange's producers write with.
  const std::string& outputOptions() const {
    return outputOptions_;
  }

  /// Ends writes and turns the producers' 'commits' into the splits
  /// consumers read each partition through, by partition: up to two files
  /// each, or one file each for a sorted exchange. Callable once, before
  /// close().
  std::vector<std::vector<std::string>> finish(
      const std::vector<CommittedExchangeOutput>& commits);

  /// Ends the exchange and removes its files.
  void close();

  /// Whether 'directory' is a live exchange.
  static bool isLive(const std::string& directory);

 private:
  // Holds the exchange's files.
  const std::string directory_;

  // The number of partitions producers write.
  const int32_t numPartitions_;

  // Whether finish() keeps each file a split of its own.
  const bool sorted_;

  // Names 'directory_' to the producers' sinks.
  const std::string outputOptions_;
};

} // namespace facebook::velox::exec
