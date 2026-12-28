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

#include <cstdint>
#include <mutex>
#include <vector>

namespace facebook::velox::wave::test {

/// Records the vectored reads of files whose path has the "faulty:" prefix,
/// from construction to destruction.
class ReadRecorder {
 public:
  struct Read {
    uint64_t offset{0};
    /// Bytes read to a destination.
    int64_t streamBytes{0};
    /// Bytes read and dropped.
    int64_t gapBytes{0};
    int64_t maxGap{0};

    uint64_t end() const {
      return offset + streamBytes + gapBytes;
    }
  };

  ReadRecorder();
  ~ReadRecorder();

  ReadRecorder(const ReadRecorder&) = delete;
  ReadRecorder& operator=(const ReadRecorder&) = delete;
  ReadRecorder(ReadRecorder&&) = delete;
  ReadRecorder& operator=(ReadRecorder&&) = delete;

  /// Returns the reads so far in the order of their offsets.
  std::vector<Read> reads() const;

 private:
  mutable std::mutex mutex_;
  std::vector<Read> reads_;
};

} // namespace facebook::velox::wave::test
