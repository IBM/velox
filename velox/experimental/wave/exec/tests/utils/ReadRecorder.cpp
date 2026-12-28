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

#include "velox/experimental/wave/exec/tests/utils/ReadRecorder.h"

#include <algorithm>

#include "velox/common/file/tests/FaultyFileSystem.h"

namespace facebook::velox::wave::test {

using namespace facebook::velox::tests::utils;

ReadRecorder::ReadRecorder() {
  faultyFileSystem()->setFileInjectionHook([this](FaultFileOperation* op) {
    if (op->type != FaultFileOperation::Type::kReadv) {
      return;
    }
    const auto* readv = static_cast<const FaultFileReadvOperation*>(op);
    Read read{.offset = readv->offset};
    for (const auto& buffer : readv->buffers) {
      const auto size = static_cast<int64_t>(buffer.size());
      if (buffer.data() != nullptr) {
        read.streamBytes += size;
      } else {
        read.gapBytes += size;
        read.maxGap = std::max(read.maxGap, size);
      }
    }
    std::lock_guard<std::mutex> lock(mutex_);
    reads_.push_back(read);
  });
}

ReadRecorder::~ReadRecorder() {
  faultyFileSystem()->clearFileFaultInjections();
}

std::vector<ReadRecorder::Read> ReadRecorder::reads() const {
  std::vector<Read> result;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    result = reads_;
  }
  std::sort(
      result.begin(), result.end(), [](const Read& left, const Read& right) {
        return left.offset < right.offset;
      });
  return result;
}

} // namespace facebook::velox::wave::test
