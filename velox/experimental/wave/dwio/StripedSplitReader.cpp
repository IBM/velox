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

#include "velox/experimental/wave/dwio/StripedSplitReader.h"

#include <algorithm>
#include <numeric>

// NOLINTNEXTLINE(facebook-hte-PreventUseOfDeclareGflag)
DECLARE_int32(wave_max_reader_batch_rows);

namespace facebook::velox::wave {

void readDirect(const ReadFile& file, const std::vector<DirectRead>& reads) {
  VELOX_CHECK(!reads.empty());
  std::vector<int32_t> order(reads.size());
  std::iota(order.begin(), order.end(), 0);
  std::sort(order.begin(), order.end(), [&](int32_t lhs, int32_t rhs) {
    return reads[lhs].fileOffset < reads[rhs].fileOffset;
  });
  std::vector<folly::Range<char*>> buffers;
  std::vector<int32_t> overlapping;
  const uint64_t start = reads[order[0]].fileOffset;
  uint64_t position = start;
  for (auto i : order) {
    const auto& read = reads[i];
    if (read.fileOffset < position) {
      overlapping.push_back(i);
      continue;
    }
    if (read.fileOffset > position) {
      buffers.emplace_back(nullptr, read.fileOffset - position);
    }
    buffers.emplace_back(read.destination, read.size);
    position = read.fileOffset + read.size;
  }
  const auto numRead = file.preadv(start, buffers);
  VELOX_CHECK_EQ(numRead, position - start, "Short read of a stripe");
  for (auto i : overlapping) {
    const auto& read = reads[i];
    file.pread(read.fileOffset, read.size, read.destination);
  }
}

void StripedSplitReader::setDriver(
    const DefinesMap* defines,
    const SubfieldMap* subfields,
    std::shared_ptr<SharedScanState> sharedState) {
  VELOX_CHECK_EQ(stripeIdx_, -1, "The driver of a split is set before reading");
  defines_ = defines;
  subfields_ = subfields;
  sharedState_ = std::move(sharedState);
  if (hasDriver()) {
    driverSet();
  }
}

void StripedSplitReader::ensureTree() {
  if (tree_) {
    return;
  }
  VELOX_CHECK(hasDriver());
  WithSubfieldMap subfields(subfields_);
  treeCache_ = sharedState_ ? sharedState_->getOrMake<ReaderTreeCache>([] {
    return std::make_shared<ReaderTreeCache>();
  })
                            : std::make_shared<ReaderTreeCache>();
  VELOX_CHECK_NOT_NULL(treeCache_);
  bool made = false;
  tree_ = treeCache_->tree(treeKey(), [&]() { return makeTree(); }, made);
  numTreesMade_ += made;
  checkOperands();
}

std::shared_ptr<StripeBinding> StripedSplitReader::newBinding() {
  VELOX_CHECK_NOT_NULL(tree_);
  bool reused = false;
  auto binding = treeCache_->takeBinding(tree_, reused);
  ++(reused ? numBindingsReused_ : numBindingsMade_);
  return binding;
}

bool StripedSplitReader::nextStripe() {
  VELOX_CHECK_NOT_NULL(defines_);
  if (stripeIdx_ + 1 >= numStripes()) {
    return false;
  }
  if (binding_) {
    completedRows_ += stripeRows_;
    binding_ = nullptr;
  }
  ++stripeIdx_;
  nextRow_ = 0;
  rangeEnd_ = 0;
  ensureTree();
  binding_ = bindStripe(stripeIdx_, stripeRows_);
  if (stripeIdx_ + 1 < numStripes()) {
    prefetchStripe(stripeIdx_ + 1);
  }
  return true;
}

void StripedSplitReader::checkOperands() const {
  // The tree may be made by another driver. The drivers of a scan compile the
  // same plan and give the same operands the same ids.
  OperandSet driverOperands;
  for (const auto& [value, operand] : *defines_) {
    driverOperands.add(operand->id);
  }
  tree_->operandIds.forEach([&](int32_t id) {
    VELOX_CHECK(
        driverOperands.contains(id),
        "The operand of a shared reader tree is not an operand of the driver: {}",
        id);
  });
}

int32_t StripedSplitReader::canAdvance(WaveStream& /*stream*/) {
  for (;;) {
    if (binding_ && nextRow_ < stripeRows_ && nextRow_ >= rangeEnd_) {
      std::tie(nextRow_, rangeEnd_) =
          rowRange(stripeIdx_, nextRow_, stripeRows_);
    }
    if (binding_ && nextRow_ < stripeRows_) {
      return std::min<int32_t>(
          FLAGS_wave_max_reader_batch_rows, rangeEnd_ - nextRow_);
    }
    if (!nextStripe()) {
      return 0;
    }
  }
}

void StripedSplitReader::schedule(WaveStream& waveStream, int32_t maxRows) {
  const auto numRows = std::min<int32_t>(maxRows, rangeEnd_ - nextRow_);
  auto rowSet = folly::Range<const int32_t*>(iota(numRows, rows_), numRows);
  std::unique_ptr<ReadStream> exe(
      reinterpret_cast<ReadStream*>(
          waveStream.recycleExecutable(nullptr, 0).release()));
  if (exe && exe->reader() != binding_->root()) {
    // The previous read on the WaveStream is for another tree.
    exe.reset();
  }
  if (!exe) {
    exe = makeReadStream(binding_, waveStream);
  } else if (exe->binding() != binding_.get()) {
    exe->attachBinding(binding_, params_.ioStatistics.get(), fileInfo_);
  }
  ReadStream::launch(std::move(exe), nextRow_, rowSet);
  nextRow_ += numRows;
}

std::unique_ptr<ReadStream> StripedSplitReader::makeReadStream(
    std::shared_ptr<StripeBinding> binding,
    WaveStream& waveStream) {
  return std::make_unique<ReadStream>(
      std::move(binding), waveStream, params_.ioStatistics.get(), fileInfo_);
}

std::unordered_map<std::string, RuntimeCounter>
StripedSplitReader::runtimeStats() {
  return {
      {"wave.readerTreesMade", RuntimeCounter(numTreesMade_)},
      {"wave.stripeBindingsMade", RuntimeCounter(numBindingsMade_.load())},
      {"wave.stripeBindingsReused", RuntimeCounter(numBindingsReused_.load())},
  };
}

bool StripedSplitReader::isFinished() const {
  return stripeIdx_ + 1 >= numStripes() &&
      (!binding_ || nextRow_ >= stripeRows_);
}

} // namespace facebook::velox::wave
