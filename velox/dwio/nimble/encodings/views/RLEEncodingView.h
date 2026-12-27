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

#include <algorithm>
#include <array>
#include <functional>
#include <limits>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>

#include "velox/common/base/SimdUtil.h"
#include "velox/dwio/nimble/common/Vector.h"
#include "velox/dwio/nimble/encodings/common/EncodingFactory.h"
#include "velox/dwio/nimble/encodings/common/EncodingPrimitives.h"
#include "velox/dwio/nimble/encodings/views/EncodingViewFactory.h"

namespace facebook::nimble {

template <typename T>
class RLEEncodingView final : public TypedEncodingView<T> {
 public:
  using physicalType = typename TypedEncodingView<T>::physicalType;
  using TypedEncodingView<T>::read;

  RLEEncodingView(
      std::string_view data,
      velox::memory::MemoryPool* pool,
      const Encoding::Options& options)
      : TypedEncodingView<T>{data, pool, options},
        runEnds_{this->template getVectorBuffer<uint32_t>()} {
    NIMBLE_CHECK_EQ(this->encodingType_, EncodingType::RLE);
    bind(data);
  }

  ~RLEEncodingView() override {
    this->releaseVectorBuffer(runEnds_);
  }

  /// Reads the value of each run of string rows once, with one read of the
  /// run values that takes `addStringBuffer`, so that it passes the buffers
  /// of the strings. Reads other values as the base view does.
  uint32_t read(
      std::span<const uint32_t> indices,
      const std::function<void(uint32_t)>& setNull,
      const std::function<void(velox::BufferPtr)>& addStringBuffer,
      void* output) const final {
    if constexpr (std::is_same_v<physicalType, std::string_view>) {
      if (addStringBuffer != nullptr && !indices.empty()) {
        NIMBLE_CHECK_LE(indices.size(), std::numeric_limits<uint32_t>::max());
        this->checkReadIndices(indices);
        ScopedVector<uint32_t> runIndices{
            0, this->pool_, this->options_.bufferPool};
        ScopedVector<uint32_t> runRows{
            0, this->pool_, this->options_.bufferPool};
        runIndices.reserve(indices.size());
        runRows.reserve(indices.size());
        for (const auto index : indices) {
          const auto it =
              std::upper_bound(runEnds_.begin(), runEnds_.end(), index);
          addRun(
              static_cast<uint32_t>(it - runEnds_.begin()),
              /*numRows=*/1,
              runIndices,
              runRows);
        }
        readRuns(
            runIndices,
            runRows,
            addStringBuffer,
            static_cast<std::string_view*>(output));
        return static_cast<uint32_t>(indices.size());
      }
    }
    return EncodingView::read(indices, setNull, addStringBuffer, output);
  }

  /// Does the same as the read of indices above for ordered, disjoint ranges.
  uint32_t read(
      std::span<const RowRange> ranges,
      const std::function<void(uint32_t)>& setNull,
      const std::function<void(velox::BufferPtr)>& addStringBuffer,
      void* output) const final {
    if constexpr (std::is_same_v<physicalType, std::string_view>) {
      if (addStringBuffer != nullptr) {
        const auto numRows = this->checkReadRanges(ranges);
        ScopedVector<uint32_t> runIndices{
            0, this->pool_, this->options_.bufferPool};
        ScopedVector<uint32_t> runRows{
            0, this->pool_, this->options_.bufferPool};
        const auto maxRuns = std::min<uint64_t>(numRows, runEnds_.size());
        runIndices.reserve(maxRuns);
        runRows.reserve(maxRuns);
        for (const auto& range : ranges) {
          auto it = std::upper_bound(
              runEnds_.begin(), runEnds_.end(), range.startRow);
          for (auto row = range.startRow; row < range.endRow; ++it) {
            const auto next = std::min(*it, range.endRow);
            addRun(
                static_cast<uint32_t>(it - runEnds_.begin()),
                next - row,
                runIndices,
                runRows);
            row = next;
          }
        }
        readRuns(
            runIndices,
            runRows,
            addStringBuffer,
            static_cast<std::string_view*>(output));
        return numRows;
      }
    }
    return TypedEncodingView<T>::read(ranges, setNull, addStringBuffer, output);
  }

 private:
  bool rebindImpl(std::string_view data) final {
    bind(data);
    return true;
  }

  // Reads the end row of each run of 'data', the encoding that the view is
  // created over or rebound to, and binds its run values to a view.
  void bind(std::string_view data) {
    const char* pos = data.data() + this->dataOffset_;
    const auto runLengthsSize = encoding::readUint32(pos);
    auto noStringBufferFactory = [](uint32_t) -> void* { return nullptr; };
    auto runLengths = EncodingFactory().create(
        *this->pool_,
        {pos, runLengthsSize},
        noStringBufferFactory,
        this->options_);
    NIMBLE_CHECK_NOT_NULL(runLengths);
    runEnds_.resize(runLengths->rowCount());
    runLengths->materialize(runLengths->rowCount(), runEnds_.data());
    uint32_t end = 0;
    for (auto& runEnd : runEnds_) {
      end += runEnd;
      runEnd = end;
    }
    NIMBLE_CHECK_EQ(end, this->rowCount_);

    pos += runLengthsSize;
    values_ = detail::rebindTypedEncodingView<runValueType>(
        std::move(values_),
        {pos, static_cast<size_t>(data.data() + data.size() - pos)},
        this->pool_,
        this->options_);
    NIMBLE_CHECK_NOT_NULL(values_);
  }

  // Adds 'numRows' rows of the run 'runIndex' to the runs that a read of
  // strings reads, in the order of its output rows. Extends the last run when
  // it is the same, so that each run of consecutive rows is read once.
  static void addRun(
      uint32_t runIndex,
      uint32_t numRows,
      ScopedVector<uint32_t>& runIndices,
      ScopedVector<uint32_t>& runRows) {
    if (!runIndices.empty() && runIndices[runIndices.size() - 1] == runIndex) {
      runRows[runRows.size() - 1] += numRows;
      return;
    }
    runIndices.push_back(runIndex);
    runRows.push_back(numRows);
  }

  // Reads the value of each run in 'runIndices' with one read of 'values_'
  // that passes the buffers of the strings to 'addStringBuffer', and writes
  // it to the next 'runRows' rows of 'output'.
  void readRuns(
      const ScopedVector<uint32_t>& runIndices,
      const ScopedVector<uint32_t>& runRows,
      const std::function<void(velox::BufferPtr)>& addStringBuffer,
      std::string_view* output) const {
    if (runIndices.empty()) {
      return;
    }
    ScopedVector<std::string_view> runValues{
        runIndices.size(), this->pool_, this->options_.bufferPool};
    values_->read(
        std::span<const uint32_t>{runIndices.data(), runIndices.size()},
        /*setNull=*/[](uint32_t) {},
        addStringBuffer,
        runValues.data());
    uint32_t outputOffset{0};
    for (size_t i{0}; i < runIndices.size(); ++i) {
      std::fill(
          output + outputOffset,
          output + outputOffset + runRows[i],
          runValues[i]);
      outputOffset += runRows[i];
    }
  }

  T readTypedAt(uint32_t index) const final {
    NIMBLE_CHECK_LT(index, this->rowCount_);
    physicalType value;
    values_->readAt(
        runIndexOf(index, /*firstCandidateRun=*/0, numRuns()), &value);
    return detail::castFromPhysicalType<T>(value);
  }

  void readPhysical(uint32_t offset, uint32_t length, physicalType* output)
      const final {
    this->checkReadRange(offset, length);
    if (length == 0) {
      return;
    }
    const uint32_t end = offset + length;
    auto run = runIndexOf(offset, /*firstCandidateRun=*/0, numRuns());
    const uint32_t endRun =
        runIndexOf(end - 1, run, std::min(numRuns(), run + length)) + 1;
    // Reads the values of several runs with one call. read() fills them before
    // they are used.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init)
    std::array<physicalType, kMaxReadRuns> runValues;
    while (run < endRun) {
      const auto numReadRuns = std::min(kMaxReadRuns, endRun - run);
      values_->read(run, numReadRuns, runValues.data());
      for (uint32_t i = 0; i < numReadRuns; ++i) {
        const auto runRows = std::min(runEnds_[run + i], end) - offset;
        fillRun(runValues[i], runRows, /*rowsLeft=*/end - offset, output);
        output += runRows;
        offset += runRows;
      }
      run += numReadRuns;
    }
  }

  // Writes 'runRows' copies of 'value' to 'output', which has room for
  // 'rowsLeft' >= 'runRows' values. May also write the positions after the run,
  // up to 'rowsLeft', so the caller must write those next.
  static void fillRun(
      physicalType value,
      uint32_t runRows,
      uint32_t rowsLeft,
      physicalType* output) {
    if constexpr (std::is_arithmetic_v<physicalType>) {
      using Batch = xsimd::batch<physicalType>;
      // A short run takes one vector store instead of a fill loop.
      if (runRows <= Batch::size && rowsLeft >= Batch::size) {
        Batch::broadcast(value).store_unaligned(output);
        return;
      }
    }
    velox::simd::simdFill(output, value, runRows);
  }

  uint32_t numRuns() const {
    return static_cast<uint32_t>(runEnds_.size());
  }

  // Returns the index of the run that holds 'row', which must be in
  // ['firstCandidateRun', 'endCandidateRun').
  uint32_t runIndexOf(
      uint32_t row,
      uint32_t firstCandidateRun,
      uint32_t endCandidateRun) const {
    const auto end = runEnds_.begin() + endCandidateRun;
    const auto it =
        std::upper_bound(runEnds_.begin() + firstCandidateRun, end, row);
    NIMBLE_CHECK(it != end);
    return static_cast<uint32_t>(it - runEnds_.begin());
  }

  // Finds the runs of the first and the last row of the range once, then
  // searches the values of the runs between them, which are non-decreasing as
  // the rows are, instead of finding the run of each probed row. A range in
  // one run reads its value once.
  uint32_t typedLowerBound(uint32_t begin, uint32_t end, T value, T& found)
      const final {
    const auto firstRun = runIndexOf(begin, /*firstCandidateRun=*/0, numRuns());
    if (end <= runEnds_[firstRun]) {
      physicalType physicalValue;
      values_->readAt(firstRun, &physicalValue);
      const auto runValue = detail::castFromPhysicalType<T>(physicalValue);
      if (runValue < value) {
        return end;
      }
      found = runValue;
      return begin;
    }
    // Each run holds a row, so the last row is at most 'end' - 1 - 'begin' runs
    // after the first one.
    const auto endRun = runIndexOf(
                            end - 1,
                            firstRun + 1,
                            std::min(numRuns(), firstRun + (end - begin))) +
        1;
    uint32_t run{firstRun};
    // Delegate only when the run-values view uses the logical type T.
    // In the unsigned physical type, negative values sort after non-negative
    // values, even though the search range is sorted in signed order.
    if constexpr (std::is_same_v<runValueType, T>) {
      run = values_->lowerBound(firstRun, endRun, value, found);
    } else {
      // Cast each probe back to T before comparing it.
      auto searchEnd = endRun;
      while (run < searchEnd) {
        const auto middle = run + (searchEnd - run) / 2;
        physicalType physicalValue;
        values_->readAt(middle, &physicalValue);
        const auto middleValue = detail::castFromPhysicalType<T>(physicalValue);
        if (middleValue < value) {
          run = middle + 1;
        } else {
          found = middleValue;
          searchEnd = middle;
        }
      }
    }
    if (run == endRun) {
      return end;
    }
    return run == firstRun ? begin : runEnds_[run - 1];
  }

  // RLE serializes floating run values with their logical type and all other
  // run values with their physical type.
  using runValueType =
      std::conditional_t<isFloatingPointType<T>(), T, physicalType>;

  // Runs whose values a range read reads at once.
  static constexpr uint32_t kMaxReadRuns{64};

  Vector<uint32_t> runEnds_;
  std::unique_ptr<TypedEncodingView<runValueType>> values_;
};

template <>
class RLEEncodingView<bool> final : public TypedEncodingView<bool> {
 public:
  RLEEncodingView(
      std::string_view data,
      velox::memory::MemoryPool* pool,
      const Encoding::Options& options)
      : TypedEncodingView<bool>{data, pool, options},
        runEnds_{this->template getVectorBuffer<uint32_t>()} {
    NIMBLE_CHECK_EQ(this->encodingType_, EncodingType::RLE);
    bind(data);
  }

  ~RLEEncodingView() override {
    this->releaseVectorBuffer(runEnds_);
  }

 private:
  bool rebindImpl(std::string_view data) final {
    bind(data);
    return true;
  }

  // Reads the end row of each run of 'data', the encoding that the view is
  // created over or rebound to, and the value of its first run.
  void bind(std::string_view data) {
    const char* pos = data.data() + this->dataOffset_;
    const auto runLengthsSize = encoding::readUint32(pos);
    auto noStringBufferFactory = [](uint32_t) -> void* { return nullptr; };
    auto runLengths = EncodingFactory().create(
        *this->pool_,
        {pos, runLengthsSize},
        noStringBufferFactory,
        this->options_);
    NIMBLE_CHECK_NOT_NULL(runLengths);
    runEnds_.resize(runLengths->rowCount());
    runLengths->materialize(runLengths->rowCount(), runEnds_.data());
    uint32_t end = 0;
    for (auto& runEnd : runEnds_) {
      end += runEnd;
      runEnd = end;
    }
    NIMBLE_CHECK_EQ(end, this->rowCount_);

    pos += runLengthsSize;
    NIMBLE_CHECK_EQ(pos + sizeof(bool), data.data() + data.size());
    initialValue_ = *reinterpret_cast<const bool*>(pos);
  }

  bool readTypedAt(uint32_t index) const final {
    NIMBLE_CHECK_LT(index, this->rowCount_);
    const auto it = std::upper_bound(runEnds_.begin(), runEnds_.end(), index);
    NIMBLE_CHECK(it != runEnds_.end());
    const auto runIndex = static_cast<uint32_t>(it - runEnds_.begin());
    return runIndex % 2 == 0 ? initialValue_ : !initialValue_;
  }

  void readPhysical(uint32_t offset, uint32_t length, bool* output)
      const final {
    this->checkReadRange(offset, length);
    if (length == 0) {
      return;
    }
    auto it = std::upper_bound(runEnds_.begin(), runEnds_.end(), offset);
    NIMBLE_CHECK(it != runEnds_.end());
    uint32_t outputOffset{0};
    while (outputOffset < length) {
      const auto runIndex = static_cast<uint32_t>(it - runEnds_.begin());
      const auto runEnd = *it;
      const auto count = std::min(length - outputOffset, runEnd - offset);
      std::fill(
          output + outputOffset,
          output + outputOffset + count,
          runIndex % 2 == 0 ? initialValue_ : !initialValue_);
      outputOffset += count;
      offset += count;
      ++it;
    }
  }

  Vector<uint32_t> runEnds_;
  bool initialValue_{false};
};

} // namespace facebook::nimble
