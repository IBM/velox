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

#include "velox/experimental/wave/dwio/CoalescedRead.h"

#include <folly/executors/CPUThreadPoolExecutor.h>
#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <future>
#include <mutex>

#include "velox/common/base/tests/GTestUtils.h"

using namespace facebook::velox;
using namespace facebook::velox::wave;
using namespace std::chrono_literals;

namespace {

constexpr int32_t kMaxGap = 100;
constexpr int64_t kMaxReadBytes = 1'000;

// Records the vectored reads and calls 'hook' with the offset of each.
class TestReadFile : public InMemoryReadFile {
 public:
  explicit TestReadFile(std::string data) : InMemoryReadFile(std::move(data)) {}

  using InMemoryReadFile::preadv;

  uint64_t preadv(
      uint64_t offset,
      const std::vector<folly::Range<char*>>& buffers,
      const FileIoContext& context) const override {
    if (hook) {
      hook(offset);
    }
    const auto size = InMemoryReadFile::preadv(offset, buffers, context);
    ++numEnded;
    return size;
  }

  std::function<void(uint64_t)> hook;
  mutable std::atomic<int32_t> numEnded{0};
};

struct Range {
  uint64_t offset;
  int64_t size;
};

class CoalescedReadTest : public testing::Test {
 protected:
  void SetUp() override {
    std::string data(20'000, 0);
    for (auto i = 0; i < data.size(); ++i) {
      data[i] = static_cast<char>(i * 7 + i / 256);
    }
    data_ = data;
    file_ = std::make_shared<TestReadFile>(std::move(data));
  }

  // Returns reads of 'ranges' to new buffers in 'buffers_'.
  std::vector<StreamRead> makeReads(const std::vector<Range>& ranges) {
    std::vector<StreamRead> reads;
    for (const auto& range : ranges) {
      auto& buffer = buffers_.emplace_back(
          range.offset, std::make_unique<std::string>(range.size, 0));
      reads.push_back({range.offset, range.size, buffer.second->data()});
    }
    return reads;
  }

  ReadPlan plan(const std::vector<Range>& ranges) {
    return planReads(makeReads(ranges), kMaxGap, kMaxReadBytes);
  }

  CoalescedReadParams makeParams(folly::Executor* executor) {
    return {
        .file = file_,
        .ioStatistics = stats_,
        .executor = executor,
        .maxGap = kMaxGap,
        .maxReadBytes = kMaxReadBytes};
  }

  void expectBuffers() const {
    for (const auto& [offset, buffer] : buffers_) {
      EXPECT_EQ(*buffer, data_.substr(offset, buffer->size()))
          << "at " << offset;
    }
  }

  // Checks the offset, size and gap bytes of each read of 'plan'.
  static void expectReads(
      const ReadPlan& plan,
      const std::vector<std::tuple<uint64_t, int64_t, int64_t>>& expected) {
    std::vector<std::tuple<uint64_t, int64_t, int64_t>> actual;
    for (const auto& read : plan.reads) {
      actual.emplace_back(read.offset, read.size, read.gapBytes);
      int64_t size = 0;
      int64_t gapBytes = 0;
      for (const auto& buffer : read.buffers) {
        const auto bufferSize = static_cast<int64_t>(buffer.size());
        size += bufferSize;
        gapBytes += buffer.data() == nullptr ? bufferSize : 0;
      }
      EXPECT_EQ(size, read.size);
      EXPECT_EQ(gapBytes, read.gapBytes);
    }
    EXPECT_EQ(actual, expected);
  }

  std::string data_;
  std::shared_ptr<TestReadFile> file_;
  std::shared_ptr<io::IoStatistics> stats_{
      std::make_shared<io::IoStatistics>()};
  // File offset and destination of each read.
  std::vector<std::pair<uint64_t, std::unique_ptr<std::string>>> buffers_;
};

TEST_F(CoalescedReadTest, gaps) {
  expectReads(plan({}), {});
  expectReads(plan({{10, 0}}), {});
  expectReads(plan({{10, 50}}), {{10, 50, 0}});
  // Adjacent, a gap just below the limit and a gap at the limit.
  expectReads(plan({{10, 50}, {60, 40}}), {{10, 90, 0}});
  expectReads(plan({{10, 50}, {159, 40}}), {{10, 189, 99}});
  expectReads(plan({{10, 50}, {160, 40}}), {{10, 50, 0}, {160, 40, 0}});
  // The order of the reads does not matter.
  expectReads(
      plan({{500, 10}, {0, 10}, {520, 10}, {20, 10}}),
      {{0, 30, 10}, {500, 30, 10}});
}

TEST_F(CoalescedReadTest, maxReadBytes) {
  // Small streams fill a read up to the limit.
  std::vector<Range> ranges;
  ranges.reserve(25);
  for (auto i = 0; i < 25; ++i) {
    ranges.push_back({static_cast<uint64_t>(i) * 100, 100});
  }
  expectReads(
      plan(ranges), {{0, 1'000, 0}, {1'000, 1'000, 0}, {2'000, 500, 0}});
  // A gap that would exceed the limit is not read.
  expectReads(plan({{0, 950}, {1'000, 100}}), {{0, 950, 0}, {1'000, 100, 0}});
  // A long stream is read in pieces. The last one is joined with the next
  // stream.
  expectReads(
      plan({{0, 10}, {50, 2'500}, {2'560, 40}}),
      {{0, 10, 0}, {50, 1'000, 0}, {1'050, 1'000, 0}, {2'050, 550, 10}});
}

TEST_F(CoalescedReadTest, overlaps) {
  // A duplicate, a contained stream and one inside a stream that is not the
  // previous one in file order.
  auto contained = plan({{0, 500}, {0, 500}, {0, 20}, {100, 50}, {200, 300}});
  expectReads(contained, {{0, 500, 0}});
  EXPECT_EQ(contained.copies.size(), 4);
  // A partial overlap is read twice.
  auto partial = plan({{0, 300}, {200, 300}});
  expectReads(partial, {{0, 300, 0}, {200, 300, 0}});
  EXPECT_TRUE(partial.copies.empty());
}

TEST_F(CoalescedReadTest, read) {
  const std::vector<Range> ranges = {
      {5'000, 2'500},
      {0, 100},
      {150, 100},
      {900, 300},
      {900, 300},
      {5'100, 1'200},
      {1'100, 200},
      {19'990, 10}};
  // The streams without the copied ones.
  constexpr int64_t kStreamBytes = 2'500 + 100 + 100 + 300 + 200 + 10;
  folly::CPUThreadPoolExecutor pool(3);
  for (auto* executor : std::vector<folly::Executor*>{nullptr, &pool}) {
    SCOPED_TRACE(executor == nullptr ? "no executor" : "executor");
    buffers_.clear();
    stats_ = std::make_shared<io::IoStatistics>();
    file_->numEnded = 0;
    readCoalesced(makeParams(executor), makeReads(ranges)).get();
    expectBuffers();
    // {0, 250}, 900, 1'100, three pieces at 5'000, and 19'990.
    EXPECT_EQ(file_->numEnded, 7);
    EXPECT_EQ(stats_->rawBytesRead(), kStreamBytes);
    EXPECT_EQ(stats_->rawOverreadBytes(), 50);
    EXPECT_EQ(stats_->read().sum(), kStreamBytes + 50);
    EXPECT_EQ(stats_->read().count(), 7);
    EXPECT_EQ(stats_->prefetch().sum(), kStreamBytes + 50);
    EXPECT_EQ(stats_->storageReadLatencyUs().count(), 7);
    EXPECT_GT(stats_->readGap().count(), 0);
  }
}

// The destinations are freed when the future completes, so an error must wait
// for the reads that still run.
TEST_F(CoalescedReadTest, errorAfterAllReads) {
  folly::CPUThreadPoolExecutor pool(4);
  std::promise<void> release;
  const auto released = release.get_future().share();
  file_->hook = [&](uint64_t offset) {
    if (offset == 0) {
      VELOX_FAIL("Injected read error");
    }
    released.wait();
  };
  auto future = readCoalesced(
                    makeParams(&pool),
                    makeReads({{0, 10}, {1'000, 10}, {2'000, 10}, {3'000, 10}}))
                    .via(&pool);
  future.wait(100ms);
  EXPECT_FALSE(future.isReady());
  EXPECT_EQ(file_->numEnded, 0);
  release.set_value();
  VELOX_ASSERT_THROW(std::move(future).get(), "Injected read error");
  EXPECT_EQ(file_->numEnded, 3);
}

TEST_F(CoalescedReadTest, shortRead) {
  VELOX_ASSERT_THROW(
      readCoalesced(makeParams(nullptr), makeReads({{19'995, 10}})).get(),
      "Short read of a stripe");
}

// Stripes that start their reads on the only thread that also runs the reads.
TEST_F(CoalescedReadTest, oneThread) {
  folly::CPUThreadPoolExecutor pool(1);
  const auto params = makeParams(&pool);
  std::atomic<int32_t> numFinished{0};
  std::vector<folly::Future<folly::Unit>> stripes;
  for (uint64_t i = 0; i < 4; ++i) {
    auto reads = makeReads({{i * 5'000, 2'500}, {i * 5'000 + 4'000, 100}});
    stripes.push_back(
        folly::via(&pool, [&, streams = std::move(reads)]() mutable {
          return readCoalesced(params, std::move(streams))
              .via(&pool)
              .thenValue([&](folly::Unit) { ++numFinished; });
        }));
  }
  auto all = folly::collectAll(std::move(stripes)).toUnsafeFuture();
  all.wait(30s);
  ASSERT_TRUE(all.isReady());
  EXPECT_EQ(numFinished, 4);
  expectBuffers();
}

} // namespace
