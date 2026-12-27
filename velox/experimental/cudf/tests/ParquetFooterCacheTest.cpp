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

#include "velox/experimental/cudf/connectors/hive/ParquetFooterCache.h"

#include "velox/dwio/common/tests/utils/DataFiles.h"

#include <cudf/utilities/error.hpp>

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <barrier>
#include <filesystem>
#include <thread>

namespace facebook::velox::cudf_velox::connector::hive {
namespace {

using Key = ParquetFooterCache::Key;

std::unique_ptr<cudf::io::datasource> makeSource() {
  const std::string relativePath =
      "../../../dwio/parquet/tests/examples/int.parquet";
  auto path = ::facebook::velox::test::getDataFilePath(
      "velox/experimental/cudf/tests", relativePath);
  // CI builds and runs this executable on different hosts.
  return cudf::io::datasource::create(
      std::filesystem::exists(path) ? path : relativePath);
}

TEST(ParquetFooterCacheTest, fileVersion) {
  auto source = makeSource();
  ParquetFooterCache cache(1 << 20);
  const Key key{{"a"}, 100, 7};
  bool parsed;
  const auto first = cache.generate(key, source.get(), &parsed);
  EXPECT_TRUE(parsed);
  EXPECT_TRUE(first.cached());
  EXPECT_EQ(first->metadata.front().num_rows, 10);
  EXPECT_EQ(cache.generate(key, source.get(), &parsed).get(), first.get());
  EXPECT_FALSE(parsed);
  for (const auto& other :
       {Key{{"b"}, 100, 7}, Key{{"a"}, 101, 7}, Key{{"a"}, 100, 8}}) {
    EXPECT_NE(cache.generate(other, source.get(), &parsed).get(), first.get());
    EXPECT_TRUE(parsed);
  }
}

TEST(ParquetFooterCacheTest, evictByBytes) {
  auto source = makeSource();
  const Key a{{"a"}, 100, 7};
  const Key b{{"b"}, 100, 7};
  const Key c{{"c"}, 100, 7};
  bool parsed;
  ParquetFooterCache sample(1 << 20);
  const auto bytes = sample.generate(a, source.get(), &parsed)->estimatedBytes;
  ASSERT_GT(bytes, 0);
  ParquetFooterCache cache(2 * bytes);
  {
    const auto pinned = cache.generate(a, source.get(), &parsed);
    EXPECT_TRUE(cache.generate(b, source.get(), &parsed).cached());
    // Although A is the least recently used entry, it is pinned. Evict B.
    EXPECT_TRUE(cache.generate(c, source.get(), &parsed).cached());
    EXPECT_EQ(cache.generate(a, source.get(), &parsed).get(), pinned.get());
    EXPECT_FALSE(parsed);
    EXPECT_TRUE(cache.generate(b, source.get(), &parsed).cached());
    EXPECT_TRUE(parsed);
  }

  // The size of the key also counts against the budget. A rejected entry
  // remains readable by the caller and does not evict another entry.
  const Key large{{std::string(2 * bytes, 'x')}, 100, 7};
  const auto rejected = cache.generate(large, source.get(), &parsed);
  EXPECT_FALSE(rejected.cached());
  EXPECT_EQ(rejected->metadata.front().num_rows, 10);
  EXPECT_TRUE(cache.generate(a, source.get(), &parsed).fromCache());
  EXPECT_TRUE(cache.generate(b, source.get(), &parsed).fromCache());
}

TEST(ParquetFooterCacheTest, oversizedFooter) {
  auto source = makeSource();
  ParquetFooterCache cache(1);
  const Key key{{"a"}, 100, 7};
  for (int i = 0; i < 2; ++i) {
    bool parsed;
    const auto entry = cache.generate(key, source.get(), &parsed);
    EXPECT_TRUE(parsed);
    EXPECT_FALSE(entry.cached());
    EXPECT_EQ(entry->metadata.front().num_rows, 10);
  }
}

TEST(ParquetFooterCacheTest, failedReadCanRetry) {
  ParquetFooterCache cache(1 << 20);
  const Key key{{"a"}, 100, 7};
  const std::array<std::byte, 8> truncated{};
  auto bad = cudf::io::datasource::create(
      cudf::host_span<const std::byte>{truncated.data(), truncated.size()});
  bool parsed;
  EXPECT_THROW(cache.generate(key, bad.get(), &parsed), cudf::logic_error);

  auto source = makeSource();
  EXPECT_TRUE(cache.generate(key, source.get(), &parsed).cached());
  EXPECT_TRUE(parsed);
  EXPECT_TRUE(cache.generate(key, source.get(), &parsed).fromCache());
  EXPECT_FALSE(parsed);
}

TEST(ParquetFooterCacheTest, concurrentReaders) {
  ParquetFooterCache cache(1 << 20);
  const Key key{{"a"}, 100, 7};
  constexpr int kReaders = 8;
  std::barrier start{kReaders};
  std::atomic<int> parses{0};
  std::array<ParquetFooterCache::Handle, kReaders> handles;
  std::vector<std::thread> threads;
  for (int i = 0; i < kReaders; ++i) {
    threads.emplace_back([&, i, source = makeSource()] {
      start.arrive_and_wait();
      bool parsed;
      handles[i] = cache.generate(key, source.get(), &parsed);
      if (parsed) {
        ++parses;
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(parses, 1);
  for (const auto& handle : handles) {
    EXPECT_TRUE(handle.cached());
    EXPECT_EQ(handle.get(), handles.front().get());
  }
}

} // namespace
} // namespace facebook::velox::cudf_velox::connector::hive
