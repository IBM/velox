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

#include <cstdint>
#include <memory>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "folly/Benchmark.h"
#include "velox/dwio/nimble/encodings/DeltaBlockEncoding.h"
#include "velox/dwio/nimble/encodings/DeltaEncoding.h"
#include "velox/dwio/nimble/encodings/benchmarks/BenchmarkUtils.h"
#include "velox/dwio/nimble/encodings/views/EncodingViewFactory.h"

using namespace facebook::nimble;
using namespace facebook::nimble::benchmarks;

#define DELTA_BENCH(Pattern, DataExpr)                                    \
  BENCHMARK(Delta_Encode_##Pattern, iters) {                              \
    Vector<uint32_t> data{benchmarkPool().get()};                         \
    BENCHMARK_SUSPEND {                                                   \
      data = DataExpr;                                                    \
    }                                                                     \
    encodeBenchmark<DeltaEncoding<uint32_t>>(                             \
        EncodingType::Delta, data, iters);                                \
  }                                                                       \
  BENCHMARK(Delta_Decode_##Pattern, iters) {                              \
    std::string encoded;                                                  \
    BENCHMARK_SUSPEND {                                                   \
      auto data = DataExpr;                                               \
      encoded =                                                           \
          encodeData<DeltaEncoding<uint32_t>>(EncodingType::Delta, data); \
    }                                                                     \
    decodeBenchmark<uint32_t>(encoded, kNumElements, iters);              \
  }                                                                       \
  BENCHMARK_DRAW_LINE()

DELTA_BENCH(Random, makeRandom<uint32_t>());
DELTA_BENCH(Narrow8bit, makeNarrow<uint32_t>(8));
DELTA_BENCH(Constant, makeConstant<uint32_t>(42));
DELTA_BENCH(MainlyConstant, makeMainlyConstant<uint32_t>(42));
DELTA_BENCH(RunLength, makeRunLength<uint32_t>());
DELTA_BENCH(Increasing, makeIncreasing<uint32_t>());
DELTA_BENCH(LowCardinality, makeLowCardinality<uint32_t>(64));

#undef DELTA_BENCH

namespace {

// Rows of a view, about as many as one trie key chunk holds.
constexpr uint32_t kViewRows{8'192};

// Rows of one range read.
constexpr uint32_t kReadRows{1'024};

// Random positions that a benchmark cycles through, a power of 2. There are
// enough of them that the branch predictor does not learn the sequence.
constexpr uint32_t kNumProbes{64 << 10};

// Returns ascending values, with a fixed seed. Each is up to 'maxStep' above
// the one before.
template <typename T>
Vector<T> makeAscending(uint64_t maxStep) {
  std::mt19937_64 rng{11};
  Vector<T> values{benchmarkPool().get()};
  values.resize(kViewRows);
  T value{0};
  for (auto& next : values) {
    next = value;
    value += static_cast<T>(rng() % (maxStep + 1));
  }
  return values;
}

// Holds the plain values of a view with the view and its encoded bytes.
template <typename T>
struct DeltaBlockView {
  // Encodes makeAscending(maxStep) and creates its view.
  DeltaBlockView(uint64_t maxStep, bool cached)
      : options{.cacheEncodingView = cached},
        values{makeAscending<T>(maxStep)},
        encoded{encodeData<DeltaBlockEncoding<T>>(
            EncodingType::DeltaBlock,
            values)},
        view{detail::createTypedEncodingView<T>(
            encoded,
            benchmarkPool().get(),
            options)} {}

  const Encoding::Options options;
  const Vector<T> values;
  const std::string encoded;
  const std::unique_ptr<TypedEncodingView<T>> view;
};

// A lowerBound() search: the first row of a range and a value in the range.
template <typename T>
struct Probe {
  uint32_t begin;
  T value;
};

// Returns kNumProbes random ranges of 'rangeRows' rows of 'values', with a
// fixed seed.
template <typename T>
std::shared_ptr<const std::vector<Probe<T>>> makeProbes(
    const Vector<T>& values,
    uint32_t rangeRows) {
  std::mt19937 rng{7};
  auto probes = std::make_shared<std::vector<Probe<T>>>(kNumProbes);
  for (auto& probe : *probes) {
    probe.begin = static_cast<uint32_t>(rng() % (kViewRows - rangeRows + 1));
    probe.value = values[probe.begin + rng() % rangeRows];
  }
  return probes;
}

// Adds the benchmarks of a view of ascending values that are up to 'maxStep'
// apart, with or without cacheEncodingView. Each reports the time of one
// operation: the creation of a view, a read of one random row, reads of a
// random row and the next one, as of the child offsets of a trie level, a read
// of kReadRows rows, or a search of a random range for a value in it. Returns
// the view, which must outlive the benchmark runs. The registered benchmarks do
// not own it, as folly destroys those after the memory manager.
template <typename T>
[[nodiscard]] std::unique_ptr<const DeltaBlockView<T>> addViewBenchmarks(
    const std::string& valuesName,
    uint64_t maxStep,
    bool cached) {
  auto owned = std::make_unique<const DeltaBlockView<T>>(maxStep, cached);
  const auto* view = owned.get();
  const auto add = [&](const std::string& operation, const auto& benchmark) {
    std::string name{"DeltaBlock_View_"};
    name.append(operation)
        .append("_")
        .append(valuesName)
        .append(cached ? "_Cached" : "_Uncached");
    folly::addBenchmark(__FILE__, std::move(name), benchmark);
  };

  add("Create", [view](unsigned iterations) {
    for (unsigned i = 0; i < iterations; ++i) {
      folly::doNotOptimizeAway(
          detail::createTypedEncodingView<T>(
              view->encoded, benchmarkPool().get(), view->options));
    }
    return iterations;
  });

  add("ReadAt",
      [view, probes = makeProbes(view->values, /*rangeRows=*/1)](
          unsigned iterations) {
        for (unsigned i = 0; i < iterations; ++i) {
          folly::doNotOptimizeAway(
              view->view->readAt((*probes)[i % kNumProbes].begin));
        }
        return iterations;
      });

  add("ReadAtPair",
      [view, probes = makeProbes(view->values, /*rangeRows=*/2)](
          unsigned iterations) {
        for (unsigned i = 0; i < iterations; ++i) {
          const uint32_t row = (*probes)[i % kNumProbes].begin;
          folly::doNotOptimizeAway(view->view->readAt(row));
          folly::doNotOptimizeAway(view->view->readAt(row + 1));
        }
        return iterations;
      });

  add("Read" + std::to_string(kReadRows), [view](unsigned iterations) {
    std::vector<typename TypeTraits<T>::physicalType> output(kReadRows);
    for (unsigned i = 0; i < iterations; ++i) {
      view->view->read((i * kReadRows) % kViewRows, kReadRows, output.data());
      folly::doNotOptimizeAway(output.data());
    }
    return iterations;
  });

  for (const uint32_t rangeRows : {1u, 8u, 64u, 512u, kViewRows}) {
    add("LowerBound" + std::to_string(rangeRows),
        [view, rangeRows, probes = makeProbes(view->values, rangeRows)](
            unsigned iterations) {
          for (unsigned i = 0; i < iterations; ++i) {
            const auto& probe = (*probes)[i % kNumProbes];
            T found{};
            folly::doNotOptimizeAway(view->view->lowerBound(
                probe.begin, probe.begin + rangeRows, probe.value, found));
            folly::doNotOptimizeAway(found);
          }
          return iterations;
        });
  }
  folly::addBenchmark(__FILE__, "-", []() -> unsigned { return 0; });
  return owned;
}

} // namespace

int main(int argc, char** argv) {
  gflags::ParseCommandLineFlags(&argc, &argv, /*remove_flags=*/true);
  facebook::velox::memory::MemoryManager::initialize({});
  std::vector<std::unique_ptr<const DeltaBlockView<uint32_t>>> narrowViews;
  std::vector<std::unique_ptr<const DeltaBlockView<int64_t>>> wideViews;
  for (const bool cached : {false, true}) {
    narrowViews.emplace_back(addViewBenchmarks<uint32_t>("2bit", 3, cached));
    narrowViews.emplace_back(
        addViewBenchmarks<uint32_t>("12bit", 4'095, cached));
    wideViews.emplace_back(
        addViewBenchmarks<int64_t>("36bit", (uint64_t{1} << 36) - 1, cached));
  }
  folly::runBenchmarks();
}
