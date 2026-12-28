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

#include <algorithm>
#include <bit>
#include <cstdint>
#include <memory>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "folly/Benchmark.h"
#include "velox/dwio/nimble/encodings/HuffmanEncoding.h"
#include "velox/dwio/nimble/encodings/benchmarks/BenchmarkUtils.h"
#include "velox/dwio/nimble/encodings/views/EncodingViewFactory.h"

using namespace facebook::nimble;
using namespace facebook::nimble::benchmarks;

namespace {

Vector<uint32_t> makeSkewedLowCardinality() {
  Vector<uint32_t> data{benchmarkPool().get()};
  data.resize(kNumElements);
  for (uint32_t i = 0; i < data.size(); ++i) {
    if (i % 100 < 90) {
      data[i] = 0;
    } else if (i % 100 < 96) {
      data[i] = 1;
    } else {
      data[i] = 2 + i % 14;
    }
  }
  return data;
}

Vector<uint32_t> makeUniformMaxCardinality() {
  Vector<uint32_t> data{benchmarkPool().get()};
  data.resize(kNumElements);
  for (uint32_t i = 0; i < data.size(); ++i) {
    data[i] = i % HuffmanEncoding<uint32_t>::kMaxSymbols;
  }
  return data;
}

#define HUFFMAN_BENCH(Pattern, DataExpr)                                      \
  BENCHMARK(Huffman_Encode_##Pattern, iters) {                                \
    Vector<uint32_t> data{benchmarkPool().get()};                             \
    BENCHMARK_SUSPEND {                                                       \
      data = DataExpr;                                                        \
    }                                                                         \
    encodeBenchmark<HuffmanEncoding<uint32_t>>(                               \
        EncodingType::Huffman, data, iters);                                  \
  }                                                                           \
  BENCHMARK(Huffman_Decode_##Pattern, iters) {                                \
    std::string encoded;                                                      \
    BENCHMARK_SUSPEND {                                                       \
      auto data = DataExpr;                                                   \
      encoded =                                                               \
          encodeData<HuffmanEncoding<uint32_t>>(EncodingType::Huffman, data); \
    }                                                                         \
    decodeBenchmark<uint32_t>(encoded, kNumElements, iters);                  \
  }                                                                           \
  BENCHMARK_DRAW_LINE()

HUFFMAN_BENCH(SkewedLowCardinality, makeSkewedLowCardinality());
HUFFMAN_BENCH(UniformMaxCardinality, makeUniformMaxCardinality());

#undef HUFFMAN_BENCH

// Rows of a view, about as many as one trie key chunk holds.
constexpr uint32_t kViewRows{8'192};

// Rows of one range read.
constexpr uint32_t kReadRows{1'024};

// Random positions that a benchmark cycles through, a power of 2. There are
// enough of them that the branch predictor does not learn the sequence.
constexpr uint32_t kNumProbes{64 << 10};

// The distribution of the values of a view.
enum class ViewValues {
  // 24 values, each about half as frequent as the one before. The codes are
  // short, so a cached view skips several symbols per lookup.
  kSkewed,
  // 256 equally frequent values. The codes are as long as a lookup.
  kUniform,
};

// Returns kViewRows random values, with a fixed seed. Each run of 'runRows'
// rows ascends, as the children of one parent do in a trie level.
Vector<uint32_t> makeSortedRuns(ViewValues viewValues, uint32_t runRows) {
  std::mt19937 rng{11};
  Vector<uint32_t> values{benchmarkPool().get()};
  values.resize(kViewRows);
  for (auto& value : values) {
    const auto random = static_cast<uint32_t>(rng());
    value = viewValues == ViewValues::kSkewed
        ? std::countr_zero(random | (1u << 23))
        : random % 256;
  }
  for (uint32_t row = 0; row < kViewRows; row += runRows) {
    std::sort(values.begin() + row, values.begin() + row + runRows);
  }
  return values;
}

// Holds the plain values of a view with the view and its encoded bytes.
struct HuffmanView {
  // Encodes makeSortedRuns(viewValues, runRows) and creates its view.
  HuffmanView(ViewValues viewValues, uint32_t runRows, bool cached)
      : options{.cacheEncodingView = cached},
        values{makeSortedRuns(viewValues, runRows)},
        encoded{encodeData<HuffmanEncoding<uint32_t>>(
            EncodingType::Huffman,
            values)},
        view{detail::createTypedEncodingView<uint32_t>(
            encoded,
            benchmarkPool().get(),
            options)} {}

  const Encoding::Options options;
  const Vector<uint32_t> values;
  const std::string encoded;
  const std::unique_ptr<TypedEncodingView<uint32_t>> view;
};

// A lowerBound() search: the first row of a run and a value in the run.
struct Probe {
  uint32_t begin;
  uint32_t value;
};

// Returns kNumProbes random runs of 'runRows' rows of 'values', with a fixed
// seed.
std::shared_ptr<const std::vector<Probe>> makeProbes(
    const Vector<uint32_t>& values,
    uint32_t runRows) {
  std::mt19937 rng{7};
  auto probes = std::make_shared<std::vector<Probe>>(kNumProbes);
  for (auto& probe : *probes) {
    probe.begin = rng() % (kViewRows / runRows) * runRows;
    probe.value = values[probe.begin + rng() % runRows];
  }
  return probes;
}

// Adds the view benchmarks of 'viewValues', with or without cacheEncodingView.
// Each reports the time of one operation: the creation of a view, a read of
// one random row, a read of kReadRows rows, or a search of a random run for a
// value in it. Returns the views, which must outlive the benchmark runs. The
// registered benchmarks do not own them, as folly destroys those after the
// memory manager.
[[nodiscard]] std::vector<std::unique_ptr<const HuffmanView>> addViewBenchmarks(
    ViewValues viewValues,
    bool cached) {
  const std::string suffix =
      std::string{viewValues == ViewValues::kSkewed ? "_Skewed" : "_Uniform"} +
      (cached ? "_Cached" : "_Uncached");
  const auto add = [&](const std::string& operation, const auto& benchmark) {
    folly::addBenchmark(
        __FILE__, "Huffman_View_" + operation + suffix, benchmark);
  };

  std::vector<std::unique_ptr<const HuffmanView>> views;
  for (const uint32_t runRows : {1u, 8u, 64u, 512u, kViewRows}) {
    const auto* view = views
                           .emplace_back(
                               std::make_unique<const HuffmanView>(
                                   viewValues, runRows, cached))
                           .get();
    // The order of the values does not matter to the other operations.
    if (runRows == 1) {
      add("Create", [view](unsigned iterations) {
        for (unsigned i = 0; i < iterations; ++i) {
          folly::doNotOptimizeAway(
              detail::createTypedEncodingView<uint32_t>(
                  view->encoded, benchmarkPool().get(), view->options));
        }
        return iterations;
      });

      add("ReadAt",
          [view,
           probes = makeProbes(view->values, runRows)](unsigned iterations) {
            for (unsigned i = 0; i < iterations; ++i) {
              folly::doNotOptimizeAway(
                  view->view->readAt((*probes)[i % kNumProbes].begin));
            }
            return iterations;
          });

      add("Read" + std::to_string(kReadRows), [view](unsigned iterations) {
        std::vector<uint32_t> output(kReadRows);
        for (unsigned i = 0; i < iterations; ++i) {
          view->view->read(
              (i * kReadRows) % kViewRows, kReadRows, output.data());
          folly::doNotOptimizeAway(output.data());
        }
        return iterations;
      });
    }

    add("LowerBound" + std::to_string(runRows),
        [view, runRows, probes = makeProbes(view->values, runRows)](
            unsigned iterations) {
          for (unsigned i = 0; i < iterations; ++i) {
            const auto& probe = (*probes)[i % kNumProbes];
            uint32_t found{};
            folly::doNotOptimizeAway(view->view->lowerBound(
                probe.begin, probe.begin + runRows, probe.value, found));
            folly::doNotOptimizeAway(found);
          }
          return iterations;
        });
  }
  folly::addBenchmark(__FILE__, "-", []() -> unsigned { return 0; });
  return views;
}

} // namespace

int main(int argc, char** argv) {
  gflags::ParseCommandLineFlags(&argc, &argv, /*remove_flags=*/true);
  facebook::velox::memory::MemoryManager::initialize({});
  std::vector<std::vector<std::unique_ptr<const HuffmanView>>> views;
  for (const auto viewValues : {ViewValues::kSkewed, ViewValues::kUniform}) {
    for (const bool cached : {false, true}) {
      views.emplace_back(addViewBenchmarks(viewValues, cached));
    }
  }
  folly::runBenchmarks();
}
