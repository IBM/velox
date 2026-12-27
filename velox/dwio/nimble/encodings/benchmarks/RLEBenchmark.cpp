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
#include <cstdint>
#include <memory>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <type_traits>
#include <vector>

#include "folly/Benchmark.h"
#include "velox/dwio/nimble/encodings/RLEEncoding.h"
#include "velox/dwio/nimble/encodings/benchmarks/BenchmarkUtils.h"
#include "velox/dwio/nimble/encodings/views/EncodingViewFactory.h"

using namespace facebook::nimble;
using namespace facebook::nimble::benchmarks;

#define RLE_BENCH(Pattern, DataExpr)                                        \
  BENCHMARK(RLE_Encode_##Pattern, iters) {                                  \
    Vector<uint32_t> data{benchmarkPool().get()};                           \
    BENCHMARK_SUSPEND {                                                     \
      data = DataExpr;                                                      \
    }                                                                       \
    encodeBenchmark<RLEEncoding<uint32_t>>(EncodingType::RLE, data, iters); \
  }                                                                         \
  BENCHMARK(RLE_Decode_##Pattern, iters) {                                  \
    std::string encoded;                                                    \
    BENCHMARK_SUSPEND {                                                     \
      auto data = DataExpr;                                                 \
      encoded = encodeData<RLEEncoding<uint32_t>>(EncodingType::RLE, data); \
    }                                                                       \
    decodeBenchmark<uint32_t>(encoded, kNumElements, iters);                \
  }                                                                         \
  BENCHMARK_DRAW_LINE()

RLE_BENCH(Random, makeRandom<uint32_t>());
RLE_BENCH(Narrow8bit, makeNarrow<uint32_t>(8));
RLE_BENCH(Constant, makeConstant<uint32_t>(42));
RLE_BENCH(MainlyConstant, makeMainlyConstant<uint32_t>(42));
RLE_BENCH(RunLength, makeRunLength<uint32_t>());
RLE_BENCH(Increasing, makeIncreasing<uint32_t>());
RLE_BENCH(LowCardinality, makeLowCardinality<uint32_t>(64));

#undef RLE_BENCH

namespace {

// Rows of a view, about as many as one trie key chunk holds.
constexpr uint32_t kViewRows{8'192};

// Rows of one range read.
constexpr uint32_t kReadRows{1'024};

// Random positions that a benchmark cycles through, a power of 2. There are
// enough of them that the branch predictor does not learn the sequence.
constexpr uint32_t kNumProbes{64 << 10};

// Returns ascending values in runs of 'averageRunRows' rows on average, with a
// fixed seed. Signed values start below zero, so that searches cross the sign.
template <typename T>
Vector<T> makeAscendingRuns(uint32_t averageRunRows) {
  std::mt19937 rng{11};
  Vector<T> values{benchmarkPool().get()};
  T value{0};
  if constexpr (std::is_signed_v<T>) {
    value = -static_cast<T>(4 * kViewRows / averageRunRows);
  }
  while (values.size() < kViewRows) {
    const uint32_t runRows = averageRunRows == 1
        ? 1
        : std::max<uint32_t>(1, averageRunRows / 2 + rng() % averageRunRows);
    for (uint32_t i = 0; i < runRows && values.size() < kViewRows; ++i) {
      values.push_back(value);
    }
    value += 1 + rng() % 16;
  }
  return values;
}

// Encodes 'values' with RLE. The run lengths and run values take only encodings
// with random access: the default candidates include Varint, whose reads skip
// from the start and would hide the cost of the RLE view.
template <typename T>
std::string encodeRuns(const Vector<T>& values) {
  using PhysicalType = typename TypeTraits<T>::physicalType;
  const std::span<const PhysicalType> physicalValues{
      reinterpret_cast<const PhysicalType*>(values.data()), values.size()};
  const ManualEncodingSelectionPolicyFactory policyFactory{
      {{EncodingType::FixedBitWidth, 1.0}, {EncodingType::Trivial, 1.0}},
      std::nullopt};
  EncodingSelection<PhysicalType> selection{
      EncodingSelectionResult{.encodingType = EncodingType::RLE},
      Statistics<PhysicalType>::create(physicalValues),
      policyFactory.createPolicy(TypeTraits<T>::dataType)};
  Buffer buffer{*benchmarkPool()};
  return std::string{RLEEncoding<T>::encode(selection, physicalValues, buffer)};
}

// Holds the plain values of a view with the view and its encoded bytes.
template <typename T>
struct RleView {
  // Encodes makeAscendingRuns(averageRunRows) and creates its view.
  explicit RleView(uint32_t averageRunRows)
      : values{makeAscendingRuns<T>(averageRunRows)},
        encoded{encodeRuns(values)},
        view{detail::createTypedEncodingView<T>(
            encoded,
            benchmarkPool().get(),
            /*options=*/{})} {}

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
    probe.begin = rng() % (kViewRows - rangeRows + 1);
    probe.value = values[probe.begin + rng() % rangeRows];
  }
  return probes;
}

// Adds the view benchmarks of 'T'. Each reports the time of one operation: the
// creation of a view, a read of one random row, a read of kReadRows rows, or a
// search of a random range for a value in it. Returns the views, which must
// outlive the benchmark runs. The registered benchmarks do not own them, as
// folly destroys those after the memory manager.
template <typename T>
[[nodiscard]] std::vector<std::unique_ptr<const RleView<T>>> addViewBenchmarks(
    const std::string& typeName) {
  std::vector<std::unique_ptr<const RleView<T>>> rleViews;
  for (const uint32_t averageRunRows : {1u, 2u, 10u, 100u}) {
    const auto* rleView =
        rleViews
            .emplace_back(std::make_unique<const RleView<T>>(averageRunRows))
            .get();
    const auto add = [&](const std::string& operation, auto benchmark) {
      folly::addBenchmark(
          __FILE__,
          "RLE_View_" + operation + "_" + typeName + "_Run" +
              std::to_string(averageRunRows),
          std::move(benchmark));
    };

    add("Create", [rleView](unsigned iterations) {
      for (unsigned i = 0; i < iterations; ++i) {
        folly::doNotOptimizeAway(
            detail::createTypedEncodingView<T>(
                rleView->encoded, benchmarkPool().get(), /*options=*/{}));
      }
      return iterations;
    });

    add("ReadAt",
        [rleView, probes = makeProbes(rleView->values, /*rangeRows=*/1)](
            unsigned iterations) {
          for (unsigned i = 0; i < iterations; ++i) {
            folly::doNotOptimizeAway(
                rleView->view->readAt((*probes)[i % kNumProbes].begin));
          }
          return iterations;
        });

    add("Read" + std::to_string(kReadRows), [rleView](unsigned iterations) {
      std::vector<typename TypeTraits<T>::physicalType> output(kReadRows);
      for (unsigned i = 0; i < iterations; ++i) {
        rleView->view->read(
            (i * kReadRows) % kViewRows, kReadRows, output.data());
        folly::doNotOptimizeAway(output.data());
      }
      return iterations;
    });

    for (const uint32_t rangeRows : {1u, 8u, 64u, 512u, kViewRows}) {
      add("LowerBound" + std::to_string(rangeRows),
          [rleView, rangeRows, probes = makeProbes(rleView->values, rangeRows)](
              unsigned iterations) {
            for (unsigned i = 0; i < iterations; ++i) {
              const auto& probe = (*probes)[i % kNumProbes];
              T found{};
              folly::doNotOptimizeAway(rleView->view->lowerBound(
                  probe.begin, probe.begin + rangeRows, probe.value, found));
              folly::doNotOptimizeAway(found);
            }
            return iterations;
          });
    }
    folly::addBenchmark(__FILE__, "-", []() -> unsigned { return 0; });
  }
  return rleViews;
}

} // namespace

int main(int argc, char** argv) {
  gflags::ParseCommandLineFlags(&argc, &argv, /*remove_flags=*/true);
  facebook::velox::memory::MemoryManager::initialize({});
  const auto uint32Views = addViewBenchmarks<uint32_t>("uint32");
  const auto int64Views = addViewBenchmarks<int64_t>("int64");
  folly::runBenchmarks();
}
