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

// Benchmarks the aggregate functions of Paimon aggregation and partial-update
// tables as merge-on-read runs them: for each key, PaimonFieldAggregator
// reset(), add() of each row of the key, and write() of the merged value to
// a flat vector of a batch of merged rows. Keys have 2 or 8 rows, as a key
// has one row in each sorted run it appears in. Inputs are batches of 1,024
// rows, as a merge reader reads them, so that the strings of a batch share a
// string buffer or two. The rows of a key are consecutive rows of one batch,
// and for complex types also rows of 2 or 8 batches, as when each sorted run
// has its own batch (benchmarks '<case>_<n>batches'). Reports the time per
// input row and, per input row, the bytes allocated from the memory pool (the
// merged vectors) and the other heap bytes (state of the functions, which the
// memory pool does not track), read from jemalloc.

#include <fmt/format.h>
#include <folly/Benchmark.h>
#include <folly/init/Init.h>
#include <folly/memory/MallctlHelper.h>
#include <folly/memory/Malloc.h>
#include <gflags/gflags.h>
#include <algorithm>
#include <bit>
#include <numeric>
#include <random>
#include <type_traits>

#include "velox/common/base/Exceptions.h"
#include "velox/common/memory/Memory.h"
#include "velox/connectors/paimon/PaimonFieldAggregator.h"
#include "velox/connectors/paimon/PaimonHllSketch.h"
#include "velox/connectors/paimon/PaimonRoaringBitmap.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/tests/utils/VectorMaker.h"

DEFINE_int32(
    paimon_aggregator_rows,
    32'768,
    "Number of input rows of each benchmark, rounded up to a multiple of 8 "
    "batches of 1,024 rows");

namespace facebook::velox::connector::paimon {
namespace {

using FieldAggregation = PaimonTableHandle::MergeOptions::FieldAggregation;

// Rows of an input batch and merged rows of an output vector, as in a batch
// of a merge reader.
constexpr vector_size_t kBatchRows{1'024};
// Elements of each array and entries of each map.
constexpr int32_t kNumElements{8};
// Distinct elements, map keys and nested keys, so that the rows of a key
// share some.
constexpr int32_t kElementDomain{32};
// Distinct bitmap and sketch images, which the rows cycle through.
constexpr int32_t kNumImages{1'024};
// Most rows of a key, and so batches that the rows of a key come from. Inputs
// have a multiple of this many batches.
constexpr vector_size_t kMaxRowsPerKey{8};

// Heap bytes the calling thread has allocated, from jemalloc. 0 without
// jemalloc.
uint64_t threadAllocatedBytes() {
  if (!folly::usingJEMalloc()) {
    return 0;
  }
  uint64_t bytes{0};
  folly::mallctlRead("thread.allocated", &bytes);
  return bytes;
}

template <typename T>
void appendLittleEndian(T value, std::string& bytes) {
  static_assert(std::is_integral_v<T>);
  for (size_t i = 0; i < sizeof(T); ++i) {
    bytes.push_back(static_cast<char>(static_cast<uint64_t>(value) >> (8 * i)));
  }
}

// Makes the input vectors of the benchmarks from a fixed seed. About one value
// in 10 is null.
class InputMaker {
 public:
  explicit InputMaker(memory::MemoryPool* pool) : pool_(pool), maker_(pool) {
    for (int32_t i = 0; i < kElementDomain; ++i) {
      tokens_.emplace_back(fmt::format("token{}", i));
    }
    for (int32_t i = 0; i < 1'000; ++i) {
      // Half of the strings fit inline in a StringView.
      const auto size = 4 + static_cast<int32_t>(rng_() % 21);
      std::string text(size, ' ');
      for (auto& c : text) {
        c = static_cast<char>('a' + rng_() % 26);
      }
      strings_.emplace_back(std::move(text));
    }
  }

  template <typename T>
  VectorPtr flat(
      const TypePtr& type,
      vector_size_t numRows,
      const std::function<T()>& makeValue) {
    auto vector = BaseVector::create<FlatVector<T>>(type, numRows, pool_);
    for (vector_size_t row = 0; row < numRows; ++row) {
      if (isNull()) {
        vector->setNull(row, true);
      } else {
        vector->set(row, makeValue());
      }
    }
    return vector;
  }

  VectorPtr bigints(vector_size_t numRows) {
    return flat<int64_t>(BIGINT(), numRows, [&] { return bigint(); });
  }

  VectorPtr integers(vector_size_t numRows) {
    return flat<int32_t>(
        INTEGER(), numRows, [&] { return static_cast<int32_t>(bigint()); });
  }

  VectorPtr doubles(vector_size_t numRows) {
    return flat<double>(
        DOUBLE(), numRows, [&] { return static_cast<double>(bigint()) / 7; });
  }

  // Mostly true, so that bool_and and bool_or see both values.
  VectorPtr booleans(vector_size_t numRows) {
    return flat<bool>(BOOLEAN(), numRows, [&] { return rng_() % 8 != 0; });
  }

  VectorPtr timestamps(vector_size_t numRows) {
    return flat<Timestamp>(TIMESTAMP(), numRows, [&] {
      return Timestamp(1'700'000'000 + rng_() % 1'000'000, rng_() % 1'000);
    });
  }

  VectorPtr shortDecimals(vector_size_t numRows) {
    return flat<int64_t>(DECIMAL(18, 2), numRows, [&] { return bigint(); });
  }

  VectorPtr longDecimals(vector_size_t numRows) {
    return flat<int128_t>(DECIMAL(38, 2), numRows, [&] {
      return static_cast<int128_t>(bigint()) * 10'000'000'000 + bigint();
    });
  }

  VectorPtr strings(vector_size_t numRows) {
    return flat<StringView>(VARCHAR(), numRows, [&] {
      return StringView(strings_[rng_() % strings_.size()]);
    });
  }

  // One to three tokens joined by commas, for listagg.
  VectorPtr tokenLists(vector_size_t numRows) {
    std::string text;
    return flat<StringView>(VARCHAR(), numRows, [&] {
      text.clear();
      const auto numTokens = 1 + rng_() % 3;
      for (size_t i = 0; i < numTokens; ++i) {
        if (i > 0) {
          text.push_back(',');
        }
        text.append(tokens_[rng_() % tokens_.size()]);
      }
      return StringView(text);
    });
  }

  // Arrays of kNumElements bigints of kElementDomain values.
  VectorPtr bigintArrays(vector_size_t numRows) {
    const auto offsets = makeOffsets(numRows);
    return maker_.arrayVector(
        offsets.offsets,
        maker_.flatVector<int64_t>(
            offsets.numElements,
            [&](vector_size_t /*row*/) {
              return static_cast<int64_t>(rng_() % kElementDomain);
            }),
        offsets.nulls);
  }

  // Arrays of kNumElements strings of kElementDomain values.
  VectorPtr stringArrays(vector_size_t numRows) {
    const auto offsets = makeOffsets(numRows);
    return maker_.arrayVector(
        offsets.offsets,
        maker_.flatVector<StringView>(
            offsets.numElements,
            [&](vector_size_t /*row*/) {
              return StringView(tokens_[rng_() % tokens_.size()]);
            }),
        offsets.nulls);
  }

  // Maps of kNumElements distinct bigint keys to bigints.
  VectorPtr bigintMaps(vector_size_t numRows) {
    const auto offsets = makeOffsets(numRows);
    const auto keys = distinctKeys(offsets.numElements);
    return maker_.mapVector(
        offsets.offsets,
        maker_.flatVector<int64_t>(
            offsets.numElements, [&](vector_size_t row) { return keys[row]; }),
        maker_.flatVector<int64_t>(
            offsets.numElements,
            [&](vector_size_t /*row*/) { return bigint(); }),
        offsets.nulls);
  }

  // Maps of kNumElements distinct string keys to bigints.
  VectorPtr stringMaps(vector_size_t numRows) {
    const auto offsets = makeOffsets(numRows);
    const auto keys = distinctKeys(offsets.numElements);
    return maker_.mapVector(
        offsets.offsets,
        maker_.flatVector<StringView>(
            offsets.numElements,
            [&](vector_size_t row) { return StringView(tokens_[keys[row]]); }),
        maker_.flatVector<int64_t>(
            offsets.numElements,
            [&](vector_size_t /*row*/) { return bigint(); }),
        offsets.nulls);
  }

  // Maps of kNumElements distinct string keys to rows of a value and a
  // timestamp string, for merge_map_with_keytime.
  VectorPtr keyTimeMaps(vector_size_t numRows) {
    const auto offsets = makeOffsets(numRows);
    const auto keys = distinctKeys(offsets.numElements);
    std::string text;
    auto values = maker_.rowVector(
        {"value", "ts"},
        {maker_.flatVector<int64_t>(
             offsets.numElements,
             [&](vector_size_t /*row*/) { return bigint(); }),
         maker_.flatVector<StringView>(
             offsets.numElements, [&](vector_size_t /*row*/) {
               text = fmt::format(
                   "2026-11-{:02} {:02}:{:02}:{:02}",
                   1 + rng_() % 30,
                   rng_() % 24,
                   rng_() % 60,
                   rng_() % 60);
               return StringView(text);
             })});
    return maker_.mapVector(
        offsets.offsets,
        maker_.flatVector<StringView>(
            offsets.numElements,
            [&](vector_size_t row) { return StringView(tokens_[keys[row]]); }),
        values,
        offsets.nulls);
  }

  // Rows (id, name).
  VectorPtr structs(vector_size_t numRows) {
    auto rows = maker_.rowVector(
        {"id", "name"},
        {maker_.flatVector<int64_t>(
             numRows, [&](vector_size_t /*row*/) { return bigint(); }),
         maker_.flatVector<StringView>(numRows, [&](vector_size_t /*row*/) {
           return StringView(strings_[rng_() % strings_.size()]);
         })});
    for (vector_size_t row = 0; row < numRows; ++row) {
      if (isNull()) {
        rows->setNull(row, true);
      }
    }
    return rows;
  }

  // Nested tables: arrays of kNumElements rows (id, qty, name) of distinct
  // ids. About one qty and name in 5 is null, for nested_partial_update.
  VectorPtr nestedTables(vector_size_t numRows) {
    const auto offsets = makeOffsets(numRows);
    const auto ids = distinctKeys(offsets.numElements);
    auto rows = maker_.rowVector(
        {"id", "qty", "name"},
        {maker_.flatVector<int64_t>(
             offsets.numElements, [&](vector_size_t row) { return ids[row]; }),
         maker_.flatVector<int64_t>(
             offsets.numElements,
             [&](vector_size_t /*row*/) { return bigint(); },
             [&](vector_size_t /*row*/) { return rng_() % 5 == 0; }),
         maker_.flatVector<StringView>(
             offsets.numElements,
             [&](vector_size_t /*row*/) {
               return StringView(strings_[rng_() % strings_.size()]);
             },
             [&](vector_size_t /*row*/) { return rng_() % 5 == 0; })});
    return maker_.arrayVector(offsets.offsets, rows, offsets.nulls);
  }

  // 32-bit Roaring bitmaps of 128 values below 2^20, in the portable format of
  // array containers.
  VectorPtr roaringBitmaps32(vector_size_t numRows) {
    auto& images = roaringBitmap32Images_;
    for (auto i = static_cast<int32_t>(images.size()); i < kNumImages; ++i) {
      std::vector<uint32_t> values(128);
      for (auto& value : values) {
        value = rng_() % (1 << 20);
      }
      images.emplace_back(serializeRoaring32(std::move(values)));
    }
    return cycle(images, numRows);
  }

  // Java's Roaring64Bitmap images of 32 values below 2^20 in 4 ranges of the
  // high 48 bits.
  VectorPtr roaringBitmaps64(vector_size_t numRows) {
    constexpr auto kType = PaimonRoaringBitmap::Type::k64Bit;
    auto& images = roaringBitmap64Images_;
    for (auto i = static_cast<int32_t>(images.size()); i < kNumImages; ++i) {
      std::unique_ptr<PaimonRoaringBitmap> bitmap;
      for (int32_t j = 0; j < 32; ++j) {
        const uint64_t value =
            (static_cast<uint64_t>(rng_() % 4) << 40) | (rng_() % (1 << 20));
        auto single =
            PaimonRoaringBitmap::deserialize(kType, serializeRoaring64(value));
        if (bitmap == nullptr) {
          bitmap = std::move(single);
        } else {
          bitmap->orWith(*single);
        }
      }
      bitmap->optimize();
      images.emplace_back(bitmap->serialize());
    }
    return cycle(images, numRows);
  }

  // HLL sketches of lgK 12 of about 63 coupons: unions of 9 lists of 7
  // coupons.
  VectorPtr hllSketches(vector_size_t numRows) {
    auto& images = hllSketchImages_;
    for (auto i = static_cast<int32_t>(images.size()); i < kNumImages; ++i) {
      std::string image = hllList();
      for (int32_t j = 1; j < 9; ++j) {
        image = PaimonHllSketch::merge(image, hllList());
      }
      images.emplace_back(std::move(image));
    }
    return cycle(images, numRows);
  }

  // Ordered compact theta sketches of 64 hashes in exact mode.
  VectorPtr thetaSketches(vector_size_t numRows) {
    auto& images = thetaSketchImages_;
    for (auto i = static_cast<int32_t>(images.size()); i < kNumImages; ++i) {
      std::vector<int64_t> hashes(64);
      for (auto& hash : hashes) {
        hash = static_cast<int64_t>(rng_() >> 1) | 1;
      }
      std::sort(hashes.begin(), hashes.end());
      hashes.erase(std::unique(hashes.begin(), hashes.end()), hashes.end());
      // Preamble of 2 longs, serialization version 3, the compact family, and
      // the read-only, compact and ordered flags.
      std::string image{2, 3, 3, 0, 0, 0x1a};
      appendLittleEndian<uint16_t>(0x93cc, image);
      appendLittleEndian(static_cast<int32_t>(hashes.size()), image);
      appendLittleEndian(std::bit_cast<uint32_t>(1.0f), image);
      for (const auto hash : hashes) {
        appendLittleEndian(hash, image);
      }
      images.emplace_back(std::move(image));
    }
    return cycle(images, numRows);
  }

 private:
  struct Offsets {
    std::vector<vector_size_t> offsets;
    std::vector<vector_size_t> nulls;
    vector_size_t numElements{0};
  };

  bool isNull() {
    return rng_() % 10 == 0;
  }

  int64_t bigint() {
    return static_cast<int64_t>(rng_() % 2'000'001) - 1'000'000;
  }

  // Offsets of 'numRows' arrays or maps of kNumElements elements, with empty
  // nulls.
  Offsets makeOffsets(vector_size_t numRows) {
    Offsets offsets;
    for (vector_size_t row = 0; row < numRows; ++row) {
      offsets.offsets.push_back(offsets.numElements);
      if (isNull()) {
        offsets.nulls.push_back(row);
      } else {
        offsets.numElements += kNumElements;
      }
    }
    return offsets;
  }

  // Values of kElementDomain for 'numElements' elements, distinct in each
  // group of kNumElements.
  std::vector<int64_t> distinctKeys(vector_size_t numElements) {
    std::vector<int64_t> domain(kElementDomain);
    std::iota(domain.begin(), domain.end(), 0);
    std::vector<int64_t> keys;
    keys.reserve(numElements);
    while (static_cast<vector_size_t>(keys.size()) < numElements) {
      std::shuffle(domain.begin(), domain.end(), rng_);
      keys.insert(keys.end(), domain.begin(), domain.begin() + kNumElements);
    }
    return keys;
  }

  // A varbinary vector of 'numRows' rows that cycle through 'images', from
  // where the previous vector stopped.
  VectorPtr cycle(
      const std::vector<std::string>& images,
      vector_size_t numRows) {
    return flat<StringView>(VARBINARY(), numRows, [&] {
      return StringView(images[nextImage_++ % images.size()]);
    });
  }

  // The portable Roaring image of 'values' in array containers, which hold
  // the values of the same high 16 bits.
  static std::string serializeRoaring32(std::vector<uint32_t> values) {
    std::sort(values.begin(), values.end());
    values.erase(std::unique(values.begin(), values.end()), values.end());
    std::vector<std::vector<uint16_t>> containers;
    std::vector<uint16_t> keys;
    for (const auto value : values) {
      const auto key = static_cast<uint16_t>(value >> 16);
      if (keys.empty() || keys.back() != key) {
        keys.push_back(key);
        containers.emplace_back();
      }
      containers.back().push_back(static_cast<uint16_t>(value));
    }
    const auto numContainers = static_cast<uint32_t>(containers.size());
    std::string bytes;
    // The cookie of a bitmap without runs, then the descriptive header and the
    // offsets of the containers.
    appendLittleEndian<uint32_t>(12'346, bytes);
    appendLittleEndian(numContainers, bytes);
    for (uint32_t i = 0; i < numContainers; ++i) {
      appendLittleEndian(keys[i], bytes);
      appendLittleEndian<uint16_t>(containers[i].size() - 1, bytes);
    }
    uint32_t offset = 8 + 8 * numContainers;
    for (const auto& container : containers) {
      appendLittleEndian(offset, bytes);
      offset += 2 * container.size();
    }
    for (const auto& container : containers) {
      for (const auto value : container) {
        appendLittleEndian(value, bytes);
      }
    }
    return bytes;
  }

  // Java's Roaring64Bitmap image of 'value': a tree of one leaf and a store of
  // one array container.
  static std::string serializeRoaring64(uint64_t value) {
    std::string bytes;
    // Not empty, 1 key, a leaf without prefix of the high 48 bits of 'value'
    // in big-endian order and of container 0.
    appendLittleEndian<uint8_t>(1, bytes);
    appendLittleEndian<uint64_t>(1, bytes);
    appendLittleEndian<uint8_t>(4, bytes);
    appendLittleEndian<uint16_t>(0, bytes);
    appendLittleEndian<uint8_t>(0, bytes);
    for (int32_t shift = 56; shift >= 16; shift -= 8) {
      appendLittleEndian(static_cast<uint8_t>(value >> shift), bytes);
    }
    appendLittleEndian<uint64_t>(0, bytes);
    // One array of capacity 1, which holds the array container of the low 16
    // bits, then 1 container of which the last is at index 0.
    appendLittleEndian<uint32_t>(1, bytes);
    appendLittleEndian<uint8_t>(0xFE, bytes);
    appendLittleEndian<uint32_t>(1, bytes);
    appendLittleEndian<uint8_t>(1, bytes);
    appendLittleEndian<uint8_t>(2, bytes);
    appendLittleEndian<uint32_t>(1, bytes);
    appendLittleEndian(static_cast<uint16_t>(value), bytes);
    appendLittleEndian<uint64_t>(1, bytes);
    appendLittleEndian<uint32_t>(0, bytes);
    appendLittleEndian<uint32_t>(0, bytes);
    return bytes;
  }

  // A compact HLL_4 sketch of lgK 12 in list mode of 7 coupons. A coupon
  // keeps a slot in its low 26 bits and a register value above them, which
  // is 1 plus a geometric count, as hashes give.
  std::string hllList() {
    constexpr int32_t kNumCoupons{7};
    // 2 preamble ints, serialization version 1, the HLL family, lgK 12, a
    // list of 2^3 slots, the compact flag, the coupon count and list mode.
    std::string bytes{2, 1, 7, 12, 3, 0x08, kNumCoupons, 0};
    for (int32_t i = 0; i < kNumCoupons; ++i) {
      const auto slot = static_cast<int32_t>(rng_() % (1 << 26));
      const auto value =
          std::min<int32_t>(1 + __builtin_ctzll(rng_() | (1ULL << 62)), 63);
      appendLittleEndian<int32_t>((value << 26) | slot, bytes);
    }
    return bytes;
  }

  memory::MemoryPool* const pool_;
  test::VectorMaker maker_;
  std::mt19937_64 rng_{42};
  // Tokens of listagg, string elements and string map keys.
  std::vector<std::string> tokens_;
  // Strings of other columns.
  std::vector<std::string> strings_;
  // Bitmap and sketch images, which the batches of a case share.
  std::vector<std::string> roaringBitmap32Images_;
  std::vector<std::string> roaringBitmap64Images_;
  std::vector<std::string> hllSketchImages_;
  std::vector<std::string> thetaSketchImages_;
  size_t nextImage_{0};
};

struct AggregatorCase {
  // Benchmark name before the number of rows per key, e.g. 'sum_bigint'.
  std::string name;
  FieldAggregation aggregation;
  TypePtr type;
  std::function<VectorPtr(InputMaker&, vector_size_t numRows)> makeInput;
};

FieldAggregation makeAggregation(std::string function) {
  FieldAggregation aggregation;
  aggregation.function = std::move(function);
  return aggregation;
}

FieldAggregation makeDistinctAggregation(std::string function) {
  auto aggregation = makeAggregation(std::move(function));
  aggregation.distinct = true;
  return aggregation;
}

FieldAggregation makeNestedAggregation(
    std::string function,
    std::vector<std::string> nestedKey) {
  auto aggregation = makeAggregation(std::move(function));
  aggregation.nestedKey = std::move(nestedKey);
  return aggregation;
}

std::vector<AggregatorCase> aggregatorCases() {
  using F = PaimonAggregateFunction;
  const auto nestedTableType =
      ARRAY(ROW({{"id", BIGINT()}, {"qty", BIGINT()}, {"name", VARCHAR()}}));
  return {
      {"primary_key_bigint",
       makeAggregation(F::kPrimaryKey),
       BIGINT(),
       &InputMaker::bigints},
      {"sum_integer",
       makeAggregation(F::kSum),
       INTEGER(),
       &InputMaker::integers},
      {"sum_bigint", makeAggregation(F::kSum), BIGINT(), &InputMaker::bigints},
      {"sum_double", makeAggregation(F::kSum), DOUBLE(), &InputMaker::doubles},
      {"sum_decimal_18_2",
       makeAggregation(F::kSum),
       DECIMAL(18, 2),
       &InputMaker::shortDecimals},
      {"sum_decimal_38_2",
       makeAggregation(F::kSum),
       DECIMAL(38, 2),
       &InputMaker::longDecimals},
      {"product_bigint",
       makeAggregation(F::kProduct),
       BIGINT(),
       &InputMaker::bigints},
      {"product_decimal_18_2",
       makeAggregation(F::kProduct),
       DECIMAL(18, 2),
       &InputMaker::shortDecimals},
      {"max_bigint", makeAggregation(F::kMax), BIGINT(), &InputMaker::bigints},
      {"min_double", makeAggregation(F::kMin), DOUBLE(), &InputMaker::doubles},
      {"max_varchar",
       makeAggregation(F::kMax),
       VARCHAR(),
       &InputMaker::strings},
      {"min_timestamp",
       makeAggregation(F::kMin),
       TIMESTAMP(),
       &InputMaker::timestamps},
      {"last_value_bigint",
       makeAggregation(F::kLastValue),
       BIGINT(),
       &InputMaker::bigints},
      {"last_value_varchar",
       makeAggregation(F::kLastValue),
       VARCHAR(),
       &InputMaker::strings},
      {"last_non_null_value_bigint",
       makeAggregation(F::kLastNonNullValue),
       BIGINT(),
       &InputMaker::bigints},
      {"last_non_null_value_varchar",
       makeAggregation(F::kLastNonNullValue),
       VARCHAR(),
       &InputMaker::strings},
      {"last_non_null_value_array",
       makeAggregation(F::kLastNonNullValue),
       ARRAY(BIGINT()),
       &InputMaker::bigintArrays},
      {"last_non_null_value_row",
       makeAggregation(F::kLastNonNullValue),
       ROW({{"id", BIGINT()}, {"name", VARCHAR()}}),
       &InputMaker::structs},
      {"first_value_bigint",
       makeAggregation(F::kFirstValue),
       BIGINT(),
       &InputMaker::bigints},
      {"first_non_null_value_varchar",
       makeAggregation(F::kFirstNonNullValue),
       VARCHAR(),
       &InputMaker::strings},
      {"bool_and",
       makeAggregation(F::kBoolAnd),
       BOOLEAN(),
       &InputMaker::booleans},
      {"bool_or",
       makeAggregation(F::kBoolOr),
       BOOLEAN(),
       &InputMaker::booleans},
      {"listagg",
       makeAggregation(F::kListAgg),
       VARCHAR(),
       &InputMaker::tokenLists},
      {"listagg_distinct",
       makeDistinctAggregation(F::kListAgg),
       VARCHAR(),
       &InputMaker::tokenLists},
      {"collect_bigint",
       makeAggregation(F::kCollect),
       ARRAY(BIGINT()),
       &InputMaker::bigintArrays},
      {"collect_distinct_bigint",
       makeDistinctAggregation(F::kCollect),
       ARRAY(BIGINT()),
       &InputMaker::bigintArrays},
      {"collect_distinct_varchar",
       makeDistinctAggregation(F::kCollect),
       ARRAY(VARCHAR()),
       &InputMaker::stringArrays},
      {"merge_map_bigint",
       makeAggregation(F::kMergeMap),
       MAP(BIGINT(), BIGINT()),
       &InputMaker::bigintMaps},
      {"merge_map_varchar",
       makeAggregation(F::kMergeMap),
       MAP(VARCHAR(), BIGINT()),
       &InputMaker::stringMaps},
      {"merge_map_with_keytime",
       makeAggregation(F::kMergeMapWithKeyTime),
       MAP(VARCHAR(), ROW({{"value", BIGINT()}, {"ts", VARCHAR()}})),
       &InputMaker::keyTimeMaps},
      {"nested_update",
       makeAggregation(F::kNestedUpdate),
       nestedTableType,
       &InputMaker::nestedTables},
      {"nested_update_key",
       makeNestedAggregation(F::kNestedUpdate, {"id"}),
       nestedTableType,
       &InputMaker::nestedTables},
      {"nested_partial_update",
       makeNestedAggregation(F::kNestedPartialUpdate, {"id"}),
       nestedTableType,
       &InputMaker::nestedTables},
      {"rbm32",
       makeAggregation(F::kRoaringBitmap32),
       VARBINARY(),
       &InputMaker::roaringBitmaps32},
      {"rbm64",
       makeAggregation(F::kRoaringBitmap64),
       VARBINARY(),
       &InputMaker::roaringBitmaps64},
      {"hll_sketch",
       makeAggregation(F::kHllSketch),
       VARBINARY(),
       &InputMaker::hllSketches},
      {"theta_sketch",
       makeAggregation(F::kThetaSketch),
       VARBINARY(),
       &InputMaker::thetaSketches},
  };
}

// Input batches of a case, of kBatchRows rows each.
using InputBatches = std::vector<VectorPtr>;

// Output vectors of merged rows, as a merge reader makes them: each merged
// value goes to the next row of a vector of kBatchRows rows, which a new vector
// replaces when full.
class MergedRows {
 public:
  MergedRows(TypePtr type, memory::MemoryPool* pool)
      : type_(std::move(type)), pool_(pool) {}

  // Writes the merged value of 'aggregator' to the next row.
  void write(const PaimonFieldAggregator& aggregator) {
    if (row_ == kBatchRows) {
      output_ = BaseVector::create(type_, kBatchRows, pool_);
      row_ = 0;
    }
    aggregator.write(row_++, *output_);
  }

 private:
  const TypePtr type_;
  memory::MemoryPool* const pool_;
  VectorPtr output_;
  vector_size_t row_{kBatchRows};
};

// Merges the keys of 'batches', each of 'rowsPerKey' consecutive rows of a
// batch. Returns the number of input rows.
uint64_t mergeKeys(
    PaimonFieldAggregator& aggregator,
    const InputBatches& batches,
    vector_size_t rowsPerKey,
    MergedRows& output) {
  uint64_t numRows{0};
  for (const auto& batch : batches) {
    const auto numKeys = batch->size() / rowsPerKey;
    for (vector_size_t key = 0; key < numKeys; ++key) {
      aggregator.reset();
      const auto firstRow = key * rowsPerKey;
      for (auto row = firstRow; row < firstRow + rowsPerKey; ++row) {
        aggregator.add(*batch, row);
      }
      output.write(aggregator);
    }
    numRows += numKeys * rowsPerKey;
  }
  return numRows;
}

// Merges keys of one row in each of 'rowsPerKey' batches: key i of each group
// of 'rowsPerKey' batches has row i of each batch of the group. Leaves out the
// batches of an incomplete last group, which inputs do not have. Returns the
// number of input rows.
uint64_t mergeKeysAcrossBatches(
    PaimonFieldAggregator& aggregator,
    const InputBatches& batches,
    vector_size_t rowsPerKey,
    MergedRows& output) {
  uint64_t numRows{0};
  for (size_t first = 0; first + rowsPerKey <= batches.size();
       first += rowsPerKey) {
    for (vector_size_t key = 0; key < kBatchRows; ++key) {
      aggregator.reset();
      for (size_t batch = first; batch < first + rowsPerKey; ++batch) {
        aggregator.add(*batches[batch], key);
      }
      output.write(aggregator);
    }
    numRows += static_cast<uint64_t>(rowsPerKey) * kBatchRows;
  }
  return numRows;
}

// Function that merges the keys of input batches with an aggregator and
// returns the number of input rows, as mergeKeys() does.
using MergeFunction = std::function<uint64_t(
    PaimonFieldAggregator&,
    const InputBatches&,
    vector_size_t rowsPerKey,
    MergedRows&)>;

// Registers benchmark 'name', which merges the keys of 'input' with 'merge'
// and makes 'input' at its first run. Reports the bytes per input row
// allocated from 'pool' and, with jemalloc, the other heap bytes.
void registerBenchmark(
    const std::string& name,
    const AggregatorCase& aggregatorCase,
    vector_size_t rowsPerKey,
    MergeFunction merge,
    std::shared_ptr<InputBatches> input,
    std::shared_ptr<InputMaker> inputMaker,
    memory::MemoryPool* pool) {
  folly::addBenchmark(
      __FILE__,
      name,
      [aggregatorCase,
       rowsPerKey,
       merge = std::move(merge),
       input = std::move(input),
       inputMaker = std::move(inputMaker),
       pool](folly::UserCounters& counters, unsigned iterations) {
        const auto aggregator = PaimonFieldAggregator::create(
            aggregatorCase.aggregation, "c0", aggregatorCase.type);
        {
          folly::BenchmarkSuspender suspender;
          while (static_cast<int64_t>(input->size()) * kBatchRows <
                     FLAGS_paimon_aggregator_rows ||
                 input->size() % kMaxRowsPerKey != 0) {
            input->push_back(aggregatorCase.makeInput(*inputMaker, kBatchRows));
          }
        }
        MergedRows output(aggregatorCase.type, pool);
        const auto poolBytes = pool->stats().cumulativeBytes;
        const auto heapBytes = threadAllocatedBytes();
        uint64_t numRows{0};
        for (unsigned i = 0; i < iterations; ++i) {
          numRows += merge(*aggregator, *input, rowsPerKey, output);
        }
        const auto newPoolBytes = pool->stats().cumulativeBytes - poolBytes;
        const auto newHeapBytes = threadAllocatedBytes() - heapBytes;
        counters["pool_B/row"] = folly::UserMetric(
            static_cast<double>(newPoolBytes) / static_cast<double>(numRows),
            folly::UserMetric::Type::METRIC);
        // jemalloc also counts the allocations of the memory pool.
        if (folly::usingJEMalloc()) {
          counters["heap_B/row"] = folly::UserMetric(
              newHeapBytes > newPoolBytes
                  ? static_cast<double>(newHeapBytes - newPoolBytes) /
                      static_cast<double>(numRows)
                  : 0.0,
              folly::UserMetric::Type::METRIC);
        }
        return static_cast<unsigned>(numRows);
      });
}

// Registers the benchmarks of each case and returns their inputs, which the
// caller must clear before 'pool' goes away.
std::vector<std::shared_ptr<InputBatches>> registerBenchmarks(
    memory::MemoryPool* pool) {
  std::vector<std::shared_ptr<InputBatches>> inputs;
  auto inputMaker = std::make_shared<InputMaker>(pool);
  for (const auto& aggregatorCase : aggregatorCases()) {
    // Made at the first run of the case, which all its benchmarks share.
    auto input = std::make_shared<InputBatches>();
    inputs.push_back(input);
    for (const vector_size_t rowsPerKey : {2, kMaxRowsPerKey}) {
      registerBenchmark(
          fmt::format("{}_{}rows", aggregatorCase.name, rowsPerKey),
          aggregatorCase,
          rowsPerKey,
          mergeKeys,
          input,
          inputMaker,
          pool);
    }
    // Copies of complex values cost more when the rows of a key come from
    // different vectors.
    if (aggregatorCase.type->isPrimitiveType()) {
      continue;
    }
    for (const vector_size_t rowsPerKey : {2, kMaxRowsPerKey}) {
      registerBenchmark(
          fmt::format("{}_{}batches", aggregatorCase.name, rowsPerKey),
          aggregatorCase,
          rowsPerKey,
          mergeKeysAcrossBatches,
          input,
          inputMaker,
          pool);
    }
  }
  return inputs;
}

} // namespace
} // namespace facebook::velox::connector::paimon

int main(int argc, char** argv) {
  folly::Init init{&argc, &argv};
  VELOX_USER_CHECK_GT(
      FLAGS_paimon_aggregator_rows,
      0,
      "--paimon_aggregator_rows must be positive");
  facebook::velox::memory::MemoryManager::initialize(
      facebook::velox::memory::MemoryManager::Options{});
  // A leaf pool of a root pool tracks its allocations.
  auto rootPool = facebook::velox::memory::memoryManager()->addRootPool(
      "paimon_aggregator_benchmark");
  auto pool = rootPool->addLeafChild("paimon_aggregator_benchmark");
  auto inputs =
      facebook::velox::connector::paimon::registerBenchmarks(pool.get());
  folly::runBenchmarks();
  for (auto& input : inputs) {
    input->clear();
  }
  return 0;
}
