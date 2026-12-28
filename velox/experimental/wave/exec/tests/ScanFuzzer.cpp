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

#include "velox/experimental/wave/exec/tests/ScanFuzzer.h"

namespace facebook::velox::wave::test {

std::string_view distributionName(Distribution distribution) {
  switch (distribution) {
    case Distribution::kRandom:
      return "random";
    case Distribution::kNarrow:
      return "narrow";
    case Distribution::kFewDistinct:
      return "fewDistinct";
    case Distribution::kRuns:
      return "runs";
    case Distribution::kMainlyConstant:
      return "mainlyConstant";
    case Distribution::kConstant:
      return "constant";
    case Distribution::kAscending:
      return "ascending";
  }
  VELOX_UNREACHABLE();
}

std::string_view nullPatternName(NullPattern pattern) {
  switch (pattern) {
    case NullPattern::kRandom:
      return "random";
    case NullPattern::kRuns:
      return "runs";
    case NullPattern::kPeriodic:
      return "periodic";
  }
  VELOX_UNREACHABLE();
}

void ScanFuzzer::runFuzz() {
  const int64_t firstSeed =
      config_.seed != 0 ? config_.seed : std::random_device()();
  for (auto i = 0; i < config_.iterations; ++i) {
    const auto seed = firstSeed + i;
    auto failure = runIteration(seed);
    if (!failure.empty()) {
      ADD_FAILURE() << failure;
      if (!config_.keepDir.empty()) {
        std::filesystem::copy_file(
            files_.back()->getPath(),
            fmt::format(
                "{}/{}_fuzzer_{}.{}",
                config_.keepDir,
                fileExtension(),
                seed,
                fileExtension()),
            std::filesystem::copy_options::overwrite_existing);
      }
    }
  }
  std::cout << fmt::format(
                   "{} fuzzer: {} iterations from seed {}, {} writer "
                   "rejects, {} plan errors, {} read errors, {} wrong "
                   "results, {} DuckDB errors, {} struct null filters, {} "
                   "run filters, {} delta filters, {} whole structs",
                   formatName(),
                   config_.iterations,
                   firstSeed,
                   numWriterRejects_,
                   numPlanErrors_,
                   numReadErrors_,
                   numMismatches_,
                   numDuckDbErrors_,
                   numStructNullFilters_,
                   numRunFilters_,
                   numDeltaFilters_,
                   numWholeStructs_)
            << std::endl;
  std::cout << fmt::format(
                   "{} fuzzer GPU: {} scans launched {} kernels, {} scans "
                   "launched none",
                   formatName(),
                   numScans_,
                   numKernelLaunches_,
                   numScansWithoutLaunches_)
            << std::endl;
  EXPECT_GT(numKernelLaunches_, 0) << "The scans did not run on the GPU";
  printFormatStats();
  for (const auto& [encoding, count] : layoutCounts_) {
    std::cout << "  layout " << encoding << " x" << count << std::endl;
  }
  for (const auto& [message, count] : failures_) {
    std::cout << "  failure x" << count << ": " << message << std::endl;
  }
  for (const auto& [message, count] : writerRejects_) {
    std::cout << "  writer reject x" << count << ": " << message << std::endl;
  }
}

void ScanFuzzer::SetUp() {
  HiveConnectorTestBase::SetUp();
  if (int device; cudaGetDevice(&device) != cudaSuccess) {
    GTEST_SKIP() << "No CUDA detected, skipping all tests";
  }
  wave::registerWave();
  wave::WaveHiveDataSource::registerConnector();
  registerFormat();
}

int128_t ScanFuzzer::longDecimal(const TypePtr& type, int64_t value) {
  const auto precision = getDecimalPrecisionScale(*type).first;
  int128_t multiplier = 1;
  for (auto i = 19; i < precision; ++i) {
    multiplier *= 10;
  }
  return static_cast<int128_t>(value) * multiplier +
      ((value % multiplier) + multiplier) % multiplier;
}

std::string ScanFuzzer::integerLiteral(const TypePtr& type, int64_t value) {
  if (type->isTimestamp()) {
    return fmt::format("epoch_ms({})", value);
  }
  if (type->isDecimal()) {
    const auto [precision, scale] = getDecimalPrecisionScale(*type);
    return fmt::format(
        "CAST('{}' AS DECIMAL({}, {}))",
        DecimalUtil::toString(
            type->isHugeint() ? longDecimal(type, value) : value, type),
        precision,
        scale);
  }
  return fmt::format("{}", value);
}

std::pair<int64_t, int64_t> ScanFuzzer::integerRange(const TypePtr& type) {
  if (type->isShortDecimal()) {
    const auto precision = getDecimalPrecisionScale(*type).first;
    int64_t max = 1;
    for (auto i = 0; i < precision; ++i) {
      max *= 10;
    }
    return {-(max - 1), max - 1};
  }
  if (type->isTimestamp()) {
    // About 285 years around 1970, which nanoseconds since the epoch in
    // 64 bits can hold.
    return {-9'000'000'000'000, 9'000'000'000'000};
  }
  switch (type->kind()) { // NOLINT(clang-diagnostic-switch-enum)
    case TypeKind::BOOLEAN:
      return {0, 1};
    case TypeKind::TINYINT:
      return {INT8_MIN, INT8_MAX};
    case TypeKind::SMALLINT:
      return {INT16_MIN, INT16_MAX};
    case TypeKind::INTEGER:
      return {INT32_MIN, INT32_MAX};
    default:
      return {INT64_MIN, INT64_MAX};
  }
}

int64_t ScanFuzzer::randomInteger(
    const ColumnSpec& column,
    int64_t row,
    int64_t& state) {
  auto [min, max] = integerRange(column.type);
  switch (column.distribution) {
    case Distribution::kRandom:
      return coin(0.02) ? (coin(0.5) ? min : max) : randomInt(min, max);
    case Distribution::kNarrow: {
      const int64_t typeBits = isInteger(column.type)
          ? static_cast<int64_t>(column.type->cppSizeInBytes() * 8)
          : 64;
      const auto width = std::min<int64_t>(state & 63, typeBits - 2);
      return (state >> 6) + randomInt(0, (1LL << width) - 1);
    }
    case Distribution::kFewDistinct:
    case Distribution::kRuns:
    case Distribution::kMainlyConstant:
    case Distribution::kConstant:
      return 0;
    case Distribution::kAscending:
      return min / 2 + row * 3;
  }
  VELOX_UNREACHABLE();
}

void ScanFuzzer::makeNulls(ColumnSpec& column, int32_t numRows) {
  column.nulls.assign(numRows, false);
  if (column.nullRatio == 0) {
    return;
  }
  switch (column.nullPattern) {
    case NullPattern::kRandom:
      for (auto row = 0; row < numRows; ++row) {
        column.nulls[row] = coin(column.nullRatio);
      }
      break;
    case NullPattern::kRuns:
      for (int32_t row = 0; row < numRows;) {
        const bool isNull = coin(column.nullRatio);
        const auto end = std::min<int32_t>(
            numRows, row + static_cast<int32_t>(randomInt(1, 300)));
        for (; row < end; ++row) {
          column.nulls[row] = isNull;
        }
      }
      break;
    case NullPattern::kPeriodic: {
      // Every 'period'th row is null, or every 'period'th row is not null.
      const auto period = randomInt(2, 9);
      const bool sparse = column.nullRatio < 0.5;
      for (auto row = 0; row < numRows; ++row) {
        column.nulls[row] = (row % period == 0) == sparse;
      }
      break;
    }
  }
}

void ScanFuzzer::makeValues(ColumnSpec& column, int32_t numRows) {
  makeNulls(column, numRows);
  // A pool of values for the distributions that repeat values.
  std::vector<int64_t> pool;
  auto [min, max] = integerRange(column.type);
  const auto poolSize = column.distribution == Distribution::kFewDistinct
      ? randomInt(1, 50)
      : 1'000;
  pool.reserve(poolSize);
  for (auto i = 0; i < poolSize; ++i) {
    pool.push_back(coin(0.5) ? randomInt(min, max) : randomInt(-100, 100));
  }
  int64_t narrowState = randomInt(0, 40) | (randomInt(-1'000, 1'000) << 6);
  if (column.type->isTinyint() || column.type->isSmallint()) {
    narrowState = randomInt(0, 6);
  }
  const int64_t constant = pool[0];
  int64_t runValue = pick(pool);
  int64_t runLeft = 0;
  std::vector<int64_t> integers(numRows);
  for (auto row = 0; row < numRows; ++row) {
    switch (column.distribution) {
      case Distribution::kFewDistinct:
        integers[row] = pick(pool);
        break;
      case Distribution::kRuns:
        if (runLeft-- <= 0) {
          runValue = pick(pool);
          runLeft = randomInt(1, 300);
        }
        integers[row] = runValue;
        break;
      case Distribution::kMainlyConstant:
        integers[row] = coin(0.95) ? constant : pick(pool);
        break;
      case Distribution::kConstant:
        integers[row] = constant;
        break;
      case Distribution::kRandom:
      case Distribution::kNarrow:
      case Distribution::kAscending:
        integers[row] = randomInteger(column, row, narrowState);
    }
    integers[row] = std::clamp(integers[row], min, max);
  }
  if (isIntegerBased(column.type) || column.type->isBoolean()) {
    column.integers = std::move(integers);
  } else if (column.type->isVarchar()) {
    // Gives each distinct integer one string, so that the strings repeat
    // like the integers.
    std::map<int64_t, std::string> strings;
    for (auto value : integers) {
      auto it = strings.find(value);
      if (it == strings.end()) {
        std::string string = fmt::format("s{}", value);
        const auto length = randomInt(0, 30);
        for (auto i = 0; i < length; ++i) {
          string.push_back(static_cast<char>('a' + randomInt(0, 25)));
        }
        // Some values are the empty string.
        if (randomInt(0, 19) == 0) {
          string.clear();
        }
        it = strings.emplace(value, std::move(string)).first;
      }
      column.strings.push_back(it->second);
    }
  } else {
    for (auto value : integers) {
      column.doubles.push_back(
          column.distribution == Distribution::kRandom
              ? static_cast<double>(value) / 1e9
              : static_cast<double>(value) / 4);
    }
    if (column.type->isReal()) {
      for (auto& value : column.doubles) {
        value = static_cast<float>(value);
      }
    }
    // NaN is greater than all other values in filters.
    if (coin(0.2)) {
      for (auto& value : column.doubles) {
        if (coin(0.05)) {
          value = std::numeric_limits<double>::quiet_NaN();
        }
      }
    }
  }
}

std::vector<TypePtr> ScanFuzzer::scalarTypes(int32_t numRepeated) const {
  std::vector<TypePtr> types = {
      BOOLEAN(),
      TINYINT(),
      SMALLINT(),
      INTEGER(),
      BIGINT(),
      REAL(),
      DOUBLE(),
  };
  if (config_.strings) {
    types.push_back(VARCHAR());
  }
  for (auto& type : extraScalarTypes(numRepeated)) {
    types.push_back(std::move(type));
  }
  return types;
}

TypePtr ScanFuzzer::randomNestedType(
    int32_t depth,
    bool allowMap,
    int32_t numRepeated) {
  const auto choice = randomInt(0, 9);
  if (depth >= 3 || choice < 6 || (choice == 9 && !allowMap) ||
      (depth >= 2 && (choice >= 8 || numRepeated > 0))) {
    return pick(scalarTypes(numRepeated));
  }
  if (choice < 8) {
    return randomRowType(depth + 1, allowMap, numRepeated);
  }
  if (choice < 9) {
    return ARRAY(
        randomNestedType(depth + 1, /*allowMap=*/false, numRepeated + 1));
  }
  return MAP(INTEGER(), pick(scalarTypes(numRepeated + 1)));
}

TypePtr
ScanFuzzer::randomRowType(int32_t depth, bool allowMap, int32_t numRepeated) {
  std::vector<std::string> names;
  std::vector<TypePtr> types;
  const auto numFields = randomInt(1, 4);
  for (auto i = 0; i < numFields; ++i) {
    names.push_back(fmt::format("f{}", i));
    types.push_back(randomNestedType(depth, allowMap, numRepeated));
  }
  return ROW(std::move(names), std::move(types));
}

TypePtr ScanFuzzer::randomColumnType(bool& isFlatMap) {
  isFlatMap = false;
  if (!config_.nested || coin(0.7)) {
    return pick(scalarTypes(0));
  }
  switch (randomInt(0, 3)) {
    case 0:
      return randomRowType(1, /*allowMap=*/true, 0);
    case 1:
      return ARRAY(randomNestedType(1, /*allowMap=*/false, 1));
    case 2:
      // The DuckDB test runner supports only maps of scalars.
      return MAP(
          coin(0.5) ? TypePtr(INTEGER()) : TypePtr(VARCHAR()),
          pick(scalarTypes(1)));
    default:
      isFlatMap = supportsFlatMaps();
      return MAP(INTEGER(), pick(scalarTypes(1)));
  }
}

void ScanFuzzer::makeColumn(ColumnSpec& column, int32_t numRows) {
  column.nullRatio =
      coin(0.5) ? 0 : pick(std::vector<double>{0.01, 0.1, 0.5, 0.99, 1});
  column.nullPattern = pick(kNullPatterns);
  if (column.type->isPrimitiveType()) {
    column.distribution = pick(kDistributions);
    column.layout = randomLayout(column.type, column.distribution);
    makeValues(column, numRows);
    return;
  }
  makeNulls(column, numRows);
  if (column.type->isRow()) {
    const auto& row = column.type->asRow();
    for (auto i = 0; i < row.size(); ++i) {
      auto& child = column.children.emplace_back();
      child.name = fmt::format("{}.{}", column.name, row.nameOf(i));
      child.type = row.childAt(i);
      makeColumn(child, numRows);
    }
    return;
  }
  const auto maxSize = randomInt(0, column.type->isArray() ? 5 : 8);
  if (column.type->isMap()) {
    // Keys of a map are distinct in a row.
    std::set<int32_t> keys;
    const auto numKeys = randomInt(1, 8);
    while (keys.size() < numKeys) {
      keys.insert(static_cast<int32_t>(randomInt(0, 100)));
    }
    column.keyPool.assign(keys.begin(), keys.end());
  }
  column.offsets.push_back(0);
  for (auto row = 0; row < numRows; ++row) {
    auto size =
        static_cast<int32_t>(column.nulls[row] ? 0 : randomInt(0, maxSize));
    if (column.type->isMap()) {
      size = std::min(size, static_cast<int32_t>(column.keyPool.size()));
    }
    column.offsets.push_back(column.offsets.back() + size);
  }
  const int32_t numElements = column.offsets.back();
  if (column.type->isArray()) {
    auto& elements = column.children.emplace_back();
    elements.name = column.name + "[]";
    elements.type = column.type->childAt(0);
    makeColumn(elements, numElements);
    return;
  }
  auto& keys = column.children.emplace_back();
  keys.name = column.name + "[key]";
  keys.type = column.type->childAt(0);
  keys.distribution = Distribution::kRandom;
  keys.layout = randomLayout(keys.type, keys.distribution);
  keys.nulls.resize(numElements, false);
  std::vector<int32_t> shuffled = column.keyPool;
  for (auto row = 0; row < numRows; ++row) {
    std::shuffle(shuffled.begin(), shuffled.end(), rng_);
    for (auto i = column.offsets[row]; i < column.offsets[row + 1]; ++i) {
      const auto key = shuffled[i - column.offsets[row]];
      if (keys.type->isVarchar()) {
        keys.strings.push_back(fmt::format("k{}", key));
      } else {
        keys.integers.push_back(key);
      }
    }
  }
  auto& values = column.children.emplace_back();
  values.name = column.name + "[value]";
  values.type = column.type->childAt(1);
  makeColumn(values, numElements);
}

void ScanFuzzer::addFilterTargets(
    const ColumnSpec& column,
    std::vector<const ColumnSpec*>& targets) {
  if (column.type->isPrimitiveType()) {
    targets.push_back(&column);
  } else if (column.type->isRow()) {
    targets.push_back(&column);
    for (const auto& child : column.children) {
      addFilterTargets(child, targets);
    }
  }
}

FileSpec ScanFuzzer::randomFile() {
  FileSpec file;
  const auto numChunks = randomInt(1, 8);
  for (auto i = 0; i < numChunks; ++i) {
    file.chunkSizes.push_back(
        static_cast<int32_t>(
            coin(0.2) ? randomInt(1, 50) : randomInt(100, 6'000)));
  }
  const int32_t numRows =
      std::accumulate(file.chunkSizes.begin(), file.chunkSizes.end(), 0);
  randomizeFormat(file);
  file.rowsPerTb = 1'024 * (1 << randomInt(0, 2));
  file.batchRows = file.rowsPerTb * static_cast<int32_t>(randomInt(1, 10));

  const auto numColumns = randomInt(1, 8);
  for (auto i = 0; i < numColumns; ++i) {
    auto& column = file.columns.emplace_back();
    column.name = fmt::format("c{}", i);
    column.type = randomColumnType(column.isFlatMap);
    makeColumn(column, numRows);
    if (column.isFlatMap) {
      // Reads some keys of the map, sometimes one that is not in the file.
      for (auto key : column.keyPool) {
        if (coin(0.6)) {
          column.selectedKeys.push_back(key);
        }
      }
      if (column.selectedKeys.empty() || coin(0.1)) {
        column.selectedKeys.push_back(1'000);
      }
      std::shuffle(
          column.selectedKeys.begin(), column.selectedKeys.end(), rng_);
    }
  }

  for (const auto& column : file.columns) {
    if (file.projection.empty() || coin(0.7)) {
      file.projection.push_back(column.name);
    }
  }
  std::vector<const ColumnSpec*> targets;
  for (const auto& column : file.columns) {
    addFilterTargets(column, targets);
  }
  std::vector<const ColumnSpec*> structs;
  std::copy_if(
      targets.begin(),
      targets.end(),
      std::back_inserter(structs),
      [](const auto* target) { return target->type->isRow(); });
  const auto numFilters = targets.empty() ? 0 : randomInt(0, 3);
  // The structs that have an IS NULL or IS NOT NULL filter.
  std::set<std::string> nullFilteredStructs;
  for (auto i = 0; i < numFilters; ++i) {
    // Structs are a small part of the targets. They get a third of the
    // filters when there are any.
    const auto& column =
        !structs.empty() && coin(0.33) ? *pick(structs) : *pick(targets);
    if (std::any_of(
            file.scanFilters.begin(),
            file.scanFilters.end(),
            [&](const auto& filter) { return filter.first == column.name; })) {
      continue;
    }
    if (column.type->isRow()) {
      const bool isNull = coin(0.5);
      file.scanFilters.emplace_back(
          column.name,
          isNull ? common::FilterPtr(std::make_shared<common::IsNull>())
                 : common::FilterPtr(std::make_shared<common::IsNotNull>()));
      file.filters.push_back(
          fmt::format("{} is {}null", column.name, isNull ? "" : "not "));
      ++file.numStructNullFilters;
      nullFilteredStructs.insert(column.name);
      continue;
    }
    auto [filter, sql] = randomFilter(column);
    if (filter == nullptr) {
      continue;
    }
    if (column.layout) {
      file.numRunFilters += column.layout->hasRuns();
      file.numDeltaFilters += column.layout->hasDeltas();
    }
    file.scanFilters.emplace_back(column.name, std::move(filter));
    file.filters.push_back(std::move(sql));
  }
  for (const auto& column : file.columns) {
    if (std::find(
            file.projection.begin(), file.projection.end(), column.name) !=
        file.projection.end()) {
      pickWholeStructs(column, nullFilteredStructs, file.wholeStructs);
    }
  }
  randomizeColumnFormats(file);
  file.useCache = coin(0.5);
  file.maxCoalesceDistance = pick<int32_t>({0, 100, 5'000, 512 << 10});
  file.loadQuantum = pick<int32_t>({1'000, 50'000, 8 << 20});
  return file;
}

bool ScanFuzzer::hasStructNullFilter(
    const ColumnSpec& column,
    const std::set<std::string>& nullFilteredStructs) {
  if (nullFilteredStructs.count(column.name) != 0) {
    return true;
  }
  if (!column.type->isRow()) {
    return false;
  }
  return std::any_of(
      column.children.begin(), column.children.end(), [&](const auto& child) {
        return hasStructNullFilter(child, nullFilteredStructs);
      });
}

bool ScanFuzzer::containsMap(const TypePtr& type) {
  if (type->isMap()) {
    return true;
  }
  for (auto i = 0; i < type->size(); ++i) {
    if (containsMap(type->childAt(i))) {
      return true;
    }
  }
  return false;
}

void ScanFuzzer::pickWholeStructs(
    const ColumnSpec& column,
    const std::set<std::string>& nullFilteredStructs,
    std::set<std::string>& wholeStructs) {
  if (column.isFlatMap) {
    if (coin(0.4)) {
      wholeStructs.insert(column.name);
    }
    return;
  }
  if (!column.type->isRow()) {
    return;
  }
  if (!hasStructNullFilter(column, nullFilteredStructs) &&
      !containsMap(column.type) && coin(0.4)) {
    wholeStructs.insert(column.name);
    return;
  }
  for (const auto& child : column.children) {
    pickWholeStructs(child, nullFilteredStructs, wholeStructs);
  }
}

std::string ScanFuzzer::literal(const ColumnSpec& column, int32_t row) {
  if (column.type->isBoolean()) {
    return column.integers[row] != 0 ? "true" : "false";
  }
  if (isIntegerBased(column.type)) {
    return integerLiteral(column.type, column.integers[row]);
  }
  if (column.type->isVarchar()) {
    return fmt::format("'{}'", column.strings[row]);
  }
  if (column.type->isReal()) {
    return fmt::format("CAST({} AS REAL)", column.doubles[row]);
  }
  return fmt::format("{}", column.doubles[row]);
}

common::FilterPtr ScanFuzzer::makeRange(
    const ColumnSpec& column,
    int32_t lower,
    bool lowerExclusive,
    int32_t upper,
    bool upperExclusive,
    bool nullAllowed) {
  if (isInteger(column.type)) {
    int64_t low = lower < 0 ? INT64_MIN : column.integers[lower];
    int64_t high = upper < 0 ? INT64_MAX : column.integers[upper];
    if (lowerExclusive) {
      if (low == INT64_MAX) {
        return nullptr;
      }
      ++low;
    }
    if (upperExclusive) {
      if (high == INT64_MIN) {
        return nullptr;
      }
      --high;
    }
    return std::make_shared<common::BigintRange>(low, high, nullAllowed);
  }
  if (column.type->isHugeint() || column.type->isTimestamp()) {
    // The bounds of an unbounded side are the limits of the values.
    const auto [min, max] = integerRange(column.type);
    if ((lowerExclusive && column.integers[lower] == max) ||
        (upperExclusive && column.integers[upper] == min)) {
      return nullptr;
    }
    const int64_t low = lower < 0 ? min
        : lowerExclusive          ? column.integers[lower] + 1
                                  : column.integers[lower];
    const int64_t high = upper < 0 ? max
        : upperExclusive           ? column.integers[upper] - 1
                                   : column.integers[upper];
    if (column.type->isTimestamp()) {
      return std::make_shared<common::TimestampRange>(
          Timestamp::fromMillis(low), Timestamp::fromMillis(high), nullAllowed);
    }
    return std::make_shared<common::HugeintRange>(
        longDecimal(column.type, low),
        longDecimal(column.type, high),
        nullAllowed);
  }
  if (column.type->isVarchar()) {
    return std::make_shared<common::BytesRange>(
        lower < 0 ? std::string() : std::string(column.strings[lower]),
        lower < 0,
        lowerExclusive,
        upper < 0 ? std::string() : std::string(column.strings[upper]),
        upper < 0,
        upperExclusive,
        nullAllowed);
  }
  const double low = lower < 0 ? 0 : column.doubles[lower];
  const double high = upper < 0 ? 0 : column.doubles[upper];
  if (column.type->isReal()) {
    return std::make_shared<common::FloatRange>(
        static_cast<float>(low),
        lower < 0,
        lowerExclusive,
        static_cast<float>(high),
        upper < 0,
        upperExclusive,
        nullAllowed);
  }
  return std::make_shared<common::DoubleRange>(
      low,
      lower < 0,
      lowerExclusive,
      high,
      upper < 0,
      upperExclusive,
      nullAllowed);
}

bool ScanFuzzer::lessOrEqual(
    const ColumnSpec& column,
    int32_t left,
    int32_t right) {
  if (isIntegerBased(column.type)) {
    return column.integers[left] <= column.integers[right];
  }
  if (column.type->isVarchar()) {
    return column.strings[left] <= column.strings[right];
  }
  return column.doubles[left] <= column.doubles[right];
}

common::FilterPtr ScanFuzzer::makeIn(
    const ColumnSpec& column,
    const std::vector<int32_t>& rows,
    bool negated,
    bool nullAllowed) {
  if (column.type->isVarchar()) {
    std::vector<std::string> strings;
    strings.reserve(rows.size());
    for (auto row : rows) {
      strings.push_back(column.strings[row]);
    }
    if (negated) {
      return std::make_shared<common::NegatedBytesValues>(strings, nullAllowed);
    }
    return std::make_shared<common::BytesValues>(strings, nullAllowed);
  }
  std::vector<int64_t> integers;
  integers.reserve(rows.size());
  for (auto row : rows) {
    integers.push_back(column.integers[row]);
  }
  std::sort(integers.begin(), integers.end());
  integers.erase(std::unique(integers.begin(), integers.end()), integers.end());
  // Makes a bitmask for a small range and a hash table otherwise. One value
  // or a run of consecutive values is a range.
  return negated ? common::createNegatedBigintValues(integers, nullAllowed)
                 : common::createBigintValues(integers, nullAllowed);
}

std::pair<common::FilterPtr, std::string> ScanFuzzer::orSkip(
    common::FilterPtr filter,
    std::string sql) {
  if (filter == nullptr) {
    return {nullptr, ""};
  }
  return {std::move(filter), std::move(sql)};
}

std::pair<common::FilterPtr, std::string> ScanFuzzer::randomFilter(
    const ColumnSpec& column) {
  const auto numRows = static_cast<int32_t>(column.nulls.size());
  const auto& name = column.name;
  const auto choice = randomInt(0, 9);
  if (choice == 0) {
    return {
        std::make_shared<common::IsNull>(), fmt::format("{} is null", name)};
  }
  if (choice == 1) {
    return {
        std::make_shared<common::IsNotNull>(),
        fmt::format("{} is not null", name)};
  }
  const bool nullAllowed = coin(0.2);
  auto withNulls = [&](std::string sql) {
    return nullAllowed ? fmt::format("({} OR {} is null)", sql, name) : sql;
  };
  const auto row = static_cast<int32_t>(randomInt(0, numRows - 1));
  const auto value = literal(column, row);
  if (column.type->isBoolean()) {
    return {
        std::make_shared<common::BoolValue>(
            column.integers[row] != 0, nullAllowed),
        withNulls(fmt::format("{} = {}", name, value))};
  }
  // A bound of a filter is not NaN. The filter is skipped. Rows for other
  // bounds below are checked the same way.
  if (isNan(column, row)) {
    return {nullptr, ""};
  }
  switch (choice) {
    case 2:
      return orSkip(
          makeRange(column, -1, false, row, true, nullAllowed),
          withNulls(fmt::format("{} < {}", name, value)));
    case 3:
      return {
          makeRange(column, row, false, -1, false, nullAllowed),
          withNulls(fmt::format("{} >= {}", name, value))};
    case 4:
      return {
          makeRange(column, row, false, row, false, nullAllowed),
          withNulls(fmt::format("{} = {}", name, value))};
    case 5:
    case 6: {
      if (!isInteger(column.type) && !column.type->isVarchar()) {
        return orSkip(
            makeRange(column, row, true, -1, false, nullAllowed),
            withNulls(fmt::format("{} > {}", name, value)));
      }
      const bool negated = choice == 6;
      // Lists of different sizes from values of different spread get a
      // bitmap or a hash table.
      std::vector<int32_t> rows = {row};
      const auto numValues = randomInt(1, 20);
      for (auto i = 0; i < numValues; ++i) {
        rows.push_back(static_cast<int32_t>(randomInt(0, numRows - 1)));
      }
      std::vector<std::string> literals;
      literals.reserve(rows.size());
      for (auto valueRow : rows) {
        literals.push_back(literal(column, valueRow));
      }
      return {
          makeIn(column, rows, negated, nullAllowed),
          withNulls(
              fmt::format(
                  "{} {} ({})",
                  name,
                  negated ? "not in" : "in",
                  fmt::join(literals, ", ")))};
    }
    case 7: {
      if (column.type->isVarchar()) {
        int32_t low = row;
        auto high = static_cast<int32_t>(randomInt(0, numRows - 1));
        if (!lessOrEqual(column, low, high)) {
          std::swap(low, high);
        }
        return {
            std::make_shared<common::NegatedBytesRange>(
                column.strings[low],
                false,
                false,
                column.strings[high],
                false,
                false,
                nullAllowed),
            withNulls(
                fmt::format(
                    "not ({} between {} and {})",
                    name,
                    literal(column, low),
                    literal(column, high)))};
      }
      if (!isInteger(column.type)) {
        return {
            makeRange(column, row, false, row, false, nullAllowed),
            withNulls(fmt::format("{} = {}", name, value))};
      }
      int64_t low = column.integers[row];
      int64_t high = column.integers[randomInt(0, numRows - 1)];
      if (low > high) {
        std::swap(low, high);
      }
      return {
          std::make_shared<common::NegatedBigintRange>(low, high, nullAllowed),
          withNulls(
              fmt::format(
                  "not ({} between {} and {})",
                  name,
                  integerLiteral(column.type, low),
                  integerLiteral(column.type, high)))};
    }
    default: {
      int32_t low = row;
      auto high = static_cast<int32_t>(randomInt(0, numRows - 1));
      if (isNan(column, high)) {
        return {nullptr, ""};
      }
      if (!lessOrEqual(column, low, high)) {
        std::swap(low, high);
      }
      return {
          makeRange(column, low, false, high, false, nullAllowed),
          withNulls(
              fmt::format(
                  "{} between {} and {}",
                  name,
                  literal(column, low),
                  literal(column, high)))};
    }
  }
}

VectorPtr ScanFuzzer::makeScalarVector(
    const ColumnSpec& column,
    int32_t first,
    int32_t size) {
  switch (column.type->kind()) { // NOLINT(clang-diagnostic-switch-enum)
    case TypeKind::BOOLEAN:
      return makeChunkColumn<bool>(column, first, size);
    case TypeKind::TINYINT:
      return makeChunkColumn<int8_t>(column, first, size);
    case TypeKind::SMALLINT:
      return makeChunkColumn<int16_t>(column, first, size);
    case TypeKind::INTEGER:
      return makeChunkColumn<int32_t>(column, first, size);
    case TypeKind::BIGINT:
      return makeChunkColumn<int64_t>(column, first, size);
    case TypeKind::HUGEINT:
      return makeChunkColumn<int128_t>(column, first, size);
    case TypeKind::TIMESTAMP:
      return makeChunkColumn<Timestamp>(column, first, size);
    case TypeKind::REAL:
      return makeChunkColumn<float>(column, first, size);
    case TypeKind::DOUBLE:
      return makeChunkColumn<double>(column, first, size);
    case TypeKind::VARCHAR:
      return makeChunkColumn<StringView>(column, first, size);
    default:
      VELOX_UNREACHABLE();
  }
}

VectorPtr ScanFuzzer::makeVector(
    const ColumnSpec& column,
    int32_t first,
    int32_t size,
    bool forDuckDb) {
  if (column.type->isPrimitiveType()) {
    return makeScalarVector(column, first, size);
  }
  auto isNullAt = [&](vector_size_t row) { return column.nulls[first + row]; };
  if (column.type->isRow()) {
    std::vector<VectorPtr> fields;
    fields.reserve(column.children.size());
    for (const auto& child : column.children) {
      fields.push_back(makeVector(child, first, size, forDuckDb));
    }
    return makeRowVector(column.type->asRow().names(), fields, isNullAt);
  }
  if (size == 0) {
    // VectorMaker cannot make an empty array or map.
    return BaseVector::create(column.type, 0, pool_.get());
  }
  const int32_t firstElement = column.offsets[first];
  const int32_t numElements = column.offsets[first + size] - firstElement;
  std::vector<vector_size_t> offsets;
  std::vector<vector_size_t> nulls;
  for (auto row = 0; row < size; ++row) {
    offsets.push_back(column.offsets[first + row] - firstElement);
    if (column.nulls[first + row]) {
      nulls.push_back(row);
    }
  }
  if (column.type->isArray()) {
    return makeArrayVector(
        offsets,
        makeVector(column.children[0], firstElement, numElements, forDuckDb),
        nulls);
  }
  auto values =
      makeVector(column.children[1], firstElement, numElements, forDuckDb);
  if (!forDuckDb || !column.isFlatMap) {
    return makeMapVector(
        offsets,
        makeVector(column.children[0], firstElement, numElements, forDuckDb),
        values,
        nulls);
  }
  const auto& keys = column.children[0].integers;
  std::vector<std::string> names;
  std::vector<VectorPtr> fields;
  for (auto key : column.keyPool) {
    // DuckDB does not quote the field names of its table.
    names.push_back(fmt::format("k{}", key));
    auto field = BaseVector::create(values->type(), size, pool_.get());
    for (auto row = 0; row < size; ++row) {
      field->setNull(row, true);
      for (auto i = column.offsets[first + row];
           i < column.offsets[first + row + 1];
           ++i) {
        if (keys[i] == key) {
          field->copy(values.get(), row, i - firstElement, 1);
        }
      }
    }
    fields.push_back(std::move(field));
  }
  return makeRowVector(names, fields, isNullAt);
}

std::vector<RowVectorPtr> ScanFuzzer::makeChunks(
    const FileSpec& file,
    bool forDuckDb) {
  std::vector<std::string> names;
  names.reserve(file.columns.size());
  for (const auto& column : file.columns) {
    names.push_back(column.name);
  }
  std::vector<RowVectorPtr> chunks;
  int32_t first = 0;
  for (auto size : file.chunkSizes) {
    std::vector<VectorPtr> children;
    children.reserve(file.columns.size());
    for (const auto& column : file.columns) {
      children.push_back(makeVector(column, first, size, forDuckDb));
    }
    chunks.push_back(makeRowVector(names, children));
    first += size;
  }
  return chunks;
}

TypePtr ScanFuzzer::scanType(const ColumnSpec& column) {
  if (!column.isFlatMap) {
    return column.type;
  }
  std::vector<std::string> names;
  names.reserve(column.selectedKeys.size());
  for (auto key : column.selectedKeys) {
    names.push_back(std::to_string(key));
  }
  return ROW(std::move(names), column.type->childAt(1));
}

void ScanFuzzer::addProjections(
    const ColumnSpec& column,
    const std::string& expr,
    const std::string& sql,
    const std::set<std::string>& wholeStructs,
    std::vector<Projection>& projections) {
  const std::string parent = expr.find('.') == std::string::npos
      ? std::string(expr)
      : fmt::format("({})", expr);
  if (wholeStructs.count(column.name) != 0) {
    if (!column.isFlatMap) {
      projections.push_back({expr, sql, column.type});
      return;
    }
    const auto& valueType = column.type->childAt(1);
    std::vector<std::string> fields;
    for (auto key : column.selectedKeys) {
      const bool inFile =
          std::find(column.keyPool.begin(), column.keyPool.end(), key) !=
          column.keyPool.end();
      fields.push_back(
          fmt::format(
              "\"{}\" := {}",
              key,
              inFile ? fmt::format("{}.k{}", sql, key)
                     : fmt::format("CAST(NULL AS {})", valueType->toString())));
    }
    projections.push_back(
        {expr,
         fmt::format(
             "CASE WHEN {} IS NULL THEN NULL ELSE struct_pack({}) END",
             sql,
             fmt::join(fields, ", ")),
         scanType(column)});
    return;
  }
  if (column.isFlatMap) {
    const auto& valueType = column.type->childAt(1);
    for (auto key : column.selectedKeys) {
      const bool inFile =
          std::find(column.keyPool.begin(), column.keyPool.end(), key) !=
          column.keyPool.end();
      projections.push_back(
          {fmt::format("{}.\"{}\"", parent, key),
           inFile ? fmt::format("{}.k{}", sql, key)
                  : fmt::format("CAST(NULL AS {})", valueType->toString()),
           valueType});
    }
  } else if (column.type->isRow()) {
    const auto& row = column.type->asRow();
    for (auto i = 0; i < row.size(); ++i) {
      addProjections(
          column.children[i],
          fmt::format("{}.{}", parent, row.nameOf(i)),
          fmt::format("{}.{}", sql, row.nameOf(i)),
          wholeStructs,
          projections);
    }
  } else {
    projections.push_back({expr, sql, column.type});
  }
}

void ScanFuzzer::describeColumn(
    const ColumnSpec& column,
    int32_t indent,
    std::string& out) {
  if (column.type->isPrimitiveType()) {
    out += fmt::format(
        "{:{}}{} {} {} nulls {} {} layout {}\n",
        "",
        indent,
        column.name,
        column.type->toString(),
        distributionName(column.distribution),
        column.nullRatio,
        nullPatternName(column.nullPattern),
        layoutName(column.layout));
    return;
  }
  out += fmt::format(
      "{:{}}{} {} nulls {} {}{}\n",
      "",
      indent,
      column.name,
      column.type->toString(),
      column.nullRatio,
      nullPatternName(column.nullPattern),
      column.isFlatMap ? fmt::format(
                             " flat map, keys {}, reads keys {}",
                             fmt::join(column.keyPool, " "),
                             fmt::join(column.selectedKeys, " "))
                       : "");
  for (const auto& child : column.children) {
    describeColumn(child, indent + 2, out);
  }
}

std::string ScanFuzzer::describe(const FileSpec& file) const {
  std::string out = fmt::format(
      "  chunks {}, {}, batch rows {}, rows per TB {}\n",
      fmt::join(file.chunkSizes, " "),
      describeFormat(file),
      file.batchRows,
      file.rowsPerTb);
  if (!file.useCache) {
    out += fmt::format(
        "  no cache, coalesce distance {}, load quantum {}\n",
        file.maxCoalesceDistance,
        file.loadQuantum);
  }
  for (const auto& column : file.columns) {
    describeColumn(column, 2, out);
  }
  out += fmt::format(
      "  SELECT {} FROM tmp{}{}\n",
      fmt::join(file.projection, ", "),
      file.filters.empty() ? "" : " WHERE ",
      fmt::join(file.filters, " AND "));
  if (!file.wholeStructs.empty()) {
    out += fmt::format(
        "  whole structs: {}\n", fmt::join(file.wholeStructs, ", "));
  }
  return out;
}

std::string ScanFuzzer::differences(
    const MaterializedRowMultiset& expected,
    const RowVectorPtr& actual,
    const RowTypePtr& type) {
  MaterializedRowMultiset actualRows;
  for (auto row = 0; row < actual->size(); ++row) {
    MaterializedRow values;
    for (auto column = 0; column < actual->childrenSize(); ++column) {
      values.push_back(actual->childAt(column)->variantAt(row));
    }
    actualRows.insert(std::move(values));
  }
  std::vector<MaterializedRow> missing;
  std::set_difference(
      expected.begin(),
      expected.end(),
      actualRows.begin(),
      actualRows.end(),
      std::back_inserter(missing));
  std::vector<MaterializedRow> extra;
  std::set_difference(
      actualRows.begin(),
      actualRows.end(),
      expected.begin(),
      expected.end(),
      std::back_inserter(extra));
  auto print = [&](const MaterializedRow& row) {
    std::vector<std::string> values;
    values.reserve(row.size());
    for (auto i = 0; i < row.size(); ++i) {
      values.push_back(row[i].toJson(type->childAt(i)));
    }
    return fmt::format("({})", fmt::join(values, ", "));
  };
  std::string out = fmt::format(
      "  expected {} rows, got {}: {} missing, {} extra\n",
      expected.size(),
      actual->size(),
      missing.size(),
      extra.size());
  for (auto i = 0; i < std::min<size_t>(5, missing.size()); ++i) {
    out += "    missing " + print(missing[i]) + "\n";
  }
  for (auto i = 0; i < std::min<size_t>(5, extra.size()); ++i) {
    out += "    extra " + print(extra[i]) + "\n";
  }
  return out;
}

std::string ScanFuzzer::failure(
    int64_t seed,
    std::string_view kind,
    const std::exception& error,
    const std::string& description) {
  const auto* veloxError = dynamic_cast<const VeloxException*>(&error);
  const std::string message = veloxError != nullptr
      ? std::string(veloxError->message())
      : std::string(error.what());
  ++failures_[fmt::format("{}: {}", kind, message.substr(0, 160))];
  return fmt::format(
      "Seed {}: {}: {}\n{}", seed, kind, error.what(), description);
}

void ScanFuzzer::countLayouts(const ColumnSpec& column) {
  if (column.type->isPrimitiveType()) {
    ++layoutCounts_[column.layout ? column.layout->topName() : "writer"];
  }
  for (const auto& child : column.children) {
    countLayouts(child);
  }
}

std::string ScanFuzzer::runIteration(int64_t seed) {
  rng_.seed(seed);
  auto file = randomFile();
  numStructNullFilters_ += file.numStructNullFilters;
  numWholeStructs_ += static_cast<int32_t>(file.wholeStructs.size());
  numRunFilters_ += file.numRunFilters;
  numDeltaFilters_ += file.numDeltaFilters;
  for (const auto& column : file.columns) {
    countLayouts(column);
  }
  const auto description = describe(file);
  if (config_.verbose) {
    std::cout << "Seed " << seed << ":\n" << description << std::flush;
  }
  auto chunks = makeChunks(file, /*forDuckDb=*/false);
  std::shared_ptr<connector::ConnectorSplit> split;
  try {
    split = writeFile(file, chunks);
  } catch (const std::exception& e) {
    // The writer rejects some layouts for the data, e.g. Constant for
    // varying values. These are not reader failures.
    ++numWriterRejects_;
    ++writerRejects_[std::string(e.what()).substr(0, 200)];
    return "";
  }
  try {
    createDuckDbTable(makeChunks(file, /*forDuckDb=*/true));
  } catch (const std::exception& e) {
    ++numDuckDbErrors_;
    return failure(seed, "DuckDB error", e, description);
  }
  FLAGS_wave_max_reader_batch_rows = file.batchRows;
  FLAGS_wave_reader_rows_per_tb = file.rowsPerTb;

  std::vector<TypePtr> scanTypes;
  std::vector<Projection> projections;
  for (const auto& name : file.projection) {
    for (const auto& column : file.columns) {
      if (column.name == name) {
        scanTypes.push_back(scanType(column));
        addProjections(
            column, column.name, column.name, file.wholeStructs, projections);
      }
    }
  }
  auto dataType = asRowType(chunks[0]->type());
  auto scanOutputType =
      ROW(std::vector<std::string>(file.projection), std::move(scanTypes));
  std::vector<std::string> exprs;
  std::vector<std::string> names;
  std::vector<std::string> selects;
  std::vector<TypePtr> types;
  for (auto i = 0; i < projections.size(); ++i) {
    names.push_back(fmt::format("p{}", i));
    exprs.push_back(fmt::format("{} AS {}", projections[i].expr, names[i]));
    selects.push_back(projections[i].sql);
    types.push_back(projections[i].type);
  }
  auto outputType = ROW(std::move(names), std::move(types));
  PushdownConfig pushdown;
  for (const auto& [name, filter] : file.scanFilters) {
    pushdown.subfieldFiltersMap[common::Subfield(name)] = filter;
  }
  core::PlanNodePtr plan;
  try {
    plan = PlanBuilder(pool_.get())
               .tableScanWithPushDown(scanOutputType, pushdown, dataType)
               .project(exprs)
               .planNode();
  } catch (const std::exception& e) {
    ++numPlanErrors_;
    return failure(seed, "plan error", e, description);
  }
  const auto sql = fmt::format(
      "SELECT {} FROM tmp{}{}",
      fmt::join(selects, ", "),
      file.filters.empty() ? "" : " WHERE ",
      fmt::join(file.filters, " AND "));
  RowVectorPtr actual;
  const auto numLaunchesBefore = wave::CompiledModule::numLaunches();
  try {
    AssertQueryBuilder builder(plan);
    builder.split(split);
    if (!file.useCache) {
      builder
          .queryCtx(
              core::QueryCtx::create(
                  executor_.get(), core::QueryConfig({}), {}, nullptr))
          .connectorSessionProperty(
              kHiveConnectorId,
              connector::hive::HiveConfig::kMaxCoalescedDistanceSession,
              fmt::format("{}B", file.maxCoalesceDistance))
          .connectorSessionProperty(
              kHiveConnectorId,
              connector::hive::HiveConfig::kLoadQuantumSession,
              std::to_string(file.loadQuantum));
    }
    actual = builder.copyResults(pool_.get());
  } catch (const std::exception& e) {
    ++numReadErrors_;
    return failure(seed, "read error", e, description);
  }
  const auto numLaunches =
      wave::CompiledModule::numLaunches() - numLaunchesBefore;
  ++numScans_;
  numKernelLaunches_ += numLaunches;
  numScansWithoutLaunches_ += numLaunches == 0;
  MaterializedRowMultiset expected;
  try {
    expected = duckDbQueryRunner_.execute(sql, outputType);
  } catch (const std::exception& e) {
    ++numDuckDbErrors_;
    return failure(seed, "DuckDB error", e, description);
  }
  if (!assertEqualResults(expected, outputType, {actual})) {
    ++numMismatches_;
    ++failures_["wrong result"];
    return fmt::format(
        "Seed {}: wrong result\n{}{}",
        seed,
        description,
        differences(expected, actual, outputType));
  }
  return "";
}

} // namespace facebook::velox::wave::test
