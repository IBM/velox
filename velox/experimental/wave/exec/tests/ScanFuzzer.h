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

#pragma once

#include <cuda_runtime.h> // @manual
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <algorithm>
#include <cmath>
#include <filesystem>
#include <iostream>
#include <limits>
#include <map>
#include <numeric>
#include <random>
#include <set>

#include "velox/common/file/File.h"
#include "velox/common/testutil/TempFilePath.h"
#include "velox/connectors/hive/HiveConnectorSplit.h"
#include "velox/exec/tests/utils/AssertQueryBuilder.h"
#include "velox/exec/tests/utils/HiveConnectorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/exec/tests/utils/QueryAssertions.h"
#include "velox/experimental/wave/common/Cuda.h"
#include "velox/experimental/wave/exec/ToWave.h"
#include "velox/experimental/wave/exec/WaveHiveDataSource.h"
#include "velox/type/DecimalUtil.h"

DECLARE_int32(wave_max_reader_batch_rows);
DECLARE_int32(wave_reader_rows_per_tb);

namespace facebook::velox::wave::test {

using facebook::velox::exec::test::assertEqualResults;
using facebook::velox::exec::test::AssertQueryBuilder;
using facebook::velox::exec::test::HiveConnectorTestBase;
using facebook::velox::exec::test::kHiveConnectorId;
using facebook::velox::exec::test::MaterializedRow;
using facebook::velox::exec::test::MaterializedRowMultiset;
using facebook::velox::exec::test::PlanBuilder;
using facebook::velox::exec::test::PushdownConfig;

// Shape of the values of a column. Each favors a different encoding.
enum class Distribution {
  kRandom,
  kNarrow,
  kFewDistinct,
  kRuns,
  kMainlyConstant,
  kConstant,
  kAscending,
};

// Returns the name of 'distribution' in descriptions.
std::string_view distributionName(Distribution distribution);

// The encoding that a format writes a scalar column with, chosen by the
// fuzzer of the format.
struct ColumnLayout {
  virtual ~ColumnLayout() = default;

  // Returns the description in reports, e.g. "RLE(Trivial, FixedBitWidth)".
  virtual std::string name() const = 0;

  // Returns the name of the top encoding, for the counts of layouts.
  virtual std::string topName() const = 0;

  // True if a filter on the column tests each run once, e.g. for RLE.
  virtual bool hasRuns() const {
    return false;
  }

  // True if the values are stored as deltas.
  virtual bool hasDeltas() const {
    return false;
  }
};

inline std::string layoutName(
    const std::shared_ptr<const ColumnLayout>& layout) {
  return layout ? layout->name() : "auto";
}

// How the nulls of a column are placed. Each favors a different encoding of
// nulls, e.g. RLE or bit-packed runs of Parquet definition levels.
enum class NullPattern {
  // Each row is null with the null ratio.
  kRandom,
  // Runs of up to 300 rows that are all null or all not null.
  kRuns,
  // Every n-th row is null, or every n-th row is not null.
  kPeriodic,
};

// Returns the name of 'pattern' in descriptions.
std::string_view nullPatternName(NullPattern pattern);

// One generated column or nested field: its values for all its rows and the
// layout a scalar is written with. A scalar has values, a struct has a field
// per child, an array has its elements and a map its keys and values as
// children. The rows of the children of an array or map are its elements.
struct ColumnSpec {
  // Top level column name, or the path of a field of a struct, e.g. "c1.f0",
  // which is the same in SQL and in a Subfield.
  std::string name;
  // Type of the column or field.
  TypePtr type;
  // How the values of a scalar are drawn.
  Distribution distribution{Distribution::kRandom};
  // Fraction of the rows that are null.
  double nullRatio{0};
  // Where the null rows fall.
  NullPattern nullPattern{NullPattern::kRandom};
  // Encoding a scalar is written with. nullptr lets the writer choose.
  std::shared_ptr<const ColumnLayout> layout;
  // True for each null row.
  std::vector<bool> nulls;
  // Values of a boolean, integer, decimal or timestamp scalar, one per row.
  std::vector<int64_t> integers;
  // Values of a REAL or DOUBLE scalar, one per row.
  std::vector<double> doubles;
  // Values of a VARCHAR scalar, one per row.
  std::vector<std::string> strings;
  // Fields of a struct, the elements of an array or the keys and values of a
  // map.
  std::vector<ColumnSpec> children;
  // Index of the first element of each row of an array or map and the end of
  // the last row. A null row has no elements.
  std::vector<int32_t> offsets;
  // True for a MAP of INTEGER keys written as a flat map. It is read as a
  // struct of 'selectedKeys'. DuckDB gets a struct of 'keyPool'.
  bool isFlatMap{false};
  // The distinct keys of an INTEGER keyed map.
  std::vector<int32_t> keyPool;
  // The keys of a flat map that the scan reads, in the order of the struct.
  // A key may be absent from the file.
  std::vector<int32_t> selectedKeys;
};

// How one iteration writes and reads its file.
struct FileSpec {
  // Top level columns of the file, named c0, c1, ...
  std::vector<ColumnSpec> columns;
  // Number of rows in each chunk the writer gets. The format's writer decides
  // how chunks map to its units, e.g. Nimble stripes or Parquet row groups.
  std::vector<int32_t> chunkSizes;
  // Maximum rows in a batch of the GPU reader. Sets
  // --wave_max_reader_batch_rows during the scan.
  int32_t batchRows{5'000};
  // Rows decoded by one thread block of the GPU reader. Sets
  // --wave_reader_rows_per_tb during the scan.
  int32_t rowsPerTb{1'024};
  // Names of the top level columns the scan returns, in output order.
  std::vector<std::string> projection;
  // SQL text of the filters, for DuckDB and the description.
  std::vector<std::string> filters;
  // The same filters with the name of their column, for the scan.
  std::vector<std::pair<std::string, common::FilterPtr>> scanFilters;
  // Number of IS NULL and IS NOT NULL filters on structs.
  int32_t numStructNullFilters{0};
  // The structs and flat maps that the scan returns whole, by name. Their
  // fields are not separate output columns.
  std::set<std::string> wholeStructs;
  // Number of filters on columns with an RLE layout, which test each run once.
  int32_t numRunFilters{0};
  // Number of filters on columns with a Delta or DeltaBlock layout.
  int32_t numDeltaFilters{0};
  // Whether the scan reads through the cache. If not, the next two limit the
  // gaps and the sizes of its coalesced reads.
  bool useCache{true};
  int32_t maxCoalesceDistance{0};
  int32_t loadQuantum{0};
};

// Options of a fuzzer run, from the flags of the format's test.
struct ScanFuzzerConfig {
  // Seed of the first iteration. Iteration i uses seed + i. 0 picks a random
  // seed.
  int64_t seed{1};
  // Number of files to write and scan.
  int32_t iterations{30};
  // Generate VARCHAR columns besides numeric ones.
  bool strings{true};
  // Generate struct, array, map and, if the format has them, flat map
  // columns besides scalar ones.
  bool nested{true};
  // If set, copies the file of each failing iteration to this directory.
  std::string keepDir;
  // Print the description of every iteration, not only of failures.
  bool verbose{false};
};

// Writes files with random data, scans them on the GPU with random
// projections and filters and compares the results with DuckDB. A subclass
// per file format writes the files and chooses the format's options: Nimble
// encodings, chunks and stripes, or Parquet row groups, pages, dictionaries
// and compression.
class ScanFuzzer : public HiveConnectorTestBase {
 protected:
  explicit ScanFuzzer(ScanFuzzerConfig config) : config_(std::move(config)) {}

  // Registers the GPU split reader of the format.
  virtual void registerFormat() = 0;

  // Name of the format in reports, e.g. "Nimble".
  virtual std::string formatName() const = 0;

  // File name extension of the format, e.g. "nimble".
  virtual std::string fileExtension() const = 0;

  // Returns the layout that a scalar column of 'type' with values of
  // 'distribution' is written with, nullptr to let the writer choose.
  virtual std::shared_ptr<const ColumnLayout> randomLayout(
      const TypePtr& /*type*/,
      Distribution /*distribution*/) {
    return nullptr;
  }

  // True if the format writes maps of integer keys as flat maps.
  virtual bool supportsFlatMaps() const {
    return false;
  }

  // Returns the scalar types besides the integer, floating point and VARCHAR
  // ones that the format has for a value under 'numRepeated' arrays or maps.
  virtual std::vector<TypePtr> extraScalarTypes(int32_t /*numRepeated*/) const {
    return {};
  }

  // Chooses the file level options of the format for 'file'.
  virtual void randomizeFormat(FileSpec& file) = 0;

  // Chooses the options of the format that depend on the columns of 'file'.
  // Called after the columns are made.
  virtual void randomizeColumnFormats(const FileSpec& /*file*/) {}

  // Describes the file level options of 'file' in one line.
  virtual std::string describeFormat(const FileSpec& file) const = 0;

  // Writes 'chunks', the rows of 'file', and returns the split of the file.
  // Adds the file to 'files_'.
  virtual std::shared_ptr<connector::ConnectorSplit> writeFile(
      const FileSpec& file,
      const std::vector<RowVectorPtr>& chunks) = 0;

  // Prints counts of the format, e.g. how many column chunks the GPU decoded
  // from the pages, after the summary of runFuzz().
  virtual void printFormatStats() const {}

  // Runs the iterations of 'config_' and reports failures and counts.
  void runFuzz();

  // Skips the test without a GPU. Registers Wave, its Hive connector and the
  // reader of the format.
  void SetUp() override;

  int64_t randomInt(int64_t min, int64_t max) {
    return std::uniform_int_distribution<int64_t>(min, max)(rng_);
  }

  bool coin(double probability) {
    return std::uniform_real_distribution<double>(0, 1)(rng_) < probability;
  }

  template <typename T>
  const T& pick(const std::vector<T>& values) {
    return values[randomInt(0, values.size() - 1)];
  }

  static bool isInteger(const TypePtr& type) {
    return type->isTinyint() || type->isSmallint() || type->isInteger() ||
        type->isBigint();
  }

  // True for the types whose values are made from 'ColumnSpec::integers':
  // integers, short decimals, long decimals with longDecimal() and timestamps
  // of milliseconds.
  static bool isIntegerBased(const TypePtr& type) {
    return isInteger(type) || type->isHugeint() || type->isTimestamp();
  }

  // Returns the long decimal value of integer 'value' of 'type'. The values
  // are increasing with 'value' and use the bits above 64.
  static int128_t longDecimal(const TypePtr& type, int64_t value);

  // Returns the SQL text of integer 'value' of an integer based 'type'.
  static std::string integerLiteral(const TypePtr& type, int64_t value);

  // Returns the smallest and largest integer value of an integer based
  // 'type'. For a short decimal, those of its precision.
  static std::pair<int64_t, int64_t> integerRange(const TypePtr& type);

  // Returns a value of 'column' for a row, as an int64_t to be cast to the
  // column type. 'state' carries the current value of runs.
  int64_t randomInteger(const ColumnSpec& column, int64_t row, int64_t& state);

  // Sets the nulls of 'numRows' rows of 'column' with its null ratio and
  // pattern.
  void makeNulls(ColumnSpec& column, int32_t numRows);

  // Fills the values and nulls of 'column' for 'numRows' rows.
  void makeValues(ColumnSpec& column, int32_t numRows);

  // Returns the scalar types of a value under 'numRepeated' arrays or maps.
  std::vector<TypePtr> scalarTypes(int32_t numRepeated) const;

  // Returns the type of a field of a struct or the elements of an array at
  // nesting 'depth'. Below depth 3 all are scalars, and below depth 2 all but
  // structs that are not in an array, so that there are structs of structs of
  // structs. DuckDB fails to load arrays of structs of structs of strings.
  // There are no maps below an array, which the DuckDB test runner does not
  // support.
  TypePtr randomNestedType(int32_t depth, bool allowMap, int32_t numRepeated);

  // Returns a struct of 1 to 4 fields f0, f1, ... of randomNestedType().
  TypePtr randomRowType(int32_t depth, bool allowMap, int32_t numRepeated);

  // Returns the type of a top level column and sets 'isFlatMap' if it is a
  // map to write as a flat map.
  TypePtr randomColumnType(bool& isFlatMap);

  // Fills 'column' with 'numRows' rows of its type: values and a layout for a
  // scalar and children for a struct, array or map.
  void makeColumn(ColumnSpec& column, int32_t numRows);

  // Adds the scalars and structs of 'column' that may have a filter: those
  // that are not inside an array or map.
  static void addFilterTargets(
      const ColumnSpec& column,
      std::vector<const ColumnSpec*>& targets);

  // Returns the spec of one iteration: format options, chunks, columns with
  // their data, projection and filters.
  FileSpec randomFile();

  // True if 'column' or a struct in it is in 'nullFilteredStructs'.
  static bool hasStructNullFilter(
      const ColumnSpec& column,
      const std::set<std::string>& nullFilteredStructs);

  // True if 'type' is a map or has one in its children.
  static bool containsMap(const TypePtr& type);

  // Adds to 'wholeStructs' some flat maps and structs of 'column' that are not
  // inside an array or map, for the scan to return whole. The reader does not
  // return a struct whole if it or a struct in it has an IS NULL or IS NOT
  // NULL filter. The DuckDB test runner does not return maps in structs.
  void pickWholeStructs(
      const ColumnSpec& column,
      const std::set<std::string>& nullFilteredStructs,
      std::set<std::string>& wholeStructs);

  // Returns the SQL text of a value of row 'row' of 'column'.
  static std::string literal(const ColumnSpec& column, int32_t row);

  // Returns a range filter on 'column' with the bounds at rows 'lower' and
  // 'upper'. A row of -1 leaves that side unbounded. Returns nullptr if an
  // exclusive integer bound has no value beyond it, e.g. c < INT64_MIN, since
  // the filter then matches no row and the inclusive bound would overflow.
  static common::FilterPtr makeRange(
      const ColumnSpec& column,
      int32_t lower,
      bool lowerExclusive,
      int32_t upper,
      bool upperExclusive,
      bool nullAllowed);

  // Returns true if the value at row 'left' of 'column' is less than or equal
  // to the value at row 'right'.
  static bool
  lessOrEqual(const ColumnSpec& column, int32_t left, int32_t right);

  // Returns an IN filter on an integer or VARCHAR 'column' with the values at
  // 'rows', or a NOT IN filter if 'negated' is true.
  static common::FilterPtr makeIn(
      const ColumnSpec& column,
      const std::vector<int32_t>& rows,
      bool negated,
      bool nullAllowed);

  // Returns true if row 'row' of a REAL or DOUBLE 'column' is NaN.
  static bool isNan(const ColumnSpec& column, int32_t row) {
    return !column.doubles.empty() && std::isnan(column.doubles[row]);
  }

  // Returns 'filter' and 'sql', or no filter if 'filter' is nullptr.
  static std::pair<common::FilterPtr, std::string> orSkip(
      common::FilterPtr filter,
      std::string sql);

  // Returns a filter on 'column' with constants taken from its values and the
  // same filter in SQL.
  std::pair<common::FilterPtr, std::string> randomFilter(
      const ColumnSpec& column);

  template <typename T>
  VectorPtr
  makeChunkColumn(const ColumnSpec& column, int32_t first, int32_t size) {
    return makeFlatVector<T>(
        size,
        [&](auto row) {
          if constexpr (std::is_same_v<T, StringView>) {
            return StringView(column.strings[first + row]);
          } else if constexpr (std::is_floating_point_v<T>) {
            return static_cast<T>(column.doubles[first + row]);
          } else if constexpr (std::is_same_v<T, int128_t>) {
            return longDecimal(column.type, column.integers[first + row]);
          } else if constexpr (std::is_same_v<T, Timestamp>) {
            return Timestamp::fromMillis(column.integers[first + row]);
          } else {
            return static_cast<T>(column.integers[first + row]);
          }
        },
        [&](auto row) { return column.nulls[first + row]; },
        column.type);
  }

  // Returns rows [first, first + size) of a scalar 'column'.
  VectorPtr
  makeScalarVector(const ColumnSpec& column, int32_t first, int32_t size);

  // Returns rows [first, first + size) of 'column'. If 'forDuckDb', a flat
  // map is a struct with a field k<key> per key of its 'keyPool', which is
  // null in the rows without the key.
  VectorPtr makeVector(
      const ColumnSpec& column,
      int32_t first,
      int32_t size,
      bool forDuckDb);

  // Returns the chunks of 'file'. If 'forDuckDb', flat maps are structs. See
  // makeVector().
  std::vector<RowVectorPtr> makeChunks(const FileSpec& file, bool forDuckDb);

  // Returns the type the scan reads 'column' as. A flat map is a struct of
  // its selected keys.
  static TypePtr scanType(const ColumnSpec& column);

  // An output column of the plan: its expression over the scan, the same in
  // DuckDB SQL, and its type.
  struct Projection {
    std::string expr;
    std::string sql;
    TypePtr type;
  };

  // Adds the output columns of 'column', whose expression is 'expr' and SQL
  // 'sql'. A struct or flat map in 'wholeStructs' is one output column.
  // Another struct is its fields and another flat map the fields of its
  // selected keys. DuckDB has a flat map as a struct of all its keys. See
  // makeVector().
  static void addProjections(
      const ColumnSpec& column,
      const std::string& expr,
      const std::string& sql,
      const std::set<std::string>& wholeStructs,
      std::vector<Projection>& projections);

  // Appends to 'out' one line for 'column' and one per descendant, indented
  // by 'indent' spaces plus 2 per level.
  static void
  describeColumn(const ColumnSpec& column, int32_t indent, std::string& out);

  // Returns the description of 'file' in failure reports: format options,
  // columns and the query.
  std::string describe(const FileSpec& file) const;

  // Describes the rows that only DuckDB returns and the rows that only the
  // scan returns, at most 5 of each.
  static std::string differences(
      const MaterializedRowMultiset& expected,
      const RowVectorPtr& actual,
      const RowTypePtr& type);

  // Counts the failure of 'kind' by its message and returns its report.
  std::string failure(
      int64_t seed,
      std::string_view kind,
      const std::exception& error,
      const std::string& description);

  // Counts the encoding of the layout of 'column' and its descendants. A
  // missing layout counts as "writer".
  void countLayouts(const ColumnSpec& column);

  // Runs one iteration. Returns an empty string on success, else the failure
  // with the description of the file.
  std::string runIteration(int64_t seed);

  static inline const std::vector<NullPattern> kNullPatterns = {
      NullPattern::kRandom,
      NullPattern::kRuns,
      NullPattern::kPeriodic,
  };

  static inline const std::vector<Distribution> kDistributions = {
      Distribution::kRandom,
      Distribution::kNarrow,
      Distribution::kFewDistinct,
      Distribution::kRuns,
      Distribution::kMainlyConstant,
      Distribution::kConstant,
      Distribution::kAscending,
  };

  // Options of the run.
  const ScanFuzzerConfig config_;
  // Source of all random choices, seeded by the seed of each iteration.
  std::mt19937_64 rng_;
  // The files written so far. The last is the file of the latest iteration.
  std::vector<std::shared_ptr<common::testutil::TempFilePath>> files_;
  // Number of files the writer rejected, e.g. for a layout that does not fit
  // the data. These are not reader failures.
  int32_t numWriterRejects_{0};
  // Number of writer rejects by error message.
  std::map<std::string, int32_t> writerRejects_;
  // Number of failures by kind and error message.
  std::map<std::string, int32_t> failures_;
  // Number of plans that failed to build, of scans that threw, and of scans
  // with a result different from DuckDB's.
  int32_t numPlanErrors_{0};
  int32_t numReadErrors_{0};
  int32_t numMismatches_{0};
  // Failures of DuckDB to load the data or run the query, which are test
  // harness limitations, not reader failures.
  int32_t numDuckDbErrors_{0};
  // Structs and flat maps that scans returned whole.
  int32_t numWholeStructs_{0};
  // Sums of the counts of the same names in the files. See FileSpec.
  int32_t numStructNullFilters_{0};
  int32_t numRunFilters_{0};
  int32_t numDeltaFilters_{0};
  // Number of GPU scans that returned a result, the GPU kernels they
  // launched, and the scans that launched none.
  int32_t numScans_{0};
  int64_t numKernelLaunches_{0};
  int32_t numScansWithoutLaunches_{0};
  // Number of scalar columns and fields by the encoding of their layout.
  std::map<std::string, int32_t> layoutCounts_;
};

} // namespace facebook::velox::wave::test
