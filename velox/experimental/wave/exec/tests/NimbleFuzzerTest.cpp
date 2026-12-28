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

// Writes Nimble files with random data, encodings, chunks and stripes, scans
// them on the GPU with random projections and filters and compares the
// results with DuckDB. Each iteration prints its seed. Rerun one iteration
// with --nimble_fuzzer_seed=<seed> --nimble_fuzzer_iterations=1.

#include "velox/dwio/nimble/writer/FlushPolicy.h"
#include "velox/dwio/nimble/writer/Writer.h"
#include "velox/experimental/wave/dwio/nimble/NimbleSplitReader.h"
#include "velox/experimental/wave/exec/tests/ScanFuzzer.h"

DEFINE_int64(
    nimble_fuzzer_seed,
    1,
    "Seed of the first iteration. Iteration i uses seed + i. 0 picks a "
    "random seed.");

DEFINE_int32(nimble_fuzzer_iterations, 30, "Number of files to write and scan");

DEFINE_bool(
    nimble_fuzzer_strings,
    true,
    "Generate VARCHAR columns besides numeric ones");

DEFINE_bool(
    nimble_fuzzer_nested,
    true,
    "Generate struct, array, map and flat map columns besides scalar ones");

DEFINE_bool(
    nimble_fuzzer_varint_lengths,
    false,
    "Use Varint for RLE run lengths and Dictionary indices, and let the "
    "writer choose Varint, e.g. for nulls. The GPU reader does not support "
    "Varint in these places yet");

DEFINE_string(
    nimble_fuzzer_keep_dir,
    "",
    "If set, copies the file of each failing iteration to "
    "<dir>/nimble_fuzzer_<seed>.nimble");

DEFINE_bool(
    nimble_fuzzer_verbose,
    false,
    "Print the description of every iteration, not only of failures");

namespace facebook::velox::wave::test {
namespace {

namespace nimble = facebook::nimble;
using nimble::CompressionType;
using nimble::EncodingLayout;
using nimble::EncodingLayoutTree;
using nimble::EncodingType;
using nimble::Kind;

EncodingLayout leaf(EncodingType type) {
  return EncodingLayout{type, {}, CompressionType::Uncompressed};
}

std::string layoutName(const EncodingLayout& layout) {
  std::string name{nimble::toString(layout.encodingType())};
  if (layout.childrenCount() == 0) {
    return name;
  }
  std::vector<std::string> children;
  children.reserve(layout.childrenCount());
  for (uint8_t i = 0; i < layout.childrenCount(); ++i) {
    const auto& child = layout.child(i);
    children.push_back(child.has_value() ? layoutName(*child) : "auto");
  }
  return fmt::format("{}({})", name, fmt::join(children, ", "));
}

// The Nimble encoding layout of a scalar column.
struct NimbleLayout : public ColumnLayout {
  explicit NimbleLayout(EncodingLayout layout) : layout(std::move(layout)) {}

  std::string name() const override {
    return layoutName(layout);
  }

  std::string topName() const override {
    return std::string(nimble::toString(layout.encodingType()));
  }

  bool hasRuns() const override {
    return layout.encodingType() == EncodingType::RLE;
  }

  bool hasDeltas() const override {
    return layout.encodingType() == EncodingType::Delta ||
        layout.encodingType() == EncodingType::DeltaBlock;
  }

  const EncodingLayout layout;
};

// Returns 'layout' with 'compression' for all its leaves.
EncodingLayout withCompression(
    const EncodingLayout& layout,
    CompressionType compression) {
  std::vector<std::optional<const EncodingLayout>> children;
  for (uint8_t i = 0; i < layout.childrenCount(); ++i) {
    const auto& child = layout.child(i);
    if (child.has_value()) {
      children.emplace_back(withCompression(*child, compression));
    } else {
      children.emplace_back(std::nullopt);
    }
  }
  return EncodingLayout{
      layout.encodingType(), layout.config(), compression, std::move(children)};
}

// Chooses the encodings the layouts leave open among those of the GPU
// reader.
nimble::ManualEncodingSelectionPolicyFactory gpuEncodingsPolicyFactory(
    std::optional<nimble::CompressionOptions> compression) {
  std::set<EncodingType> supported = {
      EncodingType::Constant,
      EncodingType::Trivial,
      EncodingType::FixedBitWidth,
      EncodingType::MainlyConstant,
      EncodingType::SparseBool,
      EncodingType::Dictionary,
      EncodingType::RLE,
      EncodingType::SimdForBitpack,
      EncodingType::Delta,
      EncodingType::DeltaBlock,
  };
  if (FLAGS_nimble_fuzzer_varint_lengths) {
    supported.insert(EncodingType::Varint);
  }
  std::vector<std::pair<EncodingType, float>> readFactors;
  for (const auto& [encoding, factor] : nimble::
           ManualEncodingSelectionPolicyFactory::defaultEncodingReadFactors()) {
    if (supported.contains(encoding)) {
      readFactors.emplace_back(encoding, factor);
    }
  }
  // The default factors leave out Delta and DeltaBlock.
  readFactors.emplace_back(EncodingType::Delta, 1.0);
  readFactors.emplace_back(EncodingType::DeltaBlock, 1.0);
  return nimble::ManualEncodingSelectionPolicyFactory(
      readFactors, std::move(compression));
}

class NimbleFuzzerTest : public ScanFuzzer {
 protected:
  NimbleFuzzerTest()
      : ScanFuzzer(
            ScanFuzzerConfig{
                .seed = FLAGS_nimble_fuzzer_seed,
                .iterations = FLAGS_nimble_fuzzer_iterations,
                .strings = FLAGS_nimble_fuzzer_strings,
                .nested = FLAGS_nimble_fuzzer_nested,
                .keepDir = FLAGS_nimble_fuzzer_keep_dir,
                .verbose = FLAGS_nimble_fuzzer_verbose}) {}

  void registerFormat() override {
    NimbleSplitReader::registerFactory();
  }

  std::string formatName() const override {
    return "Nimble";
  }

  std::string fileExtension() const override {
    return "nimble";
  }

  bool supportsFlatMaps() const override {
    return true;
  }

  void randomizeFormat(FileSpec& /*file*/) override {
    chunksPerStripe_ = static_cast<int32_t>(randomInt(1, 4));
    compression_ = CompressionType::Uncompressed;
    if (coin(0.2)) {
      compression_ =
          coin(0.5) ? CompressionType::Zstd : CompressionType::OpenZL;
    }
  }

  std::string describeFormat(const FileSpec& /*file*/) const override {
    return fmt::format(
        "{} per stripe, compression {}",
        chunksPerStripe_,
        nimble::toString(compression_));
  }

  // Returns a leaf encoding for a stream of 'type'. An integer stream also
  // stands for the lengths and indices streams of RLE and Dictionary.
  EncodingLayout randomLeaf(const TypePtr& type, bool isLengths) {
    if (!isInteger(type)) {
      return leaf(coin(0.9) ? EncodingType::Trivial : EncodingType::Constant);
    }
    std::vector<EncodingType> leaves = {
        EncodingType::Trivial,
        EncodingType::FixedBitWidth,
        EncodingType::SimdForBitpack,
        EncodingType::BlockBitPacking,
        EncodingType::BlockBitPackingV2,
    };
    if (!isLengths || FLAGS_nimble_fuzzer_varint_lengths) {
      leaves.push_back(EncodingType::Varint);
    }
    auto encoding = pick(leaves);
    if (encoding == EncodingType::BlockBitPacking ||
        encoding == EncodingType::BlockBitPackingV2) {
      static const std::vector<EncodingType> kMetadata = {
          EncodingType::Trivial,
          EncodingType::FixedBitWidth,
          EncodingType::SimdForBitpack,
      };
      return EncodingLayout{
          encoding,
          {},
          CompressionType::Uncompressed,
          {leaf(pick(kMetadata)),
           leaf(pick(kMetadata)),
           leaf(pick(kMetadata))}};
    }
    return leaf(encoding);
  }

  // Returns a Delta layout over leaves for 'type'. The writer chooses the
  // encoding of the is-restatement flags or uses Trivial.
  EncodingLayout deltaLayout(const TypePtr& type) {
    std::optional<EncodingLayout> flags;
    if (coin(0.5)) {
      flags = leaf(EncodingType::Trivial);
    }
    return EncodingLayout{
        EncodingType::Delta,
        {},
        CompressionType::Uncompressed,
        {randomLeaf(type, /*isLengths=*/false),
         randomLeaf(type, /*isLengths=*/false),
         std::move(flags)}};
  }

  // Returns a layout for a column of 'type' with values of 'distribution':
  // none, so that the writer chooses, a leaf, or a Dictionary, RLE or
  // MainlyConstant over leaves. An integer column may also get Delta, and
  // DeltaBlock if its values do not decrease.
  // Returns a layout of BOOLEAN values: the writer's choice or one of the
  // bool encodings.
  std::optional<EncodingLayout> randomBoolLayout(Distribution distribution) {
    switch (randomInt(0, 4)) {
      case 0:
        return std::nullopt;
      case 1:
        return leaf(EncodingType::Trivial);
      case 2:
        return leaf(EncodingType::SparseBool);
      case 3:
        return EncodingLayout{
            EncodingType::RLE,
            {},
            CompressionType::Uncompressed,
            {randomLeaf(INTEGER(), /*isLengths=*/true)}};
      default:
        // The writer falls back from Constant if the values differ.
        return distribution == Distribution::kConstant
            ? leaf(EncodingType::Constant)
            : leaf(EncodingType::Trivial);
    }
  }

  std::shared_ptr<const ColumnLayout> randomLayout(
      const TypePtr& type,
      Distribution distribution) override {
    auto layout = randomNimbleLayout(type, distribution);
    if (!layout.has_value()) {
      return nullptr;
    }
    return std::make_shared<const NimbleLayout>(std::move(*layout));
  }

  // Returns the Nimble layout of a scalar column of 'type' with values of
  // 'distribution', nullopt to let the writer choose.
  std::optional<EncodingLayout> randomNimbleLayout(
      const TypePtr& type,
      Distribution distribution) {
    if (type->isBoolean()) {
      return randomBoolLayout(distribution);
    }
    // Ascending columns are the main use of DeltaBlock and are rare.
    if (isInteger(type) && distribution == Distribution::kAscending &&
        coin(0.4)) {
      return leaf(EncodingType::DeltaBlock);
    }
    const auto choice = randomInt(0, isInteger(type) ? 11 : 9);
    if (choice >= 10) {
      if (choice == 11 &&
          (distribution == Distribution::kAscending ||
           distribution == Distribution::kConstant)) {
        return leaf(EncodingType::DeltaBlock);
      }
      return deltaLayout(type);
    }
    if (choice < 2) {
      return std::nullopt;
    }
    if (choice < 5) {
      return randomLeaf(type, /*isLengths=*/false);
    }
    if (choice < 7) {
      return EncodingLayout{
          EncodingType::Dictionary,
          {},
          CompressionType::Uncompressed,
          {randomLeaf(type, /*isLengths=*/false),
           randomLeaf(INTEGER(), /*isLengths=*/true)}};
    }
    if (choice < 9) {
      return EncodingLayout{
          EncodingType::RLE,
          {},
          CompressionType::Uncompressed,
          {randomLeaf(INTEGER(), /*isLengths=*/true),
           randomLeaf(type, /*isLengths=*/false)}};
    }
    return EncodingLayout{
        EncodingType::MainlyConstant,
        {},
        CompressionType::Uncompressed,
        {std::nullopt, randomLeaf(type, /*isLengths=*/false)}};
  }

  // Returns the layout tree of 'column'. Scalars have their layout and the
  // writer chooses the encodings of lengths and nulls.
  static EncodingLayoutTree layoutTree(
      const ColumnSpec& column,
      CompressionType compression) {
    if (column.type->isPrimitiveType()) {
      if (!column.layout) {
        return EncodingLayoutTree{Kind::Scalar, {}, ""};
      }
      return EncodingLayoutTree{
          Kind::Scalar,
          {{EncodingLayoutTree::StreamIdentifiers::Scalar::ScalarStream,
            withCompression(
                static_cast<const NimbleLayout&>(*column.layout).layout,
                compression)}},
          ""};
    }
    if (column.isFlatMap) {
      return EncodingLayoutTree{Kind::FlatMap, {}, ""};
    }
    std::vector<EncodingLayoutTree> children;
    children.reserve(column.children.size());
    for (const auto& child : column.children) {
      children.push_back(layoutTree(child, compression));
    }
    const auto kind = column.type->isRow() ? Kind::Row
        : column.type->isArray()           ? Kind::Array
                                           : Kind::Map;
    return EncodingLayoutTree{kind, {}, "", std::move(children)};
  }

  // Writes 'chunks' as one chunk each, 'chunksPerStripe_' chunks per
  // stripe.
  std::shared_ptr<connector::ConnectorSplit> writeFile(
      const FileSpec& file,
      const std::vector<RowVectorPtr>& chunks) override {
    std::optional<nimble::CompressionOptions> compression;
    if (compression_ != CompressionType::Uncompressed) {
      compression = nimble::CompressionOptions{
          .compressionAcceptRatio = 100,
          .compressionType = compression_,
          .zstdMinCompressionSize = 0,
          .internalMinCompressionSize = 0,
          .openzlMinCompressionSize = 0};
    }
    std::vector<EncodingLayoutTree> columns;
    columns.reserve(file.columns.size());
    for (const auto& column : file.columns) {
      columns.push_back(layoutTree(column, compression_));
    }
    nimble::WriterOptions options{
        .encodingLayoutTree =
            EncodingLayoutTree{Kind::Row, {}, "", std::move(columns)},
        .compressionOptions = compression.value_or(
            nimble::CompressionOptions{
                .compressionAcceptRatio = 0,
                .compressionType = CompressionType::Uncompressed}),
        .minStreamChunkRawSize = 0,
        .encodingSelectionPolicyCreator =
            [factory = gpuEncodingsPolicyFactory(compression)](
                nimble::DataType type) { return factory.createPolicy(type); },
        .flushPolicyFactory =
            []() {
              return std::make_unique<nimble::LambdaFlushPolicy>(
                  [](const auto&) { return false; },
                  [](const auto&) { return true; });
            },
    };
    for (const auto& column : file.columns) {
      if (column.isFlatMap) {
        options.flatMapColumns[column.name] = {};
      }
    }
    auto path = common::testutil::TempFilePath::create();
    nimble::Writer writer(
        chunks[0]->type(),
        std::make_unique<LocalWriteFile>(path->getPath(), false, false),
        *rootPool_,
        std::move(options));
    for (auto i = 0; i < chunks.size(); ++i) {
      writer.write(chunks[i]);
      if ((i + 1) % chunksPerStripe_ == 0) {
        writer.flush();
      }
    }
    writer.close();
    files_.push_back(path);
    return connector::hive::HiveConnectorSplitBuilder(path->getPath())
        .connectorId(kHiveConnectorId)
        .fileFormat(dwio::common::FileFormat::NIMBLE)
        .build();
  }

 private:
  // Chunks per stripe of the file of the iteration.
  int32_t chunksPerStripe_{1};
  // Compression of the file of the iteration.
  CompressionType compression_{CompressionType::Uncompressed};
};

TEST_F(NimbleFuzzerTest, exclusiveBoundsAtLimits) {
  // c < INT64_MIN and c > INT64_MAX match no row and get no filter.
  ColumnSpec column;
  column.name = "c";
  column.type = BIGINT();
  column.integers = {INT64_MIN, INT64_MAX, 5};
  EXPECT_EQ(makeRange(column, -1, false, 0, true, false), nullptr);
  EXPECT_EQ(makeRange(column, 1, true, -1, false, false), nullptr);
  const auto range = std::dynamic_pointer_cast<common::BigintRange>(
      makeRange(column, -1, false, 2, true, false));
  ASSERT_NE(range, nullptr);
  EXPECT_EQ(range->lower(), INT64_MIN);
  EXPECT_EQ(range->upper(), 4);
}

TEST_F(NimbleFuzzerTest, fuzz) {
  runFuzz();
}

} // namespace
} // namespace facebook::velox::wave::test
