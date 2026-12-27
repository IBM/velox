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

#include <glog/logging.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/memory/ByteStream.h"
#include "velox/common/memory/HashStringAllocator.h"
#include "velox/exec/RowContainer.h"
#include "velox/exec/sort/KeyNormalizer.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/fuzzer/VectorFuzzer.h"
#include "velox/vector/tests/VectorTestUtils.h"

namespace facebook::velox::exec::test {

namespace {
// Since 'std::numeric_limit<Timestamp>' has not yet implemented: is_integer,
// is_signed, quiet_NaN(), add TypeLimits struct to skip this.
template <typename T>
struct TypeLimits {
  static const bool isFloat = !std::numeric_limits<T>::is_integer;
  static const bool isSigned = std::numeric_limits<T>::is_signed;

  static FOLLY_ALWAYS_INLINE T min() {
    // Since std::numeric_limits<T>::min() returns 'the minimum finite value, or
    // for floating types with denormalization, the minimum positive normalized
    // value', we use -max as min in float types.
    return std::numeric_limits<T>::is_integer ? std::numeric_limits<T>::min()
                                              : -std::numeric_limits<T>::max();
  }

  // For signed numbers mid is 0.
  // For unsigned numbers mid is max / 2.
  static FOLLY_ALWAYS_INLINE T mid() {
    return isSigned ? (T)0 : std::numeric_limits<T>::max() / 2;
  }

  static FOLLY_ALWAYS_INLINE T nan() {
    return std::numeric_limits<T>::quiet_NaN();
  }
};

template <>
struct TypeLimits<Timestamp> {
  static const bool isFloat = false;
  static FOLLY_ALWAYS_INLINE Timestamp min() {
    return std::numeric_limits<Timestamp>::min();
  }

  static FOLLY_ALWAYS_INLINE Timestamp mid() {
    return Timestamp();
  }

  // Never be called, just for skipping compile error.
  static FOLLY_ALWAYS_INLINE Timestamp nan() {
    VELOX_UNSUPPORTED("Timestamp not support nan()");
  }
};
// Encodes values of one key with the given sort order.
struct Encoder {
  bool ascending;
  bool nullsFirst;

  template <typename T>
  void encode(
      std::optional<T> value,
      char* dest,
      uint32_t encodeSize,
      bool includeNullByte) const {
    KeyNormalizer::encode(
        value,
        dest,
        encodeSize,
        includeNullByte,
        {.nullsFirst = nullsFirst, .ascending = ascending});
  }

  template <typename T>
  void encodeNoNulls(T value, char* dest, uint32_t encodeSize) const {
    KeyNormalizer::encodeNoNulls(value, dest, encodeSize, ascending);
  }

  bool isAscending() const {
    return ascending;
  }

  bool isNullsFirst() const {
    return nullsFirst;
  }
};
} // namespace

class KeyNormalizerTest : public testing::Test,
                          public velox::test::VectorTestBase {
 public:
  template <typename T>
  void testEncodeNoNull(T value, char* expectedAsc, char* expectedDesc) {
    char encoded[sizeof(T)];
    ascNullsFirstEncoder_.encodeNoNulls(value, (char*)encoded, sizeof(T) + 1);
    ASSERT_EQ(std::memcmp(encoded, expectedAsc, sizeof(T)), 0);
    descNullsFirstEncoder_.encodeNoNulls(value, (char*)encoded, sizeof(T) + 1);
    ASSERT_EQ(std::memcmp(encoded, expectedDesc, sizeof(T)), 0);
  }

  template <typename T>
  void testEncodeWithNull(T testValue, char* expectedAsc, char* expectedDesc) {
    std::optional<T> nullValue = std::nullopt;
    std::optional<T> value = testValue;
    char encoded[sizeof(T) + 1];
    char nullFirst[sizeof(T) + 1];
    char nullLast[sizeof(T) + 1];
    memset(nullFirst, 0, sizeof(T) + 1);
    memset(nullLast, 1, 1);
    memset(nullLast + 1, 0, sizeof(T));

    auto compare = [](char* left, char* right) {
      return std::memcmp(left, right, sizeof(T) + 1);
    };

    ascNullsFirstEncoder_.encode(nullValue, encoded, sizeof(T) + 1, true);
    ASSERT_EQ(compare(nullFirst, encoded), 0);
    ascNullsLastEncoder_.encode(nullValue, encoded, sizeof(T) + 1, true);
    ASSERT_EQ(compare(nullLast, encoded), 0);

    ascNullsFirstEncoder_.encode(value, encoded, sizeof(T) + 1, true);
    ASSERT_EQ(encoded[0], 1);
    ASSERT_EQ(std::memcmp(encoded + 1, expectedAsc, sizeof(T)), 0);
    ascNullsLastEncoder_.encode(value, encoded, sizeof(T) + 1, true);
    ASSERT_EQ(encoded[0], 0);
    ASSERT_EQ(std::memcmp(encoded + 1, expectedAsc, sizeof(T)), 0);
    descNullsFirstEncoder_.encode(value, encoded, sizeof(T) + 1, true);
    ASSERT_EQ(encoded[0], 1);
    ASSERT_EQ(std::memcmp(encoded + 1, expectedDesc, sizeof(T)), 0);
    descNullsLastEncoder_.encode(value, encoded, sizeof(T) + 1, true);
    ASSERT_EQ(encoded[0], 0);
    ASSERT_EQ(std::memcmp(encoded + 1, expectedDesc, sizeof(T)), 0);
  }

  template <typename T>
  void testEncode(T value, char* expectedAsc, char* expectedDesc) {
    testEncodeNoNull<T>(value, expectedAsc, expectedDesc);
    testEncodeWithNull<T>(value, expectedAsc, expectedDesc);
  }

  template <typename T>
  void testEncodeWithColumnNoNulls(
      std::optional<T> value,
      char* expectedAsc,
      char* expectedDesc) {
    char encoded[sizeof(T)];
    ascNullsFirstEncoder_.encode(value, encoded, sizeof(T), false);
    ASSERT_EQ(std::memcmp(encoded, expectedAsc, sizeof(T)), 0);
    ascNullsLastEncoder_.encode(value, encoded, sizeof(T), false);
    ASSERT_EQ(std::memcmp(encoded, expectedAsc, sizeof(T)), 0);
    descNullsFirstEncoder_.encode(value, encoded, sizeof(T), false);
    ASSERT_EQ(std::memcmp(encoded, expectedDesc, sizeof(T)), 0);
    descNullsLastEncoder_.encode(value, encoded, sizeof(T), false);
    ASSERT_EQ(std::memcmp(encoded, expectedDesc, sizeof(T)), 0);
  }

  template <typename T>
  void testNullCompare() {
    constexpr uint32_t kEncodeSize = sizeof(T) + 1;
    std::optional<T> nullValue = std::nullopt;
    std::optional<T> max = std::numeric_limits<T>::max();
    std::optional<T> min = std::numeric_limits<T>::min();
    char encodedNull[kEncodeSize];
    char encodedMax[kEncodeSize];
    char encodedMin[kEncodeSize];

    auto encode = [&](auto& encoder) {
      encoder.encode(nullValue, encodedNull, kEncodeSize, true);
      encoder.encode(min, encodedMin, kEncodeSize, true);
      encoder.encode(max, encodedMax, kEncodeSize, true);
    };

    auto compare = [](char* left, char* right) {
      return std::memcmp(left, right, kEncodeSize);
    };

    // Nulls first: NULL < non-NULL.
    encode(ascNullsFirstEncoder_);
    ASSERT_LT(compare(encodedNull, encodedMin), 0);
    encode(descNullsFirstEncoder_);
    ASSERT_LT(compare(encodedNull, encodedMin), 0);

    // Nulls last: NULL > non-NULL.
    encode(ascNullsLastEncoder_);
    ASSERT_GT(compare(encodedNull, encodedMax), 0);
    encode(descNullsLastEncoder_);
    ASSERT_GT(compare(encodedNull, encodedMax), 0);

    // For float / double`s NaN.
    if (TypeLimits<T>::isFloat) {
      std::optional<T> nan = TypeLimits<T>::nan();
      char encodedNaN[kEncodeSize];

      ascNullsFirstEncoder_.encode(nan, encodedNaN, kEncodeSize, true);
      ascNullsFirstEncoder_.encode(max, encodedMax, kEncodeSize, true);
      ASSERT_GT(compare(encodedNaN, encodedMax), 0);

      ascNullsFirstEncoder_.encode(nan, encodedNaN, kEncodeSize, true);
      ascNullsFirstEncoder_.encode(nullValue, encodedNull, kEncodeSize, true);
      ASSERT_LT(compare(encodedNull, encodedNaN), 0);
    }
  }

  template <typename T>
  void testValidValueCompare() {
    constexpr uint32_t kEncodeSize = sizeof(T) + 1;
    std::optional<T> max = std::numeric_limits<T>::max();
    std::optional<T> min = TypeLimits<T>::min();
    std::optional<T> mid = TypeLimits<T>::mid();
    char encodedMax[kEncodeSize];
    char encodedMin[kEncodeSize];
    char encodedMid[kEncodeSize];
    auto encode = [&](auto& encoder) {
      encoder.encode(mid, encodedMid, kEncodeSize, true);
      encoder.encode(min, encodedMin, kEncodeSize, true);
      encoder.encode(max, encodedMax, kEncodeSize, true);
    };

    auto compare = [](char* left, char* right) {
      return std::memcmp(left, right, kEncodeSize);
    };

    encode(ascNullsFirstEncoder_);
    // ASC: min < mid < max.
    ASSERT_GT(compare(encodedMid, encodedMin), 0);
    ASSERT_LT(compare(encodedMid, encodedMax), 0);

    encode(descNullsFirstEncoder_);
    // DESC: max < mid < min.
    ASSERT_LT(compare(encodedMid, encodedMin), 0);
    ASSERT_GT(compare(encodedMid, encodedMax), 0);

    encode(ascNullsLastEncoder_);
    // ASC: min < mid < max.
    ASSERT_GT(compare(encodedMid, encodedMin), 0);
    ASSERT_LT(compare(encodedMid, encodedMax), 0);

    encode(descNullsLastEncoder_);
    // DESC: max < mid < min.
    ASSERT_LT(compare(encodedMid, encodedMin), 0);
    ASSERT_GT(compare(encodedMid, encodedMax), 0);
  }

  template <typename T>
  void testCompare() {
    testNullCompare<T>();
    testValidValueCompare<T>();
  }

  template <TypeKind Kind>
  void testFuzz() {
    using ValueDataType = typename TypeTraits<Kind>::NativeType;
    const int vectorSize = 1024;

    auto compare = [](char* left, char* right) {
      const auto result = std::memcmp(left, right, sizeof(ValueDataType) + 1);
      // Keeping the result of memory compare consistent with the result of
      // Vector`s compare method can facilitate ASSERT_EQ.
      return result < 0 ? -1 : (result > 0 ? 1 : 0);
    };

    auto test = [&](const Encoder& encoder) {
      TypePtr type = TypeTraits<Kind>::ImplType::create();
      VectorFuzzer fuzzer(
          {.vectorSize = vectorSize, .nullRatio = 0.1, .stringLength = 16},
          pool());

      CompareFlags compareFlag = {
          encoder.isNullsFirst(),
          encoder.isAscending(),
          false,
          CompareFlags::NullHandlingMode::kNullAsValue};
      SCOPED_TRACE(compareFlag.toString());
      const auto leftVector =
          std::dynamic_pointer_cast<FlatVector<ValueDataType>>(
              fuzzer.fuzzFlat(type, vectorSize));
      const auto rightVector =
          std::dynamic_pointer_cast<FlatVector<ValueDataType>>(
              fuzzer.fuzzFlat(type, vectorSize));

      char leftEncoded[sizeof(ValueDataType) + 1];
      char rightEncoded[sizeof(ValueDataType) + 1];

      for (auto i = 0; i < vectorSize; ++i) {
        const auto leftValue = leftVector->isNullAt(i)
            ? std::nullopt
            : std::optional<ValueDataType>(leftVector->valueAt(i));
        const auto rightValue = rightVector->isNullAt(i)
            ? std::nullopt
            : std::optional<ValueDataType>(rightVector->valueAt(i));
        if constexpr (is_string_kind(Kind)) {
          encoder.encode(leftValue, leftEncoded, 17, true);
          encoder.encode(rightValue, rightEncoded, 17, true);
        } else {
          encoder.encode(
              leftValue, leftEncoded, sizeof(ValueDataType) + 1, true);
          encoder.encode(
              rightValue, rightEncoded, sizeof(ValueDataType) + 1, true);
        }

        const auto result = compare(leftEncoded, rightEncoded);
        const auto expected =
            leftVector->compare(rightVector.get(), i, i, compareFlag).value();
        ASSERT_EQ(result, expected);
      }
    };

    test(ascNullsFirstEncoder_);
    test(ascNullsLastEncoder_);
    test(descNullsFirstEncoder_);
    test(descNullsLastEncoder_);
  }

  const Encoder& ascNullsFirstEncoder() const {
    return ascNullsFirstEncoder_;
  }

  const Encoder ascNullsLastEncoder() const {
    return ascNullsLastEncoder_;
  }

  const Encoder descNullsFirstEncoder() const {
    return descNullsFirstEncoder_;
  }

  const Encoder descNullsLastEncoder() const {
    return descNullsLastEncoder_;
  }

 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

 private:
  const Encoder ascNullsFirstEncoder_ = {true, true};
  const Encoder ascNullsLastEncoder_ = {true, false};
  const Encoder descNullsFirstEncoder_ = {false, true};
  const Encoder descNullsLastEncoder_ = {false, false};
};

TEST_F(KeyNormalizerTest, encode) {
  {
    uint64_t ascExpected = 0x8877665544332211;
    uint64_t descExpected = 0x778899aabbccddee;
    testEncode<uint64_t>(
        0x1122334455667788, (char*)&ascExpected, (char*)&descExpected);
  }

  {
    int64_t ascExpected = 0x8877665544332291;
    int64_t descExpected = 0x778899aabbccdd6e;
    testEncode<int64_t>(
        0x1122334455667788, (char*)&ascExpected, (char*)&descExpected);
  }
  {
    uint32_t ascExpected = 0x44332211;
    uint32_t descExpected = 0xbbccddee;
    testEncode<uint32_t>(0x11223344, (char*)&ascExpected, (char*)&descExpected);
  }
  {
    int32_t ascExpected = 0x44332291;
    int32_t descExpected = 0xbbccdd6e;
    testEncode<int32_t>(0x11223344, (char*)&ascExpected, (char*)&descExpected);
  }

  {
    uint16_t ascExpected = 0x2211;
    uint16_t descExpected = 0xddee;
    testEncode<uint16_t>(0x1122, (char*)&ascExpected, (char*)&descExpected);
  }
  {
    int16_t ascExpected = 0x2291;
    int16_t descExpected = 0xdd6e;
    testEncode<int16_t>(0x1122, (char*)&ascExpected, (char*)&descExpected);
  }

  {
    uint32_t ascExpected = 0x0050c3c7;
    uint32_t descExpected = 0xffaf3c38;
    testEncode<float>(100000.00, (char*)&ascExpected, (char*)&descExpected);
  }

  {
    uint64_t ascExpected = 0x00000000006af8c0;
    uint64_t descExpected = 0xffffffffff95073f;
    testEncode<double>(100000.00, (char*)&ascExpected, (char*)&descExpected);
  }

  {
    char ascExpected[16] = {
        -128, 0, 0, 0, 0, 0, 0, 10, 0, 0, 0, 0, 0, 0, 0, -56};
    char descExpected[16] = {
        127, -1, -1, -1, -1, -1, -1, -11, -1, -1, -1, -1, -1, -1, -1, 55};
    int128_t value = HugeInt::build(10, 200);
    testEncode<int128_t>(value, (char*)ascExpected, (char*)descExpected);
  }

  {
    Timestamp value = Timestamp(0x000000011223344, 0x000000011223344);
    uint64_t ascExpected[2];
    uint64_t descExpected[2];
    ascExpected[0] = 0x4433221100000080;
    ascExpected[1] = 0x4433221100000000;
    descExpected[0] = 0xbbccddeeffffff7f;
    descExpected[1] = 0xbbccddeeffffffff;
    testEncode<Timestamp>(value, (char*)ascExpected, (char*)descExpected);
  }
}

TEST_F(KeyNormalizerTest, encodeString) {
  constexpr uint32_t kEncodeSize = 13;
  StringView testValue = StringView("aaaaaabbbbbb");
  char expectedAsc[kEncodeSize] = "aaaaaabbbbbb";
  char expectedDesc[kEncodeSize];
  for (int i = 0; i < kEncodeSize - 1; ++i) {
    expectedDesc[i] = ~expectedAsc[i];
  }
  std::optional<StringView> nullValue = std::nullopt;
  std::optional<StringView> value = testValue;
  char encoded[kEncodeSize + 1];
  char nullFirst[kEncodeSize + 1];
  char nullLast[kEncodeSize + 1];
  memset(nullFirst, 0, kEncodeSize);
  memset(nullLast, 1, 1);
  memset(nullLast + 1, 0, kEncodeSize - 1);

  auto compare = [&](char* left, char* right) {
    return std::memcmp(left, right, kEncodeSize);
  };

  ascNullsFirstEncoder().encode(nullValue, encoded, kEncodeSize, true);
  ASSERT_EQ(compare(nullFirst, encoded), 0);
  ascNullsLastEncoder().encode(nullValue, encoded, kEncodeSize, true);
  ASSERT_EQ(compare(nullLast, encoded), 0);

  ascNullsFirstEncoder().encode(value, encoded, kEncodeSize, true);
  ASSERT_EQ(encoded[0], 1);
  ASSERT_EQ(std::memcmp(encoded + 1, expectedAsc, kEncodeSize - 1), 0);
  ascNullsLastEncoder().encode(value, encoded, kEncodeSize, true);
  ASSERT_EQ(encoded[0], 0);
  ASSERT_EQ(std::memcmp(encoded + 1, expectedAsc, kEncodeSize - 1), 0);
  descNullsFirstEncoder().encode(value, encoded, kEncodeSize, true);
  ASSERT_EQ(encoded[0], 1);
  ASSERT_EQ(std::memcmp(encoded + 1, expectedDesc, kEncodeSize - 1), 0);
  descNullsLastEncoder().encode(value, encoded, kEncodeSize, true);
  ASSERT_EQ(encoded[0], 0);
  ASSERT_EQ(std::memcmp(encoded + 1, expectedDesc, kEncodeSize - 1), 0);
}

TEST_F(KeyNormalizerTest, encodeStringOutOfLine) {
  // A string out of line in memory of its own, as in a vector, after bytes
  // that are not the header of a HashStringAllocator block.
  const std::string storage =
      std::string(4, '\0') + "a string too long to be inline";
  const StringView value(storage.data() + 4, storage.size() - 4);
  ASSERT_FALSE(value.isInline());

  // The encoding is the first bytes of the string.
  constexpr uint32_t kEncodeSize{16};
  char encoded[kEncodeSize];
  ascNullsFirstEncoder().encode(
      std::optional(value), encoded, kEncodeSize, false);
  ASSERT_EQ(
      std::string_view(encoded, kEncodeSize),
      std::string_view(value.data(), kEncodeSize));
}

// Fragments 'container' stringAllocator so 'text' spans multiple chunks (< 64B
// first chunk) and stores it at 'columnIndex' of 'row'.
void storeStringInPieces(
    RowContainer& container,
    char* row,
    column_index_t columnIndex,
    std::string_view text) {
  auto& allocator = container.stringAllocator();
  std::vector<HashStringAllocator::Header*> blocks;
  blocks.reserve(16);
  for (int i{0}; i < 16; ++i) {
    blocks.push_back(allocator.allocate(56));
  }
  for (size_t i{0}; i < blocks.size(); i += 2) {
    allocator.free(blocks[i]);
  }
  ByteOutputStream stream(&allocator);
  const auto position = allocator.newWrite(stream);
  stream.appendStringView(StringView(text.data(), text.size()));
  allocator.finishWrite(stream, 0);
  const StringView inPieces(
      reinterpret_cast<char*>(position.position),
      static_cast<int32_t>(text.size()));
  ASSERT_LT(HashStringAllocator::headerOf(inPieces.data())->size(), 64);
  *reinterpret_cast<StringView*>(
      row + container.columnAt(columnIndex).offset()) = inPieces;
}

std::vector<char*> storeRows(
    RowContainer& container,
    const RowVectorPtr& input) {
  std::vector<char*> rows(input->size());
  for (auto& row : rows) {
    row = container.newRow();
  }
  const SelectivityVector allRows(input->size());
  for (column_index_t col{0}; col < input->childrenSize(); ++col) {
    DecodedVector decoded(*input->childAt(col), allRows);
    container.store(decoded, folly::Range(rows.data(), rows.size()), col);
  }
  return rows;
}

bool packedPayloadEqual(const char* left, const char* right, uint32_t bytes) {
  const auto* leftWords = reinterpret_cast<const uint64_t*>(left);
  const auto* rightWords = reinterpret_cast<const uint64_t*>(right);
  const uint32_t numWords = bytes / NormalizedKeyLayout::kAlignment;
  for (uint32_t i{0}; i + 1 < numWords; ++i) {
    if (leftWords[i] != rightWords[i]) {
      return false;
    }
  }
  return (leftWords[numWords - 1] & ~uint64_t{0xFF}) ==
      (rightWords[numWords - 1] & ~uint64_t{0xFF});
}

int compareEntryWords(const char* left, const char* right, uint32_t bytes) {
  const auto* leftWords = reinterpret_cast<const uint64_t*>(left);
  const auto* rightWords = reinterpret_cast<const uint64_t*>(right);
  for (uint32_t i{0}; i < bytes / NormalizedKeyLayout::kAlignment; ++i) {
    if (leftWords[i] != rightWords[i]) {
      return leftWords[i] < rightWords[i] ? -1 : 1;
    }
  }
  return 0;
}

void assertPackedEntriesOrder(
    const RowContainer& container,
    const std::vector<char*>& rows,
    const NormalizedKeyLayout& layout,
    const char* entries) {
  for (size_t i{0}; i < rows.size(); ++i) {
    const char* entryI = entries + i * layout.entrySize;
    EXPECT_EQ(
        *reinterpret_cast<char* const*>(entryI + layout.normalizedBufferSize),
        rows[i]);
    for (size_t j{0}; j < rows.size(); ++j) {
      const char* entryJ = entries + j * layout.entrySize;
      const int expected =
          container.compareRows(rows[i], rows[j], layout.compareFlags);
      if (layout.hasCompleteKeysFooter &&
          packedPayloadEqual(entryI, entryJ, layout.normalizedBufferSize)) {
        EXPECT_EQ(layout.completeKeysAt(entryI), layout.completeKeysAt(entryJ));
      }
      const int wordCmp =
          compareEntryWords(entryI, entryJ, layout.normalizedBufferSize);
      if (wordCmp != 0) {
        EXPECT_EQ(wordCmp < 0, expected < 0);
        EXPECT_NE(expected, 0);
      } else {
        const uint32_t firstKey = layout.hasCompleteKeysFooter
            ? layout.completeKeysAt(entryI)
            : layout.firstTieBreakKey;
        int tieCmp{0};
        for (uint32_t k{firstKey}; k < layout.numKeys; ++k) {
          tieCmp =
              container.compare(rows[i], rows[j], k, layout.compareFlags[k]);
          if (tieCmp != 0) {
            break;
          }
        }
        EXPECT_EQ(tieCmp < 0, expected < 0);
        EXPECT_EQ(tieCmp == 0, expected == 0);
      }
    }
  }
}

TEST_F(KeyNormalizerTest, normalizeRowsStringInPieces) {
  // A string longer than the first piece of a write to the container's
  // allocator, and a layout whose key holds more than that piece.
  std::string text(200, '\0');
  for (auto i = 0; i < text.size(); ++i) {
    text[i] = static_cast<char>('a' + i % 26);
  }
  RowContainer container({VARCHAR()}, pool());
  const auto layout = NormalizedKeyLayout::generate(
      {VARCHAR()}, {false}, {CompareFlags{}}, 1'024, 64, {text.size()});

  // Two rows with the string: one stores it in one piece, the other in pieces.
  const auto rows = storeRows(
      container, makeRowVector({makeFlatVector<std::string>({text, text})}));
  storeStringInPieces(container, rows[1], 0, text);

  // Both rows normalize to the same key.
  std::vector<char> entries(2 * layout.entrySize);
  KeyNormalizer(layout).normalizeRows(container, rows, entries.data());
  ASSERT_EQ(
      std::string_view(entries.data(), layout.normalizedBufferSize),
      std::string_view(
          entries.data() + layout.entrySize, layout.normalizedBufferSize));
}

TEST_F(KeyNormalizerTest, encodeWithColumnNoNulls) {
  {
    uint64_t ascExpected = 0x8877665544332211;
    uint64_t descExpected = 0x778899aabbccddee;
    testEncodeWithColumnNoNulls<uint64_t>(
        0x1122334455667788, (char*)&ascExpected, (char*)&descExpected);
  }

  {
    int64_t ascExpected = 0x8877665544332291;
    int64_t descExpected = 0x778899aabbccdd6e;
    testEncodeWithColumnNoNulls<int64_t>(
        0x1122334455667788, (char*)&ascExpected, (char*)&descExpected);
  }
  {
    uint32_t ascExpected = 0x44332211;
    uint32_t descExpected = 0xbbccddee;
    testEncodeWithColumnNoNulls<uint32_t>(
        0x11223344, (char*)&ascExpected, (char*)&descExpected);
  }
  {
    int32_t ascExpected = 0x44332291;
    int32_t descExpected = 0xbbccdd6e;
    testEncodeWithColumnNoNulls<int32_t>(
        0x11223344, (char*)&ascExpected, (char*)&descExpected);
  }

  {
    uint16_t ascExpected = 0x2211;
    uint16_t descExpected = 0xddee;
    testEncodeWithColumnNoNulls<uint16_t>(
        0x1122, (char*)&ascExpected, (char*)&descExpected);
  }
  {
    int16_t ascExpected = 0x2291;
    int16_t descExpected = 0xdd6e;
    testEncodeWithColumnNoNulls<int16_t>(
        0x1122, (char*)&ascExpected, (char*)&descExpected);
  }

  {
    uint32_t ascExpected = 0x0050c3c7;
    uint32_t descExpected = 0xffaf3c38;
    testEncodeWithColumnNoNulls<float>(
        100000.00, (char*)&ascExpected, (char*)&descExpected);
  }

  {
    uint64_t ascExpected = 0x00000000006af8c0;
    uint64_t descExpected = 0xffffffffff95073f;
    testEncodeWithColumnNoNulls<double>(
        100000.00, (char*)&ascExpected, (char*)&descExpected);
  }

  {
    char ascExpected[16] = {
        -128, 0, 0, 0, 0, 0, 0, 10, 0, 0, 0, 0, 0, 0, 0, -56};
    char descExpected[16] = {
        127, -1, -1, -1, -1, -1, -1, -11, -1, -1, -1, -1, -1, -1, -1, 55};
    int128_t value = HugeInt::build(10, 200);
    testEncodeWithColumnNoNulls<int128_t>(
        value, (char*)ascExpected, (char*)descExpected);
  }

  {
    Timestamp value = Timestamp(0x000000011223344, 0x000000011223344);
    uint64_t ascExpected[2];
    uint64_t descExpected[2];
    ascExpected[0] = 0x4433221100000080;
    ascExpected[1] = 0x4433221100000000;
    descExpected[0] = 0xbbccddeeffffff7f;
    descExpected[1] = 0xbbccddeeffffffff;
    testEncodeWithColumnNoNulls<Timestamp>(
        value, (char*)ascExpected, (char*)descExpected);
  }
}

TEST_F(KeyNormalizerTest, compare) {
  testCompare<uint64_t>();
  testCompare<uint32_t>();
  testCompare<uint16_t>();
  testCompare<int64_t>();
  testCompare<int32_t>();
  testCompare<int16_t>();
  testCompare<int128_t>();
  testCompare<float>();
  testCompare<double>();
  testCompare<Timestamp>();
}

TEST_F(KeyNormalizerTest, fuzzySmallInt) {
  testFuzz<TypeKind::SMALLINT>();
}

TEST_F(KeyNormalizerTest, fuzzyInteger) {
  testFuzz<TypeKind::INTEGER>();
}

TEST_F(KeyNormalizerTest, fuzzyBigint) {
  testFuzz<TypeKind::BIGINT>();
}

TEST_F(KeyNormalizerTest, fuzzyHugeInt) {
  testFuzz<TypeKind::HUGEINT>();
}

TEST_F(KeyNormalizerTest, fuzzyReal) {
  testFuzz<TypeKind::REAL>();
}

TEST_F(KeyNormalizerTest, fuzzyDouble) {
  testFuzz<TypeKind::DOUBLE>();
}

TEST_F(KeyNormalizerTest, fuzzyTimestamp) {
  testFuzz<TypeKind::TIMESTAMP>();
}

TEST_F(KeyNormalizerTest, fuzzyStringView) {
  testFuzz<TypeKind::VARCHAR>();
}

TEST_F(KeyNormalizerTest, fuzzyBinary) {
  testFuzz<TypeKind::VARBINARY>();
}

TEST_F(KeyNormalizerTest, packedCompositeKeys) {
  // Composite keys with embedded NUL/0x01/0xFF bytes, shared prefixes, nulls,
  // long strings (> 4 KiB), and mixed ascending/descending sort orders.
  const std::string longA(5'000, 'a');
  const std::string longB = longA + "b";
  const std::string prefix14(14, 'k');
  const auto input = makeRowVector({
      makeNullableFlatVector<int64_t>(
          {std::nullopt, 1, 1, 1, 1, 1, 1, 1, 2, 2}),
      makeNullableFlatVector<std::string>({
          std::string("z"),
          std::nullopt,
          std::string(""),
          prefix14,
          prefix14 + std::string("\0", 1),
          prefix14 + std::string("\x01", 1),
          prefix14 + std::string("\xFF", 1),
          longA,
          longA,
          longB,
      }),
      makeNullableFlatVector<int64_t>(
          {10, 20, std::nullopt, 5, 4, 3, 2, 1, 9, 8}),
  });

  const auto& rowType = input->type()->asRow();
  RowContainer container(rowType.children(), {}, pool_.get());
  const auto rows = storeRows(container, input);

  std::vector<bool> hasNulls;
  std::vector<std::optional<uint32_t>> maxLens;
  for (column_index_t col{0}; col < rowType.size(); ++col) {
    hasNulls.push_back(container.columnHasNulls(col));
    if (is_string_kind(rowType.childAt(col)->kind())) {
      maxLens.emplace_back(container.columnStats(col).maxBytes());
    } else {
      maxLens.emplace_back(std::nullopt);
    }
  }

  for (const uint32_t maxKeyBytes : {16u, 56u, 128u}) {
    for (const bool ascending : {true, false}) {
      for (const bool nullsFirst : {true, false}) {
        const CompareFlags firstFlags{
            nullsFirst,
            ascending,
            false,
            CompareFlags::NullHandlingMode::kNullAsValue};
        const CompareFlags middleFlags{
            !nullsFirst,
            !ascending,
            false,
            CompareFlags::NullHandlingMode::kNullAsValue};
        for (const auto& compareFlags : std::vector<std::vector<CompareFlags>>{
                 {firstFlags, firstFlags, firstFlags},
                 {firstFlags, middleFlags, firstFlags}}) {
          const auto layout = NormalizedKeyLayout::generate(
              rowType.children(),
              hasNulls,
              compareFlags,
              maxKeyBytes,
              /*maxStringPrefixLength=*/16,
              maxLens,
              /*packed=*/true);
          ASSERT_TRUE(layout.packed);
          ASSERT_TRUE(layout.hasCompleteKeysFooter);

          std::vector<uint64_t> entryWords(
              rows.size() * layout.entrySize / sizeof(uint64_t), 0);
          auto* entries = reinterpret_cast<char*>(entryWords.data());
          KeyNormalizer(layout).normalizeRows(container, rows, entries);
          assertPackedEntriesOrder(container, rows, layout, entries);
        }
      }
    }
  }
}

TEST_F(KeyNormalizerTest, packedFixedWidthKeys) {
  // Fixed-width packed layout without footer (BOOLEAN + TINYINT + BIGINT),
  // exercising mixed ascending and descending orders.
  const auto fixedInput = makeRowVector({
      makeFlatVector<bool>({true, false, false, true}),
      makeFlatVector<int8_t>({-128, 127, -1, 0}),
      makeFlatVector<int64_t>({100, -5, 42, 42}),
  });
  const auto& fixedType = fixedInput->type()->asRow();
  RowContainer fixedContainer(fixedType.children(), {}, pool_.get());
  const auto fixedRows = storeRows(fixedContainer, fixedInput);

  const CompareFlags ascFlags{
      true, true, false, CompareFlags::NullHandlingMode::kNullAsValue};
  const CompareFlags descFlags{
      false, false, false, CompareFlags::NullHandlingMode::kNullAsValue};
  const std::vector<CompareFlags> flags{ascFlags, descFlags, ascFlags};
  const auto layout = NormalizedKeyLayout::generate(
      fixedType.children(),
      {false, false, false},
      flags,
      16,
      16,
      {std::nullopt, std::nullopt, std::nullopt},
      /*packed=*/true);
  ASSERT_TRUE(layout.packed);
  ASSERT_FALSE(layout.hasCompleteKeysFooter);
  ASSERT_FALSE(layout.hasNonNormalizedKey);

  std::vector<uint64_t> entryWords(
      fixedRows.size() * layout.entrySize / sizeof(uint64_t), 0);
  auto* entries = reinterpret_cast<char*>(entryWords.data());
  KeyNormalizer(layout).normalizeRows(fixedContainer, fixedRows, entries);
  assertPackedEntriesOrder(fixedContainer, fixedRows, layout, entries);
}

TEST_F(KeyNormalizerTest, packedNullableStringBoundary) {
  // Nullable VARCHAR with exact 1 payload byte left (maxInputBytes == 0):
  // col0 ("xxxxxxxxxxxxx") uses 14B in a 16B slot (payloadBytes = 15), leaving
  // 1 byte for col1's null marker. Non-null strings must still write the
  // non-null marker so they never collide with NULL under unmasked comparison.
  const std::string key13(13, 'x');
  const auto boundaryInput = makeRowVector({
      makeFlatVector<std::string>({key13, key13, key13}),
      makeNullableFlatVector<std::string>(
          {std::nullopt, std::string(""), std::string("hi")}),
  });
  const auto& boundaryType = boundaryInput->type()->asRow();
  RowContainer boundaryContainer(boundaryType.children(), {}, pool_.get());
  const auto boundaryRows = storeRows(boundaryContainer, boundaryInput);

  for (const bool ascending : {true, false}) {
    for (const bool nullsFirst : {true, false}) {
      const CompareFlags flags{
          nullsFirst,
          ascending,
          false,
          CompareFlags::NullHandlingMode::kNullAsValue};
      const std::vector<CompareFlags> compareFlags{flags, flags};
      const auto layout = NormalizedKeyLayout::generate(
          boundaryType.children(),
          {false, true},
          compareFlags,
          16,
          16,
          {13, 2},
          /*packed=*/true);
      ASSERT_TRUE(layout.packed);
      ASSERT_TRUE(layout.hasCompleteKeysFooter);
      ASSERT_EQ(layout.normalizedBufferSize, 16);

      std::vector<uint64_t> entryWords(
          boundaryRows.size() * layout.entrySize / sizeof(uint64_t), 0);
      auto* entries = reinterpret_cast<char*>(entryWords.data());
      KeyNormalizer(layout).normalizeRows(
          boundaryContainer, boundaryRows, entries);

      const char* nullEntry = entries;
      const char* emptyEntry = entries + layout.entrySize;
      const char* nonEmptyEntry = entries + 2 * layout.entrySize;
      EXPECT_EQ(layout.completeKeysAt(nullEntry), 2);
      EXPECT_EQ(layout.completeKeysAt(emptyEntry), 1);
      EXPECT_EQ(layout.completeKeysAt(nonEmptyEntry), 1);

      // NULL must differ from non-nulls in the payload bytes (before footer).
      EXPECT_FALSE(packedPayloadEqual(
          nullEntry, emptyEntry, layout.normalizedBufferSize));
      EXPECT_FALSE(packedPayloadEqual(
          nullEntry, nonEmptyEntry, layout.normalizedBufferSize));
      assertPackedEntriesOrder(
          boundaryContainer, boundaryRows, layout, entries);
    }
  }
}

TEST_F(KeyNormalizerTest, packedMultiPieceEscapeBoundary) {
  // Truncated multi-piece strings (> 64B across multiple HashStringAllocator
  // chunks) with 0x00 / 0x01 escape bytes straddling the 63-byte payload
  // boundary of a 64B packed slot.
  const std::string base62(62, 'p');
  const std::vector<std::string> texts = {
      base62 + std::string("\0", 1) + std::string(140, 'a'),
      base62 + std::string("\x01", 1) + std::string(140, 'a'),
      base62 + std::string("\x02", 1) + std::string(140, 'a'),
      base62 + std::string(141, 'a'),
  };
  const auto input = makeRowVector({
      makeFlatVector<std::string>(texts),
      makeFlatVector<int64_t>({40, 30, 20, 10}),
  });
  const auto& rowType = input->type()->asRow();
  RowContainer container(rowType.children(), {}, pool_.get());
  const auto rows = storeRows(container, input);
  for (size_t i{0}; i < texts.size(); ++i) {
    storeStringInPieces(container, rows[i], 0, texts[i]);
  }

  for (const bool ascending : {true, false}) {
    const CompareFlags strFlags{
        true, ascending, false, CompareFlags::NullHandlingMode::kNullAsValue};
    const CompareFlags intFlags{
        false, !ascending, false, CompareFlags::NullHandlingMode::kNullAsValue};
    const auto layout = NormalizedKeyLayout::generate(
        rowType.children(),
        {false, false},
        {strFlags, intFlags},
        /*maxNormalizedKeySize=*/64,
        /*maxStringPrefixLength=*/16,
        {203, std::nullopt},
        /*packed=*/true);
    ASSERT_TRUE(layout.packed);
    ASSERT_TRUE(layout.hasCompleteKeysFooter);
    ASSERT_EQ(layout.normalizedBufferSize, 64);

    std::vector<uint64_t> entryWords(
        rows.size() * layout.entrySize / sizeof(uint64_t), 0);
    auto* entries = reinterpret_cast<char*>(entryWords.data());
    KeyNormalizer(layout).normalizeRows(container, rows, entries);
    for (size_t i{0}; i < rows.size(); ++i) {
      EXPECT_EQ(layout.completeKeysAt(entries + i * layout.entrySize), 0);
    }
    assertPackedEntriesOrder(container, rows, layout, entries);
  }
}

} // namespace facebook::velox::exec::test
