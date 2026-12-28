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
#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <limits>
#include <numeric>
#include <optional>
#include <queue>
#include <span>
#include <type_traits>
#include <vector>

#include "folly/container/F14Map.h"
#include "velox/common/base/BitUtil.h"
#include "velox/dwio/nimble/common/Buffer.h"
#include "velox/dwio/nimble/common/Exceptions.h"
#include "velox/dwio/nimble/common/Varint.h"
#include "velox/dwio/nimble/common/Vector.h"
#include "velox/dwio/nimble/encodings/ConstantEncoding.h"
#include "velox/dwio/nimble/encodings/common/Encoding.h"
#include "velox/dwio/nimble/encodings/common/EncodingPrimitives.h"
#include "velox/dwio/nimble/encodings/selection/EncodingSelection.h"

namespace facebook::nimble {

namespace detail {

// Decodes the symbols of a Huffman stream with a lookup table, for
// HuffmanEncoding and HuffmanEncodingView. A symbol is the index of its value
// in the alphabet of the stream. Does not own the table and the stream.
class HuffmanDecoder {
 public:
  // The longest code, so the most bits that index a decode table.
  static constexpr uint8_t kMaxCodeBits{12};

  // The entry of a lookahead, the next tableLog bits of the stream, which index
  // the decode table. Bits 0 to 3 hold the length of the code that the
  // lookahead starts with, or 0 if it starts no code, and the bits from 12 its
  // symbol. A view can add what a skip needs to pass every whole symbol in the
  // lookahead at once: their total length in bits 4 to 7 and their number in
  // bits 8 to 11. The length sits in the low bits, so a decode step masks it
  // without a shift.
  using Entry = uint32_t;
  static constexpr uint32_t kLengthMask{0xf};
  static constexpr uint32_t kWholeSymbolBitsShift{4};
  static constexpr uint32_t kNumWholeSymbolsShift{8};
  static constexpr uint32_t kSymbolShift{12};
  static_assert(kMaxCodeBits <= kLengthMask);

  static uint32_t symbolOf(Entry entry) {
    return entry >> kSymbolShift;
  }

  static uint32_t lengthOf(Entry entry) {
    return entry & kLengthMask;
  }

  static uint32_t numWholeSymbolsOf(Entry entry) {
    return (entry >> kNumWholeSymbolsShift) & kLengthMask;
  }

  static uint32_t wholeSymbolBitsOf(Entry entry) {
    return (entry >> kWholeSymbolBitsShift) & kLengthMask;
  }

  // Fills 'table' with the entries of the canonical code whose symbols have the
  // given code lengths, at most 'tableLog'. Leaves bits 4 to 11 of each at 0.
  static void buildTable(
      const uint8_t* lengths,
      uint32_t symbolCount,
      uint8_t tableLog,
      Vector<Entry>& table) {
    NIMBLE_CHECK_LE(tableLog, kMaxCodeBits);
    table.resize(1u << tableLog);
    std::fill(table.begin(), table.end(), Entry{0});

    // Number of symbols assigned to each code length, indexed by bit length.
    std::array<uint16_t, kMaxCodeBits + 1> counts{};
    for (uint32_t symbol = 0; symbol < symbolCount; ++symbol) {
      NIMBLE_CHECK_GT(lengths[symbol], 0);
      NIMBLE_CHECK_LE(lengths[symbol], tableLog);
      ++counts[lengths[symbol]];
    }
    std::array<uint16_t, kMaxCodeBits + 1> nextCode{};
    uint16_t code = 0;
    for (uint8_t bits = 1; bits <= tableLog; ++bits) {
      code = static_cast<uint16_t>((code + counts[bits - 1]) << 1);
      nextCode[bits] = code;
    }
    for (uint32_t symbol = 0; symbol < symbolCount; ++symbol) {
      const uint8_t bits = lengths[symbol];
      const uint16_t reversed = reverseBits(nextCode[bits]++, bits);
      const Entry entry = (symbol << kSymbolShift) | bits;
      for (uint32_t slot = reversed; slot < table.size(); slot += 1u << bits) {
        table[slot] = entry;
      }
    }
  }

  // Converts canonical MSB-first codes to Nimble's LSB-first bitstream order.
  static uint16_t reverseBits(uint16_t value, uint8_t bits) {
    uint16_t reversed = 0;
    for (uint8_t i = 0; i < bits; ++i) {
      reversed = static_cast<uint16_t>((reversed << 1) | (value & 1));
      value >>= 1;
    }
    return reversed;
  }

  HuffmanDecoder() = default;

  // Decodes 'stream', which holds 'streamBytes' bytes with the decoder padding,
  // with 'table', which holds 2^tableLog entries.
  HuffmanDecoder(
      const Entry* table,
      uint8_t tableLog,
      const uint8_t* stream,
      uint32_t streamBytes)
      : table_{table},
        tableLog_{tableLog},
        mask_{(1u << tableLog) - 1},
        stream_{stream},
        streamBytes_{streamBytes} {
    // The stream ends with 4 bytes of decoder padding.
    NIMBLE_CHECK_FILE_GE(
        streamBytes, sizeof(uint32_t), "Huffman stream is missing its padding");
    maxBitOffset_ = static_cast<uint64_t>(streamBytes - sizeof(uint32_t)) * 8;
  }

  // Decodes up to 'count' symbols from 'bitOffset' and passes each to
  // 'consume', which returns false to stop after it. Returns the bit offset
  // past the last symbol that it decodes.
  template <typename Consume>
  uint32_t decode(uint32_t bitOffset, uint32_t count, Consume&& consume) const {
    if (count == 0) {
      return bitOffset;
    }
    return forEachLookahead(
        bitOffset,
        [](Entry entry) { return lengthOf(entry); },
        [&](Entry entry) { return consume(symbolOf(entry)) && --count > 0; });
  }

  // Returns the bit offset past 'count' symbols from 'bitOffset'. With
  // kMultiSymbolSkips, which needs bits 4 to 11 of the entries, passes every
  // whole symbol of a lookahead at once while they are no more than the symbols
  // left.
  template <bool kMultiSymbolSkips>
  uint32_t skip(uint32_t bitOffset, uint32_t count) const {
    if constexpr (!kMultiSymbolSkips) {
      return decode(bitOffset, count, [](uint32_t) { return true; });
    } else {
      if (count == 0) {
        return bitOffset;
      }
      return forEachLookahead(
          bitOffset,
          [&](Entry entry) {
            return numWholeSymbolsOf(entry) <= count ? wholeSymbolBitsOf(entry)
                                                     : lengthOf(entry);
          },
          [&](Entry entry) {
            count -= numWholeSymbolsOf(entry) <= count
                ? numWholeSymbolsOf(entry)
                : 1;
            return count > 0;
          });
    }
  }

 private:
  // Visits the entries of the lookaheads from 'bitOffset' on. 'numBitsOf'
  // returns the bits to move past an entry, 0 for a lookahead that starts no
  // code. 'consume' then takes the entry and returns whether to go on with the
  // next one. Returns the bit offset past the last one. Loads 8 stream bytes at
  // a time, and checks the stream bounds once per load and the codes and the
  // end of the data once per call.
  template <typename NumBitsOf, typename Consume>
  uint32_t forEachLookahead(
      uint32_t bitOffset,
      NumBitsOf&& numBitsOf,
      Consume&& consume) const {
    // Local copies, which the writes of 'consume' cannot alias.
    const Entry* const table = table_;
    const uint32_t tableLog = tableLog_;
    const uint32_t mask = mask_;
    bool hasInvalidCode{false};
    bool more{true};
    do {
      uint64_t window;
      uint32_t availableBits = load(bitOffset, window);
      // Every lookahead lies in the loaded bits.
      do {
        const auto entry = table[window & mask];
        const uint32_t numBits = numBitsOf(entry);
        hasInvalidCode |= numBits == 0;
        window >>= numBits;
        availableBits -= numBits;
        bitOffset += numBits;
        more = consume(entry);
      } while (more && availableBits >= tableLog);
    } while (more);
    NIMBLE_CHECK_FILE(!hasInvalidCode, "Invalid Huffman code");
    // A valid stream ends its last symbol before the decoder padding.
    NIMBLE_CHECK_FILE_LE(
        bitOffset,
        maxBitOffset_,
        "Huffman symbol starts past the end of the stream");
    return bitOffset;
  }

  // Loads the stream bits from 'bitOffset' into the low bits of 'window' and
  // returns their number, at least 25, so at least kMaxCodeBits. Loads 8 bytes
  // where the stream holds them and the bytes up to its end otherwise. The 4
  // bytes of decoder padding at the end of the stream keep the load of any
  // symbol of a valid stream in bounds.
  uint32_t load(uint32_t bitOffset, uint64_t& window) const {
    const uint32_t byteOffset = bitOffset >> 3;
    if (byteOffset + sizeof(uint64_t) <= streamBytes_) [[likely]] {
      std::memcpy(&window, stream_ + byteOffset, sizeof(window));
      window >>= bitOffset & 7;
      return 64 - (bitOffset & 7);
    }
    NIMBLE_CHECK_FILE_LE(
        byteOffset + sizeof(uint32_t),
        streamBytes_,
        "Huffman symbol starts past the end of the stream");
    const uint32_t numBytes = streamBytes_ - byteOffset;
    window = 0;
    std::memcpy(&window, stream_ + byteOffset, numBytes);
    window >>= bitOffset & 7;
    return numBytes * 8 - (bitOffset & 7);
  }

  const Entry* table_{nullptr};
  uint8_t tableLog_{0};
  // Selects the tableLog_ low bits of a window, the index in the table.
  uint32_t mask_{0};
  const uint8_t* stream_{nullptr};
  uint32_t streamBytes_{0};
  // Bit offset of the decoder padding, past every symbol of a valid stream.
  uint64_t maxBitOffset_{0};
};

} // namespace detail

/// Canonical Huffman encoding for integral values. The bitstream preserves row
/// order and stores a bit offset every 256 rows for bounded random access.
///
/// Wire format:
///   EncodingPrefix:
///     1 byte: EncodingType::Huffman
///     1 byte: DataType
///     4 bytes or varint: row count
///   varint: symbol count (N)
///   1 byte: maximum code length / decode-table log
///   N * sizeof(physicalType) bytes: symbol alphabet
///   N bytes: canonical Huffman code lengths, indexed by alphabet position
///   varint: checkpoint count (C), ceil(row count / 256)
///   C varints: delta-encoded bit offsets into the encoded symbol stream
///   varint: encoded symbol stream size, including decoder padding
///   variable bytes: LSB-first encoded symbol stream
///   4 zero bytes: decoder lookahead padding, included in the stream size
///
/// Codes are reconstructed canonically from the code lengths. Decoding a code
/// produces an alphabet index; alphabet[index] is the original integral value.
template <typename T>
class HuffmanEncoding final
    : public TypedEncoding<T, typename TypeTraits<T>::physicalType> {
 public:
  using cppDataType = T;
  using physicalType = typename TypeTraits<T>::physicalType;

  static constexpr uint32_t kCheckpointStride{256};
  // OpenZL's standard Huffman codec supports 256 symbols with a maximum
  // 12-bit table. Its Large Huffman codec supports 65,536 symbols with a
  // maximum 20-bit table and length-limits deeper trees. Nimble keeps the
  // 12-bit table and supports up to 4,096 integral symbols, length-limiting the
  // tree to kMaxCodeBits so a skewed distribution never requires a deeper tree.
  static constexpr uint32_t kMaxSymbols{4096};
  static constexpr uint8_t kMaxCodeBits{detail::HuffmanDecoder::kMaxCodeBits};

  // Working maximum tree depth for the encoder. Leaves deeper than this are
  // capped so per-symbol lengths always fit uint8_t; overflow beyond
  // kMaxCodeBits is repaired into a valid length-limited prefix code.
  static constexpr uint8_t kMaxTreeDepth{64};

  HuffmanEncoding(
      velox::memory::MemoryPool& pool,
      std::string_view data,
      const std::function<void*(uint32_t)>& /*stringBufferFactory*/ = nullptr,
      const Encoding::Options& options = {});

  void reset() final {
    currentRow_ = 0;
    cursorRow_ = 0;
    cursorBitOffset_ = 0;
  }

  void skip(uint32_t rowCount) final {
    NIMBLE_CHECK_LE(rowCount, this->rowCount_ - currentRow_);
    currentRow_ += rowCount;
  }

  void materialize(uint32_t rowCount, void* buffer) final;

  template <typename DecoderVisitor>
  void readWithVisitor(DecoderVisitor& visitor, ReadWithVisitorParams& params) {
    detail::readWithVisitorSlow(
        visitor,
        params,
        [&](auto count) { skip(count); },
        [&] {
          seekCursor();
          ++currentRow_;
          return decodeNext();
        });
  }

  /// Emits a Constant encoding when 'values' holds one distinct value, which
  /// has no Huffman code.
  static std::string_view encode(
      EncodingSelection<physicalType>& selection,
      std::span<const physicalType> values,
      Buffer& buffer,
      const Encoding::Options& options = {});

  static std::optional<uint64_t> estimateSize(
      std::span<const physicalType> values,
      const Statistics<physicalType>& statistics,
      const Encoding::Options& options = {});

 private:
  // Temporary encoder tree. Child fields index nodes_; leaves have no children
  // and internal nodes have no symbol.
  struct TreeNode {
    uint64_t frequency;
    int32_t left;
    int32_t right;
    int32_t symbol;

    // Declaring the explicit constructor below removes the implicit default
    // constructor; keep TreeNode default-constructible because
    // Vector<TreeNode>'s debug-only placeholder_ member (see Vector.h) odr-uses
    // it under mode/dev.
    TreeNode() = default;

    // Explicit constructor so emplace_back() works under compilers that do not
    // apply parenthesized aggregate initialization (P0960) inside construct_at
    // / placement-new (e.g. the OSS GCC build).
    TreeNode(uint64_t frequency, int32_t left, int32_t right, int32_t symbol)
        : frequency(frequency), left(left), right(right), symbol(symbol) {}
  };

  struct QueueEntry {
    uint64_t frequency;
    int32_t node;

    // Explicit constructor keeps priority_queue::emplace() working on OSS GCC
    // versions that do not apply parenthesized aggregate initialization here.
    QueueEntry(uint64_t frequency, int32_t node)
        : frequency(frequency), node(node) {}

    bool operator>(const QueueEntry& other) const {
      // Node order makes equal-frequency trees deterministic.
      return frequency != other.frequency ? frequency > other.frequency
                                          : node > other.node;
    }
  };

  // Derive leaf depths for canonical code construction. Depths are clamped at
  // kMaxTreeDepth so lengths stay within uint8_t even for degenerate trees; the
  // caller length-limits any leaf deeper than kMaxCodeBits into a valid code.
  template <typename NodeContainer, typename LengthContainer>
  static void assignCodeLengths(
      const NodeContainer& nodes,
      int32_t node,
      uint8_t depth,
      LengthContainer& lengths) {
    if (nodes[node].symbol >= 0) {
      lengths[nodes[node].symbol] = std::max<uint8_t>(1, depth);
      return;
    }
    const uint8_t childDepth =
        depth < kMaxTreeDepth ? static_cast<uint8_t>(depth + 1) : kMaxTreeDepth;
    assignCodeLengths(nodes, nodes[node].left, childDepth, lengths);
    assignCodeLengths(nodes, nodes[node].right, childDepth, lengths);
  }

  template <
      typename FrequencyContainer,
      typename NodeContainer,
      typename LengthContainer>
  static void buildCodeLengths(
      const FrequencyContainer& frequencies,
      NodeContainer& nodes,
      LengthContainer& lengths) {
    std::priority_queue<
        QueueEntry,
        std::vector<QueueEntry>,
        std::greater<QueueEntry>>
        queue;
    for (uint32_t symbol = 0; symbol < frequencies.size(); ++symbol) {
      nodes.emplace_back(
          frequencies[symbol], -1, -1, static_cast<int32_t>(symbol));
      queue.emplace(frequencies[symbol], static_cast<int32_t>(symbol));
    }
    while (queue.size() > 1) {
      const auto left = queue.top();
      queue.pop();
      const auto right = queue.top();
      queue.pop();
      const auto node = static_cast<int32_t>(nodes.size());
      nodes.emplace_back(
          left.frequency + right.frequency, left.node, right.node, -1);
      queue.emplace(left.frequency + right.frequency, node);
    }
    assignCodeLengths(nodes, queue.top().node, 0, lengths);
  }

  // Moves the decode cursor to currentRow_, decoding forward from the cursor
  // when it is in the same checkpoint interval and behind currentRow_, and from
  // currentRow_'s checkpoint otherwise.
  void seekCursor();

  // Decodes the value at the cursor and moves the cursor past it.
  physicalType decodeNext();

  // Decodes 'count' symbols from the cursor, passes the alphabet index of each
  // to 'consume' and moves the cursor past them.
  template <typename Consume>
  void decodeSymbols(uint32_t count, Consume&& consume);

  Vector<physicalType> alphabet_;
  Vector<detail::HuffmanDecoder::Entry> decodeTable_;
  Vector<uint32_t> checkpoints_;
  // Decodes the stream with decodeTable_.
  detail::HuffmanDecoder decoder_;
  uint32_t currentRow_{0};
  // Row and stream bit offset of the next value the cursor decodes. Sequential
  // reads continue from it instead of restarting at a checkpoint for each row.
  uint32_t cursorRow_{0};
  uint32_t cursorBitOffset_{0};
};

template <typename T>
HuffmanEncoding<T>::HuffmanEncoding(
    velox::memory::MemoryPool& pool,
    std::string_view data,
    const std::function<void*(uint32_t)>&,
    const Encoding::Options& options)
    : TypedEncoding<T, physicalType>{pool, data, options},
      alphabet_{&pool},
      decodeTable_{&pool},
      checkpoints_{&pool} {
  static_assert(
      std::is_integral_v<physicalType> && !std::is_same_v<physicalType, bool>);

  const char* pos = data.data() + this->dataOffset();
  const uint32_t symbolCount = varint::readVarint32(&pos);
  const auto tableLog = static_cast<uint8_t>(encoding::readChar(pos));
  NIMBLE_CHECK_GE(symbolCount, 2);
  NIMBLE_CHECK_LE(symbolCount, kMaxSymbols);
  NIMBLE_CHECK_LE(tableLog, kMaxCodeBits);

  alphabet_.resize(symbolCount);
  std::memcpy(alphabet_.data(), pos, symbolCount * sizeof(physicalType));
  pos += symbolCount * sizeof(physicalType);

  const auto* lengths = reinterpret_cast<const uint8_t*>(pos);
  pos += symbolCount;
  detail::HuffmanDecoder::buildTable(
      lengths, symbolCount, tableLog, decodeTable_);

  const uint32_t checkpointCount = varint::readVarint32(&pos);
  NIMBLE_CHECK_EQ(
      checkpointCount,
      velox::bits::divRoundUp(this->rowCount_, kCheckpointStride));
  checkpoints_.resize(checkpointCount);
  uint32_t bitOffset = 0;
  for (uint32_t i = 0; i < checkpointCount; ++i) {
    bitOffset += varint::readVarint32(&pos);
    checkpoints_[i] = bitOffset;
  }
  const uint32_t bitstreamBytes = varint::readVarint32(&pos);
  decoder_ = detail::HuffmanDecoder{
      decodeTable_.data(),
      tableLog,
      reinterpret_cast<const uint8_t*>(pos),
      bitstreamBytes};
}

template <typename T>
void HuffmanEncoding<T>::seekCursor() {
  if (cursorRow_ == currentRow_) {
    return;
  }
  const uint32_t checkpointRow = currentRow_ - currentRow_ % kCheckpointStride;
  if (cursorRow_ > currentRow_ || cursorRow_ < checkpointRow) {
    cursorRow_ = checkpointRow;
    cursorBitOffset_ = checkpoints_[currentRow_ / kCheckpointStride];
  }
  decodeSymbols(currentRow_ - cursorRow_, [](uint32_t) {});
}

template <typename T>
template <typename Consume>
void HuffmanEncoding<T>::decodeSymbols(uint32_t count, Consume&& consume) {
  cursorBitOffset_ =
      decoder_.decode(cursorBitOffset_, count, [&](uint32_t symbol) {
        consume(symbol);
        return true;
      });
  cursorRow_ += count;
}

template <typename T>
typename HuffmanEncoding<T>::physicalType HuffmanEncoding<T>::decodeNext() {
  physicalType value{};
  decodeSymbols(1, [&](uint32_t symbol) { value = alphabet_[symbol]; });
  return value;
}

template <typename T>
void HuffmanEncoding<T>::materialize(uint32_t rowCount, void* buffer) {
  NIMBLE_DCHECK_LE(currentRow_ + rowCount, this->rowCount_);
  if (rowCount == 0) {
    return;
  }
  seekCursor();
  auto* output = static_cast<physicalType*>(buffer);
  const physicalType* alphabet = alphabet_.data();
  decodeSymbols(
      rowCount, [&](uint32_t symbol) { *output++ = alphabet[symbol]; });
  currentRow_ += rowCount;
}

template <typename T>
std::optional<uint64_t> HuffmanEncoding<T>::estimateSize(
    std::span<const physicalType> values,
    const Statistics<physicalType>& statistics,
    const Encoding::Options& options) {
  if (values.size() < 2) {
    return std::nullopt;
  }
  const auto& uniqueCounts = statistics.uniqueCounts();
  if (!uniqueCounts.has_value() || uniqueCounts->size() < 2 ||
      uniqueCounts->size() > kMaxSymbols) {
    return std::nullopt;
  }

  // No depth gate here: encode() length-limits instead of failing, so there is
  // nothing for the estimator to decline. Building the tree just to check depth
  // would be pure cost — the estimate below is derived from uniqueCounts, not
  // from the code lengths.
  uint64_t encodedBits = 0;
  const uint64_t rowsMinusOne = values.size() - 1;
  for (const auto& [value, count] : uniqueCounts.value()) {
    (void)value;
    encodedBits += count * velox::bits::bitsRequired(rowsMinusOne / count);
  }
  const uint64_t checkpoints =
      velox::bits::divRoundUp(values.size(), kCheckpointStride);
  const uint64_t bitstreamBytes = (encodedBits + 7) / 8 + 4;
  return EncodingPrefix::serializedSize(
             values.size(), options.useVarintRowCount) +
      varint::varintSize(uniqueCounts->size()) + 1 +
      uniqueCounts->size() * sizeof(physicalType) + uniqueCounts->size() +
      varint::varintSize(checkpoints) + checkpoints * 2 +
      varint::varintSize(bitstreamBytes) + bitstreamBytes;
}

template <typename T>
std::string_view HuffmanEncoding<T>::encode(
    EncodingSelection<physicalType>& selection,
    std::span<const physicalType> values,
    Buffer& buffer,
    const Encoding::Options& options) {
  static_assert(
      std::is_integral_v<physicalType> && !std::is_same_v<physicalType, bool>);
  if (values.empty()) {
    NIMBLE_INCOMPATIBLE_ENCODING("Huffman encoding cannot be empty");
  }

  auto* pool = &buffer.getMemoryPool();
  folly::F14FastMap<physicalType, uint32_t> symbolByValue;
  Vector<physicalType> alphabet{pool};
  Vector<uint32_t> frequencies{pool};
  for (const auto value : values) {
    auto [it, inserted] =
        symbolByValue.emplace(value, static_cast<uint32_t>(alphabet.size()));
    if (inserted) {
      if (alphabet.size() >= kMaxSymbols) {
        NIMBLE_INCOMPATIBLE_ENCODING(
            "Huffman encoding supports at most {} symbols", kMaxSymbols);
      }
      alphabet.push_back(value);
      frequencies.push_back(0);
    }
    ++frequencies[it->second];
  }
  if (alphabet.size() < 2) {
    // The reader requires at least two symbols. Selection never picks Huffman
    // here, since estimateSize() declines it, but replaying a Huffman layout on
    // a slice or a later chunk can pass a single symbol. MainlyConstant falls
    // back to Constant for all-common data the same way.
    return ConstantEncoding<T>::encode(selection, values, buffer, options);
  }

  Vector<TreeNode> nodes{pool};
  Vector<uint8_t> lengths{pool, alphabet.size()};
  buildCodeLengths(frequencies, nodes, lengths);
  uint8_t maxLen = *std::max_element(lengths.begin(), lengths.end());

  // Length-limit the code so no code exceeds kMaxCodeBits. A Huffman tree can
  // produce codes deeper than kMaxCodeBits for skewed distributions; fold the
  // overflow into kMaxCodeBits, repair the Kraft sum so the canonical code
  // stays a valid prefix code, then reassign lengths by frequency. When the
  // tree already fits, the optimal tree-derived lengths are kept as-is.
  if (maxLen > kMaxCodeBits) {
    constexpr uint8_t L = kMaxCodeBits;

    // Symbols per code length, indexed by bit length (0..maxLen).
    std::array<uint32_t, kMaxTreeDepth + 1> blCount{};
    for (const auto length : lengths) {
      ++blCount[length];
    }

    // Fold every overlong code down to length L.
    for (uint8_t len = L + 1; len <= maxLen; ++len) {
      blCount[L] += blCount[len];
      blCount[len] = 0;
    }

    // Repair the Kraft sum: while it exceeds the L-bit code space, lengthen the
    // deepest available code by one bit. Each move reduces the sum by
    // 2^(L-d-1); it terminates because N <= 2^L guarantees a valid assignment.
    uint64_t kraft = 0;
    for (uint8_t len = 1; len <= L; ++len) {
      kraft += static_cast<uint64_t>(blCount[len]) << (L - len);
    }
    const uint64_t kraftMax = 1ULL << L;
    while (kraft > kraftMax) {
      uint8_t d = L - 1;
      while (d >= 1 && blCount[d] == 0) {
        --d;
      }
      --blCount[d];
      ++blCount[d + 1];
      kraft -= 1ULL << (L - d - 1);
    }

    // Reassign lengths so the most frequent symbols get the shortest codes,
    // matching the repaired length distribution. Ties break on symbol index so
    // the assignment is deterministic.
    Vector<uint32_t> order{pool, alphabet.size()};
    std::iota(order.begin(), order.end(), 0u);
    std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
      return frequencies[a] != frequencies[b] ? frequencies[a] > frequencies[b]
                                              : a < b;
    });
    size_t index = 0;
    for (uint8_t len = 1; len <= L; ++len) {
      for (uint32_t remaining = blCount[len]; remaining > 0; --remaining) {
        lengths[order[index++]] = len;
      }
    }
    maxLen = L;
  }
  const uint8_t tableLog = maxLen;

  // Number of symbols assigned to each code length, indexed by bit length.
  std::array<uint16_t, kMaxCodeBits + 1> counts{};
  for (const auto length : lengths) {
    ++counts[length];
  }
  std::array<uint16_t, kMaxCodeBits + 1> nextCode{};
  uint16_t code = 0;
  for (uint8_t bits = 1; bits <= tableLog; ++bits) {
    code = static_cast<uint16_t>((code + counts[bits - 1]) << 1);
    nextCode[bits] = code;
  }
  Vector<uint16_t> codes{pool, alphabet.size()};
  for (size_t symbol = 0; symbol < alphabet.size(); ++symbol) {
    codes[symbol] = detail::HuffmanDecoder::reverseBits(
        nextCode[lengths[symbol]]++, lengths[symbol]);
  }

  Vector<uint32_t> checkpoints{pool};
  Vector<uint8_t> bitstream{pool};
  uint64_t bitBuffer = 0;
  uint32_t bufferedBits = 0;
  uint32_t totalBits = 0;
  for (size_t row = 0; row < values.size(); ++row) {
    if (row % kCheckpointStride == 0) {
      checkpoints.push_back(totalBits);
    }
    const auto symbol = symbolByValue.at(values[row]);
    bitBuffer |= static_cast<uint64_t>(codes[symbol]) << bufferedBits;
    bufferedBits += lengths[symbol];
    totalBits += lengths[symbol];
    while (bufferedBits >= 8) {
      bitstream.push_back(static_cast<uint8_t>(bitBuffer));
      bitBuffer >>= 8;
      bufferedBits -= 8;
    }
  }
  if (bufferedBits != 0) {
    bitstream.push_back(static_cast<uint8_t>(bitBuffer));
  }
  bitstream.resize(bitstream.size() + 4, 0);

  uint32_t checkpointBytes = 0;
  uint32_t previousCheckpoint = 0;
  for (const auto checkpoint : checkpoints) {
    checkpointBytes += varint::varintSize(checkpoint - previousCheckpoint);
    previousCheckpoint = checkpoint;
  }
  const uint64_t encodedSize =
      Encoding::serializePrefixSize(values.size(), options.useVarintRowCount) +
      varint::varintSize(alphabet.size()) + 1 +
      alphabet.size() * sizeof(physicalType) + lengths.size() +
      varint::varintSize(checkpoints.size()) + checkpointBytes +
      varint::varintSize(bitstream.size()) + bitstream.size();
  NIMBLE_CHECK_LE(encodedSize, std::numeric_limits<uint32_t>::max());
  const auto size = static_cast<uint32_t>(encodedSize);
  char* start = buffer.reserve(size);
  char* pos = start;
  Encoding::serializePrefix(
      EncodingType::Huffman,
      TypeTraits<T>::dataType,
      values.size(),
      options.useVarintRowCount,
      pos);
  varint::writeVarint(alphabet.size(), &pos);
  encoding::writeChar(tableLog, pos);
  std::memcpy(pos, alphabet.data(), alphabet.size() * sizeof(physicalType));
  pos += alphabet.size() * sizeof(physicalType);
  std::memcpy(pos, lengths.data(), lengths.size());
  pos += lengths.size();
  varint::writeVarint(checkpoints.size(), &pos);
  previousCheckpoint = 0;
  for (const auto checkpoint : checkpoints) {
    varint::writeVarint(checkpoint - previousCheckpoint, &pos);
    previousCheckpoint = checkpoint;
  }
  varint::writeVarint(bitstream.size(), &pos);
  std::memcpy(pos, bitstream.data(), bitstream.size());
  pos += bitstream.size();
  NIMBLE_DCHECK_EQ(pos - start, size);
  return {start, size};
}

} // namespace facebook::nimble
