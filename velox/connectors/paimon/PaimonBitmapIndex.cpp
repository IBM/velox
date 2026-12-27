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
#include "velox/connectors/paimon/PaimonBitmapIndex.h"

#include <algorithm>
#include <numeric>
#include <utility>

#include "velox/common/base/Exceptions.h"
#include "velox/connectors/paimon/PaimonHashMap.h"
#include "velox/connectors/paimon/PaimonJava.h"
#include "velox/connectors/paimon/PaimonRoaringBitmap.h"
#include "velox/connectors/paimon/aggregate/PaimonValues.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::connector::paimon {
namespace {

// Keys of a bitmap index, the distinct non-null values of its column as Java's
// boxed primitives or BinaryString in 'values', which Java keeps in a HashMap.
// Java tells none of them apart by identity, and all are Comparable.
class IndexKeys final : public PaimonHashMap::Keys {
 public:
  explicit IndexKeys(VectorPtr values) : values_(std::move(values)) {}

  bool isNull(int32_t /*key*/) const override {
    return false;
  }

  int32_t hashCode(int32_t key) const override {
    return aggregate::javaHashCode(*values_->type(), valueOf(key));
  }

  bool equals(int32_t left, int32_t right) const override {
    return aggregate::javaEquals(
        *values_->type(), valueOf(left), valueOf(right));
  }

  bool comparable() const override {
    return true;
  }

  int32_t compareTo(int32_t left, int32_t right) const override {
    return aggregate::compareValues(*values_, left, *values_, right);
  }

 private:
  aggregate::ValueRef valueOf(int32_t key) const {
    return {.vector = values_.get(), .index = key};
  }

  const VectorPtr values_;
};

} // namespace

PaimonBitmapIndex::PaimonBitmapIndex(
    const PaimonInsertTableHandle::WriteOptions::FileIndex& index,
    const Type& type,
    int32_t timestampPrecision,
    std::string name,
    memory::MemoryPool* pool)
    : version_(index.bitmapVersion),
      blockSize_(index.bitmapIndexBlockSize),
      name_(std::move(name)),
      pool_(pool),
      keys_(type, timestampPrecision, pool) {}

void PaimonBitmapIndex::add(
    const DecodedVector& values,
    std::span<const vector_size_t> rows) {
  keys_.add(values, rows);
}

std::string PaimonBitmapIndex::serialize() {
  // TODO: Allocate the vectors here, which hold a value for each key or row,
  // from the memory pool as Velox buffers, so that the pool tracks their
  // memory.
  const auto numRows = keys_.numRows();
  const auto numKeys = keys_.numKeys();
  // The rows of each value in ascending order, grouped by key with a counting
  // sort, and the rows of nulls.
  std::vector<uint32_t> keyRowOffsets(numKeys + 1, 0);
  std::vector<uint32_t> nullRows;
  for (uint32_t row = 0; row < numRows; ++row) {
    const auto key = keys_.keyOf(row);
    if (key == PaimonRowKeys::kNullKey) {
      nullRows.push_back(row);
    } else {
      ++keyRowOffsets[key + 1];
    }
  }
  // Turns the number of rows of each key into the offset of its rows in
  // 'keyRows': the rows of key k go from 'keyRowOffsets[k]' up to
  // 'keyRowOffsets[k + 1]'. The loop below then puts each row at the next
  // offset of its key, which keeps the rows of a key in ascending order.
  std::partial_sum(
      keyRowOffsets.begin(), keyRowOffsets.end(), keyRowOffsets.begin());
  std::vector<uint32_t> keyRows(keyRowOffsets.back());
  auto nextRows = keyRowOffsets;
  for (uint32_t row = 0; row < numRows; ++row) {
    const auto key = keys_.keyOf(row);
    if (key != PaimonRowKeys::kNullKey) {
      keyRows[nextRows[key]++] = row;
    }
  }
  const auto rowsOf = [&](uint32_t key) {
    return std::span<const uint32_t>(
        keyRows.data() + keyRowOffsets[key],
        keyRowOffsets[key + 1] - keyRowOffsets[key]);
  };

  const auto orderedKeys = javaOrder(numKeys);
  const auto nullBitmap = PaimonRoaringBitmap::serialize32(nullRows);
  // The offset of the bitmap of each value in the body, or -1 - its row if
  // it has one.
  std::vector<int32_t> offsets(numKeys);
  std::vector<std::string> bitmaps(numKeys);
  // The body starts with the bitmap of the nulls only if more than one row is
  // null: the meta holds the row of a single null as -1 - row, as it holds
  // the row of a value of one row, and no nulls have no bitmap.
  int32_t bodySize =
      nullRows.size() <= 1 ? 0 : static_cast<int32_t>(nullBitmap.size());
  for (const auto key : orderedKeys) {
    const auto rows = rowsOf(key);
    if (rows.size() == 1) {
      offsets[key] = -1 - static_cast<int32_t>(rows[0]);
      continue;
    }
    bitmaps[key] = PaimonRoaringBitmap::serialize32(rows);
    offsets[key] = bodySize;
    bodySize += static_cast<int32_t>(bitmaps[key].size());
  }

  std::string bytes;
  bytes.push_back(static_cast<char>(version_));
  PaimonJava::appendBigEndian(static_cast<int32_t>(numRows), bytes);
  PaimonJava::appendBigEndian(static_cast<int32_t>(numKeys), bytes);
  bytes.push_back(nullRows.empty() ? 0 : 1);
  if (!nullRows.empty()) {
    PaimonJava::appendBigEndian(
        nullRows.size() == 1 ? -1 - static_cast<int32_t>(nullRows[0]) : 0,
        bytes);
    // Version 2 also writes the size of the bitmap of the nulls. Version 1
    // writes the bitmap too, but not its size: its readers take the size of
    // a bitmap from the offset of the next one, or read the roaring bitmap,
    // which holds its own size.
    if (version_ == 2) {
      PaimonJava::appendBigEndian(
          static_cast<int32_t>(nullBitmap.size()), bytes);
    }
  }
  if (version_ == 1) {
    // BitmapFileIndexMeta: each value with its offset.
    for (const auto key : orderedKeys) {
      appendKey(key, bytes);
      PaimonJava::appendBigEndian(offsets[key], bytes);
    }
  } else {
    appendIndexBlocks(orderedKeys, offsets, bitmaps, bytes);
  }
  if (nullRows.size() > 1) {
    bytes += nullBitmap;
  }
  for (const auto key : orderedKeys) {
    bytes += bitmaps[key];
  }
  return bytes;
}

std::vector<uint32_t> PaimonBitmapIndex::javaOrder(uint32_t numKeys) const {
  if (numKeys == 0) {
    return {};
  }
  const IndexKeys keys(javaKeys(numKeys));
  PaimonHashMap map(keys);
  for (int32_t key = 0; key < static_cast<int32_t>(numKeys); ++key) {
    map.computeIfAbsent(key);
  }
  // Only resizes the map, as the lookup of the repeated key of the last row
  // does in Java: key 0 is in the map, so the call inserts nothing. For
  // example, 13 keys stay in 16 bins unless a row follows the first row of
  // the 13th, which resizes the map to 32 bins. One call is enough, as a
  // resize doubles the threshold.
  if (keys_.endsWithRepeatedKey()) {
    map.computeIfAbsent(0);
  }
  std::vector<uint32_t> orderedKeys;
  orderedKeys.reserve(numKeys);
  for (const auto node : map.nodes()) {
    orderedKeys.push_back(static_cast<uint32_t>(map.keyOf(node)));
  }
  return orderedKeys;
}

template <typename T, typename ToValue>
VectorPtr PaimonBitmapIndex::makeKeys(
    const TypePtr& type,
    uint32_t numKeys,
    const ToValue& toValue) const {
  auto keys = BaseVector::create<FlatVector<T>>(type, numKeys, pool_);
  for (uint32_t key = 0; key < numKeys; ++key) {
    keys->set(key, toValue(key));
  }
  return keys;
}

VectorPtr PaimonBitmapIndex::javaKeys(uint32_t numKeys) const {
  switch (keys_.keyKind()) {
    case TypeKind::BOOLEAN:
      return makeKeys<bool>(BOOLEAN(), numKeys, [&](uint32_t key) {
        return keys_.fixedKey(key) != 0;
      });
    case TypeKind::TINYINT:
      return makeKeys<int8_t>(TINYINT(), numKeys, [&](uint32_t key) {
        return static_cast<int8_t>(keys_.fixedKey(key));
      });
    case TypeKind::SMALLINT:
      return makeKeys<int16_t>(SMALLINT(), numKeys, [&](uint32_t key) {
        return static_cast<int16_t>(keys_.fixedKey(key));
      });
    case TypeKind::INTEGER:
      return makeKeys<int32_t>(INTEGER(), numKeys, [&](uint32_t key) {
        return static_cast<int32_t>(keys_.fixedKey(key));
      });
    case TypeKind::BIGINT:
      return makeKeys<int64_t>(
          BIGINT(), numKeys, [&](uint32_t key) { return keys_.fixedKey(key); });
    case TypeKind::REAL:
      return makeKeys<float>(
          REAL(), numKeys, [&](uint32_t key) { return keys_.floatKey(key); });
    case TypeKind::DOUBLE:
      return makeKeys<double>(DOUBLE(), numKeys, [&](uint32_t key) {
        return keys_.doubleKey(key);
      });
    case TypeKind::VARCHAR:
      return makeKeys<StringView>(VARCHAR(), numKeys, [&](uint32_t key) {
        return StringView(keys_.stringKey(key));
      });
    default:
      VELOX_UNREACHABLE("Paimon file indexes do not key: {}", keys_.keyKind());
  }
}

void PaimonBitmapIndex::appendKey(uint32_t key, std::string& bytes) const {
  switch (keys_.keyKind()) {
    case TypeKind::REAL:
      PaimonJava::appendBigEndian(
          PaimonJava::floatToIntBits(keys_.floatKey(key)), bytes);
      break;
    case TypeKind::DOUBLE:
      PaimonJava::appendBigEndian(
          PaimonJava::doubleToLongBits(keys_.doubleKey(key)), bytes);
      break;
    default:
      keys_.appendKey(key, bytes);
      break;
  }
}

void PaimonBitmapIndex::appendIndexBlocks(
    const std::vector<uint32_t>& orderedKeys,
    const std::vector<int32_t>& offsets,
    const std::vector<std::string>& bitmaps,
    std::string& bytes) const {
  // The blocks list the entries sorted by value, as Java's
  // BitmapFileIndexMetaV2 does, for readers to find the block of a value by
  // the first values of the blocks. The bitmaps stay in the order of Java's
  // HashMap of the values.
  std::vector<uint32_t> sorted = orderedKeys;
  std::stable_sort(
      sorted.begin(), sorted.end(), [&](uint32_t left, uint32_t right) {
        return keys_.compareKeys(left, right) < 0;
      });
  struct Block {
    int32_t offset{0};
    // Bytes of the block: the number of entries and the entries.
    int32_t size{4};
    std::vector<uint32_t> keys{};
  };
  std::vector<Block> blocks;
  for (const auto key : sorted) {
    const auto entrySize = 8 + keys_.keySize(key);
    if (blocks.empty() || blocks.back().size + entrySize > blockSize_) {
      // Paimon Java fails the write too when an entry, such as one of a long
      // string, does not fit an empty block.
      VELOX_USER_CHECK_LE(
          4 + entrySize,
          blockSize_,
          "Paimon bitmap index must have an 'index-block-size' that fits each "
          "entry: {}",
          name_);
      const auto offset =
          blocks.empty() ? 0 : blocks.back().offset + blocks.back().size;
      blocks.push_back({.offset = offset, .size = 4, .keys = {}});
    }
    blocks.back().size += entrySize;
    blocks.back().keys.push_back(key);
  }
  PaimonJava::appendBigEndian(static_cast<int32_t>(blocks.size()), bytes);
  int32_t blocksSize{0};
  for (const auto& block : blocks) {
    appendKey(block.keys.front(), bytes);
    PaimonJava::appendBigEndian(block.offset, bytes);
    blocksSize += block.size;
  }
  PaimonJava::appendBigEndian(blocksSize, bytes);
  for (const auto& block : blocks) {
    PaimonJava::appendBigEndian(static_cast<int32_t>(block.keys.size()), bytes);
    for (const auto key : block.keys) {
      appendKey(key, bytes);
      PaimonJava::appendBigEndian(offsets[key], bytes);
      PaimonJava::appendBigEndian(
          offsets[key] < 0 ? -1 : static_cast<int32_t>(bitmaps[key].size()),
          bytes);
    }
  }
}

} // namespace facebook::velox::connector::paimon
