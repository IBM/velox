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
#include "velox/connectors/paimon/PaimonBloomFilterIndex.h"

#include "velox/common/base/Exceptions.h"
#include "velox/common/base/XxHashInline.h"
#include "velox/connectors/paimon/PaimonBloomFilter64.h"
#include "velox/connectors/paimon/PaimonJava.h"

namespace facebook::velox::connector::paimon {

PaimonBloomFilterIndex::PaimonBloomFilterIndex(
    const PaimonInsertTableHandle::WriteOptions::FileIndex& index,
    const Type& type,
    int32_t timestampPrecision,
    memory::MemoryPool* pool)
    : kind_(type.kind()),
      timestampPrecision_(timestampPrecision),
      numBits_(index.bloomFilterBits()),
      numHashFunctions_(index.bloomFilterHashFunctions()),
      bits_(AlignedBuffer::allocate<uint8_t>(numBits_ / 8, pool, uint8_t{0})) {
  VELOX_CHECK_GT(numBits_, 0);
}

template <typename T, typename Hash>
void PaimonBloomFilterIndex::addHashes(
    const DecodedVector& values,
    std::span<const vector_size_t> rows,
    const Hash& hash) {
  auto* bits = bits_->asMutable<uint8_t>();
  for (const auto row : rows) {
    if (row != kNullRow && !values.isNullAt(row)) {
      PaimonBloomFilter64::addHash(
          hash(values.valueAt<T>(row)), numHashFunctions_, numBits_, bits);
    }
  }
}

void PaimonBloomFilterIndex::add(
    const DecodedVector& values,
    std::span<const vector_size_t> rows) {
  // FastHash: Thomas Wang's hash of integers, the bits of floating-point
  // numbers and timestamps, and XXH64 of strings and binaries.
  switch (kind_) {
    case TypeKind::TINYINT:
      addHashes<int8_t>(values, rows, PaimonJava::longHash);
      break;
    case TypeKind::SMALLINT:
      addHashes<int16_t>(values, rows, PaimonJava::longHash);
      break;
    case TypeKind::INTEGER:
      addHashes<int32_t>(values, rows, PaimonJava::longHash);
      break;
    case TypeKind::BIGINT:
      addHashes<int64_t>(values, rows, PaimonJava::longHash);
      break;
    case TypeKind::REAL:
      addHashes<float>(values, rows, [](float value) {
        return PaimonJava::longHash(PaimonJava::floatToIntBits(value));
      });
      break;
    case TypeKind::DOUBLE:
      addHashes<double>(values, rows, [](double value) {
        return PaimonJava::longHash(PaimonJava::doubleToLongBits(value));
      });
      break;
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY:
      addHashes<StringView>(values, rows, [](StringView value) {
        return static_cast<int64_t>(XXH64(value.data(), value.size(), 0));
      });
      break;
    case TypeKind::TIMESTAMP:
      addHashes<Timestamp>(values, rows, [this](const Timestamp& value) {
        return PaimonJava::longHash(timestampValue(value, timestampPrecision_));
      });
      break;
    default:
      VELOX_UNREACHABLE("Paimon bloom filters do not take: {}", kind_);
  }
}

std::string PaimonBloomFilterIndex::serialize() {
  std::string bytes;
  PaimonJava::appendBigEndian(numHashFunctions_, bytes);
  bytes.append(bits_->as<char>(), numBits_ / 8);
  return bytes;
}

} // namespace facebook::velox::connector::paimon
