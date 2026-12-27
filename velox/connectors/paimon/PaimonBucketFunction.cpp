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

#include "velox/connectors/paimon/PaimonBucketFunction.h"

#include <algorithm>
#include <bit>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <random>
#include <unordered_set>

#include <fmt/ranges.h>
#include <folly/String.h>

#include "velox/common/base/Exceptions.h"
#include "velox/connectors/paimon/PaimonChars.h"
#include "velox/connectors/paimon/PaimonConstants.h"
#include "velox/connectors/paimon/PaimonTableOptions.h"
#include "velox/functions/lib/HiveHash.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::connector::paimon {
namespace {

using functions::HiveHash;

// Returns true if 'names' has 'name'.
bool contains(const std::vector<std::string>& names, std::string_view name) {
  return std::find(names.begin(), names.end(), name) != names.end();
}

// Returns the columns that a 'bucket-key' option lists. Java splits the option
// with String.split(","), which drops trailing empty names, and does not trim
// the names.
std::vector<std::string> parseBucketKeyOption(
    const RowType& rowType,
    const std::vector<std::string>& partitionKeys,
    const std::vector<std::string>& primaryKeys,
    std::string_view option) {
  // A blank option, such as 'bucket-key' = '' in the table options, is not an
  // error. Paimon Java's TableSchema.originalBucketKeys() treats it as unset
  // (StringUtils.isNullOrWhitespaceOnly), and the bucket key falls back to the
  // primary keys.
  if (PaimonTableOptions::isBlank(option)) {
    return {};
  }
  auto keys = PaimonTableOptions::splitList(option);
  std::unordered_set<std::string> uniqueKeys;
  for (const auto& key : keys) {
    VELOX_USER_CHECK(
        rowType.containsChild(key),
        "Paimon bucket key must be a column of the table: {}",
        key);
    VELOX_USER_CHECK(
        !contains(partitionKeys, key),
        "Paimon bucket key must not be a partition column: {}",
        key);
    if (!primaryKeys.empty()) {
      VELOX_USER_CHECK(
          contains(primaryKeys, key),
          "Paimon bucket key of a primary-key table must be a primary key: {}",
          key);
    }
    VELOX_USER_CHECK(
        uniqueKeys.insert(key).second, "Duplicate Paimon bucket key: {}", key);
  }
  return keys;
}

} // namespace

std::string paimonBucketFunctionTypeString(PaimonBucketFunctionType type) {
  switch (type) {
    case PaimonBucketFunctionType::kDefault:
      return "default";
    case PaimonBucketFunctionType::kMod:
      return "mod";
    case PaimonBucketFunctionType::kHive:
      return "hive";
    default:
      VELOX_FAIL(
          "Unknown PaimonBucketFunctionType: {}", static_cast<int>(type));
  }
}

PaimonBucketFunctionType paimonBucketFunctionTypeFromString(
    std::string_view value) {
  std::string lower{value};
  folly::toLowerAscii(lower);
  for (const auto type :
       {PaimonBucketFunctionType::kDefault,
        PaimonBucketFunctionType::kMod,
        PaimonBucketFunctionType::kHive}) {
    if (lower == paimonBucketFunctionTypeString(type)) {
      return type;
    }
  }
  VELOX_USER_FAIL("Unknown Paimon bucket function type: {}", value);
}

std::vector<std::string> paimonBucketKeys(
    const RowType& rowType,
    const std::vector<std::string>& partitionKeys,
    const std::vector<std::string>& primaryKeys,
    const std::unordered_map<std::string, std::string>& options) {
  std::vector<std::string> keys;
  if (const auto it = options.find("bucket-key"); it != options.end()) {
    keys =
        parseBucketKeyOption(rowType, partitionKeys, primaryKeys, it->second);
  }
  // Without a bucket key option, Paimon Java's TableSchema uses the primary
  // keys that are not partition columns (TableSchema.trimmedPrimaryKeys()).
  // All rows of a primary key then land in one bucket of their partition,
  // which merging the rows of a key on read needs. An append-only table has
  // no primary keys, so it must set the option.
  if (keys.empty()) {
    VELOX_USER_CHECK(
        !primaryKeys.empty(),
        "Paimon append-only table with a fixed number of buckets must set the 'bucket-key' option");
    for (const auto& key : primaryKeys) {
      if (!contains(partitionKeys, key)) {
        keys.push_back(key);
      }
    }
    VELOX_USER_CHECK(
        !keys.empty(),
        "Paimon primary keys must not all be partition columns: [{}]",
        fmt::join(primaryKeys, ", "));
  }
  for (const auto& key : keys) {
    VELOX_USER_CHECK(
        rowType.findChild(key)->isPrimitiveType(),
        "Paimon bucket key must not be an ARRAY, MAP or ROW column: {}",
        key);
  }
  return keys;
}

namespace {

// Returns true if a bucket key column may have 'type'.
bool isBucketKeyType(const Type& type) {
  if (type.isDate() || type.isDecimal()) {
    return true;
  }
  static const std::vector<TypePtr> kTypes = {
      BOOLEAN(),
      TINYINT(),
      SMALLINT(),
      INTEGER(),
      BIGINT(),
      REAL(),
      DOUBLE(),
      VARCHAR(),
      VARBINARY(),
      TIMESTAMP(),
  };
  return std::any_of(kTypes.begin(), kTypes.end(), [&](const auto& keyType) {
    return *keyType == type;
  });
}

// Checks that the function 'type' of 'numBuckets' buckets takes the bucket key
// 'keys'.
void checkBucketFunction(
    PaimonBucketFunctionType type,
    int32_t numBuckets,
    const std::vector<PaimonBucketFunction::Key>& keys) {
  // The number of buckets need not be a power of two. Paimon Java's 'bucket'
  // option takes any positive number for a table with a fixed number of
  // buckets (-1 and -2 select the dynamic and postpone bucket modes, which
  // have no bucket function), and each function takes the hash or key modulo
  // the number, not a bit mask.
  VELOX_USER_CHECK_GT(
      numBuckets, 0, "Paimon table must have a positive number of buckets");
  VELOX_USER_CHECK(!keys.empty(), "Paimon bucket key must have a column");
  for (const auto& key : keys) {
    VELOX_USER_CHECK(
        isBucketKeyType(*key.type),
        "Type of a Paimon bucket key is not supported: {}",
        key.type->toString());
    if (key.type->isTimestamp()) {
      VELOX_USER_CHECK_GE(
          key.timestampPrecision,
          0,
          "Precision of a Paimon TIMESTAMP bucket key must be from 0 to 9");
      VELOX_USER_CHECK_LE(
          key.timestampPrecision,
          kMaxTimestampPrecision,
          "Precision of a Paimon TIMESTAMP bucket key must be from 0 to 9");
    }
    VELOX_USER_CHECK_GE(
        key.charLength, 0, "Length of a Paimon CHAR bucket key is negative");
    if (key.charLength > 0) {
      VELOX_USER_CHECK(
          *key.type == *VARCHAR(),
          "Paimon CHAR bucket key must be a VARCHAR column: {}",
          key.type->toString());
    }
  }
  switch (type) {
    case PaimonBucketFunctionType::kDefault:
      return;
    case PaimonBucketFunctionType::kMod: {
      VELOX_USER_CHECK_EQ(
          keys.size(),
          1,
          "Paimon bucket function 'mod' must have a bucket key of one column");
      const auto& keyType = *keys[0].type;
      VELOX_USER_CHECK(
          keyType == *INTEGER() || keyType == *BIGINT(),
          "Paimon bucket function 'mod' must have an INTEGER or BIGINT bucket key: {}",
          keyType.toString());
      return;
    }
    case PaimonBucketFunctionType::kHive:
      for (const auto& key : keys) {
        VELOX_USER_CHECK(
            !key.type->isTimestamp(),
            "Paimon bucket function 'hive' must not have a TIMESTAMP bucket key");
      }
      return;
    default:
      VELOX_FAIL(
          "Unknown PaimonBucketFunctionType: {}", static_cast<int>(type));
  }
}

// Returns Paimon Java's BinaryRow.hashCode of 'row', which is
// MurmurHashUtils.hashBytesByWords with seed 42: the Murmur3 hash of the
// little-endian 4-byte words of the row. A row takes a multiple of 8 bytes.
int32_t binaryRowHashCode(std::string_view row) {
  VELOX_DCHECK_EQ(row.size() % 8, 0);
  uint32_t hash{42};
  for (size_t offset = 0; offset < row.size(); offset += sizeof(uint32_t)) {
    uint32_t word;
    std::memcpy(&word, row.data() + offset, sizeof(word));
    word *= 0xcc9e2d51;
    word = std::rotl(word, 15);
    word *= 0x1b873593;
    hash ^= word;
    hash = std::rotl(hash, 13);
    hash = hash * 5 + 0xe6546b64;
  }
  hash ^= static_cast<uint32_t>(row.size());
  hash ^= hash >> 16;
  hash *= 0x85ebca6b;
  hash ^= hash >> 13;
  hash *= 0xc2b2ae35;
  hash ^= hash >> 16;
  return static_cast<int32_t>(hash);
}

// Returns Math.floorMod(value, numBuckets) for a positive 'numBuckets'.
template <typename T>
uint32_t floorMod(T value, int32_t numBuckets) {
  const auto remainder = value % numBuckets;
  return static_cast<uint32_t>(
      remainder < 0 ? remainder + numBuckets : remainder);
}

// Sets 'buckets' to the buckets of the mod function of the first 'numRows'
// keys of 'decoded', of type 'T'. A null key goes to bucket 0, as Paimon Java
// reads the slot of a null field, which holds 0.
template <typename T>
void modBuckets(
    const DecodedVector& decoded,
    vector_size_t numRows,
    int32_t numBuckets,
    std::vector<uint32_t>& buckets) {
  if (!decoded.mayHaveNulls()) {
    for (vector_size_t row = 0; row < numRows; ++row) {
      buckets[row] = floorMod(decoded.valueAt<T>(row), numBuckets);
    }
    return;
  }
  for (vector_size_t row = 0; row < numRows; ++row) {
    buckets[row] = decoded.isNullAt(row)
        ? 0
        : floorMod(decoded.valueAt<T>(row), numBuckets);
  }
}

// Returns Paimon Java's HiveHasher.normalizeDecimal(value).hashCode() of the
// decimal 'unscaled' / 10^'scale'. Normalizing drops the trailing zeros after
// the decimal point. It would also round a value of more than 38 digits,
// which a decimal does not have. BigDecimal's hashCode is 31 times the hash
// code of the unscaled BigInteger, whose magnitude hashes as big-endian ints,
// plus the scale.
uint32_t hiveDecimalHash(int128_t unscaled, int32_t scale) {
  if (unscaled == 0) {
    return 0;
  }
  while (scale > 0 && unscaled % 10 == 0) {
    unscaled /= 10;
    --scale;
  }
  const bool negative = unscaled < 0;
  const auto magnitude = negative ? -static_cast<uint128_t>(unscaled)
                                  : static_cast<uint128_t>(unscaled);
  // Leading zero words leave the hash 0, as if BigInteger skipped them.
  uint32_t hash{0};
  for (int32_t shift = 96; shift >= 0; shift -= 32) {
    hash = 31 * hash + static_cast<uint32_t>(magnitude >> shift);
  }
  if (negative) {
    hash = 0 - hash;
  }
  return 31 * hash + static_cast<uint32_t>(scale);
}

// Folds the Hive hashes of the decimals of 'decoded', of 'type', into
// 'hashes'.
void hashHiveDecimals(
    const Type& type,
    const DecodedVector& decoded,
    vector_size_t numRows,
    bool mix,
    std::vector<uint32_t>& hashes) {
  VELOX_CHECK_GE(hashes.size(), static_cast<size_t>(numRows));
  const auto scale = getDecimalPrecisionScale(type).second;
  for (vector_size_t row = 0; row < numRows; ++row) {
    uint32_t hash{0};
    if (!decoded.isNullAt(row)) {
      const int128_t unscaled = type.isShortDecimal()
          ? decoded.valueAt<int64_t>(row)
          : decoded.valueAt<int128_t>(row);
      hash = hiveDecimalHash(unscaled, scale);
    }
    HiveHash::mergeHash(mix, hash, hashes[row]);
  }
}

// Folds the Hive hashes of the values of 'decoded', of 'type', into 'hashes',
// as Paimon Java's HiveBucketFunction does: both zeros hash as 0.
void hashHiveValues(
    const Type& type,
    const DecodedVector& decoded,
    const SelectivityVector& rows,
    bool mix,
    std::vector<uint32_t>& hashes) {
  if (type.isDecimal()) {
    hashHiveDecimals(type, decoded, rows.size(), mix, hashes);
    return;
  }
  constexpr auto kNormalize = HiveHash::ZeroMode::kNormalize;
  switch (type.kind()) {
    case TypeKind::BOOLEAN:
      HiveHash::hashPrimitive<TypeKind::BOOLEAN, kNormalize>(
          decoded, rows, mix, hashes);
      return;
    case TypeKind::TINYINT:
      HiveHash::hashPrimitive<TypeKind::TINYINT, kNormalize>(
          decoded, rows, mix, hashes);
      return;
    case TypeKind::SMALLINT:
      HiveHash::hashPrimitive<TypeKind::SMALLINT, kNormalize>(
          decoded, rows, mix, hashes);
      return;
    case TypeKind::INTEGER:
      HiveHash::hashPrimitive<TypeKind::INTEGER, kNormalize>(
          decoded, rows, mix, hashes);
      return;
    case TypeKind::BIGINT:
      HiveHash::hashPrimitive<TypeKind::BIGINT, kNormalize>(
          decoded, rows, mix, hashes);
      return;
    case TypeKind::REAL:
      HiveHash::hashPrimitive<TypeKind::REAL, kNormalize>(
          decoded, rows, mix, hashes);
      return;
    case TypeKind::DOUBLE:
      HiveHash::hashPrimitive<TypeKind::DOUBLE, kNormalize>(
          decoded, rows, mix, hashes);
      return;
    case TypeKind::VARCHAR:
      HiveHash::hashPrimitive<TypeKind::VARCHAR, kNormalize>(
          decoded, rows, mix, hashes);
      return;
    case TypeKind::VARBINARY:
      HiveHash::hashPrimitive<TypeKind::VARBINARY, kNormalize>(
          decoded, rows, mix, hashes);
      return;
    default:
      VELOX_UNREACHABLE(
          "Unexpected type of a Hive bucket key: {}", type.toString());
  }
}

} // namespace

PaimonBucketFunction::PaimonBucketFunction(
    PaimonBucketFunctionType type,
    int32_t numBuckets,
    std::vector<Key> keys,
    std::vector<int32_t> bucketToPartition)
    : type_{type},
      numBuckets_{numBuckets},
      keys_{std::move(keys)},
      bucketToPartition_{std::move(bucketToPartition)},
      decodedKeys_(keys_.size()),
      keyWriter_{PaimonBinaryWriter::row(static_cast<int32_t>(keys_.size()))} {
  checkBucketFunction(type_, numBuckets_, keys_);
  if (!bucketToPartition_.empty()) {
    VELOX_CHECK_EQ(bucketToPartition_.size(), static_cast<size_t>(numBuckets_));
  }
}

std::optional<uint32_t> PaimonBucketFunction::partition(
    const RowVector& input,
    std::vector<uint32_t>& partitions) {
  const auto numRows = input.size();
  rows_.resizeFill(numRows, true);
  // Padded CHAR columns, which 'decodedKeys_' point into.
  std::vector<VectorPtr> paddedKeys(keys_.size());
  for (size_t i = 0; i < keys_.size(); ++i) {
    const auto& column = input.childAt(keys_[i].channel);
    VELOX_CHECK(
        column->type()->equivalent(*keys_[i].type),
        "Paimon bucket key column has a different type: {} vs. {}",
        column->type()->toString(),
        keys_[i].type->toString());
    if (keys_[i].charLength == 0) {
      decodedKeys_[i].decode(*column, rows_);
      continue;
    }
    paddedKeys[i] = padPaimonChars(column, keys_[i].charLength, input.pool());
    decodedKeys_[i].decode(*paddedKeys[i], rows_);
  }
  partitions.resize(numRows);
  switch (type_) {
    case PaimonBucketFunctionType::kDefault:
      for (vector_size_t row = 0; row < numRows; ++row) {
        keyWriter_.reset();
        for (size_t i = 0; i < keys_.size(); ++i) {
          keyWriter_.writeField(
              static_cast<int32_t>(i),
              decodedKeys_[i],
              row,
              *keys_[i].type,
              keys_[i].timestampPrecision);
        }
        const auto hash = binaryRowHashCode(keyWriter_.complete());
        partitions[row] = std::abs(hash % numBuckets_);
      }
      break;
    case PaimonBucketFunctionType::kMod:
      if (keys_[0].type->kind() == TypeKind::INTEGER) {
        modBuckets<int32_t>(decodedKeys_[0], numRows, numBuckets_, partitions);
      } else {
        modBuckets<int64_t>(decodedKeys_[0], numRows, numBuckets_, partitions);
      }
      break;
    case PaimonBucketFunctionType::kHive:
      hashes_.resize(numRows);
      for (size_t i = 0; i < keys_.size(); ++i) {
        hashHiveValues(
            *keys_[i].type, decodedKeys_[i], rows_, /*mix=*/i > 0, hashes_);
      }
      for (vector_size_t row = 0; row < numRows; ++row) {
        partitions[row] =
            (hashes_[row] & std::numeric_limits<int32_t>::max()) % numBuckets_;
      }
      break;
    default:
      VELOX_FAIL(
          "Unknown PaimonBucketFunctionType: {}", static_cast<int>(type_));
  }
  if (!bucketToPartition_.empty()) {
    for (auto& partition : partitions) {
      partition = bucketToPartition_[partition];
    }
  }
  return std::nullopt;
}

PaimonPartitionFunctionSpec::PaimonPartitionFunctionSpec(
    PaimonBucketFunctionType type,
    int32_t numBuckets,
    std::vector<PaimonBucketFunction::Key> keys)
    : type_{type}, numBuckets_{numBuckets}, keys_{std::move(keys)} {
  checkBucketFunction(type_, numBuckets_, keys_);
}

std::unique_ptr<core::PartitionFunction> PaimonPartitionFunctionSpec::create(
    int numPartitions,
    bool localExchange) const {
  VELOX_CHECK_GT(numPartitions, 0);
  std::vector<int32_t> bucketToPartition(numBuckets_);
  for (int32_t bucket = 0; bucket < numBuckets_; ++bucket) {
    bucketToPartition[bucket] = bucket % numPartitions;
  }
  if (localExchange) {
    // A fixed seed maps the buckets alike in every task. Each run stays a
    // permutation of the partitions, so they get equal numbers of buckets.
    std::mt19937 rng{0};
    for (int64_t start = 0; start < numBuckets_; start += numPartitions) {
      std::shuffle(
          bucketToPartition.begin() + start,
          bucketToPartition.begin() +
              std::min<int64_t>(start + numPartitions, numBuckets_),
          rng);
    }
  }
  return std::make_unique<PaimonBucketFunction>(
      type_, numBuckets_, keys_, std::move(bucketToPartition));
}

std::string PaimonPartitionFunctionSpec::toString() const {
  std::vector<column_index_t> channels;
  channels.reserve(keys_.size());
  for (const auto& key : keys_) {
    channels.push_back(key.channel);
  }
  return fmt::format(
      "PAIMON({}, ({}) buckets: {})",
      type_,
      fmt::join(channels, ", "),
      numBuckets_);
}

folly::dynamic PaimonPartitionFunctionSpec::serialize() const {
  folly::dynamic keys = folly::dynamic::array;
  for (const auto& key : keys_) {
    folly::dynamic obj = folly::dynamic::object;
    obj["channel"] = key.channel;
    obj["type"] = key.type->serialize();
    obj["timestampPrecision"] = key.timestampPrecision;
    obj["charLength"] = key.charLength;
    keys.push_back(std::move(obj));
  }
  folly::dynamic obj = folly::dynamic::object;
  obj["name"] = "PaimonPartitionFunctionSpec";
  obj["bucketFunctionType"] = paimonBucketFunctionTypeString(type_);
  obj["numBuckets"] = numBuckets_;
  obj["keys"] = std::move(keys);
  return obj;
}

// static
core::PartitionFunctionSpecPtr PaimonPartitionFunctionSpec::deserialize(
    const folly::dynamic& obj,
    void* /*context*/) {
  std::vector<PaimonBucketFunction::Key> keys;
  for (const auto& key : obj.at("keys")) {
    keys.push_back(
        {static_cast<column_index_t>(key.at("channel").asInt()),
         ISerializable::deserialize<Type>(key.at("type")),
         static_cast<int32_t>(key.at("timestampPrecision").asInt()),
         static_cast<int32_t>(key.at("charLength").asInt())});
  }
  return std::make_shared<PaimonPartitionFunctionSpec>(
      paimonBucketFunctionTypeFromString(
          obj.at("bucketFunctionType").asString()),
      static_cast<int32_t>(obj.at("numBuckets").asInt()),
      std::move(keys));
}

// static
void PaimonPartitionFunctionSpec::registerSerDe() {
  auto& registry = DeserializationWithContextRegistryForSharedPtr();
  registry.Register(
      "PaimonPartitionFunctionSpec", PaimonPartitionFunctionSpec::deserialize);
}

} // namespace facebook::velox::connector::paimon
