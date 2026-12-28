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

#include "velox/experimental/wave/exchange/PartitionHash.h"

#include <mutex>
#include <vector>

#include "velox/experimental/wave/common/Cuda.h"
#include "velox/experimental/wave/common/CudaUtil.cuh"
#include "velox/experimental/wave/common/Hash.h"
#include "velox/experimental/wave/common/StringView.h"

namespace facebook::velox::wave {

namespace {

// bits::kNullHash, the hash of a null key in VectorHasher.
constexpr uint64_t kVeloxNullHash = 1;

// The seed of the VectorHasher hash of a string, see folly::hasher<StringView>.
constexpr uint64_t kStringSeed = 1;

// CRC32C (Castagnoli) table for the reflected polynomial 0x82F63B78, the CRC
// of the SSE4.2 crc32 instruction that simd::crc32U64() uses.
__constant__ uint32_t kCrc32cTable[256];

uint32_t crc32cTableEntry(uint32_t index) {
  uint32_t value = index;
  for (int32_t bit = 0; bit < 8; ++bit) {
    value = (value >> 1) ^ (0x82F63B78 & (0 - (value & 1)));
  }
  return value;
}

// Copies the table to the constant memory of the current device, once per
// device.
void initCrc32cTable() {
  static std::mutex mutex;
  static std::vector<bool> initialized;
  int device;
  CUDA_CHECK(cudaGetDevice(&device));
  std::lock_guard<std::mutex> l(mutex);
  if (device < initialized.size() && initialized[device]) {
    return;
  }
  uint32_t table[256];
  for (uint32_t i = 0; i < 256; ++i) {
    table[i] = crc32cTableEntry(i);
  }
  CUDA_CHECK(cudaMemcpyToSymbol(kCrc32cTable, table, sizeof(table)));
  if (device >= initialized.size()) {
    initialized.resize(device + 1);
  }
  initialized[device] = true;
}

// simd::crc32U64(): the CRC32C of the 8 bytes of 'value', least significant
// first, continuing from 'checksum', without pre or post inversion.
__device__ uint32_t crc32U64(uint32_t checksum, uint64_t value) {
  for (int32_t byte = 0; byte < 8; ++byte) {
    checksum = kCrc32cTable[(checksum ^ value) & 0xff] ^ (checksum >> 8);
    value >>= 8;
  }
  return checksum;
}

// bits::loadPartialWord().
__device__ uint64_t loadPartialWord(const uint8_t* data, int32_t size) {
  uint64_t result = 0;
  for (int32_t i = 0; i < size; ++i) {
    result |= static_cast<uint64_t>(data[i]) << (8 * i);
  }
  return result;
}

__device__ uint64_t loadWord(const uint8_t* data) {
  return loadPartialWord(data, 8);
}

// bits::hashBytes(). The accumulators are 64 bit and pass their low 32 bits
// to crc32U64() as in the CPU code.
__device__ uint64_t hashBytes(uint64_t seed, const char* data, int32_t size) {
  const auto* begin = reinterpret_cast<const uint8_t*>(data);
  constexpr uint64_t kMul = 0x9ddfea08eb382d69ULL;
  if (size < 8) {
    const auto word = loadPartialWord(begin, size);
    const uint64_t crc = crc32U64(static_cast<uint32_t>(seed), word);
    const uint64_t crc2 = crc32U64(static_cast<uint32_t>(seed), word >> 32);
    return crc | (crc2 << 32);
  }
  uint64_t a0 = seed;
  uint64_t a1 = seed << 32;
  uint64_t a2 = seed >> 16;
  int32_t toGo = size;
  const uint8_t* words = begin;
  while (toGo >= 24) {
    a0 = crc32U64(static_cast<uint32_t>(a0), loadWord(words));
    a1 = crc32U64(static_cast<uint32_t>(a1), loadWord(words + 8));
    a2 = crc32U64(static_cast<uint32_t>(a2), loadWord(words + 16));
    words += 24;
    toGo -= 24;
  }
  if (toGo > 16) {
    a0 = crc32U64(static_cast<uint32_t>(a0), loadWord(words));
    a1 = crc32U64(static_cast<uint32_t>(a1), loadWord(words + 8));
    a2 = crc32U64(
        static_cast<uint32_t>(a2), loadPartialWord(words + 16, toGo - 16));
  } else if (toGo > 8) {
    a0 = crc32U64(static_cast<uint32_t>(a0), loadWord(words));
    a1 = crc32U64(
        static_cast<uint32_t>(a1), loadPartialWord(words + 8, toGo - 8));
  } else if (toGo > 0) {
    a0 = crc32U64(static_cast<uint32_t>(a0), loadPartialWord(words, toGo));
  }
  return a0 ^ (a1 * kMul) ^ (a2 * kMul);
}

// folly::hash::twang_mix64().
__device__ uint64_t twangMix64(uint64_t key) {
  key = (~key) + (key << 21);
  key = key ^ (key >> 24);
  key = key + (key << 3) + (key << 8);
  key = key ^ (key >> 14);
  key = key + (key << 2) + (key << 4);
  key = key ^ (key >> 28);
  key = key + (key << 31);
  return key;
}

// folly::hasher<int8/16/32_t>: jenkins_rev_mix32 of the sign-extended value.
__device__ uint64_t hashSmallInt(int32_t value) {
  return jenkinsRevMix32(static_cast<uint32_t>(value));
}

// NaNAwareHash over folly::hasher<float/double>: 0 and -0 hash to 0, every
// NaN hashes as std::numeric_limits<T>::quiet_NaN(), whose bits are
// 'quietNanBits', others are twang_mix64 of the bits.
template <typename T, typename Bits>
__device__ uint64_t hashFloatingPoint(T value, Bits quietNanBits) {
  Bits bits = quietNanBits;
  if (value == value) {
    if (value == T{}) {
      return 0;
    }
    memcpy(&bits, &value, sizeof(T));
  }
  return twangMix64(static_cast<uint64_t>(bits));
}

// Velox Timestamp: seconds, then nanos.
struct DeviceTimestamp {
  int64_t seconds;
  uint64_t nanos;
};

// Row of the operand that holds the value of batch row 'row'. -1 for a null
// introduced by a wrap.
__device__ int32_t valueIndex(const Operand& column, int32_t row) {
  if (column.indices != nullptr) {
    const int32_t* blockIndices = column.indices[row / kBlockSize];
    if (blockIndices != nullptr) {
      return blockIndices[row % kBlockSize];
    }
  }
  return row;
}

__device__ int32_t keyIndex(const PartitionKey& key, int32_t row) {
  return key.isConstant ? 0 : valueIndex(*key.column, row);
}

__device__ bool isNullAt(const Operand& column, int32_t index) {
  return index == kNullIndex ||
      (column.nulls != nullptr && column.nulls[index] == kNull);
}

template <typename T>
__device__ T valueAt(const Operand& column, int32_t index) {
  return reinterpret_cast<const T*>(column.base)[index];
}

// VectorHasher hash of a non-null value.
__device__ uint64_t
veloxHash(PartitionKeyKind kind, const Operand& column, int32_t index) {
  switch (kind) {
    case PartitionKeyKind::kBoolean:
      return valueAt<bool>(column, index) ? ~0ULL : 0;
    case PartitionKeyKind::kTinyint:
      return hashSmallInt(valueAt<int8_t>(column, index));
    case PartitionKeyKind::kSmallint:
      return hashSmallInt(valueAt<int16_t>(column, index));
    case PartitionKeyKind::kInteger:
      return hashSmallInt(valueAt<int32_t>(column, index));
    case PartitionKeyKind::kBigint:
      return twangMix64(valueAt<uint64_t>(column, index));
    case PartitionKeyKind::kHugeint: {
      // folly::hasher<int128_t>: hash_128_to_64(high, low).
      const auto* words = reinterpret_cast<const uint64_t*>(column.base);
      return hashMix(words[2 * index + 1], words[2 * index]);
    }
    case PartitionKeyKind::kReal:
      return hashFloatingPoint<float, uint32_t>(
          valueAt<float>(column, index), 0x7fc00000U);
    case PartitionKeyKind::kDouble:
      return hashFloatingPoint<double, uint64_t>(
          valueAt<double>(column, index), 0x7ff8000000000000ULL);
    case PartitionKeyKind::kVarchar: {
      const auto& string = valueAt<StringView>(column, index);
      return hashBytes(kStringSeed, string.data(), string.size());
    }
    case PartitionKeyKind::kTimestamp: {
      const auto& timestamp = valueAt<DeviceTimestamp>(column, index);
      return hashMix(static_cast<uint64_t>(timestamp.seconds), timestamp.nanos);
    }
  }
  return 0;
}

// HiveHash::hashInt64().
__device__ uint32_t hiveHashInt64(int64_t value) {
  const auto bits = static_cast<uint64_t>(value);
  return static_cast<uint32_t>((bits >> 32) ^ bits);
}

// HiveHash::hashOne() of a non-null value. Floating point keeps -0 as in
// HiveHash's default zero mode.
__device__ uint32_t
hiveHash(PartitionKeyKind kind, const Operand& column, int32_t index) {
  switch (kind) {
    case PartitionKeyKind::kBoolean:
      return valueAt<bool>(column, index) ? 1 : 0;
    case PartitionKeyKind::kTinyint:
      return static_cast<uint32_t>(valueAt<int8_t>(column, index));
    case PartitionKeyKind::kSmallint:
      return static_cast<uint32_t>(valueAt<int16_t>(column, index));
    case PartitionKeyKind::kInteger:
      return static_cast<uint32_t>(valueAt<int32_t>(column, index));
    case PartitionKeyKind::kBigint:
      return hiveHashInt64(valueAt<int64_t>(column, index));
    case PartitionKeyKind::kReal: {
      const float value = valueAt<float>(column, index);
      uint32_t bits = 0x7fc00000U;
      if (value == value) {
        memcpy(&bits, &value, sizeof(bits));
      }
      return bits;
    }
    case PartitionKeyKind::kDouble: {
      const double value = valueAt<double>(column, index);
      int64_t bits = 0x7ff8000000000000LL;
      if (value == value) {
        memcpy(&bits, &value, sizeof(bits));
      }
      return hiveHashInt64(bits);
    }
    case PartitionKeyKind::kVarchar: {
      const auto& string = valueAt<StringView>(column, index);
      const char* data = string.data();
      uint32_t hash = 0;
      for (uint32_t i = 0; i < string.size(); ++i) {
        hash = hash * 31 + static_cast<uint32_t>(static_cast<int8_t>(data[i]));
      }
      return hash;
    }
    case PartitionKeyKind::kTimestamp: {
      const auto& timestamp = valueAt<DeviceTimestamp>(column, index);
      return hiveHashInt64(
          (timestamp.seconds << 30) | static_cast<int64_t>(timestamp.nanos));
    }
    case PartitionKeyKind::kHugeint:
      // The host rejects HUGEINT keys for Hive bucketing.
      return 0;
  }
  return 0;
}

__device__ uint64_t
veloxRowHash(const PartitionHashParams& params, int32_t row) {
  uint64_t result = 0;
  for (int32_t i = 0; i < params.numKeys; ++i) {
    const auto& key = params.keys[i];
    const int32_t index = keyIndex(key, row);
    const uint64_t hash = isNullAt(*key.column, index)
        ? kVeloxNullHash
        : veloxHash(key.kind, *key.column, index);
    result = i == 0 ? hash : hashMix(result, hash);
  }
  return result;
}

__device__ uint32_t
hiveRowHash(const PartitionHashParams& params, int32_t row) {
  uint32_t result = 0;
  for (int32_t i = 0; i < params.numKeys; ++i) {
    const auto& key = params.keys[i];
    const int32_t index = keyIndex(key, row);
    const uint32_t hash = isNullAt(*key.column, index)
        ? 0
        : hiveHash(key.kind, *key.column, index);
    result = i == 0 ? hash : result * 31 + hash;
  }
  return result;
}

__device__ bool isActive(const PartitionHashParams& params, int32_t row) {
  if (row >= params.numRows) {
    return false;
  }
  if (params.status == nullptr) {
    return true;
  }
  return row % kBlockSize < params.status[row / kBlockSize].numRows;
}

// True if a key column that is not a constant is null in 'row'.
__device__ bool hasNullKey(const PartitionHashParams& params, int32_t row) {
  for (int32_t i = 0; i < params.numKeys; ++i) {
    const auto& key = params.keys[i];
    if (!key.isConstant && isNullAt(*key.column, keyIndex(key, row))) {
      return true;
    }
  }
  return false;
}

// True if 'row' is the first active row of the batch. Only the first row of
// a block can be.
__device__ bool isFirstActive(const PartitionHashParams& params, int32_t row) {
  if (row % kBlockSize != 0) {
    return false;
  }
  if (params.status == nullptr) {
    return row == 0;
  }
  for (int32_t block = 0; block < row / kBlockSize; ++block) {
    if (params.status[block].numRows > 0) {
      return false;
    }
  }
  return true;
}

__device__ bool isReplicated(const PartitionHashParams& params, int32_t row) {
  return (params.replicateNullKeys && hasNullKey(params, row)) ||
      (params.replicateFirstRow && isFirstActive(params, row));
}

__global__ void partitionHashKernel(PartitionHashParams params) {
  const auto row = blockIdx.x * kBlockSize + threadIdx.x;
  if (row >= params.numRows) {
    return;
  }
  if (!isActive(params, row)) {
    params.destinations[row] = -1;
    return;
  }
  int32_t destination = 0;
  uint64_t hash = 0;
  switch (params.kind) {
    case PartitionKind::kHash:
      hash = veloxRowHash(params, row);
      destination = static_cast<int32_t>(hash % params.numPartitions);
      break;
    case PartitionKind::kHiveBucket: {
      const uint32_t hiveHash = hiveRowHash(params, row);
      hash = hiveHash;
      const int32_t bucket = static_cast<int32_t>(
          (hiveHash & 0x7fffffffU) % static_cast<uint32_t>(params.numBuckets));
      destination = params.bucketToPartition != nullptr
          ? params.bucketToPartition[bucket]
          : bucket;
      break;
    }
    case PartitionKind::kSingle:
      break;
  }
  if (isReplicated(params, row)) {
    destination = kReplicatedRow;
    if (params.numReplicated != nullptr) {
      atomicAdd(params.numReplicated, 1);
    }
  }
  params.destinations[row] = destination;
  if (params.hashes != nullptr) {
    params.hashes[row] = hash;
  }
}

__global__ void replicatedRowsKernel(
    const int32_t* destinations,
    int32_t numRows,
    int32_t* replicatedRows,
    int32_t* counter) {
  const auto row = blockIdx.x * kBlockSize + threadIdx.x;
  if (row < numRows && destinations[row] == kReplicatedRow) {
    replicatedRows[atomicAdd(counter, 1)] = row;
  }
}

__global__ void replicasKernel(ReplicaParams params) {
  const auto i = blockIdx.x * kBlockSize + threadIdx.x;
  if (i >= params.numRows) {
    return;
  }
  const int64_t replica = static_cast<int64_t>(params.firstReplica) + i;
  const int32_t row = params.replicatedRows[replica % params.numReplicated];
  params.destinations[i] = static_cast<int32_t>(replica / params.numReplicated);
  for (int32_t column = 0; column < params.numIndices; ++column) {
    int32_t** indices = params.indices[column];
    const int32_t* block =
        indices == nullptr ? nullptr : indices[row / kBlockSize];
    params.replicaIndices[static_cast<int64_t>(column) * params.numRows + i] =
        block == nullptr ? row : block[row % kBlockSize];
  }
}

} // namespace

void launchReplicatedRows(
    const int32_t* destinations,
    int32_t numRows,
    int32_t* replicatedRows,
    int32_t* counter,
    Stream& stream) {
  if (numRows == 0) {
    return;
  }
  const int32_t numBlocks = (numRows + kBlockSize - 1) / kBlockSize;
  replicatedRowsKernel<<<numBlocks, kBlockSize, 0, stream.stream()->stream>>>(
      destinations, numRows, replicatedRows, counter);
  CUDA_CHECK(cudaGetLastError());
}

void launchReplicas(const ReplicaParams& params, Stream& stream) {
  if (params.numRows == 0) {
    return;
  }
  const int32_t numBlocks = (params.numRows + kBlockSize - 1) / kBlockSize;
  replicasKernel<<<numBlocks, kBlockSize, 0, stream.stream()->stream>>>(params);
  CUDA_CHECK(cudaGetLastError());
}

void launchPartitionHash(const PartitionHashParams& params, Stream& stream) {
  if (params.numRows == 0) {
    return;
  }
  initCrc32cTable();
  const int32_t numBlocks = (params.numRows + kBlockSize - 1) / kBlockSize;
  partitionHashKernel<<<numBlocks, kBlockSize, 0, stream.stream()->stream>>>(
      params);
  CUDA_CHECK(cudaGetLastError());
}

} // namespace facebook::velox::wave
