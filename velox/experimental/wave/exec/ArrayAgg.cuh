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

#include <cuda/atomic>
#include "velox/experimental/wave/exec/ExprKernel.h"
#include "velox/experimental/wave/exec/Varlen.cuh"

/// Device side accumulator of array_agg. The values of a group are appended
/// under a lock in the accumulator. The space comes from the group by's
/// AccumulatorArena and an update that does not fit leaves the accumulator
/// unchanged, so that the update can be retried after the host adds space.
namespace facebook::velox::wave {

/// Returns 'bytes' of space from 'arena', aligned at 8. Returns nullptr and
/// records the need if the space is not available.
__device__ inline char* accumulatorAllocate(
    AccumulatorArena* arena,
    int64_t bytes) {
  bytes = (bytes + 7) & ~7LL;
  const auto start =
      atomicAdd(&arena->fill, static_cast<unsigned long long>(bytes));
  if (start + bytes > arena->capacity) {
    atomicAdd(&arena->bytesNeeded, static_cast<unsigned long long>(bytes));
    return nullptr;
  }
  return arena->base + start;
}

__device__ inline void lockAccumulator(int32_t* lock) {
  auto* atomic =
      reinterpret_cast<cuda::atomic<int32_t, cuda::thread_scope_device>*>(lock);
  while (atomic->exchange(1, cuda::memory_order_acquire) != 0) {
    __nanosleep(32);
  }
}

__device__ inline void unlockAccumulator(int32_t* lock) {
  reinterpret_cast<cuda::atomic<int32_t, cuda::thread_scope_device>*>(lock)
      ->store(0, cuda::memory_order_release);
}

/// Returns 'value' of lane 'source' in 'mask'. 'T' may be wider than a
/// register, e.g. a StringView or an ArrayView.
template <typename T>
__device__ inline T
shuffleValue(uint32_t mask, const T& value, int32_t source) {
  constexpr int32_t kWords = (sizeof(T) + 3) / 4;
  uint32_t words[kWords];
  memcpy(words, &value, sizeof(T));
  for (auto i = 0; i < kWords; ++i) {
    words[i] = __shfl_sync(mask, words[i], source);
  }
  T result;
  memcpy(&result, words, sizeof(T));
  return result;
}

/// Size in bytes of the copy of 'value' in the arena: the bytes of a string
/// that is not inline.
template <typename T>
__device__ inline int64_t copiedBytes(const T& /*value*/) {
  return 0;
}

template <>
__device__ inline int64_t copiedBytes(const StringView& value) {
  return value.isInline() ? 0 : value.size();
}

/// Returns a copy of 'value' that does not reference the input. The bytes of
/// a string that is not inline go to 'bytes', which is advanced.
template <typename T>
__device__ inline T copyValue(const T& value, char*& /*bytes*/) {
  return value;
}

template <>
__device__ inline StringView copyValue(const StringView& value, char*& bytes) {
  if (value.isInline()) {
    return value;
  }
  memcpy(bytes, value.data(), value.size());
  auto copy = makeStringView(bytes, value.size());
  bytes += value.size();
  return copy;
}

/// Describes how an input value of type T is stored in an
/// ArrayAggAccumulator. A scalar or a string is an element of 'elements'.
template <typename T>
struct ArrayAggElement {
  // Bytes per element in 'elements.base'.
  static constexpr int32_t kWidth = sizeof(T);
  // Bytes per value in 'values.base'. 0 if there is no 'values'.
  static constexpr int32_t kValueWidth = 0;

  __device__ static int32_t numValues(const T& /*value*/) {
    return 0;
  }

  __device__ static int64_t bytes(const T& value) {
    return copiedBytes(value);
  }

  __device__ static void
  append(ArrayAggAccumulator* acc, const T& value, char*& bytes) {
    reinterpret_cast<T*>(acc->elements.base)[acc->size] =
        copyValue(value, bytes);
  }
};

/// An input array is an element of ARRAY type. Its values are appended to
/// 'values'.
template <typename U>
struct ArrayAggElement<ArrayView<U>> {
  // An offset in 'elements.base' and a size in 'elements.sizes'.
  static constexpr int32_t kWidth = sizeof(int32_t);
  static constexpr int32_t kValueWidth = sizeof(U);

  __device__ static int32_t numValues(const ArrayView<U>& value) {
    return value.size;
  }

  __device__ static int64_t bytes(const ArrayView<U>& value) {
    int64_t total = 0;
    for (auto i = 0; i < value.size; ++i) {
      if (!value.isNullAt(i)) {
        total += copiedBytes(value[i]);
      }
    }
    return total;
  }

  __device__ static void
  append(ArrayAggAccumulator* acc, const ArrayView<U>& value, char*& bytes) {
    reinterpret_cast<int32_t*>(acc->elements.base)[acc->size] = acc->numValues;
    acc->elements.sizes[acc->size] = value.size;
    auto* values = reinterpret_cast<U*>(acc->values.base);
    for (auto i = 0; i < value.size; ++i) {
      const auto idx = acc->numValues + i;
      if (value.isNullAt(i)) {
        acc->values.nulls[idx] = kNull;
        continue;
      }
      acc->values.nulls[idx] = kNotNull;
      values[idx] = copyValue(value[i], bytes);
    }
    acc->numValues += value.size;
    acc->values.size = acc->numValues;
  }
};

/// Initializes the accumulator of a new group. 'isArray' is true for an input
/// of ARRAY type.
__device__ inline void initArrayAgg(ArrayAggAccumulator* acc, bool isArray) {
  memset(acc, 0, sizeof(ArrayAggAccumulator));
  acc->elements.indexMask = ~0;
  acc->values.indexMask = ~0;
  if (isArray) {
    acc->elements.children = &acc->values;
  }
}

/// Returns the new capacity for holding 'needed' items if 'capacity' is not
/// enough, else 'capacity'.
__device__ inline int32_t grownCapacity(int32_t capacity, int32_t needed) {
  if (needed <= capacity) {
    return capacity;
  }
  constexpr int64_t kMaxCapacity = 0x7fffffff;
  const int64_t doubled = 2 * static_cast<int64_t>(capacity);
  const int64_t grown = doubled > needed ? doubled : max(needed, 4);
  return static_cast<int32_t>(grown < kMaxCapacity ? grown : kMaxCapacity);
}

/// Makes room in 'acc' for 'numNew' more elements, 'numNewValues' more values
/// and 'numBytes' bytes of strings. Sets 'bytes' to the space for the
/// strings. Returns false and leaves 'acc' unchanged if 'arena' does not
/// have the space. The caller holds the lock of 'acc'.
template <typename T>
__device__ bool arrayAggReserve(
    ArrayAggAccumulator* acc,
    AccumulatorArena* arena,
    int32_t numNew,
    int32_t numNewValues,
    int64_t numBytes,
    char*& bytes) {
  using Element = ArrayAggElement<T>;
  constexpr bool kIsArray = Element::kValueWidth > 0;
  // Sizes in bytes are computed in 64 bits, since a capacity times the width
  // of a StringView can pass 2^31.
  const int64_t newCapacity = grownCapacity(acc->capacity, acc->size + numNew);
  const int64_t newValuesCapacity =
      grownCapacity(acc->valuesCapacity, acc->numValues + numNewValues);
  // Bytes of each part rounded to 8, so that the next part is aligned.
  auto partBytes = [](int64_t bytes) { return (bytes + 7) & ~7LL; };
  char* elements = nullptr;
  if (newCapacity != acc->capacity) {
    elements = accumulatorAllocate(
        arena,
        partBytes(newCapacity * Element::kWidth) + partBytes(newCapacity) +
            (kIsArray ? partBytes(newCapacity * sizeof(int32_t)) : 0));
    if (!elements) {
      return false;
    }
  }
  char* values = nullptr;
  if (newValuesCapacity != acc->valuesCapacity) {
    values = accumulatorAllocate(
        arena,
        partBytes(newValuesCapacity * Element::kValueWidth) +
            partBytes(newValuesCapacity));
    if (!values) {
      return false;
    }
  }
  bytes = nullptr;
  if (numBytes > 0) {
    bytes = accumulatorAllocate(arena, numBytes);
    if (!bytes) {
      return false;
    }
  }
  if (elements) {
    auto* nulls = elements + partBytes(newCapacity * Element::kWidth);
    memcpy(
        elements,
        acc->elements.base,
        static_cast<int64_t>(acc->size) * Element::kWidth);
    memcpy(nulls, acc->elements.nulls, acc->size);
    acc->elements.base = elements;
    acc->elements.nulls = reinterpret_cast<uint8_t*>(nulls);
    if (kIsArray) {
      auto* sizes = reinterpret_cast<int32_t*>(nulls + partBytes(newCapacity));
      memcpy(sizes, acc->elements.sizes, acc->size * sizeof(int32_t));
      acc->elements.sizes = sizes;
    }
    acc->capacity = static_cast<int32_t>(newCapacity);
  }
  if (values) {
    auto* nulls = values + partBytes(newValuesCapacity * Element::kValueWidth);
    memcpy(
        values,
        acc->values.base,
        static_cast<int64_t>(acc->numValues) * Element::kValueWidth);
    memcpy(nulls, acc->values.nulls, acc->numValues);
    acc->values.base = values;
    acc->values.nulls = reinterpret_cast<uint8_t*>(nulls);
    acc->valuesCapacity = static_cast<int32_t>(newValuesCapacity);
  }
  return true;
}

/// Appends the values of the lanes in 'peers' to 'acc'. All lanes in 'peers'
/// update the same row. 'leader' takes the lock of 'acc', makes room for all
/// of them and appends them. If the space does not fit, the lanes in 'peers'
/// get kInsufficientMemory and 'acc' is unchanged. Returns true if the lanes
/// ran out of space.
template <typename T>
__device__ bool arrayAggUpdate(
    uint32_t peers,
    int32_t leader,
    int32_t lane,
    ArrayAggAccumulator* acc,
    AccumulatorArena* arena,
    const T& value,
    bool isNull,
    ErrorCode& laneStatus) {
  using Element = ArrayAggElement<T>;
  int32_t numNew = 0;
  int32_t numNewValues = 0;
  int64_t numBytes = 0;
  for (auto toUpdate = peers; toUpdate; toUpdate &= toUpdate - 1) {
    const auto peer = __ffs(toUpdate) - 1;
    const auto peerValue = shuffleValue(peers, value, peer);
    const bool peerIsNull = __shfl_sync(peers, isNull, peer);
    ++numNew;
    if (!peerIsNull) {
      numNewValues += Element::numValues(peerValue);
      numBytes += Element::bytes(peerValue);
    }
  }
  bool fits = true;
  char* bytes = nullptr;
  if (lane == leader) {
    lockAccumulator(&acc->lock);
    fits =
        arrayAggReserve<T>(acc, arena, numNew, numNewValues, numBytes, bytes);
    if (!fits) {
      unlockAccumulator(&acc->lock);
    }
  }
  fits = __shfl_sync(peers, fits, leader);
  if (!fits) {
    laneStatus = ErrorCode::kInsufficientMemory;
    return true;
  }
  for (auto toUpdate = peers; toUpdate; toUpdate &= toUpdate - 1) {
    const auto peer = __ffs(toUpdate) - 1;
    const auto peerValue = shuffleValue(peers, value, peer);
    const bool peerIsNull = __shfl_sync(peers, isNull, peer);
    if (lane == leader) {
      if (peerIsNull) {
        acc->elements.nulls[acc->size] = kNull;
      } else {
        acc->elements.nulls[acc->size] = kNotNull;
        Element::append(acc, peerValue, bytes);
      }
      ++acc->size;
    }
  }
  if (lane == leader) {
    acc->elements.size = acc->size;
    unlockAccumulator(&acc->lock);
  }
  return false;
}

/// Appends the elements of the arrays of the lanes in 'peers' to 'acc'. The
/// arrays are accumulators of a partial array_agg of values of type T. A
/// null array adds nothing. Like arrayAggUpdate() otherwise.
template <typename T>
__device__ bool arrayAggMerge(
    uint32_t peers,
    int32_t leader,
    int32_t lane,
    ArrayAggAccumulator* acc,
    AccumulatorArena* arena,
    const ArrayView<T>& value,
    bool isNull,
    ErrorCode& laneStatus) {
  using Element = ArrayAggElement<T>;
  static_assert(Element::kValueWidth == 0, "Merge of nested arrays");
  int32_t numNew = 0;
  int64_t numBytes = 0;
  for (auto toUpdate = peers; toUpdate; toUpdate &= toUpdate - 1) {
    const auto peer = __ffs(toUpdate) - 1;
    const auto peerValue = shuffleValue(peers, value, peer);
    const bool peerIsNull = __shfl_sync(peers, isNull, peer);
    if (peerIsNull) {
      continue;
    }
    numNew += peerValue.size;
    for (auto i = 0; i < peerValue.size; ++i) {
      if (!peerValue.isNullAt(i)) {
        numBytes += Element::bytes(peerValue[i]);
      }
    }
  }
  bool fits = true;
  char* bytes = nullptr;
  if (lane == leader) {
    lockAccumulator(&acc->lock);
    fits = arrayAggReserve<T>(acc, arena, numNew, 0, numBytes, bytes);
    if (!fits) {
      unlockAccumulator(&acc->lock);
    }
  }
  fits = __shfl_sync(peers, fits, leader);
  if (!fits) {
    laneStatus = ErrorCode::kInsufficientMemory;
    return true;
  }
  for (auto toUpdate = peers; toUpdate; toUpdate &= toUpdate - 1) {
    const auto peer = __ffs(toUpdate) - 1;
    const auto peerValue = shuffleValue(peers, value, peer);
    const bool peerIsNull = __shfl_sync(peers, isNull, peer);
    if (lane != leader || peerIsNull) {
      continue;
    }
    for (auto i = 0; i < peerValue.size; ++i) {
      if (peerValue.isNullAt(i)) {
        acc->elements.nulls[acc->size] = kNull;
      } else {
        acc->elements.nulls[acc->size] = kNotNull;
        Element::append(acc, peerValue[i], bytes);
      }
      ++acc->size;
    }
  }
  if (lane == leader) {
    acc->elements.size = acc->size;
    unlockAccumulator(&acc->lock);
  }
  return false;
}

/// Stores the result of 'acc' as the lane's row of the ARRAY operand
/// 'opIdx'. The elements stay in the accumulator. A group with no values is
/// null.
__device__ inline void extractArrayAgg(
    Operand** operands,
    OperandIndex opIdx,
    int32_t blockBase,
    ArrayAggAccumulator* acc) {
  auto* op = operands[opIdx];
  const auto row = blockBase + threadIdx.x;
  if (acc->size == 0) {
    op->nulls[row] = kNull;
    op->sizes[row] = 0;
    return;
  }
  if (op->nulls) {
    op->nulls[row] = kNotNull;
  }
  reinterpret_cast<int32_t*>(op->base)[row] = 0;
  op->sizes[row] = acc->size;
  op->childOverride[row] = &acc->elements;
}

} // namespace facebook::velox::wave
