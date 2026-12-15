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

#include "velox/experimental/wave/common/HashTable.cuh"
#include "velox/experimental/wave/exec/WaveCore.cuh"

namespace facebook::velox::wave {

inline __device__ JoinShared* joinShared(WaveShared* shared) {
  return reinterpret_cast<JoinShared*>(&shared->data);
}

template <
    WaveJoinType kJoinType,
    int32_t gridStatusSize,
    int32_t blockStatusOffset>
int64_t __device__ loadJoinNext(WaveShared* shared, ErrorCode& laneStatus) {
  auto* status = blockStatus<HashJoinExpandBlockStatus>(
      shared, gridStatusSize, blockStatusOffset);
  // All lanes call this at the start of a continue. The barriers order the
  // reset after earlier reads of 'numRows' and before joinResult() counts
  // rows into it with atomics.
  __syncthreads();
  if (threadIdx.x == 0) {
    shared->numRows = 0;
  }
  __syncthreads();
  auto h = reinterpret_cast<int64_t>(status->next[threadIdx.x]);
  if constexpr (kJoinType == WaveJoinType::kLeft) {
    // A lane that is not done may have no next row, if its row of nulls is
    // still to come.
    laneStatus =
        status->done[threadIdx.x] ? ErrorCode::kInactive : ErrorCode::kOk;
  } else {
    laneStatus = h != 0 ? ErrorCode::kOk : ErrorCode::kInactive;
  }
  return h;
}

// Starts the probe rows of the block for a join whose filter runs in its own
// kernel: inactive lanes are done and no lane has a hit yet.
template <int32_t gridStatusSize, int32_t blockStatusOffset>
void __device__ initJoinLanes(WaveShared* shared, ErrorCode laneStatus) {
  auto* status = blockStatus<HashJoinExpandBlockStatus>(
      shared, gridStatusSize, blockStatusOffset);
  status->done[threadIdx.x] = laneStatus != ErrorCode::kOk;
  status->anyHit[threadIdx.x] = 0;
  status->next[threadIdx.x] = nullptr;
}

// Join result after a filter that ran in its own kernel. 'hitAsInt' is the
// candidate build row and 'filterResult' the filter for it. Each lane that is
// not done gives at most one row, so the result starts a new block. The lane
// then moves to the next build row, which the filter kernel tests on the next
// continue. A left join gives a row of nulls for a probe row that has no next
// build row and no build row that passed the filter.
template <
    typename RowType,
    WaveJoinType kJoinType,
    int32_t indicesIdx,
    int32_t gridStatusOffset,
    int32_t gridStatusSize,
    int32_t blockStatusOffset,
    int32_t hitsIdx>
void __device__ decoupledJoinResult(
    int64_t hitAsInt,
    bool filterResult,
    WaveShared* shared,
    bool hasDuplicates) {
  auto* join = joinShared(shared);
  if (threadIdx.x == 0) {
    join->gridStatus =
        gridStatus<HashJoinExpandGridStatus>(shared, gridStatusOffset);
    join->blockStatus = blockStatus<HashJoinExpandBlockStatus>(
        shared, gridStatusSize, blockStatusOffset);
    join->anyNext = 0;
  }
  __syncthreads();
  auto* status = join->blockStatus;
  const bool active = !status->done[threadIdx.x];
  bool anyHit = status->anyHit[threadIdx.x];
  auto* hit = active ? reinterpret_cast<RowType*>(hitAsInt) : nullptr;
  const bool pass = hit && filterResult;
  RowType* next = hit && hasDuplicates ? *hit->nextPtr() : nullptr;
  bool emit = pass;
  if constexpr (kJoinType == WaveJoinType::kLeft) {
    emit = emit || (active && next == nullptr && !anyHit);
  }
  auto nth =
      exclusiveSum<int32_t, kBlockSize>(emit, &shared->numRows, join->temp);
  if (emit) {
    auto* hits = reinterpret_cast<RowType**>(shared->operands[hitsIdx]->base);
    auto* indices =
        reinterpret_cast<int32_t*>(shared->operands[indicesIdx]->base);
    hits[shared->blockBase + nth] = pass ? hit : nullptr;
    indices[shared->blockBase + nth] = shared->blockBase + threadIdx.x;
  }
  if (active) {
    status->anyHit[threadIdx.x] = anyHit || pass;
    status->done[threadIdx.x] = next == nullptr;
    status->next[threadIdx.x] = next;
  }
  uint32_t flags = __ballot_sync(0xffffffff, next != nullptr);
  if ((threadIdx.x & 31) == 0 && flags) {
    atomicOr(&join->anyNext, flags);
  }
  __syncthreads();
  if (threadIdx.x == 0 && join->anyNext) {
    join->gridStatus->anyContinuable = 1;
  }
}

// Left join result of one round. Each lane that is not done gives at most one
// row: its candidate build row if the filter is true for it, or a row of nulls
// (hit nullptr) if the probe row has no next build row to try and no build row
// passed the filter. Lanes that give a row or no row move to the next build
// row. A lane whose row does not fit in the block keeps its candidate for the
// next round. Returns the same as joinResult().
template <typename RowType, int32_t indicesIdx, int32_t hitsIdx>
bool __device__ __forceinline__ leftJoinResult(
    int64_t& hitAsInt,
    bool filterResult,
    bool joinContinue,
    ErrorCode laneStatus,
    WaveShared* shared,
    bool hasDuplicates) {
  auto* join = joinShared(shared);
  __syncthreads();
  auto* status = join->blockStatus;
  bool active;
  bool anyHit = false;
  if (joinContinue) {
    active = !status->done[threadIdx.x];
    anyHit = status->anyHit[threadIdx.x];
  } else {
    active = laneStatus == ErrorCode::kOk;
  }
  auto* hit = active ? reinterpret_cast<RowType*>(hitAsInt) : nullptr;
  const bool pass = hit && filterResult;
  RowType* next = hit && hasDuplicates ? *hit->nextPtr() : nullptr;
  const bool emit = active && (pass || (next == nullptr && !anyHit));
  bool placed = emit;
  auto* hits = reinterpret_cast<RowType**>(shared->operands[hitsIdx]->base);
  auto* indices =
      reinterpret_cast<int32_t*>(shared->operands[indicesIdx]->base);
  if (!joinContinue) {
    // At most one row per lane, so all fit.
    auto nth =
        exclusiveSum<int32_t, kBlockSize>(emit, &shared->numRows, join->temp);
    if (emit) {
      hits[shared->blockBase + nth] = pass ? hit : nullptr;
      indices[shared->blockBase + nth] = shared->blockBase + threadIdx.x;
    }
  } else if (emit) {
    auto row = atomicAdd(&shared->numRows, 1);
    if (row < kBlockSize) {
      hits[shared->blockBase + row] = pass ? hit : nullptr;
      indices[shared->blockBase + row] = shared->blockBase + threadIdx.x;
    } else {
      placed = false;
    }
  }
  if (!hasDuplicates) {
    // No next rows, so every active lane gave its row in this round.
    __syncthreads();
    return false;
  }
  bool laneDone = !active;
  if (active && (placed || !emit)) {
    anyHit = anyHit || pass;
    hit = next;
    laneDone = next == nullptr;
  }
  status->next[threadIdx.x] = hit;
  status->done[threadIdx.x] = laneDone;
  status->anyHit[threadIdx.x] = anyHit;
  hitAsInt = reinterpret_cast<int64_t>(hit);
  uint32_t flags = __ballot_sync(0xffffffff, !laneDone);
  if ((threadIdx.x & 31) == 0 && flags) {
    atomicOr(&join->anyNext, flags);
  }
  __syncthreads();
  if (threadIdx.x == 0) {
    if (shared->numRows > kBlockSize) {
      shared->numRows = kBlockSize;
    }
    shared->localContinue = shared->numRows < kBlockSize - 32 && join->anyNext;
    if (join->anyNext && !shared->localContinue) {
      join->gridStatus->anyContinuable = 1;
    }
  }
  __syncthreads();
  return shared->localContinue;
}

template <
    typename RowType,
    WaveJoinType kJoinType,
    int32_t indicesIdx,
    int32_t gridstatusOffset,
    int32_t gridStatusSize,
    int32_t blockStatusOffset,
    int32_t hitsIdx>
bool __device__ __forceinline__ joinResult(
    int64_t& hitAsInt,
    bool filterResult,
    bool joinContinue,
    ErrorCode laneStatus,
    WaveShared* shared,
    bool hasDuplicates) {
  RowType* hit =
      reinterpret_cast<RowType*>(laneStatus == ErrorCode::kOk ? hitAsInt : 0);
  if (threadIdx.x == 0) {
    auto* j = joinShared(shared);
    if (hasDuplicates) {
      j->gridStatus =
          gridStatus<HashJoinExpandGridStatus>(shared, gridstatusOffset);
      j->blockStatus = blockStatus<HashJoinExpandBlockStatus>(
          shared, gridStatusSize, blockStatusOffset);
      j->anyNext = 0;
    } else {
      j->gridStatus = nullptr;
      j->blockStatus = nullptr;
    }
  }
  if constexpr (kJoinType == WaveJoinType::kLeft) {
    return leftJoinResult<RowType, indicesIdx, hitsIdx>(
        hitAsInt,
        filterResult,
        joinContinue,
        laneStatus,
        shared,
        hasDuplicates);
  }
  if (!joinContinue) {
    auto nth = exclusiveSum<int32_t, kBlockSize>(
        (hit ? filterResult : 0), &shared->numRows, joinShared(shared)->temp);
    if (hit && filterResult) {
      auto* hits = reinterpret_cast<RowType**>(shared->operands[hitsIdx]->base);
      hits[shared->blockBase + nth] = hit;
      auto* indices =
          reinterpret_cast<int32_t*>(shared->operands[indicesIdx]->base);
      indices[shared->blockBase + nth] = shared->blockBase + threadIdx.x;
    }
    __syncthreads();
    if (threadIdx.x == kBlockSize - 1) {
      shared->numRows = nth + (hit && filterResult);
    }

    if (!hasDuplicates) {
      // syncthreads in caller.
      return false;
    }
    RowType* next = nullptr;
    if (hit) {
      next = *hit->nextPtr();
      hit = next;
      hitAsInt = reinterpret_cast<int64_t>(hit);
    }
    joinShared(shared)->blockStatus->next[threadIdx.x] = next;
    uint32_t flags = __ballot_sync(0xffffffff, next != nullptr);
    if ((threadIdx.x & 31) == 0) {
      if (flags) {
        atomicOr(&joinShared(shared)->anyNext, flags);
        joinShared(shared)->gridStatus->anyContinuable = true;
      }
    }
    __syncthreads();
    if (threadIdx.x == 0) {
      shared->localContinue =
          shared->numRows < kBlockSize - 64 && joinShared(shared)->anyNext;
    }
    __syncthreads();
    // All threads return the same. true if there is space in the output and
    // nexts to look at.
    return shared->localContinue;
  }
  // We come here when there are  places to fill above shared->numRows.
  bool laneFull = false;
  if (hit && filterResult) {
    auto row = atomicAdd(&shared->numRows, 1);
    if (row < kBlockSize) {
      auto* hits = reinterpret_cast<RowType**>(shared->operands[hitsIdx]->base);
      auto* indices =
          reinterpret_cast<int32_t*>(shared->operands[indicesIdx]->base);
      indices[shared->blockBase + row] = shared->blockBase + threadIdx.x;
      hits[shared->blockBase + row] = hit;
    } else {
      laneFull = true;
    }
  }
  // Make sure joinShared is seen on all threads.
  __syncthreads();
  if (!laneFull && hit) {
    auto* next = *hit->nextPtr();
    joinShared(shared)->blockStatus->next[threadIdx.x] = next;
    hitAsInt = reinterpret_cast<int64_t>(next);
  }

  if (threadIdx.x == 0 && shared->numRows > kBlockSize) {
    shared->numRows = kBlockSize;
  }
  uint32_t flags = __ballot_sync(
      0xffffffff,
      joinShared(shared)->blockStatus->next[threadIdx.x] != nullptr);
  if ((threadIdx.x & 31) == 0) {
    if (flags) {
      atomicOr(&joinShared(shared)->anyNext, flags);
    }
  }
  __syncthreads();
  if (threadIdx.x == 0) {
    if (joinShared(shared)->anyNext) {
      joinShared(shared)->gridStatus->anyContinuable = 1;
    }
    shared->localContinue =
        shared->numRows < kBlockSize - 32 && joinShared(shared)->anyNext;
  }
  __syncthreads();
  return shared->localContinue;
}

template <typename RowType, int32_t hitsIdx, typename CopyRow>
void __device__ __forceinline__
joinRow(ErrorCode laneStatus, WaveShared* shared, CopyRow copy) {
  // A nullptr row is a miss of a left join. 'copy' sets the build side to
  // null.
  if (laneStatus == ErrorCode::kOk) {
    RowType** hits =
        reinterpret_cast<RowType**>(shared->operands[hitsIdx]->base);
    copy(
        hits[shared->blockBase + threadIdx.x], shared->blockBase + threadIdx.x);
  }
}

} // namespace facebook::velox::wave
