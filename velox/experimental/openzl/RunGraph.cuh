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

// The graph launch of the fused run kernel: one launch decodes the runs of
// a batch of frames, one block per run at a time. Blocks take runs in order
// from a ticket; a block waits until the runs that produce its run's inputs
// are done, decodes it, and counts down its consumers. Taking runs in order
// means that every producer of a waiting run is taken by a block that runs,
// so it cannot deadlock.
//
// A kernel decodes one run with Kernel::decodeRun(desc, shared) on all
// Kernel::kThreads threads of a block, with Kernel::kSharedBytes of dynamic
// shared memory.

#include <cstddef>
#include <cstdint>
#include <type_traits>

#include <cuda_runtime.h>

namespace facebook::velox::openzl {

namespace run_block_kernel_detail {

/// Consumers a run can have in one graph launch.
constexpr uint32_t kMaxGraphConsumers = 6;
/// zstd frames whose done marks a run waits for, besides its producers.
constexpr uint32_t kMaxZstdWaits = 2;
/// Merged batches in one graph launch.
constexpr uint32_t kMaxGraphBatches = 32;
/// Bytes in front of a batch's graph nodes; the first batch keeps the ticket
/// there.
constexpr size_t kGraphHeaderBytes = 16;

/// The device state of one run of a graph launch.
struct GraphNode {
  /// Producers of the run's inputs in this launch that are not done.
  int32_t pending;
  uint32_t numConsumers;
  /// Indexes of the consumers in the launch.
  uint32_t consumers[kMaxGraphConsumers];
  /// A group is a run decoded as pieces in consecutive nodes: the head
  /// waits for the producers and starts the others (whose pending is 1),
  /// and the last piece to finish signals the head's consumers. 0 when
  /// the run is not a group, else the head's index plus one.
  uint32_t groupHead;
  /// On the head: the pieces, and the pieces not finished.
  uint32_t groupSize;
  int32_t groupLeft;
  /// zstd frames, by index in GraphTable::zstdDone, that must be done.
  uint32_t numZstdWaits;
  uint32_t zstdWaits[kMaxZstdWaits];
};

struct GraphTable {
  uint32_t numBatches;
  uint32_t begin[kMaxGraphBatches + 1];
  const void* descs[kMaxGraphBatches];
  GraphNode* nodes[kMaxGraphBatches];
  uint32_t* ticket;
  /// Null, or 3 nanosecond times per run (ticket taken, producers done,
  /// run done) for tuning.
  uint64_t* timing;
  /// Done marks of the zstd frames in GraphNode::zstdWaits, or null.
  const uint32_t* zstdDone;
  /// Each block decodes one run and exits, so that other kernels get the
  /// SMs as runs end; the launch then has a block per run.
  bool oneRunPerBlock;
  /// Null, or the first and end run of the launch in device memory, for a
  /// launch whose runs are counted on the device. The launch then has one
  /// batch and its runs are descs[0] and nodes[0] from the first.
  const uint32_t* range;
  /// Null, or a word in device memory: when not 0, the launch decodes
  /// nothing, e.g. because a zstd frame it would read failed.
  const uint32_t* abort;
};

__device__ inline uint32_t graphFirst(const GraphTable& table) {
  return table.range != nullptr ? table.range[0] : 0;
}

__device__ __forceinline__ uint64_t globalTimer() {
  uint64_t t;
  asm volatile("mov.u64 %0, %%globaltimer;" : "=l"(t));
  return t;
}

__device__ inline uint32_t graphBatchOf(const GraphTable& table, uint32_t run) {
  uint32_t batch = 0;
  while (run >= table.begin[batch + 1]) {
    ++batch;
  }
  return batch;
}

__device__ inline GraphNode& graphNode(const GraphTable& table, uint32_t run) {
  const uint32_t batch = graphBatchOf(table, run);
  return table.nodes[batch][graphFirst(table) + run - table.begin[batch]];
}

/// Kernel::kMinBlocksPerSm, or 1: the blocks of a graph launch that must
/// fit on an SM, which bounds the registers.
template <typename Kernel, typename = void>
struct MinBlocksPerSm {
  static constexpr int value = 1;
};
template <typename Kernel>
struct MinBlocksPerSm<Kernel, std::void_t<decltype(Kernel::kMinBlocksPerSm)>> {
  static constexpr int value = Kernel::kMinBlocksPerSm;
};

template <typename Kernel>
__global__ void __launch_bounds__(
    Kernel::kThreads,
    MinBlocksPerSm<Kernel>::value) decodeGraph(const GraphTable table) {
  using Desc = typename Kernel::Desc;
  extern __shared__ __align__(16) std::byte shared[];
  __shared__ uint32_t taken;
  __shared__ bool skip;
  const uint32_t first = graphFirst(table);
  const uint32_t total = table.range != nullptr ? table.range[1] - first
                                                : table.begin[table.numBatches];
  if (table.abort != nullptr &&
      *reinterpret_cast<const volatile uint32_t*>(table.abort) != 0) {
    return;
  }
  while (true) {
    if (threadIdx.x == 0) {
      taken = atomicAdd(table.ticket, 1u);
    }
    __syncthreads();
    const uint32_t run = taken;
    if (run >= total) {
      return;
    }
    const uint32_t batch = graphBatchOf(table, run);
    GraphNode& node = table.nodes[batch][first + run - table.begin[batch]];
    if (threadIdx.x == 0) {
      if (table.timing != nullptr) {
        table.timing[3 * run] = globalTimer();
      }
      while (*reinterpret_cast<volatile int32_t*>(&node.pending) > 0) {
        __nanosleep(64);
      }
      const uint32_t numWaits =
          table.zstdDone != nullptr ? node.numZstdWaits : 0;
      for (uint32_t k = 0; k < numWaits; ++k) {
        const volatile uint32_t* mark = table.zstdDone + node.zstdWaits[k];
        while (*mark == 0) {
          __nanosleep(256);
        }
      }
      // Acquire: the producers' writes are visible after this.
      __threadfence();
      // The abort word is final once the zstd frames are done, so a run
      // that reads zstd output, or a run after one, sees it here.
      skip = table.abort != nullptr &&
          *reinterpret_cast<const volatile uint32_t*>(table.abort) != 0;
      if (table.timing != nullptr) {
        table.timing[3 * run + 1] = globalTimer();
      }
      // A group's head starts the other pieces; they read the same
      // inputs, which are final now.
      for (uint32_t k = 1; k < node.groupSize; ++k) {
        atomicSub(&graphNode(table, run + k).pending, 1);
      }
    }
    __syncthreads();
    // A skipped run still signals its consumers, which then skip too.
    if (!skip) {
      Kernel::decodeRun(
          static_cast<const Desc*>(
              table.descs[batch])[first + run - table.begin[batch]],
          shared);
    }
    __syncthreads();
    if (threadIdx.x == 0) {
      if (table.timing != nullptr) {
        table.timing[3 * run + 2] = globalTimer();
      }
      // Release: this run's writes are visible before the counts drop.
      __threadfence();
      const GraphNode* owner = &node;
      bool last = true;
      if (node.groupHead != 0) {
        GraphNode& head = graphNode(table, node.groupHead - 1);
        last = atomicSub(&head.groupLeft, 1) == 1;
        owner = &head;
        // Acquire the other pieces' writes before the consumers run.
        __threadfence();
      }
      if (last) {
        for (uint32_t c = 0; c < owner->numConsumers; ++c) {
          atomicSub(&graphNode(table, owner->consumers[c]).pending, 1);
        }
      }
    }
    if (table.oneRunPerBlock) {
      return;
    }
  }
}

} // namespace run_block_kernel_detail

} // namespace facebook::velox::openzl
