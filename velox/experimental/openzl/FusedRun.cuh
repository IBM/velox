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

// The fused one-block-per-run kernel: one kernel for the codecs that decode
// a run with one block. The setup kernels build its descriptors.

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "velox/experimental/openzl/BitpackRun.cuh"
#include "velox/experimental/openzl/ConcatRun.cuh"
#include "velox/experimental/openzl/ConstantRun.cuh"
#include "velox/experimental/openzl/DeltaRun.cuh"
#include "velox/experimental/openzl/EntropyV2Run.cuh"
#include "velox/experimental/openzl/FieldLzRun.cuh"
#include "velox/experimental/openzl/LegacyEntropyRun.cuh"
#include "velox/experimental/openzl/QuantizeRun.cuh"
#include "velox/experimental/openzl/RangePackRun.cuh"
#include "velox/experimental/openzl/RunGraph.cuh"
#include "velox/experimental/openzl/TokenizeRun.cuh"
#include "velox/experimental/openzl/TransposeRun.cuh"

namespace facebook::velox::openzl {

namespace fused_run {

template <typename... Members>
struct FusedRunKernel {
  // Members with kThreads 32 decode on warp 0 and must not synchronize the
  // block; the others work with any block size.
  static constexpr int kThreads = 256;
  /// Four blocks per SM in graph launches: at most 64 registers.
  static constexpr int kMinBlocksPerSm = 4;
  static constexpr size_t kSharedBytes =
      std::max({size_t{0}, Members::kSharedBytes...});
  static constexpr size_t kPayloadBytes =
      std::max({size_t{16}, sizeof(typename Members::Desc)...});

  struct alignas(16) Desc {
    uint32_t member;
    uint32_t unused[3];
    alignas(16) std::byte payload[kPayloadBytes];
  };

  /// False for a member that reads its inputs through the read-only data
  /// cache (kReadsInputsCoherently = false), such as legacy entropy.
  __host__ __device__ static bool readsInputsCoherently(const Desc& desc) {
    uint32_t index = 0;
    bool coherent = true;
    (void)((memberReadsCoherently<Members>(desc.member, index++, coherent)) ||
           ...);
    return coherent;
  }

  __device__ static void decodeRun(const Desc& desc, std::byte* shared) {
    dispatch<0, Members...>(desc, shared);
  }

 private:
  template <typename Member>
  __host__ __device__ static bool
  memberReadsCoherently(uint32_t member, uint32_t index, bool& coherent) {
    if (member != index) {
      return false;
    }
    if constexpr (requires { Member::kReadsInputsCoherently; }) {
      coherent = Member::kReadsInputsCoherently;
    }
    return true;
  }

  // Each member is its own function, so that the registers one member
  // needs do not make the others spill.
  template <typename Member>
  __device__ __noinline__ static void decodeMember(
      const typename Member::Desc& member,
      std::byte* shared) {
    Member::decodeRun(member, shared);
  }

  template <uint32_t I, typename Member, typename... Rest>
  __device__ static void dispatch(const Desc& desc, std::byte* shared) {
    if (desc.member == I) {
      const auto& member =
          *reinterpret_cast<const typename Member::Desc*>(desc.payload);
      if constexpr (Member::kThreads == 32) {
        if (threadIdx.x < 32) {
          decodeMember<Member>(member, shared);
        }
      } else {
        decodeMember<Member>(member, shared);
      }
      return;
    }
    if constexpr (sizeof...(Rest) > 0) {
      dispatch<I + 1, Rest...>(desc, shared);
    }
  }
};

using Fused = FusedRunKernel<
    legacy_entropy_run::LegacyEntropyKernel,
    field_lz_run::FieldLzKernel,
    quantize_run::QuantizeKernel,
    transpose_run::TransposeSplitKernel,
    delta_run::DeltaKernel,
    tokenize_run::TokenizeKernel,
    bitpack_run::BitpackKernel,
    range_pack_run::RangePackKernel,
    constant_run::ConstantKernel,
    entropy_v2_run::EntropyV2Kernel,
    concat_run::ConcatKernel>;

} // namespace fused_run

} // namespace facebook::velox::openzl
