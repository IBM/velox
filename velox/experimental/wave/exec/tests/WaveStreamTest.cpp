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

#include "velox/experimental/wave/exec/Wave.h"

#include <cuda_runtime.h> // @manual
#include <gtest/gtest.h>
#include <unistd.h>

namespace facebook::velox::wave {
namespace {

class WaveStreamTest : public testing::Test {
 protected:
  void SetUp() override {
    if (int device; cudaGetDevice(&device) != cudaSuccess) {
      GTEST_SKIP() << "No CUDA detected, skipping all tests";
    }
  }
};

// Destroys a WaveStream whose stream ran a kernel that stored to an invalid
// address. The error stays in the CUDA context.
void destroyAfterDeviceFault() {
  auto* device = getDevice();
  setDevice(device);
  KernelSpec spec;
  spec.code =
      "namespace facebook::velox::wave {\n"
      "void __global__ storeToInvalid() {\n"
      "  *reinterpret_cast<volatile int*>(8) = 1;\n"
      "}\n"
      "} // namespace facebook::velox::wave\n";
  spec.entryPoints = {"facebook::velox::wave::storeToInvalid"};
  spec.filePath = "/tmp/storeToInvalid.cu";
  auto module = CompiledModule::create(spec);
  auto arena = std::make_shared<GpuArena>(1 << 20, getAllocator(device));
  auto deviceArena =
      std::make_shared<GpuArena>(1 << 20, getDeviceAllocator(device));
  std::vector<std::unique_ptr<AbstractOperand>> operands;
  OperatorStateMap taskStates;
  OperatorStateMap driverStates;
  auto stream = std::make_unique<WaveStream>(
      arena,
      deviceArena,
      &operands,
      &taskStates,
      &driverStates,
      InstructionStatus{},
      0);
  module->launch(0, 1, 1, 0, stream->newStream(), nullptr);
  stream.reset();
}

TEST_F(WaveStreamTest, destroyAfterDeviceFault) {
  ::testing::FLAGS_gtest_death_test_style = "threadsafe";
  // The CUDA context is unusable after the fault, so the check runs in a
  // child process, which exits without running static destructors.
  EXPECT_EXIT(
      {
        destroyAfterDeviceFault();
        _exit(0);
      },
      testing::ExitedWithCode(0),
      "");
}

// The live bytes of 'arena': its slabs less their free bytes.
int64_t liveBytes(GpuArena& arena) {
  int64_t free = 0;
  for (const auto& [address, slab] : arena.slabs()) {
    free += static_cast<int64_t>(slab->freeBytes());
  }
  return static_cast<int64_t>(arena.retainedSize()) - free;
}

// Host data transferred into the same operand batch after batch, as a Wave
// segment that resumes after Velox operators gets its input, is held only for
// the batch that uses it.
TEST_F(WaveStreamTest, repeatedTransferReleasesPrevious) {
  auto* device = getDevice();
  setDevice(device);
  auto arena = std::make_shared<GpuArena>(1 << 28, getAllocator(device));
  auto deviceArena =
      std::make_shared<GpuArena>(1 << 20, getDeviceAllocator(device));
  std::vector<std::unique_ptr<AbstractOperand>> operands;
  operands.push_back(std::make_unique<AbstractOperand>(0, BIGINT(), "input"));
  OperatorStateMap taskStates;
  OperatorStateMap driverStates;
  WaveStream stream(
      arena,
      deviceArena,
      &operands,
      &taskStates,
      &driverStates,
      InstructionStatus{},
      0);
  constexpr int32_t kNumRows = 1 << 19;
  stream.setNumRows(kNumRows);
  OperandSet input;
  input.add(0);
  int64_t afterFirst = 0;
  for (int32_t batch = 0; batch < 20; ++batch) {
    std::vector<WaveVectorPtr> vectors;
    vectors.push_back(std::make_unique<WaveVector>(BIGINT(), *arena));
    vectors.back()->resize(kNumRows, false);
    Executable::startTransfer(input, std::move(vectors), {}, stream);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
    if (batch == 0) {
      afterFirst = liveBytes(*arena);
    }
  }
  EXPECT_LT(liveBytes(*arena), 2 * afterFirst);
}

} // namespace
} // namespace facebook::velox::wave
