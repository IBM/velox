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
#include "velox/common/process/ThreadDebugInfo.h"

#include <cuda_runtime.h> // @manual
#include <fmt/format.h>
#include <folly/Unit.h>
#include <folly/init/Init.h>
#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include <iostream>
#include "velox/experimental/wave/common/Cuda.h"

DEFINE_bool(list_kernels, false, "Print register use of kernels");

namespace {

// Prints the GPU the tests run on, or that there is none, so that a test log
// shows whether the GPU tests ran or skipped.
void printGpu() {
  int numDevices{0};
  if (cudaGetDeviceCount(&numDevices) != cudaSuccess || numDevices == 0) {
    std::cout << "Wave GPU: none" << std::endl;
    return;
  }
  cudaDeviceProp properties{};
  int driverVersion{0};
  int runtimeVersion{0};
  if (cudaGetDeviceProperties(&properties, 0) != cudaSuccess ||
      cudaDriverGetVersion(&driverVersion) != cudaSuccess ||
      cudaRuntimeGetVersion(&runtimeVersion) != cudaSuccess) {
    std::cout << "Wave GPU: none" << std::endl;
    return;
  }
  std::cout << fmt::format(
                   "Wave GPU: {}, sm_{}{}, {} MB, driver {}, runtime {}",
                   properties.name,
                   properties.major,
                   properties.minor,
                   properties.totalGlobalMem >> 20,
                   driverVersion,
                   runtimeVersion)
            << std::endl;
}

// Prints the number of GPU kernels each test launched.
class KernelLaunchPrinter : public testing::EmptyTestEventListener {
 public:
  void OnTestStart(const testing::TestInfo& /*info*/) override {
    numLaunchesAtStart_ = facebook::velox::wave::CompiledModule::numLaunches();
  }

  void OnTestEnd(const testing::TestInfo& info) override {
    std::cout << fmt::format(
                     "Wave GPU kernel launches in {}.{}: {}",
                     info.test_suite_name(),
                     info.name(),
                     facebook::velox::wave::CompiledModule::numLaunches() -
                         numLaunchesAtStart_)
              << std::endl;
  }

 private:
  int64_t numLaunchesAtStart_{0};
};

} // namespace

// This main is needed for some tests on linux.
int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  // Signal handler required for ThreadDebugInfoTest
  facebook::velox::process::addDefaultFatalSignalHandler();
  folly::Init init{&argc, &argv, false};
  if (FLAGS_list_kernels) {
    facebook::velox::wave::printKernels();
  }
  printGpu();
  testing::UnitTest::GetInstance()->listeners().Append(
      new KernelLaunchPrinter());
  return RUN_ALL_TESTS();
}
