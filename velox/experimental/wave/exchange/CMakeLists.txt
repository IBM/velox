# Copyright (c) Facebook, Inc. and its affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

add_library(velox_wave_partition DevicePartitioner.cpp PartitionHash.cu)

target_compile_options(velox_wave_partition PRIVATE ${VELOX_CUDA_DEBUG_FLAGS})

target_link_libraries(
  velox_wave_partition
  velox_wave_vector
  velox_wave_common
  velox_core
  velox_expression
  velox_type
  Folly::folly
  CUDA::cudart
)

# The shuffle transport talks UCX directly, without ucxx.
find_package(ucx QUIET)
if(ucx_FOUND)
  add_library(
    velox_wave_exchange
    Communicator.cpp
    ExchangeProtocol.cpp
    ExchangeServer.cpp
    ExchangeSource.cpp
    OutputQueueManager.cpp
    WaveShuffle.cpp
  )

  target_link_libraries(
    velox_wave_exchange
    PUBLIC ucx::ucp ucx::ucs velox_wave_partition velox_wave_serial velox_wave_exec velox_exec
    PRIVATE Folly::folly fmt::fmt glog::glog CUDA::cudart
  )
endif()

if(${VELOX_BUILD_TESTING})
  add_subdirectory(tests)
endif()
