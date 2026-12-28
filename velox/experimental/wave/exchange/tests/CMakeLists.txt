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

add_executable(velox_wave_exchange_test DevicePartitionerTest.cpp)

target_link_libraries(
  velox_wave_exchange_test
  velox_wave_partition
  velox_exec
  velox_hive_connector
  velox_vector_fuzzer
  velox_vector_test_lib
  GTest::gtest
  GTest::gtest_main
  Folly::folly
  CUDA::cudart
)

add_test(velox_wave_exchange_test velox_wave_exchange_test)
set_tests_properties(velox_wave_exchange_test PROPERTIES LABELS cuda_driver)

if(TARGET velox_wave_exchange)
  add_executable(velox_wave_shuffle_test OutputQueueManagerTest.cpp WaveShuffleTest.cpp)

  target_link_libraries(
    velox_wave_shuffle_test
    velox_wave_exchange
    velox_exec_test_lib
    velox_hive_connector
    velox_vector_test_lib
    GTest::gtest
    GTest::gtest_main
    GTest::gmock
    Folly::folly
    CUDA::cudart
  )

  add_test(velox_wave_shuffle_test velox_wave_shuffle_test)
  set_tests_properties(velox_wave_shuffle_test PROPERTIES LABELS cuda_driver)

  add_executable(velox_wave_communicator_test CommunicatorTest.cpp)

  target_link_libraries(
    velox_wave_communicator_test
    velox_wave_exchange
    velox_exec_test_lib
    GTest::gtest
    GTest::gtest_main
    Folly::folly
    CUDA::cudart
  )

  add_test(velox_wave_communicator_test velox_wave_communicator_test)
  set_tests_properties(velox_wave_communicator_test PROPERTIES LABELS cuda_driver)
endif()
