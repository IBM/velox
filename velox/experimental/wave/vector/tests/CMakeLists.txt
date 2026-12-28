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

add_executable(velox_wave_vector_test ToVeloxTest.cpp)

target_link_libraries(
  velox_wave_vector_test
  velox_wave_vector
  velox_wave_common
  velox_vector_test_lib
  GTest::gtest
  GTest::gtest_main
  Folly::folly
  fmt::fmt
  CUDA::cudart
)

add_test(velox_wave_vector_test velox_wave_vector_test)
set_tests_properties(velox_wave_vector_test PROPERTIES LABELS cuda_driver)
