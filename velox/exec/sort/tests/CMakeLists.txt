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

add_subdirectory(utils)

add_executable(
  velox_exec_sort_test
  EntryQuickSortTest.cpp
  ExternalSorterTest.cpp
  KeyNormalizerTest.cpp
  NormalizedKeyBufferTest.cpp
  NormalizedKeyLayoutTest.cpp
  RowSorterTest.cpp
  SorterTest.cpp
)

add_test(
  NAME velox_exec_sort_test
  COMMAND velox_exec_sort_test
  WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
)

set_tests_properties(velox_exec_sort_test PROPERTIES TIMEOUT 3000)

target_link_libraries(
  velox_exec_sort_test
  velox_exec_sort_test_lib
  velox_exec
  velox_exec_test_lib
  velox_vector_fuzzer
  velox_vector_test_lib
  GTest::gtest
  GTest::gtest_main
)
