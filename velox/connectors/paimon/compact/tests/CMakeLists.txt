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

if(NOT VELOX_DISABLE_GOOGLETEST)
  add_executable(
    velox_paimon_compaction_test
    CompactManagerTest.cpp
    CompactRewriterTest.cpp
    CompactStrategyTest.cpp
    CompactTaskTest.cpp
    CompactionResultTest.cpp
    IntervalPartitionTest.cpp
    KeyComparatorTest.cpp
    LevelsTest.cpp
  )
  velox_add_test_headers(velox_paimon_compaction_test CompactionTestData.h RecordingRewriter.h)
  add_test(
    NAME velox_paimon_compaction_test
    COMMAND velox_paimon_compaction_test
    WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
  )

  target_link_libraries(
    velox_paimon_compaction_test
    velox_paimon_compaction
    velox_paimon_commit_message
    velox_paimon_binary_row
    velox_dwio_common_test_utils
    GTest::gtest
    GTest::gtest_main
    GTest::gmock
  )

  add_executable(velox_paimon_merge_tree_reader_test MergeTreeReaderTest.cpp)
  add_test(velox_paimon_merge_tree_reader_test velox_paimon_merge_tree_reader_test)
  target_link_libraries(
    velox_paimon_merge_tree_reader_test
    velox_paimon_binary_row
    velox_paimon_merge_reader_test_base
    GTest::gtest
    GTest::gtest_main
  )
endif()
