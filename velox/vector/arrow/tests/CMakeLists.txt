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
add_executable(
  velox_arrow_bridge_test
  ArrowBridgeExportTest.cpp
  ArrowBridgeImportTest.cpp
  ArrowBridgeSchemaTest.cpp
)

add_test(velox_arrow_bridge_test velox_arrow_bridge_test)

# libarrow.a is statically linked and needs zlib at link time. It is not
# guaranteed to arrive transitively (e.g. via Folly::folly), so link it
# explicitly.
find_package(ZLIB REQUIRED)

target_link_libraries(
  velox_arrow_bridge_test
  velox_core
  velox_arrow_bridge
  velox_vector_test_lib
  velox_test_util
  arrow
  ZLIB::ZLIB
  zstd::zstd
  Snappy::snappy
  GTest::gtest
  GTest::gtest_main
  GTest::gmock
  glog::glog
  ${CMAKE_DL_LIBS}
)
