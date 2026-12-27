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

add_executable(velox_paimon_aggregator_benchmark PaimonAggregatorBenchmark.cpp)

target_link_libraries(
  velox_paimon_aggregator_benchmark
  velox_paimon_merge_function
  velox_memory
  velox_vector
  velox_vector_test_lib
  Folly::folly
  Folly::follybenchmark
  fmt::fmt
  gflags::gflags
)

add_executable(velox_paimon_scan_benchmark PaimonScanBenchmark.cpp)

target_link_libraries(
  velox_paimon_scan_benchmark
  velox_paimon_connector
  velox_paimon_special_fields
  velox_hive_iceberg_splitreader
  velox_dwio_dwrf_reader
  velox_dwio_dwrf_writer
  velox_exec
  velox_expression
  velox_memory
  velox_test_util
  velox_vector
  velox_vector_test_lib
  Folly::folly
  Folly::follybenchmark
  fmt::fmt
  gflags::gflags
)

if(VELOX_ENABLE_NIMBLE)
  target_include_directories(
    velox_paimon_scan_benchmark
    BEFORE
    PRIVATE "${PROJECT_SOURCE_DIR}/velox/external/fsst"
  )
  target_compile_definitions(
    velox_paimon_scan_benchmark
    PRIVATE VELOX_ENABLE_NIMBLE DISABLE_META_INTERNAL_COMPRESSOR=1
  )
  target_link_libraries(velox_paimon_scan_benchmark nimble_writer nimble_velox_selective)
endif()
