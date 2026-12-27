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

add_executable(velox_prefix_sort_algorithm_benchmark PrefixSortAlgorithmBenchmark.cpp)
target_link_libraries(
  velox_prefix_sort_algorithm_benchmark
  velox_exec_sort_test_lib
  velox_vector_test_lib
  Folly::follybenchmark
)

add_library(velox_sort_benchmark_lib SortBenchmarkCase.cpp SortBenchmarkRunner.cpp)
velox_add_test_headers(velox_sort_benchmark_lib SortBenchmarkCase.h SortBenchmarkRunner.h)

target_link_libraries(velox_sort_benchmark_lib velox_exec velox_vector_fuzzer Folly::follybenchmark)

add_executable(velox_sort_suite_benchmark SortBenchmark.cpp)

target_link_libraries(velox_sort_suite_benchmark velox_sort_benchmark_lib velox_tpch_gen)

add_executable(velox_sort_config_benchmark SortConfigBenchmark.cpp)

target_link_libraries(velox_sort_config_benchmark velox_sort_benchmark_lib)
