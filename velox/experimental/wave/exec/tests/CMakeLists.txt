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
  velox_wave_exec_test
  FilterProjectTest.cpp
  TableScanTest.cpp
  HashJoinTest.cpp
  BarrierTest.cpp
  CoalescedReadTest.cpp
  WaveStreamTest.cpp
  Main.cpp
)

target_link_libraries(
  velox_wave_exec_test
  velox_wave_exec
  velox_wave_mock_reader
  velox_aggregates
  velox_dwio_common
  velox_dwio_common_exception
  velox_dwio_common_test_utils
  velox_dwio_parquet_reader
  velox_dwio_parquet_writer
  velox_exec
  velox_exec_test_lib
  velox_functions_json
  velox_functions_lib
  velox_functions_prestosql
  velox_functions_test_lib
  velox_hive_connector
  velox_memory
  velox_serialization
  velox_test_util
  velox_type
  velox_vector
  velox_vector_fuzzer
  GTest::gtest
  GTest::gtest_main
  GTest::gmock
  Folly::folly
  gflags::gflags
  glog::glog
  fmt::fmt
  CUDA::cudart
)

add_test(velox_wave_exec_test velox_wave_exec_test)
set_tests_properties(velox_wave_exec_test PROPERTIES LABELS cuda_driver)

add_executable(velox_wave_expression_fuzzer_test WaveExpressionFuzzerTest.cpp Main.cpp)

target_link_libraries(
  velox_wave_expression_fuzzer_test
  velox_wave_exec
  velox_wave_common
  velox_exec
  velox_exec_test_lib
  velox_expression_fuzzer
  velox_function_registry
  velox_vector_fuzzer
  GTest::gtest
  Folly::folly
  gflags::gflags
  glog::glog
  fmt::fmt
  CUDA::cudart
)

add_test(velox_wave_expression_fuzzer_test velox_wave_expression_fuzzer_test)
set_tests_properties(velox_wave_expression_fuzzer_test PROPERTIES LABELS cuda_driver)

if(${VELOX_ENABLE_BENCHMARKS})
  add_executable(velox_wave_benchmark WaveBenchmark.cpp)

  target_link_libraries(
    velox_wave_benchmark
    velox_query_benchmark
    velox_wave_exec
    velox_wave_mock_reader
    velox_aggregates
    velox_dwio_common
    velox_dwio_common_exception
    velox_dwio_common_test_utils
    velox_dwio_parquet_reader
    velox_dwio_parquet_writer
    velox_exec
    velox_exec_test_lib
    velox_functions_json
    velox_functions_lib
    velox_functions_prestosql
    velox_functions_test_lib
    velox_hive_connector
    velox_memory
    velox_serialization
    velox_test_util
    velox_type
    velox_vector
    velox_vector_fuzzer
    GTest::gtest
    GTest::gtest_main
    GTest::gmock
    Folly::folly
    Folly::follybenchmark
    gflags::gflags
    glog::glog
    fmt::fmt
    CUDA::cudart
  )
endif()

# The Nimble fuzzer, the training data generator and the decode benchmark read
# and write Nimble files.
if(${VELOX_ENABLE_NIMBLE})
  # The training data generator also writes and reads Parquet files.
  if(${VELOX_ENABLE_PARQUET})
    add_library(velox_wave_training_data_generator CpuReaders.cpp TrainingDataGenerator.cpp)

    target_link_libraries(
      velox_wave_training_data_generator
      velox_dwio_arrow_parquet_writer
      velox_dwio_parquet_reader
      velox_file
      velox_memory
      velox_type
      velox_vector
      nimble_common
      nimble_encodings
      nimble_velox_reader_factory
      nimble_writer
      Folly::folly
      fmt::fmt
    )

    add_executable(velox_wave_training_data_generator_test TrainingDataGeneratorTest.cpp)

    target_link_libraries(
      velox_wave_training_data_generator_test
      velox_wave_training_data_generator
      velox_vector_test_lib
      GTest::gtest
      GTest::gtest_main
    )

    add_test(velox_wave_training_data_generator_test velox_wave_training_data_generator_test)
  endif()

  add_executable(velox_wave_nimble_test NimbleScanTest.cpp Main.cpp)

  # Nimble's directory-scoped definition does not reach this OSS test target.
  target_compile_definitions(velox_wave_nimble_test PRIVATE DISABLE_META_INTERNAL_COMPRESSOR=1)

  target_link_libraries(
    velox_wave_nimble_test
    velox_wave_nimble
    velox_wave_mock_file
    velox_wave_exec
    velox_wave_common
    velox_dwio_common
    velox_exec
    velox_exec_test_lib
    velox_file
    velox_hive_connector
    velox_test_util
    nimble_writer
    GTest::gtest
    Folly::folly
    gflags::gflags
    glog::glog
    fmt::fmt
    CUDA::cudart
  )

  add_test(velox_wave_nimble_test velox_wave_nimble_test)
  set_tests_properties(velox_wave_nimble_test PROPERTIES LABELS cuda_driver)

  if(${VELOX_ENABLE_PARQUET})
    add_executable(velox_wave_parquet_test ParquetPageStreamTest.cpp ParquetScanTest.cpp Main.cpp)

    target_link_libraries(
      velox_wave_parquet_test
      velox_wave_parquet
      velox_wave_mock_file
      velox_wave_exec
      velox_wave_common
      velox_dwio_common
      velox_dwio_arrow_parquet_writer
      velox_dwio_parquet_reader
      velox_exec
      velox_exec_test_lib
      velox_file
      velox_hive_connector
      velox_test_util
      velox_vector_test_lib
      GTest::gtest
      Folly::folly
      gflags::gflags
      glog::glog
      fmt::fmt
      CUDA::cudart
    )

    add_test(velox_wave_parquet_test velox_wave_parquet_test)
    set_tests_properties(velox_wave_parquet_test PROPERTIES LABELS cuda_driver)

    add_executable(velox_wave_parquet_fuzzer_test ParquetFuzzerTest.cpp ScanFuzzer.cpp Main.cpp)

    target_link_libraries(
      velox_wave_parquet_fuzzer_test
      velox_wave_parquet
      velox_wave_exec
      velox_wave_common
      velox_dwio_common
      velox_dwio_arrow_parquet_writer
      velox_exec
      velox_exec_test_lib
      velox_file
      velox_hive_connector
      velox_test_util
      GTest::gtest
      Folly::folly
      gflags::gflags
      glog::glog
      fmt::fmt
      CUDA::cudart
    )

    add_test(velox_wave_parquet_fuzzer_test velox_wave_parquet_fuzzer_test)
    set_tests_properties(velox_wave_parquet_fuzzer_test PROPERTIES LABELS cuda_driver)
  endif()

  add_executable(velox_wave_nimble_fuzzer_test NimbleFuzzerTest.cpp ScanFuzzer.cpp Main.cpp)

  target_link_libraries(
    velox_wave_nimble_fuzzer_test
    velox_wave_nimble
    velox_wave_exec
    velox_wave_common
    velox_exec
    velox_exec_test_lib
    velox_file
    velox_hive_connector
    velox_test_util
    nimble_writer
    GTest::gtest
    Folly::folly
    gflags::gflags
    glog::glog
    fmt::fmt
    CUDA::cudart
  )

  add_test(velox_wave_nimble_fuzzer_test velox_wave_nimble_fuzzer_test)
  set_tests_properties(velox_wave_nimble_fuzzer_test PROPERTIES LABELS cuda_driver)

  if(${VELOX_ENABLE_BENCHMARKS} AND ${VELOX_ENABLE_PARQUET})
    add_executable(velox_wave_decode_benchmark DecodeBenchmark.cpp)

    target_link_libraries(
      velox_wave_decode_benchmark
      velox_wave_training_data_generator
      velox_wave_nimble
      nimble_velox_selective
      velox_wave_parquet
      velox_wave_exec
      velox_wave_common
      velox_aggregates
      velox_dwio_common
      velox_exec
      velox_exec_test_lib
      velox_file
      velox_hive_connector
      velox_memory
      Folly::folly
      gflags::gflags
      fmt::fmt
      CUDA::cudart
    )
  endif()
endif()
