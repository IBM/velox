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

add_executable(velox_openzl_gpu_test GpuDecompressorTest.cpp)

add_test(velox_openzl_gpu_test velox_openzl_gpu_test)
set_tests_properties(velox_openzl_gpu_test PROPERTIES LABELS cuda_driver)

target_link_libraries(
  velox_openzl_gpu_test
  velox_openzl_gpu
  velox_exception
  ${VELOX_OPENZL_LIBRARIES}
  GTest::gtest
  GTest::gtest_main
  CUDA::cudart
)

# The benchmark reads Nimble files, which need VELOX_ENABLE_NIMBLE.
if(${VELOX_ENABLE_NIMBLE})
  add_library(velox_openzl_leaf_traversal LeafTraversal.cpp)
  target_link_libraries(
    velox_openzl_leaf_traversal
    nimble_common
    nimble_encodings
    nimble_tools_common
  )

  add_executable(velox_openzl_decode_benchmark OpenZlDecodeBenchmark.cpp)
  target_link_libraries(
    velox_openzl_decode_benchmark
    velox_openzl_leaf_traversal
    velox_openzl_gpu
    velox_exception
    velox_file
    velox_memory
    nimble_tablet_reader
    nimble_velox_chunked_stream
    ${VELOX_OPENZL_LIBRARIES}
    Folly::folly
    gflags::gflags
    CUDA::cudart
  )
endif()
