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

# GPU decoder of OpenZL frames. Velox resolves OpenZL when VELOX_ENABLE_WAVE
# is on.
add_library(
  velox_openzl_gpu
  BatchCopy.cu
  DeviceSetup.cu
  GpuDecompressor.cpp
  PieceSize.cu
  ShapeBuilder.cpp
  ZstdDecode.cpp
  ZstdDecodeKernels.cu
)

target_compile_options(velox_openzl_gpu PRIVATE ${VELOX_CUDA_DEBUG_FLAGS})

target_link_libraries(
  velox_openzl_gpu
  velox_exception
  ${VELOX_OPENZL_LIBRARIES}
  glog::glog
  CUDA::cudart
)

if(${VELOX_BUILD_TESTING})
  add_subdirectory(tests)
endif()
