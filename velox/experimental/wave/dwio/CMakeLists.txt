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

add_subdirectory(decode)

add_library(
  velox_wave_dwio
  ColumnReader.cpp
  EncodedFormatData.cpp
  EncodedStream.cpp
  FormatData.cpp
  HostStripe.cpp
  ReadStream.cpp
  StructColumnReader.cpp
)

target_link_libraries(velox_wave_dwio Folly::folly fmt::fmt gflags::gflags xsimd)

add_library(
  velox_wave_split_reader
  CoalescedRead.cpp
  ReaderTreeCache.cpp
  StagedStripeSplitReader.cpp
  StripedSplitReader.cpp
)

target_link_libraries(velox_wave_split_reader velox_wave_dwio velox_wave_exec)

add_library(velox_wave_device_decompression DeviceDecompression.cpp)

target_link_libraries(
  velox_wave_device_decompression
  velox_openzl_gpu
  velox_wave_common
  CUDA::cudart
)

if(${VELOX_ENABLE_NIMBLE})
  add_subdirectory(nimble)
endif()

if(${VELOX_ENABLE_PARQUET})
  add_subdirectory(parquet)
endif()
