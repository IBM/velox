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

add_library(
  velox_wave_nimble
  NimbleDeviceStripe.cpp
  NimbleExtract.cu
  NimbleFormatReader.cpp
  NimbleSplitReader.cpp
  NimbleStream.cpp
)

target_link_libraries(
  velox_wave_nimble
  velox_wave_split_reader
  velox_wave_device_decompression
  velox_wave_dwio
  velox_wave_decode
  velox_openzl_gpu
  velox_wave_exec
  velox_wave_stream
  velox_wave_common
  velox_hive_connector
  nimble_common
  nimble_compression
  nimble_encodings
  nimble_velox_schema_reader
  nimble_velox_selective
  Folly::folly
  fmt::fmt
  gflags::gflags
  CUDA::cudart
)
