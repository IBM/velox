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

find_package(nlohmann_json QUIET)
if(NOT TARGET nlohmann_json::nlohmann_json)
  include(FetchContent)
  FetchContent_Declare(
    nlohmann_json
    GIT_REPOSITORY https://github.com/nlohmann/json.git
    GIT_TAG v3.11.3
    GIT_SHALLOW TRUE
  )
  FetchContent_MakeAvailable(nlohmann_json)
endif()

# libtorch's include directory has its own copies of libraries Velox also
# uses, e.g. fmt, at other versions. Search it after the system directories so
# that Velox's copies win: take it off Torch's targets and add it to TorchWave's
# targets with -idirafter.
foreach(
  target
  torch
  torch_library
  torch_cpu
  torch_cuda
  c10
  c10_cuda
)
  if(TARGET ${target})
    set_property(TARGET ${target} PROPERTY INTERFACE_INCLUDE_DIRECTORIES "")
  endif()
endforeach()
set(TORCHWAVE_TORCH_INCLUDES "")
foreach(dir ${TORCH_INCLUDE_DIRS})
  list(APPEND TORCHWAVE_TORCH_INCLUDES "-idirafter${dir}")
endforeach()

# TorchWave runs graphs on torch/nativert, which PyTorch builds only with Buck:
# a released libtorch has neither its symbols nor its headers. Build it here
# from the PyTorch source at the revision of the installed libtorch.
set(
  TORCHWAVE_PYTORCH_SOURCE_DIR
  ""
  CACHE PATH
  "PyTorch source tree at the revision of the installed libtorch. Empty: download it."
)
if(NOT TORCHWAVE_PYTORCH_SOURCE_DIR)
  # A libtorch archive records its revision in build-hash, a wheel in
  # version.py.
  if(EXISTS "${TORCH_INSTALL_PREFIX}/build-hash")
    file(STRINGS "${TORCH_INSTALL_PREFIX}/build-hash" TORCHWAVE_PYTORCH_REVISION LIMIT_COUNT 1)
  elseif(EXISTS "${TORCH_INSTALL_PREFIX}/version.py")
    file(
      STRINGS
      "${TORCH_INSTALL_PREFIX}/version.py"
      TORCHWAVE_PYTORCH_REVISION
      REGEX "^git_version"
      LIMIT_COUNT 1
    )
    string(
      REGEX REPLACE
      "^git_version *= *'([0-9a-f]+)'.*"
      "\\1"
      TORCHWAVE_PYTORCH_REVISION
      "${TORCHWAVE_PYTORCH_REVISION}"
    )
  endif()
  if(NOT TORCHWAVE_PYTORCH_REVISION MATCHES "^[0-9a-f]+$")
    message(
      FATAL_ERROR
      "Cannot tell the revision of libtorch at ${TORCH_INSTALL_PREFIX}. "
      "Set TORCHWAVE_PYTORCH_SOURCE_DIR to a PyTorch source tree that matches it."
    )
  endif()
  include(FetchContent)
  # SOURCE_SUBDIR names a directory without a CMakeLists.txt so that only the
  # sources are fetched; PyTorch's own build is not added.
  FetchContent_Declare(
    pytorch_source
    URL
      https://github.com/pytorch/pytorch/archive/${TORCHWAVE_PYTORCH_REVISION}.tar.gz
      SOURCE_SUBDIR
      torch/nativert
  )
  FetchContent_MakeAvailable(pytorch_source)
  set(TORCHWAVE_PYTORCH_SOURCE_DIR "${pytorch_source_SOURCE_DIR}")
endif()

# The nativert sources are listed in PyTorch's build_variables.bzl. Leave out
# the statically dispatched CPU kernels, the AOTInductor and ExecuTorch kernel
# handlers and the ModelRunner that registers them: they call ATen and
# AOTInductor functions that libtorch does not export, and TorchWave uses
# none of them.
file(READ "${TORCHWAVE_PYTORCH_SOURCE_DIR}/build_variables.bzl" TORCHWAVE_BUILD_VARIABLES)
string(
  REGEX MATCH
  "libtorch_nativert_sources = \\[([^]]*)\\]"
  TORCHWAVE_NATIVERT_LIST
  "${TORCHWAVE_BUILD_VARIABLES}"
)
string(REGEX MATCHALL "torch/nativert/[^\"]+\\.cpp" TORCHWAVE_NATIVERT_SOURCES "${CMAKE_MATCH_1}")
list(
  FILTER TORCHWAVE_NATIVERT_SOURCES
  EXCLUDE
  REGEX
    "/(ModelRunner|KernelRegistry|KernelHandlerRegistry|NativeKernels|Generated[A-Za-z]*StaticDispatchKernels|AOTInductorDelegateExecutor|ETCallDelegateKernel)\\.cpp$"
)
list(TRANSFORM TORCHWAVE_NATIVERT_SOURCES PREPEND "${TORCHWAVE_PYTORCH_SOURCE_DIR}/")
if(NOT TORCHWAVE_NATIVERT_SOURCES)
  message(FATAL_ERROR "No nativert sources in ${TORCHWAVE_PYTORCH_SOURCE_DIR}/build_variables.bzl")
endif()

# Shared so that the kernel registrations in files nothing references stay in.
add_library(torch_wave_nativert SHARED ${TORCHWAVE_NATIVERT_SOURCES})

# Only the nativert headers come from the source tree; the rest of PyTorch's
# headers are libtorch's, which include generated files the source lacks.
set(TORCHWAVE_NATIVERT_INCLUDE "${CMAKE_CURRENT_BINARY_DIR}/nativert_include")
file(
  COPY "${TORCHWAVE_PYTORCH_SOURCE_DIR}/torch/nativert"
  DESTINATION "${TORCHWAVE_NATIVERT_INCLUDE}/torch"
  FILES_MATCHING
  PATTERN "*.h"
)

target_include_directories(
  torch_wave_nativert
  PUBLIC "${TORCHWAVE_NATIVERT_INCLUDE}"
  PRIVATE "${TORCHWAVE_PYTORCH_SOURCE_DIR}/third_party/concurrentqueue"
)

target_compile_options(torch_wave_nativert PUBLIC ${TORCHWAVE_TORCH_INCLUDES})

target_link_libraries(
  torch_wave_nativert
  PUBLIC torch torch_cpu c10 nlohmann_json::nlohmann_json
  PRIVATE fmt::fmt
)

# PyTorch's sources do not build with Velox's warnings as errors.
target_compile_options(torch_wave_nativert PRIVATE -w)

# The packed-input format and its host encoder and decoder. Depends on ATen
# only, so a trainer's batch merger can encode without the engine.
add_library(torch_wave_packed_input PackedInput.cpp)

target_link_libraries(
  torch_wave_packed_input
  torch_cpu
  c10
  fmt::fmt
  nlohmann_json::nlohmann_json
  xsimd
)

target_compile_options(torch_wave_packed_input PUBLIC ${TORCHWAVE_TORCH_INCLUDES})

add_library(
  torch_wave
  AllocGroup.cpp
  AtenShapeRules.cpp
  Bind.cpp
  Builtins.cpp
  Cat.cpp
  Compile.cpp
  CompiledOp.cpp
  Derive.cpp
  DeviceGrid.cpp
  DeviceSymbols.cpp
  Elementwise.cpp
  Executor.cpp
  GraphOptimizer.cpp
  GraphPrep.cpp
  GroupAlloc.cpp
  KernelOperation.cpp
  LaunchPartition.cpp
  Model.cpp
  NodePrinter.cpp
  PackRewrite.cpp
  ParallelExpr.cpp
  Project.cpp
  Pt2Load.cpp
  Registry.cpp
  Reserve.cpp
  Standalones.cpp
  StaticDims.cpp
  StepRunner.cpp
  SymShape.cpp
  Utils.cpp
  ValueTable.cpp
  WaveConfig.cpp
  WaveGraph.cpp
)

target_link_libraries(
  torch_wave
  torch_wave_nativert
  torch_wave_packed_input
  velox_common_base
  velox_wave_common
  torch
  torch_cpu
  c10
  fmt::fmt
  nlohmann_json::nlohmann_json
  Folly::folly
  CUDA::cudart
)

target_compile_options(torch_wave PUBLIC ${TORCHWAVE_TORCH_INCLUDES})

add_library(torch_wave_describe_pt DescribePt.cpp)

target_link_libraries(torch_wave_describe_pt torch_wave_nativert torch torch_cpu c10)

target_compile_options(torch_wave_describe_pt PUBLIC ${TORCHWAVE_TORCH_INCLUDES})

add_library(torch_wave_graph_view GraphView.cpp)

target_link_libraries(torch_wave_graph_view torch_wave)

if(${VELOX_BUILD_PYTHON_PACKAGE})
  find_library(TORCH_PYTHON_LIBRARY torch_python PATHS "${TORCH_INSTALL_PREFIX}/lib" REQUIRED)
  pybind11_add_module(_torchwave MODULE pybind.cpp)
  target_link_libraries(_torchwave PRIVATE torch_wave ${TORCH_PYTHON_LIBRARY})
endif()

if(${VELOX_BUILD_TESTING})
  add_subdirectory(tests)
endif()
