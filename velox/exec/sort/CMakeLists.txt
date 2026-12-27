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

velox_add_library(
  velox_exec_sort
  ExternalSorter.cpp
  KeyNormalizer.cpp
  NormalizedKeyBuffer.cpp
  NormalizedKeyLayout.cpp
  PrefixSort.cpp
  RowSorter.cpp
  Sorter.cpp
  HEADERS
  EntryQuickSort.h
  ExternalSorter.h
  KeyNormalizer.h
  NormalizedKeyBuffer.h
  NormalizedKeyLayout.h
  PrefixSort.h
  RowSorter.h
  Sorter.h
)

velox_link_libraries(velox_exec_sort velox_exec velox_key_encoder velox_vector)

if(${VELOX_BUILD_TESTING})
  add_subdirectory(tests)
elseif(${VELOX_BUILD_TEST_UTILS})
  add_subdirectory(tests/utils)
endif()

if(${VELOX_ENABLE_BENCHMARKS})
  add_subdirectory(benchmarks)
endif()
