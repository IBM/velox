/*
 * Copyright (c) Facebook, Inc. and its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

// Device bit operations, the GPU counterpart of OpenZL's shared/bits.h.

#include <cstdint>

#include <cuda_runtime.h>

namespace facebook::velox::openzl {

/// The index of the highest set bit of @p v, which must not be 0.
__device__ __forceinline__ int highbit32(uint32_t v) {
  return 31 - __clz(v);
}

} // namespace facebook::velox::openzl
