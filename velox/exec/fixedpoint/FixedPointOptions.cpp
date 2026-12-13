/*
 * Copyright (c) Meta Platforms, Inc. and its affiliates.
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

#include "velox/exec/fixedpoint/FixedPointOptions.h"

#include "velox/core/FixedPointPlanNodes.h"

namespace facebook::velox::exec {

int32_t FixedPointOptions::LoopAddress::numWorkers(
    const core::FixedPointNode& fixedPoint,
    int32_t numTopLevelWorkers) const {
  std::vector<core::PlanNodeId> path;
  path.reserve(nesting.size());
  for (const auto& step : nesting) {
    path.push_back(step.planNodeId);
  }
  return fixedPoint.numWorkersAt(path, numTopLevelWorkers);
}

} // namespace facebook::velox::exec
