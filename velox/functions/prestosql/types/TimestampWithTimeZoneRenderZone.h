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

#include <optional>
#include <string>

#include "velox/common/base/Macros.h"
#include "velox/core/QueryConfig.h"
#include "velox/functions/lib/TimeUtils.h"
#include "velox/functions/prestosql/types/TimestampWithTimeZoneType.h"
#include "velox/type/tz/TimeZoneMap.h"

namespace facebook::velox {

/// Selects the zone used to render a packed TIMESTAMP WITH TIME ZONE.
class TimestampWithTimeZoneRenderZone {
 public:
  /// Renders every value in the session zone under ignore_time_zone_label, and
  /// each value in its stored zone otherwise.
  explicit TimestampWithTimeZoneRenderZone(const core::QueryConfig& config)
      : zoneName_(
            config.ignoreTimeZoneLabel()
                ? std::optional<std::string>(
                      functions::getSessionTimeZoneName(config))
                : std::nullopt) {}

  /// Returns the zone to render 'timestampWithTimeZone' in.
  VELOX_GPU_COMPATIBLE const tz::TimeZone* get(
      int64_t timestampWithTimeZone) const {
    if (!zoneName_.has_value()) {
      return tz::locateZone(unpackZoneKeyId(timestampWithTimeZone));
    }
    if (zone_ == nullptr) {
      zone_ = tz::locateZone(*zoneName_);
    }
    return zone_;
  }

 private:
  // Zone that renders every value; absent when each value renders in its
  // stored zone. Looked up on the first get(), so a function that renders no
  // value never fails on an unknown zone.
  const std::optional<std::string> zoneName_;
  // Caches the lookup of 'zoneName_'.
  mutable const tz::TimeZone* zone_{nullptr};
};

} // namespace facebook::velox
