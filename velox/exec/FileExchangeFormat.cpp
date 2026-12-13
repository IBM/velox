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

#include "velox/exec/FileExchangeFormat.h"

#include <limits>

#include <folly/dynamic.h>
#include <folly/json.h>

#include "velox/common/base/Exceptions.h"

namespace facebook::velox::exec::file_exchange {
namespace {

constexpr std::string_view kExchangeOutputFilePrefix{"file-exchange-commit:"};
constexpr std::string_view kExchangeSplitPrefix{"file-exchange:"};

folly::dynamic toDynamic(const ExchangeOutputFile& file) {
  VELOX_CHECK(!file.path.empty(), "Exchange output file path cannot be empty");
  VELOX_CHECK_LE(file.size, std::numeric_limits<int64_t>::max());
  return folly::dynamic::object("path", file.path)(
      "size", static_cast<int64_t>(file.size))(
      "checksum", static_cast<int64_t>(file.checksum));
}

ExchangeOutputFile fromDynamic(
    const folly::dynamic& metadata,
    std::string_view value) {
  VELOX_CHECK(
      metadata.isObject() && metadata.count("path") == 1 &&
          metadata.count("size") == 1 && metadata.count("checksum") == 1,
      "Incomplete exchange output file: {}",
      value);
  VELOX_CHECK(
      metadata["path"].isString() && !metadata["path"].asString().empty() &&
          metadata["size"].isInt() && metadata["size"].asInt() >= 0 &&
          metadata["checksum"].isInt() && metadata["checksum"].asInt() >= 0 &&
          metadata["checksum"].asInt() <= std::numeric_limits<uint32_t>::max(),
      "Invalid exchange output file metadata: {}",
      value);
  return {
      .path = metadata["path"].asString(),
      .size = static_cast<uint64_t>(metadata["size"].asInt()),
      .checksum = static_cast<uint32_t>(metadata["checksum"].asInt()),
  };
}

folly::dynamic
parse(std::string_view value, std::string_view prefix, std::string_view what) {
  try {
    return folly::parseJson(std::string{value.substr(prefix.size())});
  } catch (const std::exception& error) {
    VELOX_FAIL("Invalid {}: {}: {}", what, value, error.what());
  }
}

} // namespace

std::string ExchangeOutputFile::serialize() const {
  return std::string{kExchangeOutputFilePrefix} +
      folly::toJson(toDynamic(*this));
}

bool ExchangeOutputFile::serialized(std::string_view value) {
  return value.starts_with(kExchangeOutputFilePrefix);
}

ExchangeOutputFile ExchangeOutputFile::deserialize(std::string_view value) {
  VELOX_CHECK(serialized(value), "Invalid exchange output file: {}", value);
  return fromDynamic(
      parse(value, kExchangeOutputFilePrefix, "exchange output file"), value);
}

std::string ExchangeSplit::serialize() const {
  VELOX_CHECK(!files.empty(), "Exchange split must read a file");
  folly::dynamic serializedFiles = folly::dynamic::array;
  for (const auto& file : files) {
    serializedFiles.push_back(toDynamic(file));
  }
  return std::string{kExchangeSplitPrefix} + folly::toJson(serializedFiles);
}

bool ExchangeSplit::serialized(std::string_view value) {
  return value.starts_with(kExchangeSplitPrefix);
}

ExchangeSplit ExchangeSplit::deserialize(std::string_view value) {
  VELOX_CHECK(serialized(value), "Invalid exchange split: {}", value);
  const auto metadata = parse(value, kExchangeSplitPrefix, "exchange split");
  VELOX_CHECK(
      metadata.isArray() && !metadata.empty(),
      "Exchange split must read a file: {}",
      value);
  ExchangeSplit split;
  for (const auto& file : metadata) {
    split.files.push_back(fromDynamic(file, value));
  }
  return split;
}

} // namespace facebook::velox::exec::file_exchange
