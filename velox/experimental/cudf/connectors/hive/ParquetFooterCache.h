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

#include "velox/common/caching/CachedFactory.h"
#include "velox/common/caching/FileHandle.h"
#include "velox/common/caching/SimpleLRUCache.h"

#include <cudf/io/datasource.hpp>
#include <cudf/io/parquet_schema.hpp>

#include <memory>
#include <vector>

namespace facebook::velox::cudf_velox::connector::hive {

/// Each entry shares the parsed FileMetaData returned by read_parquet_footers
/// for one file. Splits of a Hive connector can inspect the same immutable
/// schema and row groups without parsing the footer again.
class ParquetFooterCache {
 public:
  using Metadata = std::vector<cudf::io::parquet::FileMetaData>;

  struct Key {
    FileHandleKey file;
    int64_t fileSize;
    int64_t modificationTime;

    bool operator==(const Key&) const = default;
  };

  struct Entry {
    Metadata metadata;
    size_t estimatedBytes;
  };

 private:
  struct KeyHash {
    size_t operator()(const Key& key) const;
  };

 public:
  using Handle = CachedPtr<Key, const Entry, std::equal_to<Key>, KeyHash>;

  explicit ParquetFooterCache(size_t maxBytes);

  /// Returns a pinned footer or an owned one if admission failed. The cache
  /// must outlive the handle. 'parsed' is true only for the caller that read
  /// the footer, so callers that waited for it can check their own access.
  Handle generate(const Key& key, cudf::io::datasource* source, bool* parsed);

  /// Parse a single footer, including when a split bypasses the cache.
  static Metadata readFooter(cudf::io::datasource* source);

 private:
  struct Properties {
    cudf::io::datasource* source;
  };

  struct Generator {
    std::unique_ptr<const Entry> operator()(
        const Key& key,
        const Properties* properties,
        bool* parsed) const;
  };

  struct Sizer {
    size_t operator()(const Entry& entry) const {
      return entry.estimatedBytes;
    }
  };

  using Cache = SimpleLRUCache<Key, const Entry, std::equal_to<Key>, KeyHash>;
  CachedFactory<
      Key,
      const Entry,
      Generator,
      Properties,
      bool,
      Sizer,
      std::equal_to<Key>,
      KeyHash>
      factory_;
};

} // namespace facebook::velox::cudf_velox::connector::hive
