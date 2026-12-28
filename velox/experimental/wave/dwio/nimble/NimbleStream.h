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

#include <string_view>

#include "velox/common/memory/MemoryPool.h"
#include "velox/experimental/wave/dwio/EncodedStream.h"

namespace facebook::velox::wave {

/// Parses the encoding headers of a Nimble stream into an EncodedStream,
/// without decoding values.
struct NimbleStream {
  /// Parses the chunks of 'data', the bytes of one stream. Compressed leaf
  /// payloads are decompressed with memory from 'pool' into 'decompressed'.
  /// Throws if an encoding has no GPU implementation. If 'isNulls' is true,
  /// the chunks are bool encodings of the nulls of a struct and have no
  /// accessors.
  static EncodedStream
  parse(std::string_view data, memory::MemoryPool* pool, bool isNulls = false);

  /// Same as parse() but into 'result', reusing the memory of its members. If
  /// 'deferDecompression' is true, compressed payloads are not decompressed
  /// and their nodes get the offset of the payload in 'data'. The caller then
  /// points these at the payloads decompressed on the device.
  static void parse(
      std::string_view data,
      memory::MemoryPool* pool,
      bool isNulls,
      EncodedStream& result,
      bool deferDecompression);

  /// Completes 'stream', whose nodes and chunks the walk of a stripe on the
  /// device made, to what parse() with deferred decompression makes: sets the
  /// accessors, the shapes and first rows of the chunks, the prepare nodes,
  /// the value types and 'hasNulls'. Reads no stream bytes. 'stream' has the
  /// nodes of the chunks one after the other, with children and node indices
  /// in 'extra' relative to the whole stream, and a chunk per root. Throws
  /// like parse() if an encoding has no GPU implementation where it is.
  static void finishDeviceTree(bool isNulls, EncodedStream& stream);
};

} // namespace facebook::velox::wave
