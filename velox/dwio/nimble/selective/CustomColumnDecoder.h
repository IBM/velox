/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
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

#include <functional>
#include <memory>
#include <vector>

#include "velox/buffer/Buffer.h"
#include "velox/dwio/nimble/common/RowRange.h"
#include "velox/dwio/nimble/common/SchemaReader.h"
#include "velox/dwio/nimble/encodings/common/Encoding.h"
#include "velox/type/Type.h"
#include "velox/vector/BaseVector.h"

namespace facebook::nimble {

/// The chunks of one stream that hold the rows of a batch.
struct EncodedStream {
  /// Encodings of the chunks, in stream order: the bytes after each chunk
  /// header, decompressed. Each buffer holds exactly one encoding.
  std::vector<velox::BufferPtr> chunks;

  /// Rows of the stream in the batch, numbered from the start of the first
  /// chunk.
  RowRange rows;

  /// Shared dictionary the chunks decode with, or null if they use none.
  std::shared_ptr<const SharedDictionaryAlphabet> dictionaryAlphabet;
};

/// The encoded data of a column for one batch, in the layout of the Nimble
/// serialization format: a schema, and one stream per schema node.
struct EncodedBatch {
  /// Schema of the column. Its stream offsets are 0 to streams.size() - 1.
  std::shared_ptr<const Type> schema;

  /// Streams, indexed by stream offset. A stream without chunks has no data
  /// in the batch, as a nulls stream of a column without nulls.
  std::vector<EncodedStream> streams;

  /// Options to decode the chunks with, but each stream's shared dictionary.
  /// Holds no pools or statistics of the reader, which may be gone when the
  /// chunks are decoded.
  Encoding::Options encodingOptions;
};

/// What a decoder gets besides the data of a batch. New fields can be added
/// without changing the decoders that don't use them. Valid only during the
/// call: the vector the decoder returns must not keep any of it.
struct CustomColumnDecoderContext {
  /// Type of the vector to build.
  velox::TypePtr targetType;

  /// Pool to allocate the vector from. Not null.
  velox::memory::MemoryPool* pool{nullptr};
};

/// Builds a vector of 'context.targetType' from the encoded data of a column,
/// one row per row of the batch.
using CustomColumnDecoder = std::function<velox::VectorPtr(
    EncodedBatch batch,
    const CustomColumnDecoderContext& context)>;

/// Returns whether a decoder can read a column of 'fileType'.
using CustomColumnDecoderFilter = std::function<bool(const Type& fileType)>;

/// Registers 'decoder' for columns requested as 'targetType', an OPAQUE type,
/// whose schema in the file 'accepts' returns true for. Fails if a decoder is
/// already registered for 'targetType'.
void registerCustomColumnDecoder(
    const velox::TypePtr& targetType,
    CustomColumnDecoder decoder,
    CustomColumnDecoderFilter accepts);

/// Unregisters the decoder for 'targetType'. Returns false if none is
/// registered.
bool unregisterCustomColumnDecoder(const velox::TypePtr& targetType);

/// Returns the decoder for columns requested as 'targetType', or an empty
/// function if none is registered. Fails if the decoder doesn't accept
/// 'fileType'.
CustomColumnDecoder findCustomColumnDecoder(
    const velox::Type& targetType,
    const Type& fileType);

} // namespace facebook::nimble
