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

#include <cstdint>

#include <cuda_runtime_api.h>

#include "velox/experimental/openzl/ShapeProgram.h"
#include "velox/experimental/wave/dwio/decode/DecodeOp.h"

/// Walks the encodings of the Nimble streams of a stripe in device memory and
/// returns their encoding trees to the host, so that the host plans the
/// decompression and makes the decoders without reading the stripe. The walk
/// writes:
/// - The encoding nodes of each chunk of each stream, as the host parser
///   NimbleStream::parse() makes them with deferred decompression.
/// - The leaf payloads: where each is, whether it is compressed and its
///   decompressed size.
/// - For an OpenZL payload whose codec graph is not yet in the shape table of
///   the decompressor, the frame and chunk headers, so that the host learns
///   the shape before it decompresses.
/// A stream that the device cannot decode gets an ExtractError and the stripe
/// is rejected.
namespace facebook::velox::wave::nimble_extract {

/// A stream of the stripe, at 'offset' in the device copy of the stripe.
struct ExtractStream {
  int64_t offset;
  int64_t size;
};

/// Why the device cannot decode a stream.
enum class ExtractError : uint8_t {
  kNone = 0,
  /// A chunk is compressed as a whole. Tablet writers do not make these.
  kChunkCompression,
  /// A payload with a codec other than zstd and OpenZL, or a MetaInternal
  /// payload that is neither an OpenZL or zstd frame nor stored bytes.
  kCodec,
  /// An encoding or a data type that the device does not decode, or an
  /// encoding where the reader does not take it, e.g. a Dictionary in the
  /// block metadata of a BlockBitPacking.
  kUnknownEncoding,
  /// Truncated or inconsistent bytes.
  kCorrupt,
  /// The OpenZL frame has no decompressed size in its header or is corrupt.
  kFrame,
  /// Deeper nesting than the walk stack.
  kTooDeep,
};

/// The ExtractedPayload::compression of a MetaInternal payload of stored
/// bytes. Managed compression stores input that it does not compress as a
/// 0xFF byte followed by the input.
constexpr uint8_t kMetaInternalStored = 0xFF;

/// A leaf payload of a stream.
struct ExtractedPayload {
  /// Offset of the payload in its stream. For a zstd payload, the first byte
  /// of the uint32 decompressed size before the zstd frame. The node of the
  /// payload has this 'dataOffset'.
  int64_t offset;
  /// Bytes of the payload, to the end of its encoding.
  int64_t size;
  /// Bytes of the payload once decompressed, 0 for an uncompressed payload.
  int64_t decompressedSize;
  /// Index of the stream in ExtractParams::streams.
  int32_t stream;
  /// Byte offset in ExtractParams::headers of the frame and chunk headers of
  /// an OpenZL payload with a shape that is not in the shape table, -1
  /// otherwise.
  int32_t headerOffset;
  /// Bytes at 'headerOffset'.
  uint32_t headerSize;
  /// The Nimble compression type, 0 for an uncompressed payload. A
  /// MetaInternal payload holding an OpenZL frame is reported as OpenZL, one
  /// holding stored bytes as kMetaInternalStored. One holding a zstd frame
  /// stays MetaInternal.
  uint8_t compression;
  /// The openzl::setup::FrameStatus of an OpenZL payload.
  uint8_t shapeStatus;
  /// Bytes of zstd skippable frames after the OpenZL frame of a MetaInternal
  /// payload. They end the payload and are not decompressed.
  uint32_t trailerSize;
};

/// An encoding node of a chunk of a stream.
struct ExtractedNode {
  /// The node as NimbleStream::parse() makes it with deferred decompression.
  /// 'dataOffset' is from the start of the stream. 'children', and 'extra'
  /// of a Delta or BlockBitPacking, are indices of nodes of the same chunk.
  EncodingNode node;
  /// Index of the stream in ExtractParams::streams.
  int32_t stream;
  /// Position of the chunk in the stream.
  int32_t chunk;
  /// Position of the node in the chunk, in depth first order with the parent
  /// before its children. The root is 0.
  int32_t index;
  int32_t padding;
};

/// Counts written by the walk.
struct ExtractCounts {
  int32_t numPayloads;
  int32_t numHeaderBytes;
  int32_t numNodes;
  int32_t padding;
};

/// Inputs and outputs of launchExtract().
struct ExtractParams {
  /// The stripe in device memory.
  const char* stripe{nullptr};
  /// The streams, device addressable.
  const ExtractStream* streams{nullptr};
  int32_t numStreams{0};
  /// Shape table of the OpenZL decompressor. May be empty.
  openzl::setup::ShapeTable shapeTable{};
  /// Device addressable outputs. Payloads past 'maxPayloads', header bytes
  /// past 'maxHeaderBytes' and nodes past 'maxNodes' are not written but
  /// counted, so that the caller retries with more space.
  ExtractedPayload* payloads{nullptr};
  int32_t maxPayloads{0};
  char* headers{nullptr};
  int32_t maxHeaderBytes{0};
  ExtractedNode* nodes{nullptr};
  int32_t maxNodes{0};
  /// One ExtractError per stream.
  uint8_t* errors{nullptr};
  /// One per stream: the Nimble encoding type at the error, if any.
  uint8_t* errorEncodings{nullptr};
  /// Zeroed device memory for the counts.
  ExtractCounts* counts{nullptr};
};

/// Enqueues the walk of 'params.streams' on 'stream', one thread per stream.
void launchExtract(const ExtractParams& params, cudaStream_t stream);

} // namespace facebook::velox::wave::nimble_extract
