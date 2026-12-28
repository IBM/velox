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
#include <string>
#include <vector>

/// The wire protocol of the Wave exchange over UCX. It follows the protocol of
/// the cuDF UCX exchange (velox/experimental/ucx-exchange): a consumer
/// connects to the producer's worker, sends a handshake active message naming
/// the task and destination it reads, gets a tagged handshake response and
/// then receives the destination's data as tagged messages. The payload is a
/// Wave page instead of a cuDF packed table: a metadata message gives the
/// number of rows and the sizes of the page's buffers, the fixed part and the
/// used bytes of each heap chunk, and each buffer follows as a message of its
/// own, from device memory to device memory.
///
/// Byte order is the host's. Peers must have the same endianness.
namespace facebook::velox::wave::exchange {

/// Tags are 64 bits, most significant first: 32 bits of connection id, 8 bits
/// of message kind and 24 bits of sequence number. The consumer gives each of
/// its connections an id that is unique in its process, see
/// Communicator::nextConnectionId(). Tags are matched in the consumer's
/// process only, so a message never matches a receive of another connection.
/// Each message of a connection, metadata or buffer, takes the next sequence
/// number.
constexpr uint64_t kMetadataTag = 0x02000000;
constexpr uint64_t kDataTag = 0x03000000;
constexpr uint64_t kHandshakeResponseTag = 0x04000000;
constexpr uint64_t kSequenceMask = 0x00ffffff;

/// Id of the active message handler of the handshake.
constexpr uint32_t kHandshakeAmId = 123;

/// The UCX listener port is the producer's HTTP port plus this, as in the
/// cuDF UCX exchange.
constexpr uint16_t kUcxPortOffset = 3;

inline uint64_t metadataTag(uint32_t connectionId, uint32_t sequence) {
  return (static_cast<uint64_t>(connectionId) << 32) | kMetadataTag |
      (sequence & kSequenceMask);
}

inline uint64_t dataTag(uint32_t connectionId, uint32_t sequence) {
  return (static_cast<uint64_t>(connectionId) << 32) | kDataTag |
      (sequence & kSequenceMask);
}

inline uint64_t handshakeResponseTag(uint32_t connectionId) {
  return (static_cast<uint64_t>(connectionId) << 32) | kHandshakeResponseTag;
}

/// A destination of a producing task.
struct PartitionKey {
  std::string taskId;
  uint32_t destination{0};

  bool operator<(const PartitionKey& other) const {
    return taskId < other.taskId ||
        (taskId == other.taskId && destination < other.destination);
  }

  std::string toString() const {
    return taskId + "/" + std::to_string(destination);
  }
};

/// Sent by the consumer as an active message after connecting.
struct HandshakeMsg {
  char taskId[256]{};
  uint32_t destination{0};
  /// The consumer's id of the connection, in the tags of all messages to it.
  uint32_t connectionId{0};
  /// Random id of the consumer's communicator, identifies its process.
  uint64_t workerId{0};
};

/// Sent by the producer with handshakeResponseTag() after a handshake.
struct HandshakeResponse {
  /// True if the producer knows the task and destination.
  bool accepted{false};
  uint8_t padding[7]{};
};

constexpr uint32_t kMagicNumber = 0x57415645;

/// Largest serialized metadata message. A page has at most kMaxPageChunks
/// heap chunks, so the message is far smaller.
constexpr uint32_t kMaxMetadataBytes = 64 * 1024;

/// Maximum rows in a shuffle page.
inline constexpr int32_t kShuffleRowsPerPage = 10'000;

/// Capacity of ordinary shuffle heap chunks. The first can grow to fit a
/// larger append, up to the 32-bit limit of the page format.
inline constexpr int32_t kShuffleChunkBytes = 1 << 20;

/// Describes the page that follows, or the end of the destination's data.
struct PageMetadata {
  /// Rows of the page.
  int32_t numRows{0};
  /// True if there are no more pages. No buffers follow.
  bool atEnd{false};
  /// Bytes of each buffer of the page in the order they follow: the fixed
  /// part, then the used bytes of each heap chunk.
  std::vector<int64_t> bufferBytes;
  /// Bytes the producer has queued for the destination after this page, a
  /// hint for the consumer's flow control.
  std::vector<int64_t> remainingBytes;

  std::vector<uint8_t> serialize() const;

  /// Throws if 'size' bytes at 'data' are not a valid metadata message.
  static PageMetadata deserialize(const uint8_t* data, size_t size);
};

} // namespace facebook::velox::wave::exchange
