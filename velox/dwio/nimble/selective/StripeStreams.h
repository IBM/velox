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
#include <memory>

#include "folly/Function.h"

namespace facebook::velox::dwio::common {
class SeekableInputStream;
} // namespace facebook::velox::dwio::common

namespace facebook::nimble {

namespace index {
class StreamIndex;
} // namespace index

class LazyInput;
class SharedDictionaryAlphabet;

/// Loads a shared dictionary alphabet when its first encoded chunk is read.
using DictionaryAlphabetLoader =
    folly::Function<std::shared_ptr<const SharedDictionaryAlphabet>()>;

/// Supplies one stripe's streams to the selective column readers. A stream id
/// is a stream descriptor offset in the Nimble schema the readers are built
/// from.
class StripeStreams {
 public:
  virtual ~StripeStreams() = default;

  /// Returns true if the stream is present and non-empty in the stripe.
  virtual bool hasStream(uint32_t streamId) const = 0;

  /// Returns an input over the stream's bytes, or nullptr if the stream is
  /// absent. When 'lazyColumnIo' is true, the read goes to the lazy input
  /// clone instead of the main input.
  virtual std::unique_ptr<velox::dwio::common::SeekableInputStream> enqueue(
      uint32_t streamId,
      bool lazyColumnIo) = 0;

  /// Returns the chunk index of the stream, or nullptr if the stripe has none
  /// for it. Readers use it to seek to a chunk instead of decoding the chunks
  /// before it.
  virtual std::shared_ptr<index::StreamIndex> streamIndex(
      uint32_t streamId) const = 0;

  /// Returns a lazy alphabet loader for a value stream, or nullptr if it has no
  /// dictionary binding in the stripe.
  virtual DictionaryAlphabetLoader dictionaryAlphabetLoader(
      uint32_t valueStreamId) = 0;

  /// Creates the lazy input clone for lazy column I/O. This object owns the
  /// clone, which stays valid until the stripe changes.
  virtual LazyInput* createLazyInput() = 0;

  /// Loads the lazy input clone, if one exists. Idempotent.
  virtual void loadLazyInput() = 0;
};

} // namespace facebook::nimble
