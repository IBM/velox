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

#include "velox/dwio/nimble/selective/CustomColumnDecoder.h"

#include <typeindex>

#include <folly/Synchronized.h>
#include <folly/container/F14Map.h>

#include "velox/dwio/nimble/common/Exceptions.h"

namespace facebook::nimble {

namespace {

// Decoders by the C++ type of their OPAQUE type, the key Velox uses for OPAQUE
// serialization functions.
using DecoderMap =
    folly::F14FastMap<std::type_index, RegisteredCustomColumnDecoder>;

folly::Synchronized<DecoderMap>& decoders() {
  static folly::Synchronized<DecoderMap> instance;
  return instance;
}

} // namespace

void registerCustomColumnDecoder(
    const velox::TypePtr& targetType,
    CustomColumnDecoder decoder,
    CustomColumnDecoderFilter accepts) {
  NIMBLE_CHECK_EQ(
      targetType->kind(),
      velox::TypeKind::OPAQUE,
      "Custom column decoders must produce an OPAQUE type");
  NIMBLE_CHECK(decoder != nullptr, "Custom column decoder must not be empty");
  NIMBLE_CHECK(
      accepts != nullptr, "Custom column decoder filter must not be empty");

  const bool inserted = decoders()
                            .wlock()
                            ->try_emplace(
                                targetType->asOpaque().typeIndex(),
                                RegisteredCustomColumnDecoder{
                                    std::move(decoder), std::move(accepts)})
                            .second;
  NIMBLE_CHECK(
      inserted,
      "Custom column decoder is already registered for type: {}",
      targetType->toString());
}

bool unregisterCustomColumnDecoder(const velox::TypePtr& targetType) {
  if (targetType->kind() != velox::TypeKind::OPAQUE) {
    return false;
  }
  return decoders().wlock()->erase(targetType->asOpaque().typeIndex()) > 0;
}

std::optional<RegisteredCustomColumnDecoder> findCustomColumnDecoder(
    const velox::Type& targetType) {
  if (targetType.kind() != velox::TypeKind::OPAQUE) {
    return std::nullopt;
  }

  // Copy the decoder so that a later unregistration cannot invalidate it.
  auto locked = decoders().rlock();
  const auto it = locked->find(targetType.asOpaque().typeIndex());
  if (it == locked->end()) {
    return std::nullopt;
  }
  return it->second;
}

} // namespace facebook::nimble
