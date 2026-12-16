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

struct RegisteredDecoder {
  CustomColumnDecoder decoder;
  CustomColumnDecoderFilter accepts;
};

// Decoders by the C++ type of their OPAQUE type, the key Velox uses for OPAQUE
// serialization functions.
using DecoderMap = folly::F14FastMap<std::type_index, RegisteredDecoder>;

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

  const bool inserted =
      decoders()
          .wlock()
          ->try_emplace(
              targetType->asOpaque().typeIndex(),
              RegisteredDecoder{std::move(decoder), std::move(accepts)})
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

CustomColumnDecoder findCustomColumnDecoder(
    const velox::Type& targetType,
    const Type& fileType) {
  if (targetType.kind() != velox::TypeKind::OPAQUE) {
    return nullptr;
  }

  // Copy the decoder so that a later unregistration cannot invalidate it.
  RegisteredDecoder registered;
  {
    auto locked = decoders().rlock();
    const auto it = locked->find(targetType.asOpaque().typeIndex());
    if (it == locked->end()) {
      return nullptr;
    }
    registered = it->second;
  }

  // A registered decoder that can't read the column fails the read.
  NIMBLE_USER_CHECK(
      registered.accepts(fileType),
      "Custom column decoder for {} doesn't accept the column's schema: {}",
      targetType.toString(),
      toString(fileType.kind()));
  return std::move(registered.decoder);
}

} // namespace facebook::nimble
