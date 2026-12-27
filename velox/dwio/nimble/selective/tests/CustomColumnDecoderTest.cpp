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

#include <gtest/gtest.h>

#include "velox/common/memory/Memory.h"
#include "velox/dwio/nimble/common/tests/GTestUtils.h"

namespace facebook::nimble {
namespace {

using namespace facebook::velox;

// Payload of the OPAQUE type the tests register decoders for.
struct TestPayload {};

// Makes a null vector of the requested type with one row per row of the
// batch's first stream.
VectorPtr makeNulls(
    EncodedBatch batch,
    const CustomColumnDecoderContext& context) {
  return BaseVector::createNullConstant(
      context.targetType,
      static_cast<vector_size_t>(batch.streams.at(0).rows.numRows()),
      context.pool);
}

// Accepts scalar columns.
bool acceptScalars(const CustomColumnDecoderFilterContext& context) {
  return context.fileType->isScalar();
}

class CustomColumnDecoderTest : public ::testing::Test {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  void TearDown() override {
    unregisterCustomColumnDecoder(type_);
  }

  const TypePtr type_{OPAQUE<TestPayload>()};
  const ScalarType scalar_{StreamDescriptor{0, ScalarKind::Int64}};
  const ArrayType array_{
      StreamDescriptor{0, ScalarKind::UInt32},
      std::make_shared<ScalarType>(StreamDescriptor{1, ScalarKind::Int64})};
  const std::shared_ptr<memory::MemoryPool> pool_{
      memory::memoryManager()->addLeafPool()};
};

TEST_F(CustomColumnDecoderTest, registerAndFind) {
  registerCustomColumnDecoder(type_, makeNulls, acceptScalars);

  // The registered decoder accepts the columns of its filter.
  const auto registered = findCustomColumnDecoder(*type_);
  ASSERT_TRUE(registered.has_value());
  EXPECT_TRUE(registered->accepts({.fileType = &scalar_}));
  EXPECT_FALSE(registered->accepts({.fileType = &array_}));

  // It makes the vector of the batch.
  EncodedBatch batch;
  batch.streams.push_back(EncodedStream{.rows = RowRange{2, 5}});
  const auto vector = registered->decoder(
      std::move(batch), {.targetType = type_, .pool = pool_.get()});
  EXPECT_EQ(vector->size(), 3);
  EXPECT_EQ(*vector->type(), *type_);

  // An unregistered type has no decoder.
  EXPECT_TRUE(unregisterCustomColumnDecoder(type_));
  EXPECT_FALSE(findCustomColumnDecoder(*type_).has_value());
  EXPECT_FALSE(unregisterCustomColumnDecoder(type_));
}

TEST_F(CustomColumnDecoderTest, findNonOpaque) {
  EXPECT_FALSE(findCustomColumnDecoder(*ARRAY(BIGINT())).has_value());
}

TEST_F(CustomColumnDecoderTest, registerTwice) {
  registerCustomColumnDecoder(type_, makeNulls, acceptScalars);
  NIMBLE_ASSERT_THROW(
      registerCustomColumnDecoder(type_, makeNulls, acceptScalars),
      "Custom column decoder is already registered for type");
}

TEST_F(CustomColumnDecoderTest, registerInvalid) {
  NIMBLE_ASSERT_THROW(
      registerCustomColumnDecoder(ARRAY(BIGINT()), makeNulls, acceptScalars),
      "Custom column decoders must produce an OPAQUE type");
  NIMBLE_ASSERT_THROW(
      registerCustomColumnDecoder(type_, nullptr, acceptScalars),
      "Custom column decoder must not be empty");
  NIMBLE_ASSERT_THROW(
      registerCustomColumnDecoder(type_, makeNulls, nullptr),
      "Custom column decoder filter must not be empty");
}

} // namespace
} // namespace facebook::nimble
