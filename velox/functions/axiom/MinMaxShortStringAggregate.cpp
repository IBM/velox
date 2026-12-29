/*
 * Copyright (c) Meta Platforms, Inc. and its affiliates.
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

#include "velox/functions/axiom/MinMaxShortStringAggregate.h"

#include <cstring>

#include "velox/exec/SimpleAggregateAdapter.h"
#include "velox/expression/FunctionSignature.h"

namespace facebook::velox::functions::axiom {
namespace {

// The min (kMin) or max of a group's strings when none is longer than the
// limit in bytes, and null otherwise. The intermediate result is the value so
// far and whether a longer string was seen; once one was, the result is null
// and the value is empty.
// The largest limit. Each group keeps its value inline in this many bytes,
// because intermediate and final steps never see the limit and so need a fixed
// accumulator size. 32 bytes holds short codes and identifiers, which is what
// these functions are for, while keeping each group small.
constexpr int64_t kMaxLimit{32};

template <bool kMin>
class MinMaxShortStringAggregate {
 public:
  using InputType = Row<Varchar, int64_t>;

  using IntermediateType = Row</*value*/ Varchar, /*exceeded*/ bool>;

  using OutputType = Varchar;

  // Checks the limit once, before any rows arrive.
  void setConstantInputs(const std::vector<VectorPtr>& constantInputs) {
    VELOX_CHECK_EQ(constantInputs.size(), 2);
    const auto& limitVector = constantInputs[1];
    VELOX_USER_CHECK_NOT_NULL(limitVector, "Limit must be a constant");
    VELOX_USER_CHECK(!limitVector->isNullAt(0), "Limit must not be null");
    const auto limit = limitVector->as<ConstantVector<int64_t>>()->valueAt(0);
    VELOX_USER_CHECK_GE(limit, 0, "Limit must not be negative");
    VELOX_USER_CHECK_LE(
        limit, kMaxLimit, "Limit must be at most {}", kMaxLimit);
  }

  struct AccumulatorType {
    static constexpr bool is_fixed_size_ = true;

    explicit AccumulatorType(
        HashStringAllocator* /*allocator*/,
        MinMaxShortStringAggregate* /*function*/) {}

    void addInput(
        HashStringAllocator* /*allocator*/,
        exec::arg_type<Varchar> value,
        exec::arg_type<int64_t> limit) {
      if (exceeded_) {
        return;
      }
      if (static_cast<int64_t>(value.size()) > limit) {
        markExceeded();
        return;
      }
      update(value);
    }

    void combine(
        HashStringAllocator* /*allocator*/,
        exec::arg_type<IntermediateType> other) {
      if (exceeded_) {
        return;
      }
      if (other.at<1>().value()) {
        markExceeded();
        return;
      }
      update(other.at<0>().value());
    }

    bool writeIntermediateResult(exec::out_type<IntermediateType>& out) {
      out.get_writer_at<0>().copy_from(value());
      out.get_writer_at<1>() = exceeded_;
      return true;
    }

    bool writeFinalResult(exec::out_type<OutputType>& out) {
      if (exceeded_) {
        return false;
      }
      out.copy_from(value());
      return true;
    }

   private:
    StringView value() const {
      return StringView(data_, size_);
    }

    void markExceeded() {
      exceeded_ = true;
      size_ = 0;
    }

    // Keeps 'candidate' if it is the first value or beats the current one.
    void update(StringView candidate) {
      if (hasValue_) {
        const auto comparison = candidate.compare(value());
        if (kMin ? comparison >= 0 : comparison <= 0) {
          return;
        }
      }
      size_ = static_cast<uint8_t>(candidate.size());
      std::memcpy(data_, candidate.data(), size_);
      hasValue_ = true;
    }

    char data_[kMaxLimit];
    uint8_t size_{0};
    bool hasValue_{false};
    bool exceeded_{false};
  };
};

template <bool kMin>
void registerMinMaxShortStringAggregate(const std::string& name) {
  std::vector<std::shared_ptr<exec::AggregateFunctionSignature>> signatures{
      exec::AggregateFunctionSignatureBuilder()
          .returnType("varchar")
          .intermediateType("row(varchar,boolean)")
          .argumentType("varchar")
          .constantArgumentType("bigint")
          .build(),
  };

  exec::registerAggregateFunction(
      name,
      signatures,
      [](core::AggregationNode::Step step,
         const std::vector<TypePtr>& argTypes,
         const TypePtr& resultType,
         const core::QueryConfig& /*config*/)
          -> std::unique_ptr<exec::Aggregate> {
        return std::make_unique<
            exec::SimpleAggregateAdapter<MinMaxShortStringAggregate<kMin>>>(
            step, argTypes, resultType);
      },
      {.orderSensitive = false, .ignoreNullInputs = true},
      /*registerCompanionFunctions=*/false,
      /*overwrite=*/true);
}

} // namespace

void registerMinMaxShortStringAggregates(const std::string& prefix) {
  registerMinMaxShortStringAggregate<true>(prefix + "min_short_string");
  registerMinMaxShortStringAggregate<false>(prefix + "max_short_string");
}

} // namespace facebook::velox::functions::axiom
