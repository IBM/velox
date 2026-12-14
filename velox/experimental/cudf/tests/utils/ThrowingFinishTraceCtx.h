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

#include "velox/common/base/Exceptions.h"
#include "velox/exec/Operator.h"
#include "velox/exec/trace/TraceCtx.h"

#include <atomic>
#include <memory>
#include <string>
#include <utility>

namespace facebook::velox::cudf_velox::test_utils {

/// Trace context whose input tracer throws in finish() during Operator::close()
/// for operators with the given operatorType.
class ThrowingFinishTraceCtx : public exec::trace::TraceCtx {
 public:
  ThrowingFinishTraceCtx(
      std::string operatorType,
      std::atomic<int32_t>& finishCalls)
      : TraceCtx(false),
        operatorType_(std::move(operatorType)),
        finishCalls_(finishCalls) {}

  bool shouldTrace(const exec::Operator& op) const override {
    return op.operatorType() == operatorType_;
  }

  std::unique_ptr<exec::trace::TraceInputWriter> createInputTracer(
      exec::Operator& /*op*/) const override {
    class Writer : public exec::trace::TraceInputWriter {
     public:
      explicit Writer(std::atomic<int32_t>& finishCalls)
          : finishCalls_(finishCalls) {}

      bool write(const RowVectorPtr&, ContinueFuture*) override {
        return false;
      }

      void finish() override {
        ++finishCalls_;
        VELOX_FAIL("injected trace finish failure");
      }

     private:
      std::atomic<int32_t>& finishCalls_;
    };
    return std::make_unique<Writer>(finishCalls_);
  }

 private:
  std::string operatorType_;
  std::atomic<int32_t>& finishCalls_;
};

} // namespace facebook::velox::cudf_velox::test_utils
