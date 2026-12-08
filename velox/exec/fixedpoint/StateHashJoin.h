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

#include "velox/core/FixedPointPlanNodes.h"
#include "velox/exec/HashTable.h"
#include "velox/exec/Operator.h"
#include "velox/exec/fixedpoint/PersistentState.h"

namespace facebook::velox::exec {

/// Inner-joins the probe input against a HashTable persistent state entry built
/// once and reused across iterations (see core::StateHashJoinNode).
class StateHashJoin : public Operator {
 public:
  StateHashJoin(
      int32_t operatorId,
      DriverCtx* driverCtx,
      const core::StateHashJoinNodePtr& node);

  void initialize() override;

  bool needsInput() const override {
    return !noMoreInput_ && input_ == nullptr && probe_ == nullptr;
  }

  void addInput(RowVectorPtr input) override {
    input_ = std::move(input);
  }

  RowVectorPtr getOutput() override;

  BlockingReason isBlocked(ContinueFuture* /*future*/) override {
    return BlockingReason::kNotBlocked;
  }

  bool isFinished() override {
    return noMoreInput_ && input_ == nullptr && probe_ == nullptr;
  }

  void close() override;

 private:
  // Assembles one output vector from the first 'numOutput' matches buffered in
  // indexBuffer_ / rowBuffer_: the probe columns 'identityProjections_' names,
  // wrapped by the matched probe-row indices, and the table columns
  // 'resultProjections_' names, extracted from the matched build rows.
  RowVectorPtr makeOutput(const RowVectorPtr& probe, vector_size_t numOutput);

  // Hashers over the probe keys, borrowed by 'lookup_'.
  const std::vector<std::unique_ptr<VectorHasher>> hashers_;

  std::optional<HashTableEntry> entry_;
  BaseHashTable* table_{nullptr};
  std::unique_ptr<HashLookup> lookup_;

  // Probe batch awaiting lookup.
  RowVectorPtr input_;

  // Probe batch whose matches are being paged out, and the walk over them.
  // Both outlive a getOutput() call: one probe batch can yield many output
  // vectors.
  RowVectorPtr probe_;
  BaseHashTable::JoinResultIterator iterator_{{}, 0, std::nullopt};

  // Matches listed by the current getOutput() call: probe-row indices and the
  // build rows they matched.
  std::vector<vector_size_t> indexBuffer_;
  std::vector<char*> rowBuffer_;
};

} // namespace facebook::velox::exec
