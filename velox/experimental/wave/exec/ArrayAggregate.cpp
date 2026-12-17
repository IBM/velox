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

#include "velox/exec/Aggregate.h"
#include "velox/experimental/wave/exec/ExprKernel.h"
#include "velox/experimental/wave/exec/ToWave.h"
#include "velox/functions/prestosql/aggregates/AggregateNames.h"

namespace facebook::velox::wave {
namespace {

// Type of the values collected by 'update': the argument, or the elements of
// the argument if it is an accumulator of a partial array_agg.
const TypePtr& elementType(const AggregateUpdate& update) {
  VELOX_CHECK_EQ(update.args.size(), 1);
  const auto& type = update.args[0]->type;
  return update.isRawInput ? type : type->childAt(0);
}

// array_agg in a group by. The values of a group are kept in an
// ArrayAggAccumulator, see ArrayAgg.cuh. The update allocates, so it runs in
// a kernel after the group lookup and is retried when the space runs out.
// Null inputs are collected as null elements. The intermediate type is the
// same ARRAY as the result.
class ArrayAggregate : public AggregateGenerator {
 public:
  ArrayAggregate() : AggregateGenerator(false) {}

  // Without grouping keys there is no accumulator row to allocate from. A
  // merge appends elements one by one, which is not done for nested arrays.
  bool supports(
      core::AggregationNode::Step step,
      const std::vector<TypePtr>& rawInputTypes,
      bool grouped) const override {
    if (!grouped || rawInputTypes.size() != 1) {
      return false;
    }
    return exec::isRawInput(step) || !rawInputTypes[0]->isArray();
  }

  void generateInclude(
      CompileState& state,
      const AggregateProbe& /*probe*/,
      const AggregateUpdate& /*update*/) const override {
    state.addInclude("velox/experimental/wave/exec/ArrayAgg.cuh");
  }

  std::pair<int32_t, int32_t> accumulatorSizeAndAlign(
      const AggregateUpdate& /*update*/) const override {
    return {sizeof(ArrayAggAccumulator), alignof(ArrayAggAccumulator)};
  }

  std::string generateAccumulator(
      CompileState& /*state*/,
      const AggregateProbe& /*probe*/,
      const AggregateUpdate& /*update*/) const override {
    return "ArrayAggAccumulator ";
  }

  std::string generateInit(
      CompileState& /*state*/,
      const AggregateUpdate& update) const override {
    VELOX_CHECK_EQ(update.args.size(), 1);
    return fmt::format(
        "  initArrayAgg(&row->acc{}, {});\n",
        update.accumulatorIdx,
        elementType(update)->isArray());
  }

  bool hasAtomic() const override {
    return false;
  }

  bool allocates() const override {
    return true;
  }

  void makeDeduppedUpdate(
      CompileState& state,
      const AggregateProbe& probe,
      const AggregateUpdate& update) const override {
    VELOX_CHECK(update.isSeparate);
    VELOX_CHECK_NOT_NULL(update.spaceInstruction);
    VELOX_CHECK_EQ(update.args.size(), 1);
    auto* arg = update.args[0];
    state.generated() << fmt::format(
        "  if (arrayAggUpdate<{}>(peers, leader, laneId, &row->acc{}, "
        "&reinterpret_cast<DeviceAggregation*>(shared->states[{}])"
        "->accumulatorArena, {}, {}, laneStatus)) {{\n"
        "    gridStatus<AccumulatorReturn>(shared, {})->needSpace = 1;\n"
        "    setRetryPending(shared);\n"
        "  }}\n",
        cudaTypeName(*arg->type),
        update.accumulatorIdx,
        state.stateOrdinal(*probe.state),
        state.operandValue(arg),
        state.isNull(arg),
        update.spaceInstruction->instructionStatus.gridState);
  }

  void makeDeduppedMerge(
      CompileState& state,
      const AggregateProbe& probe,
      const AggregateUpdate& update) const override {
    VELOX_CHECK(update.isSeparate);
    VELOX_CHECK_NOT_NULL(update.spaceInstruction);
    VELOX_CHECK_EQ(update.args.size(), 1);
    auto* arg = update.args[0];
    state.generated() << fmt::format(
        "  if (arrayAggMerge<{}>(peers, leader, laneId, &row->acc{}, "
        "&reinterpret_cast<DeviceAggregation*>(shared->states[{}])"
        "->accumulatorArena, {}, {}, laneStatus)) {{\n"
        "    gridStatus<AccumulatorReturn>(shared, {})->needSpace = 1;\n"
        "    setRetryPending(shared);\n"
        "  }}\n",
        cudaTypeName(*elementType(update)),
        update.accumulatorIdx,
        state.stateOrdinal(*probe.state),
        state.operandValue(arg),
        state.isNull(arg),
        update.spaceInstruction->instructionStatus.gridState);
  }

  void makeNonGroupedUpdate(
      CompileState& /*state*/,
      const AggregateProbe& /*probe*/,
      const AggregateUpdate& /*update*/) const override {
    VELOX_NYI("array_agg without grouping keys");
  }

  std::string generateUpdate(
      CompileState& /*state*/,
      const AggregateProbe& /*probe*/,
      const AggregateUpdate& /*update*/) const override {
    VELOX_UNSUPPORTED();
  }

  std::string generateExtract(
      CompileState& state,
      const AggregateProbe& /*probe*/,
      const AggregateUpdate& update) const override {
    return fmt::format(
        "    extractArrayAgg(operands, {}, blockBase, &readRow->acc{});\n",
        state.ordinal(*update.result),
        update.accumulatorIdx);
  }
};

const bool registered = aggregateRegistry().registerGenerator(
    aggregate::kArrayAgg,
    std::make_unique<ArrayAggregate>());

} // namespace
} // namespace facebook::velox::wave
