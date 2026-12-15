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

#include "velox/experimental/wave/exec/HashGen.h"

namespace facebook::velox::wave {

bool joinTypeHasNullableKeys(core::JoinType joinType) {
  return joinType == core::JoinType::kRight ||
      joinType == core::JoinType::kFull;
}

bool joinTypeHasNext(core::JoinType joinType) {
  return true;
}

namespace {
// Returns the field of the build row for 'channel' of the table type and the
// bit of its null flag, -1 if the field is not nullable.
std::pair<std::string, int32_t>
buildRowField(int32_t channel, int32_t numKeys, bool nullableKeys) {
  if (channel < numKeys) {
    return {fmt::format("key{}", channel), nullableKeys ? channel : -1};
  }
  return {
      fmt::format("dep{}", channel - numKeys),
      nullableKeys ? channel : channel - numKeys};
}

std::string waveJoinType(core::JoinType joinType) {
  if (joinType == core::JoinType::kInner) {
    return "WaveJoinType::kInner";
  }
  if (joinType == core::JoinType::kLeft) {
    return "WaveJoinType::kLeft";
  }
  VELOX_NYI("Join type not supported in Wave: {}", joinType);
}
} // namespace

std::string makeJoinRow(
    CompileState& state,
    const std::vector<AbstractOperand*>& keys,
    const std::vector<AbstractOperand*>& dependent,
    core::JoinType joinType,
    int32_t id) {
  bool nullableKeys = joinTypeHasNullableKeys(joinType);
  bool hasNext = joinTypeHasNext(joinType);
  std::stringstream out;
  out << "struct HashRow" << id << " {\n";
  int32_t numNullableKeys = nullableKeys ? keys.size() : 0;
  int32_t numNullable = numNullableKeys + dependent.size();
  for (auto n = 0; n < numNullable; n += 32) {
    out << fmt::format("  uint32_t nulls{};\n", n / 32);
  }
  makeKeyMembers(keys, "key", out);
  makeKeyMembers(dependent, "dep", out);
  if (hasNext) {
    out << "HashRow" << id
        << "* next;\n"
           "  HashRow"
        << id << "** __device__ nextPtr() { return &next; }\n";
  } else {
    out << "  HashRow" << id << "** __device__ nextPtr() { return nullptr;}\n";
  }
  out << "\n};\n\n";
  return out.str();
}

void makeInitJoinRow(
    CompileState& state,
    const OpVector& keys,
    const OpVector& dependent,
    int32_t id,
    bool nullableKeys) {
  auto& out = state.generated();
  out << "  [&](HashRow" << id << "* row) {\n";
  int32_t numNullFlags = dependent.size() + (nullableKeys ? keys.size() : 0);
  for (auto i = 0; i < keys.size(); ++i) {
    auto* op = keys[i];
    state.ensureOperand(op);
    if (nullableKeys) {
      out << fmt::format(
          "   if (!{}) {{ row->key{} = {};}}\n",
          state.isNull(op),
          i,
          state.operandValue(op));
    } else {
      out << "    row->key" << i << " = " << state.operandValue(op) << ";\n";
    }
  }

  for (auto i = 0; i < dependent.size(); ++i) {
    auto op = dependent[i];
    state.ensureOperand(op);
    out << fmt::format(
        "   if (!{}) {{ row->dep{} = {};}}\n",
        state.isNull(op),
        i,
        state.operandValue(op));
  }
  for (auto i = 0; i < numNullFlags; i += 32) {
    out << fmt::format("   row->nulls{} = 0;\n", i / 32);
  }
  OpVector allColumns;
  if (nullableKeys) {
    allColumns = keys;
  }
  allColumns.insert(allColumns.end(), dependent.begin(), dependent.end());
  out << fmt::format(
      "  row->nulls0 = {};\n", initRowNullFlags(state, 0, keys.size(), keys));
  out << "}\n";
}

void makeRowRowCompare(
    CompileState& state,
    const std::vector<AbstractOperand*>& keys,
    int32_t id) {
  auto& out = state.inlines();
  out << "  bool __device__ compare(HashRow" << id << "* left, HashRow" << id
      << "* right) {\n";
  for (auto i = 0; i < keys.size(); ++i) {
    out << "    if (left->key" << i << " != right->key" << i
        << ") { return false; }\n";
  }
  out << "  return true;\n}\n";
}

void makeBuildOps(CompileState& state, const JoinBuild& build) {
  state.addInclude("velox/experimental/wave/common/Hash.h");
  state.addInclude("velox/experimental/wave/common/BitUtil.cuh");
  state.addInclude("velox/experimental/wave/common/HashTable.cuh");
  auto& out = state.inlines();
  out << makeJoinRow(
      state, build.keys, build.dependent, build.joinType, build.id);
  auto id = build.id;
  out << "struct HashOps" << id << " {\n"
      << "  HashOps" << id << "() = default;\n";

  makeRowHash(state, build.keys, false, id);
  makeRowRowCompare(state, build.keys, id);

  out << "};\n\n";

  state.addEntryPoint("facebook::velox::wave::buildTableKernel");
  out << "void __global__ buildTableKernel(GpuHashTable* table, void* voidRows, int32_t numRows) {\n"
         "  auto rows = reinterpret_cast<HashRow"
      << id
      << "*>(voidRows);\n"
         "  HashOps"
      << id
      << " ops;\n"
         "  table->joinBuild<HashRow"
      << id << ", HashOps" << id
      << ">(rows, numRows, ops);\n"
         "}\n";
}

std::string JoinBuild::toString() const {
  std::stringstream out;
  out << "JoinBuild {";
  for (auto& key : keys) {
    out << key->toString() << " ";
  }
  out << " -> ";
  for (auto& dep : dependent) {
    out << dep->toString() << " ";
  }
  out << std::endl;
  return out.str();
}

void JoinBuild::visitReferences(
    std::function<void(AbstractOperand*)> visitor) const {
  for (auto& k : keys) {
    visitor(k);
  }
  for (auto& d : dependent) {
    visitor(d);
  }
}

void checkNullBuildKey(
    CompileState& state,
    const std::vector<AbstractOperand*>& keys,
    int32_t syncLabel) {
  auto& out = state.generated();
  for (auto* key : keys) {
    state.ensureOperand(key);
    out << fmt::format(
        "  if ({}) {{goto sync{};}}\n", state.isNull(key), syncLabel);
  }
}

void JoinBuild::generateMain(CompileState& state, int32_t syncLabel) {
  makeBuildOps(state, *this);
  auto& out = state.generated();
  state.declareNamed("GpuHashTable*", fmt::format("table{}", id), "0xdeadbeef");
  checkNullBuildKey(state, keys, syncLabel);
  out << "  table" << id << " = reinterpret_cast<GpuHashTable*>(shared->states["
      << state.stateOrdinal(*this->state)
      << "]);\n"
         "    if (!table"
      << id << "->addJoinRow<HashRow" << id << ">(";
  makeInitJoinRow(state, keys, dependent, id, false);
  out << ")) {\n"
         "     laneStatus = ErrorCode::kInsufficientMemory;\n"
         "      shared->hasContinue = true;\n"
         "    }\n";
  out << " sync" << syncLabel << ":\n";
  out << "      __syncthreads();\n";
  out << "  if (threadIdx.x == 0 && shared->hasContinue) {\n"
         "    auto ret = gridStatus<BuildReturn>(shared, "
      << abstractHashBuild->mutableInstructionStatus()->gridState
      << ");\n"
         "    ret->needMore = true;\n"
         "  }\n";
  out << "  __syncthreads();\n";
}

std::string JoinBuild::preContinueCode(CompileState& state) {
  return "    laneStatus = laneStatus == ErrorCode::kInsufficientMemory\n"
         "      ? ErrorCode::kOk : ErrorCode::kInactive;\n";
}

std::unique_ptr<AbstractInstruction> JoinBuild::addInstruction(
    CompileState& state) {
  auto result =
      std::make_unique<AbstractHashBuild>(state.nextSerial(), this->state);
  bool hasNext = joinTypeHasNext(joinType);
  bool nullableKeys = joinTypeHasNullableKeys(joinType);
  int32_t offset = 0;
  offset +=
      bits::roundUp((nullableKeys ? keys.size() : 0) + dependent.size(), 32) /
      8;
  for (auto& key : keys) {
    int32_t align = cudaTypeAlign(*key->type);
    int32_t width = cudaTypeSize(*key->type);
    offset = bits::roundUp(offset, align) + width;
  }
  for (auto& key : dependent) {
    int32_t align = cudaTypeAlign(*key->type);
    int32_t width = cudaTypeSize(*key->type);
    offset = bits::roundUp(offset, align) + width;
  }

  if (hasNext) {
    offset = bits::roundUp(offset, 8) + 8;
  }
  result->roundedRowSize = bits::roundUp(offset, 8);

  result->continueLabel = continueLabel_;
  result->joinBridge = joinBridge;
  abstractHashBuild = result.get();
  return result;
}

void JoinProbe::visitReferences(
    std::function<void(AbstractOperand*)> visitor) const {
  for (auto& key : keys) {
    visitor(key);
  }
}

void JoinProbe::visitResults(
    std::function<void(AbstractOperand*)> visitor) const {
  visitor(hits);
}

const char* probeBoilerPlate =
    "  table$I$ = reinterpret_cast<GpuHashTable*>(shared->states[$SI$]);\n"
    "  r$HIT$ = nullProbe$I$ ? 0 : reinterpret_cast<int64_t>(table$I$->joinProbe<HashRow$I$>(hash$I$, ";

namespace {
// Adds the includes and the build row struct of 'expand' to the kernel. The
// probe, filter and result may be in different kernels.
void addJoinRow(CompileState& state, const JoinExpand& expand) {
  state.addInclude("velox/experimental/wave/common/Hash.h");
  state.addInclude("velox/experimental/wave/common/HashTable.cuh");
  state.addInclude("velox/experimental/wave/exec/Join.cuh");
  state.addInlineOnce(
      fmt::format("HashRow{}", expand.id),
      makeJoinRow(
          state, expand.keys, expand.rowColumns, expand.joinType, expand.id));
}

// Emits the label where a continue of 'expand' picks up with the next build
// row of each lane in the hits register. Probe side values after this are
// loaded from memory.
void emitJoinContinueLabel(CompileState& state, JoinExpand& expand) {
  state.generated() << fmt::format("  continue{}: ;\n", expand.continueLabel_);
  state.clearInRegister();
  expand.hits->inRegister = true;
}
} // namespace

void JoinProbe::generateMain(
    CompileState& compileState,
    int32_t /*syncLabel*/) {
  addJoinRow(compileState, *expand);

  auto& out = compileState.generated();
  compileState.declareNamed(fmt::format("bool nullProbe{};", id));
  compileState.declareNamed(fmt::format("uint64_t hash{};", id));

  auto stateOrd = compileState.stateOrdinal(*this->state);
  compileState.declareNamed(
      "GpuHashTable*", fmt::format("table{}", id), "0xdeadbeef");
  out << fmt::format("  nullProbe{} = false;\n", id);
  // A null key has no match. A left join gives a row of nulls for it, so the
  // lane stays active.
  auto nullCode = joinType == core::JoinType::kLeft
      ? fmt::format("  nullProbe{} = true; laneStatus = ErrorCode::kOk;", id)
      : fmt::format("  nullProbe{} = true;", id);
  makeHash(compileState, keys, false, nullCode, id);
  auto hitsOrdinal = compileState.declareVariable(*hits);
  auto temp = replaceAll(probeBoilerPlate, "$I$", fmt::format("{}", id));
  out << replaceAll(
      replaceAll(temp, "$SI$", fmt::format("{}", stateOrd)),
      "$HIT$",
      fmt::format("{}", hitsOrdinal));
  makeCompareLambda(compileState, keys, false, id);
  out << "));\n";
  auto flags = compileState.flags(*hits);
  flags.needStore = true;
  hits->isStored = true;
  hits->inRegister = true;
  if (flags.needStore) {
    out << fmt::format(
        "  flatOperand<int64_t>(operands, {}, blockBase) = r{};\n",
        hitsOrdinal,
        hitsOrdinal);
  }
  if (!expand->decoupledFilter) {
    emitJoinContinueLabel(compileState, *expand);
  }
}

void JoinFilterLoad::visitStates(
    std::function<void(AbstractState*)> visitor) const {
  // The filter kernel has the instruction that continues the join.
  if (expand->decoupledFilter) {
    visitor(expand->state);
  }
}

std::optional<int32_t> JoinFilterLoad::continueLabel() const {
  if (expand->decoupledFilter) {
    return expand->continueLabel_;
  }
  return std::nullopt;
}

std::string JoinFilterLoad::preContinueCode(CompileState& state) {
  return expand->decoupledFilter ? expand->preContinueCode(state) : "";
}

std::string JoinFilterLoad::freshLaunchCode(CompileState& /*state*/) {
  if (!expand->decoupledFilter) {
    return "";
  }
  auto* status = expand->state->instruction->mutableInstructionStatus();
  return fmt::format(
      "  initJoinLanes<{}, {}>(shared, laneStatus);\n",
      status->gridStateSize,
      status->blockState);
}

std::unique_ptr<AbstractInstruction> JoinFilterLoad::addInstruction(
    CompileState& state) {
  return expand->decoupledFilter ? expand->makeInstruction(state) : nullptr;
}

void JoinFilterLoad::generateMain(CompileState& state, int32_t /*syncLabel*/) {
  addJoinRow(state, *expand);
  auto& out = state.generated();
  state.ensureOperand(hits);
  if (expand->decoupledFilter) {
    emitJoinContinueLabel(state, *expand);
  }
  if (columns.empty()) {
    return;
  }
  out << fmt::format("  if ({} != 0) {{\n", state.operandValue(hits))
      << fmt::format(
             "    auto* filterRow = reinterpret_cast<HashRow{}*>({});\n",
             id,
             state.operandValue(hits));
  for (auto i = 0; i < columns.size(); ++i) {
    auto ord = state.declareVariable(*columns[i]);
    const auto [field, nullFlag] =
        buildRowField(tableChannels[i], numKeys, nullableKeys);
    out << fmt::format("    r{} = filterRow->{};\n", ord, field);
    if (nullFlag == -1) {
      out << fmt::format("    nulls{} |= 1U << {};\n", ord / 32, ord & 31);
    } else {
      out << fmt::format(
          "    if (filterRow->nulls{} & {}) {{ nulls{} |= 1U << {}; }} "
          "else {{ nulls{} &= ~(1U << {}); }}\n",
          nullFlag / 32,
          1U << (nullFlag & 31),
          ord / 32,
          ord & 31,
          ord / 32,
          ord & 31);
    }
  }
  out << "  } else {\n";
  for (auto* column : columns) {
    auto ord = state.ordinal(*column);
    out << fmt::format("    nulls{} &= ~(1U << {});\n", ord / 32, ord & 31);
  }
  out << "  }\n";
  for (auto* column : columns) {
    column->inRegister = true;
  }
}

std::string JoinFilterLoad::toString() const {
  std::stringstream out;
  out << "JoinFilterLoad {";
  for (auto* column : columns) {
    out << column->toString() << " ";
  }
  out << "}\n";
  return out.str();
}

void JoinExpand::visitReferences(
    std::function<void(AbstractOperand*)> visitor) const {
  visitor(hits);
  if (filter) {
    visitor(filter);
  }
}

void JoinExpand::visitResults(
    std::function<void(AbstractOperand*)> visitor) const {
  visitor(indices);
  for (auto& r : dependent) {
    visitor(r);
  }
}

void makeCopyRow(CompileState& state, const JoinExpand& expand) {
  auto& out = state.generated();
  const bool isLeft = expand.joinType == core::JoinType::kLeft;
  out << "[&](HashRow" << expand.id << "* row, int32_t nth) {\n";
  if (isLeft) {
    out << "  if (row == nullptr) {\n";
    for (auto* op : expand.dependent) {
      out << fmt::format(
          "    setNull(operands, {}, blockBase, true);\n", state.ordinal(*op));
    }
    out << "    return;\n  }\n";
  }
  for (auto i = 0; i < expand.dependent.size(); ++i) {
    auto* op = expand.dependent[i];
    const auto [field, nullFlag] = buildRowField(
        expand.tableChannels[i], expand.numKeys, expand.nullableKeys);
    if (nullFlag != -1) {
      out << fmt::format(
          "   setNull(operands, {}, blockBase, (row->nulls{} & {}) == 0);\n",
          state.ordinal(*op),
          nullFlag / 32,
          (1 << (nullFlag & 31)));
    } else if (isLeft) {
      out << fmt::format(
          "   setNull(operands, {}, blockBase, false);\n", state.ordinal(*op));
    }
    out << fmt::format(
        "  flatOperand<{}>(operands, {}, blockBase) = row->{};\n",
        cudaTypeName(*op->type),
        state.ordinal(*op),
        field);
  }
  out << "}";
}

void JoinExpand::generateMain(CompileState& state, int32_t syncLabel) {
  addJoinRow(state, *this);
  auto& out = state.generated();
  std::string filterResult = "true";
  state.declareNamed("GpuHashTable*", fmt::format("table{}", id), "0xdeadbeef");
  if (decoupledFilter) {
    // The lanes that are not done may be beyond the row count of the launch,
    // so the loads are after the jump target of inactive lanes.
    out << fmt::format(" sync{}: ;\n", syncLabel);
    state.ensureOperand(hits);
    if (filter) {
      filterResult = state.generateIsTrue(*filter);
    }
  } else {
    if (filter) {
      filterResult = state.generateIsTrue(*filter);
    }
    out << fmt::format(" sync{}: ;\n", syncLabel);
  }
  auto duplicatesStr = fmt::format(" table{}->hasDuplicates", id);
  auto* status = this->state->instruction->mutableInstructionStatus();

  // the table must be loaded on all lanes, active or not, continue or
  // not. See the access to 'hasDuplicates'.
  out << "  table" << id << " = reinterpret_cast<GpuHashTable*>(shared->states["
      << state.stateOrdinal(*this->state) << "]);\n";

  const auto templateArgs = fmt::format(
      "HashRow{}, {}, {}, {}, {}, {}, {}",
      id,
      waveJoinType(joinType),
      state.ordinal(*indices),
      status->gridState,
      status->gridStateSize,
      status->blockState,
      state.ordinal(*hits));
  if (decoupledFilter) {
    out << fmt::format(
        "  decoupledJoinResult<{}>({}, {}, shared, {});\n",
        templateArgs,
        state.operandValue(hits),
        filterResult,
        duplicatesStr);
  } else {
    out << fmt::format(
        "  if (joinResult<{}>({}, {}, shared->localContinue || "
        "shared->startLabel == {}, laneStatus, shared, {})) {{\n"
        "    goto continue{};}}\n",
        templateArgs,
        state.operandValue(hits),
        filterResult,
        continueLabel_,
        duplicatesStr,
        continueLabel_);
  }
  out << "  __syncthreads();\n";
  out << "  laneStatus = threadIdx.x < shared->numRows ? ErrorCode::kOk : ErrorCode::kInactive;\n";
  state.generateWrap(wrapInfo_, nthWrap, indices);
  out << "  laneStatus = threadIdx.x < shared->numRows ? ErrorCode::kOk : ErrorCode::kInactive;\n"
      << "  if (laneStatus != ErrorCode::kOk) {goto skip" << syncLabel
      << "; }\n";

  auto tpl = fmt::format("HashRow{}, {}", id, state.ordinal(*hits));
  out << "  joinRow<" << tpl << ">(laneStatus, shared, ";
  makeCopyRow(state, *this);
  out << ");\n";
  out << "  skip" << syncLabel << ": ;\n";
}

std::string JoinExpand::preContinueCode(CompileState& state) {
  std::stringstream out;
  auto* status = this->state->instruction->mutableInstructionStatus();
  int32_t ord = state.ordinal(*hits);
  out << fmt::format(
      "  r{} = loadJoinNext<{}, {}, {}>(shared, laneStatus);\n",
      ord,
      waveJoinType(joinType),
      status->gridStateSize,
      status->blockState);
  if (state.flags(*hits).needStore) {
    out << fmt::format(
        "  flatOperand<int64_t>(operands, {}, blockBase) = r{};\n", ord, ord);
  }
  return out.str();
}

std::unique_ptr<AbstractInstruction> JoinExpand::addInstruction(
    CompileState& state) {
  // With a decoupled filter, the filter kernel has the instruction.
  return decoupledFilter ? nullptr : makeInstruction(state);
}

std::unique_ptr<AbstractInstruction> JoinExpand::makeInstruction(
    CompileState& compileState) {
  auto result = std::make_unique<AbstractHashJoinExpand>(
      compileState.nextSerial(), this->state);
  result->joinBridge = joinBridge;
  result->planNodeId = planNodeId;
  result->continueLabel = continueLabel_;
  return result;
}

std::string JoinProbe::toString() const {
  std::stringstream out;
  out << "JoinProbe {";
  for (auto& key : keys) {
    out << key->toString() << " ";
  }
  out << "}\n";
  if (hits) {
    out << "  row=" << hits->toString() << "\n";
  }

  return out.str();
}

std::string JoinExpand::toString() const {
  std::stringstream out;
  out << "JoinExpand {";
  if (filter) {
    out << " filter = " << filter->toString() << std::endl;
  }
  out << " result = {{";
  for (auto& dep : dependent) {
    out << dep->toString() << " ";
  }
  out << "}\n";

  return out.str();
}
} // namespace facebook::velox::wave
