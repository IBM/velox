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
#include "velox/exec/fixedpoint/StateHashJoin.h"

#include "velox/exec/OperatorType.h"
#include "velox/exec/Task.h"
#include "velox/exec/VectorHasher.h"

namespace facebook::velox::exec {
namespace {

// Creates hashers over the probe key columns of 'node', found by name.  Each
// operator owns its own: a hasher keeps per-batch decoding state, so drivers
// cannot share the table's.
std::vector<std::unique_ptr<VectorHasher>> createProbeHashers(
    const core::StateHashJoinNode& node) {
  const auto& probeType = node.sources()[0]->outputType();
  std::vector<column_index_t> keyChannels;
  keyChannels.reserve(node.probeKeys().size());
  for (const auto& key : node.probeKeys()) {
    keyChannels.push_back(probeType->getChildIdx(key));
  }
  return VectorHasher::createForKeys(probeType, keyChannels);
}

// Returns the hash table entry 'name' of the loop that created this sub-task.
HashTableEntry hashTableOf(const DriverCtx* driverCtx, std::string_view name) {
  auto entry = PersistentState::ofSubTask(*driverCtx->task)->getHashTable(name);
  VELOX_CHECK(
      entry.has_value(),
      "The fixed point declares no hash table state entry: {}",
      name);
  return std::move(*entry);
}

} // namespace

StateHashJoin::StateHashJoin(
    int32_t operatorId,
    DriverCtx* driverCtx,
    const core::StateHashJoinNodePtr& node)
    : Operator(
          driverCtx,
          node->outputType(),
          operatorId,
          node->id(),
          OperatorType::kFixedPointStateHashJoin),
      hashers_{createProbeHashers(*node)},
      entry_{hashTableOf(driverCtx, node->stateName())},
      table_{entry_->table.get()} {
  std::tie(identityProjections_, resultProjections_) =
      node->outputProjections(*entry_->buildType, entry_->numKeys);
}

void StateHashJoin::initialize() {
  Operator::initialize();
  lookup_ = std::make_unique<HashLookup>(hashers_, pool());
}

RowVectorPtr StateHashJoin::getOutput() {
  if (probe_ == nullptr) {
    if (input_ == nullptr) {
      return nullptr;
    }
    // Start the next probe batch: look its rows up once, then page the
    // matches out over the calls that follow.
    probe_ = std::move(input_);
    SelectivityVector activeRows(probe_->size());
    lookup_->reset(probe_->size());
    table_->prepareForJoinProbe(
        *lookup_, probe_, activeRows, /*decodeAndRemoveNulls=*/true);
    if (lookup_->rows.empty()) {
      probe_ = nullptr;
      return nullptr;
    }
    lookup_->hits.resize(lookup_->rows.back() + 1);
    table_->joinProbe(*lookup_);
    iterator_.reset(*lookup_);
  }

  // One output vector per call, sized by the configured batch: a high-fanout
  // probe matches arbitrarily more rows than it has, so draining every match
  // into a single vector would ignore preferredOutputBatchRows entirely.
  const vector_size_t maxRows = outputBatchRows();
  indexBuffer_.resize(maxRows);
  rowBuffer_.resize(maxRows);
  const auto numMatches = table_->listJoinResults(
      iterator_,
      /*includeMisses=*/false,
      std::span(indexBuffer_.data(), maxRows),
      std::span(rowBuffer_.data(), maxRows),
      /*maxBytes=*/1 << 20);
  if (numMatches == 0) {
    // This probe batch is exhausted; the next call takes the next input.
    probe_ = nullptr;
    return nullptr;
  }
  auto output = makeOutput(probe_, numMatches);
  if (iterator_.atEnd()) {
    probe_ = nullptr;
  }
  return output;
}

void StateHashJoin::close() {
  Operator::close();
  // 'entry_' is a hash table built in the state's pool, and 'input_' and
  // 'probe_' can hold state vectors when this operator reads behind a
  // StateSource.  The operator is destroyed only with its driver, which can
  // be well after it closes.
  input_ = nullptr;
  probe_ = nullptr;
  lookup_.reset();
  table_ = nullptr;
  entry_.reset();
}

RowVectorPtr StateHashJoin::makeOutput(
    const RowVectorPtr& probe,
    vector_size_t numOutput) {
  auto indices = AlignedBuffer::allocate<vector_size_t>(numOutput, pool());
  std::memcpy(
      indices->asMutable<vector_size_t>(),
      indexBuffer_.data(),
      numOutput * sizeof(vector_size_t));

  std::vector<VectorPtr> children(outputType_->size());
  for (const auto& projection : identityProjections_) {
    children[projection.outputChannel] = BaseVector::wrapInDictionary(
        /*nulls=*/nullptr,
        indices,
        numOutput,
        probe->childAt(projection.inputChannel));
  }
  for (const auto& projection : resultProjections_) {
    auto& result = children[projection.outputChannel];
    result = BaseVector::create(
        outputType_->childAt(projection.outputChannel), numOutput, pool());
    table_->extractColumn(
        RowSpan(rowBuffer_.data(), numOutput), projection.inputChannel, result);
  }
  return std::make_shared<RowVector>(
      pool(), outputType_, /*nulls=*/nullptr, numOutput, std::move(children));
}

} // namespace facebook::velox::exec
