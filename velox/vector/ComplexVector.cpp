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

#include <bit>
#include <optional>
#include <sstream>

#include "velox/common/base/CheckedArithmetic.h"
#include "velox/common/base/Exceptions.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/FlatMapVector.h"
#include "velox/vector/LazyVector.h"
#include "velox/vector/MapConcat.h"
#include "velox/vector/SimpleVector.h"

namespace facebook::velox {

// static
std::shared_ptr<RowVector> RowVector::createEmpty(
    std::shared_ptr<const Type> type,
    velox::memory::MemoryPool* pool) {
  VELOX_CHECK_NOT_NULL(type, "Vector creation requires a non-null type.");
  VELOX_CHECK(type->isRow());
  return BaseVector::create<RowVector>(type, 0, pool);
}

bool RowVector::containsNullAt(vector_size_t idx) const {
  if (BaseVector::isNullAt(idx)) {
    return true;
  }

  for (const auto& child : children_) {
    if (child != nullptr && child->containsNullAt(idx)) {
      return true;
    }
  }

  return false;
}

std::optional<int32_t> RowVector::compare(
    const BaseVector* other,
    vector_size_t index,
    vector_size_t otherIndex,
    CompareFlags flags) const {
  auto otherRow = other->wrappedVector()->as<RowVector>();
  VELOX_CHECK(
      otherRow->encoding() == VectorEncoding::Simple::ROW,
      "Compare of ROW and non-ROW {} and {}",
      BaseVector::toString(),
      otherRow->BaseVector::toString());

  bool isNull = isNullAt(index);
  bool otherNull = other->isNullAt(otherIndex);

  if (isNull || otherNull) {
    return BaseVector::compareNulls(isNull, otherNull, flags);
  }

  if (flags.equalsOnly && children_.size() != otherRow->children_.size()) {
    return 1;
  }

  auto compareSize = std::min(children_.size(), otherRow->children_.size());
  bool resultIsindeterminate = false;
  for (int32_t i = 0; i < compareSize; ++i) {
    BaseVector* child = children_[i].get();
    BaseVector* otherChild = otherRow->childAt(i).get();
    if (!child && !otherChild) {
      continue;
    }
    if (!child || !otherChild) {
      return child ? 1 : -1; // Absent child counts as less.
    }

    VELOX_CHECK_EQ(
        child->typeKind(),
        otherChild->typeKind(),
        "Compare of different child types: {} and {}",
        BaseVector::toString(),
        other->BaseVector::toString());

    auto wrappedOtherIndex = other->wrappedIndex(otherIndex);
    auto result = child->compare(
        otherChild->loadedVector(), index, wrappedOtherIndex, flags);
    if (result == kIndeterminate) {
      VELOX_DCHECK(
          flags.equalsOnly,
          "Compare should have thrown when null is encountered in child.");
      resultIsindeterminate = true;
    } else if (result.value() != 0) {
      // If values are not equal no need to continue looping.
      return result;
    }
  }

  if (resultIsindeterminate) {
    return kIndeterminate;
  }
  return children_.size() - otherRow->children_.size();
}

void RowVector::appendToChildren(
    const RowVector* source,
    vector_size_t sourceIndex,
    vector_size_t count,
    vector_size_t index) {
  for (int32_t i = 0; i < children_.size(); ++i) {
    auto& child = children_[i];
    child->copy(source->childAt(i)->loadedVector(), index, sourceIndex, count);
  }
}

void RowVector::copy(
    const BaseVector* source,
    const SelectivityVector& rows,
    const vector_size_t* toSourceRow) {
  if (source->typeKind() == TypeKind::UNKNOWN) {
    rows.applyToSelected([&](auto row) { setNull(row, true); });
    return;
  }

  // Copy non-null values.
  SelectivityVector nonNullRows = rows;
  if (!toSourceRow) {
    VELOX_CHECK_GE(source->size(), rows.end());
  }

  DecodedVector decodedSource(*source);
  if (decodedSource.isIdentityMapping()) {
    if (source->mayHaveNulls()) {
      auto* rawNulls = source->loadedVector()->rawNulls();
      rows.applyToSelected([&](auto row) {
        auto idx = toSourceRow ? toSourceRow[row] : row;
        VELOX_DCHECK_GT(source->size(), idx);
        if (bits::isBitNull(rawNulls, idx)) {
          nonNullRows.setValid(row, false);
        }
      });
      nonNullRows.updateBounds();
    }

    auto rowSource = source->loadedVector()->as<RowVector>();
    for (auto i = 0; i < childrenSize_; ++i) {
      if (rowSource->childAt(i)) {
        BaseVector::ensureWritable(
            rows, type()->asRow().childAt(i), pool(), children_[i]);
        children_[i]->copy(
            rowSource->childAt(i)->loadedVector(), nonNullRows, toSourceRow);
      } else {
        children_[i].reset();
      }
    }
  } else {
    auto nulls = decodedSource.nulls(nullptr);

    if (nulls) {
      rows.applyToSelected([&](auto row) {
        auto idx = toSourceRow ? toSourceRow[row] : row;
        VELOX_DCHECK_GT(source->size(), idx);
        if (bits::isBitNull(nulls, idx)) {
          nonNullRows.setValid(row, false);
        }
      });
      nonNullRows.updateBounds();
    }

    // Copy baseSource[indices[toSource[row]]] into row.
    auto indices = decodedSource.indices();
    BufferPtr mappedIndices;
    vector_size_t* rawMappedIndices = nullptr;
    if (toSourceRow) {
      mappedIndices = AlignedBuffer::allocate<vector_size_t>(rows.end(), pool_);
      rawMappedIndices = mappedIndices->asMutable<vector_size_t>();
      nonNullRows.applyToSelected(
          [&](auto row) { rawMappedIndices[row] = indices[toSourceRow[row]]; });
    }

    auto baseSource = decodedSource.base()->as<RowVector>();
    for (auto i = 0; i < childrenSize_; ++i) {
      if (baseSource->childAt(i)) {
        BaseVector::ensureWritable(
            rows, type()->asRow().childAt(i), pool(), children_[i]);
        children_[i]->copy(
            baseSource->childAt(i)->loadedVector(),
            nonNullRows,
            rawMappedIndices ? rawMappedIndices : indices);
      } else {
        children_[i].reset();
      }
    }
  }

  if (nulls_) {
    nonNullRows.clearNulls(nulls_);
  }

  // Copy nulls.
  if (source->mayHaveNulls()) {
    SelectivityVector nullRows = rows;
    nullRows.deselect(nonNullRows);
    if (nullRows.hasSelections()) {
      ensureNulls();
      nullRows.setNulls(nulls_);
    }
  }
}

void RowVector::setType(const TypePtr& type) {
  BaseVector::setType(type);
  for (auto i = 0; i < childrenSize_; i++) {
    auto& child = children_[i];
    if (child) {
      child->setType(type_->asRow().childAt(i));
    }
  }
}

namespace detail {

bool isAllNullVector(const BaseVector& vector) {
  if (vector.typeKind() == TypeKind::UNKNOWN) {
    return true;
  }

  if (vector.isConstantEncoding()) {
    return vector.isNullAt(0);
  }

  auto leafVector = vector.wrappedVector();
  if (leafVector->isConstantEncoding()) {
    // A null constant does not have a value vector, so wrappedVector
    // returns the constant.
    VELOX_CHECK(leafVector->isNullAt(0));
    return true;
  }
  return false;
}

} // namespace detail

void RowVector::copyChildRanges(
    const std::vector<VectorPtr>& sourceChildren,
    const folly::Range<const CopyRange*>& sourceRanges,
    const folly::Range<const CopyRange*>& targetRanges) {
  vector_size_t maxTargetIndex{0};
  applyToEachRange(
      targetRanges, [&](auto targetIndex, auto /*sourceIndex*/, auto count) {
        maxTargetIndex = std::max(maxTargetIndex, targetIndex + count);
      });

  std::optional<SelectivityVector> rows;
  for (auto i = 0; i < childrenSize_; ++i) {
    const auto& sourceChild = sourceChildren[i];
    auto& child = children_[i];
    if (sourceChild == nullptr) {
      // Readers such as the selective struct reader make rows with null
      // children. A source without the child leaves the target without it
      // too, as copy() of selected rows does.
      child.reset();
      continue;
    }

    if (child != nullptr && child->size() >= maxTargetIndex &&
        BaseVector::isVectorWritable(child)) {
      // A child that is already writable needs no rows sized by the target.
      child->resetDataDependentFlags(nullptr);
    } else {
      // ensureWritable() copies the rows of a shared or encoded child that
      // are not in 'rows' into its new flat child, and skips the rows in
      // 'rows', which the copy below overwrites. A size alone would copy
      // the rows about to be overwritten too.
      if (!rows.has_value()) {
        rows.emplace(maxTargetIndex, false);
        applyToEachRange(
            targetRanges,
            [&](auto targetIndex, auto /*sourceIndex*/, auto count) {
              rows->setValidRange(targetIndex, targetIndex + count, true);
            });
        rows->updateBounds();
      }
      BaseVector::ensureWritable(
          *rows, type()->asRow().childAt(i), pool(), child);
    }

    child->copyRanges(sourceChild->loadedVector(), sourceRanges);
  }
}

void RowVector::copyRanges(
    const BaseVector* source,
    const folly::Range<const CopyRange*>& ranges) {
  if (ranges.empty()) {
    return;
  }

  if (detail::isAllNullVector(*source)) {
    BaseVector::setNulls(mutableRawNulls(), ranges, true);
    return;
  }

  const auto* loadedSource = source->loadedVector();
  if (loadedSource->encoding() == VectorEncoding::Simple::ROW) {
    const auto& sourceChildren =
        loadedSource->asUnchecked<RowVector>()->children();
    const auto* sourceNulls = loadedSource->rawNulls();
    if (sourceNulls == nullptr) {
      if (rawNulls_ != nullptr) {
        setNulls(mutableRawNulls(), ranges, false);
      }
      copyChildRanges(
          sourceChildren, /*sourceRanges=*/ranges, /*targetRanges=*/ranges);
      return;
    }

    // Children may be shorter than their parent at null rows, so copy only
    // the runs of rows that are not null.
    copyNulls(mutableRawNulls(), sourceNulls, ranges);
    std::vector<CopyRange> nonNullRanges;
    applyToEachRange(
        ranges, [&](auto targetIndex, auto sourceIndex, auto count) {
          const auto addRun = [&](vector_size_t row, vector_size_t length) {
            const vector_size_t target = targetIndex + row - sourceIndex;
            if (!nonNullRanges.empty() &&
                nonNullRanges.back().sourceIndex + nonNullRanges.back().count ==
                    row &&
                nonNullRanges.back().targetIndex + nonNullRanges.back().count ==
                    target) {
              nonNullRanges.back().count += length;
            } else {
              nonNullRanges.push_back(
                  {.sourceIndex = row, .targetIndex = target, .count = length});
            }
          };
          // Adds the runs of set bits in 'word', whose first bit is row
          // 'firstRow'.
          const auto addRuns = [&](uint64_t word, vector_size_t firstRow) {
            while (word != 0) {
              // The lowest run of set bits begins at bit 'start' and is
              // 'length' bits long. Clearing every bit below its end removes
              // it, so the next iteration finds the next run.
              const auto start = std::countr_zero(word);
              const auto length = std::countr_one(word >> start);
              addRun(firstRow + start, length);
              word &= ~bits::lowMask(start + length);
            }
          };
          bits::forEachWord(
              sourceIndex,
              sourceIndex + count,
              [&](int32_t index, uint64_t mask) {
                addRuns(sourceNulls[index] & mask, index * 64);
              },
              [&](int32_t index) { addRuns(sourceNulls[index], index * 64); });
        });
    copyChildRanges(
        sourceChildren,
        /*sourceRanges=*/nonNullRanges,
        /*targetRanges=*/ranges);
    return;
  }

  if (loadedSource->encoding() == VectorEncoding::Simple::DICTIONARY &&
      ranges.size() == 1 && ranges[0].sourceIndex == ranges[0].targetIndex &&
      ranges[0].count >= ranges[0].targetIndex) {
    // The range covers at least half of the rows up to its end, so a row set
    // that long costs no more than the copy, and the children copy through
    // the indices of 'source' without a dictionary over each of them.
    const auto& range = ranges[0];
    SelectivityVector rows(range.targetIndex + range.count);
    rows.setValidRange(0, range.targetIndex, false);
    rows.updateBounds();
    copy(loadedSource, rows, nullptr);
    return;
  }

  DecodedVector decoded(*loadedSource);
  if (decoded.mayHaveNulls()) {
    auto* rawNulls = mutableRawNulls();
    applyToEachRow(ranges, [&](auto targetIndex, auto sourceIndex) {
      bits::setNull(rawNulls, targetIndex, decoded.isNullAt(sourceIndex));
    });
  } else if (rawNulls_ != nullptr) {
    setNulls(mutableRawNulls(), ranges, false);
  }

  // Wraps each child of the base in the encoding of 'source', so that each
  // child copies 'ranges' in one pass, skipping the rows where 'source' is
  // null.
  const auto* base = decoded.base()->asUnchecked<RowVector>();
  const auto size = loadedSource->size();
  std::vector<VectorPtr> sourceChildren(childrenSize_);
  if (decoded.isConstantMapping()) {
    const auto index = decoded.index(0);
    for (auto i = 0; i < childrenSize_; ++i) {
      if (const auto& baseChild = base->childAt(i)) {
        sourceChildren[i] = BaseVector::wrapInConstant(
            size, index, BaseVector::loadedVectorShared(baseChild));
      }
    }
    copyChildRanges(
        sourceChildren, /*sourceRanges=*/ranges, /*targetRanges=*/ranges);
    return;
  }

  if (loadedSource->encoding() == VectorEncoding::Simple::DICTIONARY &&
      loadedSource->valueVector().get() == base && !base->mayHaveNulls()) {
    for (auto i = 0; i < childrenSize_; ++i) {
      if (const auto& baseChild = base->childAt(i)) {
        sourceChildren[i] = BaseVector::wrapInDictionary(
            loadedSource->nulls(),
            loadedSource->wrapInfo(),
            size,
            BaseVector::loadedVectorShared(baseChild));
      }
    }
    copyChildRanges(
        sourceChildren, /*sourceRanges=*/ranges, /*targetRanges=*/ranges);
    return;
  }

  // Other encodings would need indices and nulls sized by 'source', so the
  // children copy the base rows of the non-null rows of 'ranges' instead.
  std::vector<CopyRange> baseRanges;
  baseRanges.reserve(ranges.size());
  applyToEachRow(ranges, [&](auto targetIndex, auto sourceIndex) {
    if (decoded.isNullAt(sourceIndex)) {
      return;
    }
    const auto baseIndex = decoded.index(sourceIndex);
    if (!baseRanges.empty()) {
      auto& last = baseRanges.back();
      if (last.sourceIndex + last.count == baseIndex &&
          last.targetIndex + last.count == targetIndex) {
        ++last.count;
        return;
      }
    }
    baseRanges.push_back(
        {.sourceIndex = baseIndex, .targetIndex = targetIndex, .count = 1});
  });
  for (auto i = 0; i < childrenSize_; ++i) {
    if (const auto& baseChild = base->childAt(i)) {
      sourceChildren[i] = BaseVector::loadedVectorShared(baseChild);
    }
  }
  copyChildRanges(
      sourceChildren, /*sourceRanges=*/baseRanges, /*targetRanges=*/ranges);
}

uint64_t RowVector::hashValueAt(vector_size_t index) const {
  uint64_t hash = BaseVector::kNullHash;

  if (isNullAt(index)) {
    return hash;
  }

  bool isFirst = true;
  for (auto i = 0; i < childrenSize(); ++i) {
    auto& child = children_[i];
    if (child) {
      auto childHash = child->hashValueAt(index);
      hash = isFirst ? childHash : bits::hashMix(hash, childHash);
      isFirst = false;
    }
  }
  return hash;
}

std::unique_ptr<SimpleVector<uint64_t>> RowVector::hashAll() const {
  VELOX_NYI();
}

std::string RowVector::toString(vector_size_t index) const {
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"
  return deprecatedToString(index, 5 /* limit */);
#pragma GCC diagnostic pop
}

std::string RowVector::deprecatedToString(
    vector_size_t index,
    vector_size_t limit) const {
  VELOX_CHECK_LT(index, length_, "Vector index should be less than length.");
  if (isNullAt(index)) {
    return std::string(BaseVector::kNullValueString);
  }

  return stringifyTruncatedElementList(
      children_.size(),
      [&](auto& out, auto i) {
        out << (children_[i] ? children_[i]->toString(index) : "<not set>");
      },
      limit);
}

void RowVector::ensureWritable(const SelectivityVector& rows) {
  for (int i = 0; i < childrenSize_; i++) {
    if (children_[i]) {
      BaseVector::ensureWritable(
          rows, children_[i]->type(), BaseVector::pool_, children_[i]);
    }
  }
  BaseVector::ensureWritable(rows);
}

bool RowVector::isWritable() const {
  for (int i = 0; i < childrenSize_; i++) {
    if (children_[i]) {
      if (!BaseVector::isVectorWritable(children_[i])) {
        return false;
      }
    }
  }

  return isNullsWritable();
}

void RowVector::transferOrCopyTo(velox::memory::MemoryPool* pool) {
  BaseVector::transferOrCopyTo(pool);
  for (auto& child : children_) {
    child->transferOrCopyTo(pool);
  }
  if (rawVectorForBatchReader_) {
    rawVectorForBatchReader_->transferOrCopyTo(pool);
  }
}

uint64_t RowVector::estimateFlatSize() const {
  uint64_t total = BaseVector::retainedSizeImpl();
  for (const auto& child : children_) {
    if (child) {
      total += child->estimateFlatSize();
    }
  }

  return total;
}

void RowVector::prepareForReuse() {
  BaseVector::prepareForReuse();
  for (auto& child : children_) {
    if (child) {
      BaseVector::prepareForReuse(child, 0);
    }
  }
  invalidateContainsLazyNotLoaded();
}

VectorPtr RowVector::slice(vector_size_t offset, vector_size_t length) const {
  std::vector<VectorPtr> children(children_.size());
  for (int i = 0; i < children_.size(); ++i) {
    if (children_[i]) {
      // A child can be shorter than this vector when the trailing rows are
      // null. Slicing it past its end would read past its size.
      const auto childSize = children_[i]->size();
      const auto childOffset = std::min(offset, childSize);
      children[i] = children_[i]->slice(
          childOffset, std::min(length, childSize - childOffset));
    }
  }
  return std::make_shared<RowVector>(
      pool_, type_, sliceNulls(offset, length), length, std::move(children));
}

BaseVector* RowVector::loadedVector() {
  if (childrenLoaded_) {
    return this;
  }
  bool hasLazy = false;
  for (auto i = 0; i < childrenSize_; ++i) {
    if (!children_[i]) {
      continue;
    }
    auto& newChild = BaseVector::loadedVectorShared(children_[i]);
    if (children_[i].get() != newChild.get()) {
      children_[i] = newChild;
    }
    if (isLazyNotLoaded(*children_[i])) {
      hasLazy = true;
    }
  }
  containsLazyNotLoaded_ = hasLazy ? 1 : 0;
  childrenLoaded_ = true;
  return this;
}

void RowVector::invalidateContainsLazyNotLoaded() const {
  childrenLoaded_ = false;
  containsLazyNotLoaded_ = -1;
}

void RowVector::computeContainsLazyNotLoaded() const {
  int8_t result = 0;
  for (const auto& child : children_) {
    if (child && isLazyNotLoaded(*child)) {
      result = 1;
      break;
    }
  }
  containsLazyNotLoaded_ = result;
}

bool RowVector::containsLazyNotLoaded() const {
  if (containsLazyNotLoaded_ < 0) {
    computeContainsLazyNotLoaded();
  }
  return containsLazyNotLoaded_ == 1;
}

void ArrayVectorBase::copyRangesImpl(
    const BaseVector* source,
    const folly::Range<const BaseVector::CopyRange*>& ranges,
    VectorPtr* targetValues,
    VectorPtr* targetKeys) {
  if (detail::isAllNullVector(*source)) {
    BaseVector::setNulls(mutableRawNulls(), ranges, true);
    return;
  }

  const BaseVector* sourceValues;
  const BaseVector* sourceKeys = nullptr;

  auto leafSource = source->wrappedVector();
  VELOX_CHECK_EQ(leafSource->encoding(), encoding());

  if (typeKind_ == TypeKind::ARRAY) {
    sourceValues = leafSource->as<ArrayVector>()->elements().get();
  } else {
    sourceValues = leafSource->as<MapVector>()->mapValues().get();
    sourceKeys = leafSource->as<MapVector>()->mapKeys().get();
  }

  if (targetKeys) {
    BaseVector::ensureWritable(
        SelectivityVector::empty(),
        targetKeys->get()->type(),
        pool(),
        *targetKeys);
  } else {
    BaseVector::ensureWritable(
        SelectivityVector::empty(),
        targetValues->get()->type(),
        pool(),
        *targetValues);
  }

  auto sourceArray = leafSource->asUnchecked<ArrayVectorBase>();
  auto setNotNulls = mayHaveNulls() || source->mayHaveNulls();
  auto* mutableOffsets =
      this->mutableOffsets(length_)->asMutable<vector_size_t>();
  auto* mutableSizes = this->mutableSizes(length_)->asMutable<vector_size_t>();
  vector_size_t childSize = targetValues->get()->size();
  if (ranges.size() == 1 && ranges.back().count == 1) {
    auto& range = ranges.back();
    if (range.count == 0) {
      return;
    }
    VELOX_DCHECK(BaseVector::length_ >= range.targetIndex + range.count);
    // Fast path if we're just copying a single array. A flat source needs no
    // virtual call.
    const auto isFlat = source == leafSource;
    const auto* sourceNulls = source->rawNulls();
    const auto isNull = isFlat ? sourceNulls != nullptr &&
            bits::isBitNull(sourceNulls, range.sourceIndex)
                               : source->isNullAt(range.sourceIndex);
    if (isNull) {
      setNull(range.targetIndex, true);
    } else {
      if (setNotNulls) {
        setNull(range.targetIndex, false);
      }

      const vector_size_t wrappedIndex =
          isFlat ? range.sourceIndex : source->wrappedIndex(range.sourceIndex);
      vector_size_t copySize = sourceArray->sizeAt(wrappedIndex);

      mutableOffsets[range.targetIndex] = childSize;
      mutableSizes[range.targetIndex] = copySize;

      if (copySize > 0) {
        auto copyOffset = sourceArray->offsetAt(wrappedIndex);
        targetValues->get()->resize(childSize + copySize);
        targetValues->get()->copy(
            sourceValues, childSize, copyOffset, copySize);
        if (targetKeys) {
          targetKeys->get()->resize(childSize + copySize);
          targetKeys->get()->copy(sourceKeys, childSize, copyOffset, copySize);
        }
      }
    }
  } else {
    std::vector<CopyRange> outRanges;
    vector_size_t totalCount = 0;
    applyToEachRange(
        ranges, [&](auto targetIndex, auto sourceIndex, auto count) {
          if (count > 0) {
            VELOX_DCHECK_GE(BaseVector::length_, targetIndex + count);
            totalCount += count;
          }
        });
    outRanges.reserve(totalCount);
    // Current run of consecutive source rows, appended to 'outRanges' only when
    // the run breaks.  Deliberately a local, not 'outRanges.back()', so it
    // stays register-resident in the hot loop; do not simplify back to
    // '.back()'.
    CopyRange run{};
    // Copies the offsets and sizes of the rows of 'source'. 'isNullAt(row)'
    // and 'toWrappedIndex(row)' read a row of 'source'.
    const auto copyRows = [&](auto isNullAt, auto toWrappedIndex) {
      applyToEachRow(ranges, [&](auto targetIndex, auto sourceIndex) {
        if (isNullAt(sourceIndex)) {
          setNull(targetIndex, true);
          return;
        }
        if (setNotNulls) {
          setNull(targetIndex, false);
        }
        const auto wrappedIndex = toWrappedIndex(sourceIndex);
        const auto copySize = sourceArray->sizeAt(wrappedIndex);

        if (copySize > 0) {
          const auto copyOffset = sourceArray->offsetAt(wrappedIndex);

          // If we're copying two adjacent ranges, merge them.  This only
          // works if they're consecutive.
          if (run.count != 0 && run.sourceIndex + run.count == copyOffset) {
            run.count += copySize;
          } else {
            if (run.count != 0) {
              outRanges.push_back(run);
            }
            run = {copyOffset, childSize, copySize};
          }
        }

        mutableOffsets[targetIndex] = childSize;
        mutableSizes[targetIndex] = copySize;
        childSize = checkedPlus<vector_size_t>(childSize, copySize);
      });
    };
    if (source == leafSource) {
      // A flat source needs no virtual call per row.
      const auto* sourceNulls = source->rawNulls();
      const auto toFlatIndex = [](auto row) { return row; };
      if (sourceNulls == nullptr) {
        copyRows([](auto /*row*/) { return false; }, toFlatIndex);
      } else {
        copyRows(
            [sourceNulls](auto row) {
              return bits::isBitNull(sourceNulls, row);
            },
            toFlatIndex);
      }
    } else {
      copyRows(
          [source](auto row) { return source->isNullAt(row); },
          [source](auto row) { return source->wrappedIndex(row); });
    }

    if (run.count != 0) {
      outRanges.push_back(run);
    }

    targetValues->get()->resize(childSize);
    targetValues->get()->copyRanges(sourceValues, outRanges);
    if (targetKeys) {
      targetKeys->get()->resize(childSize);
      targetKeys->get()->copyRanges(sourceKeys, outRanges);
    }
  }
}

void RowVector::validate(const VectorValidateOptions& options) const {
  BaseVector::validate(options);
  vector_size_t lastNonNullIndex{size()};

  if (nulls_) {
    lastNonNullIndex = bits::findLastBit(nulls_->as<uint64_t>(), 0, size());
  }

  for (auto& child : children_) {
    // TODO: Currently we arent checking for null children on ROWs
    // since there are cases in SelectiveStructReader/DWIO/Koski where
    // ROW Vectors with null children are created.
    if (child != nullptr) {
      child->validate(options);
      if (child->size() < size()) {
        VELOX_CHECK_NOT_NULL(
            nulls_,
            "Child vector has size {} less than parent and parent has no nulls {}.",
            child->size(),
            size());

        VELOX_CHECK_GT(
            child->size(),
            lastNonNullIndex,
            "Child vector has size less than last non null row.");
      }
    }
  }
}

void RowVector::unsafeResize(vector_size_t newSize, bool setNotNull) {
  BaseVector::resize(newSize, setNotNull);
}

void RowVector::resize(vector_size_t newSize, bool setNotNull) {
  BaseVector::resize(newSize, setNotNull);

  // Resize all the children.
  for (auto& child : children_) {
    if (child != nullptr) {
      VELOX_CHECK(!child->isLazy(), "Resize on a lazy vector is not allowed");
      const auto oldChildSize = child->size();
      // If we are just reducing the size of the vector, its safe
      // to skip uniqueness check since effectively we are just changing
      // the length.
      if (newSize > oldChildSize) {
        VELOX_CHECK_EQ(child.use_count(), 1, "Resizing shared child vector");
        child->resize(newSize, setNotNull);
      }
    }
  }
}

namespace {

// Represent a layer of wrapping (DICTIONARY or CONSTANT) in the vector tree,
// from the point of a certain vector to the root vector (possibly cross many
// RowVectors in between).
struct EncodingWrapper {
  // The encoded vector of the current layer.
  const VectorPtr& encoded;

  // Combined nulls and indices from this encoded node to the root.
  BufferPtr nulls;
  BufferPtr indices;
};

template <typename F>
void forEachCombinedIndex(
    const std::vector<EncodingWrapper>& wrappers,
    vector_size_t size,
    F&& f) {
  std::vector<const vector_size_t*> sourceIndices(wrappers.size());
  std::vector<std::vector<vector_size_t>> constantIndices;
  for (int i = 0; i < wrappers.size(); ++i) {
    auto& encoded = wrappers[i].encoded;
    auto& wrapInfo = encoded->wrapInfo();
    VELOX_CHECK_NOT_NULL(wrapInfo);
    if (encoded->encoding() == VectorEncoding::Simple::DICTIONARY) {
      sourceIndices[i] = wrapInfo->as<vector_size_t>();
    } else {
      VELOX_CHECK_EQ(encoded->encoding(), VectorEncoding::Simple::CONSTANT);
      if (!encoded->mayHaveNulls()) {
        auto& indices = constantIndices.emplace_back(encoded->size());
        std::fill(
            indices.begin(), indices.end(), *wrapInfo->as<vector_size_t>());
        sourceIndices[i] = indices.data();
      }
    }
  }
  for (vector_size_t j = 0; j < size; ++j) {
    auto index = j;
    bool isNull = false;
    for (int i = 0; i < wrappers.size(); ++i) {
      if (wrappers[i].encoded->isNullAt(index)) {
        isNull = true;
        break;
      }
      index = sourceIndices[i][index];
    }
    f(j, index, isNull);
  }
}

void combineWrappers(
    std::vector<EncodingWrapper>& wrappers,
    vector_size_t size,
    memory::MemoryPool* pool) {
  uint64_t* rawNulls = nullptr;
  for (int i = 0; i < wrappers.size(); ++i) {
    if (!rawNulls && wrappers[i].encoded->mayHaveNulls()) {
      wrappers.back().nulls = allocateNulls(size, pool);
      rawNulls = wrappers.back().nulls->asMutable<uint64_t>();
      break;
    }
  }
  wrappers.back().indices = allocateIndices(size, pool);
  auto* rawIndices = wrappers.back().indices->asMutable<vector_size_t>();
  forEachCombinedIndex(
      wrappers,
      size,
      [&](vector_size_t outer, vector_size_t inner, bool isNull) {
        if (isNull) {
          bits::setNull(rawNulls, outer);
        } else {
          rawIndices[outer] = inner;
        }
      });
}

BufferPtr combineNulls(
    const std::vector<EncodingWrapper>& wrappers,
    vector_size_t size,
    const uint64_t* valueNulls,
    memory::MemoryPool* pool) {
  if (wrappers.size() == 1 && !valueNulls &&
      wrappers[0].encoded->encoding() == VectorEncoding::Simple::DICTIONARY) {
    return wrappers[0].encoded->nulls();
  }
  auto nulls = allocateNulls(size, pool);
  auto* rawNulls = nulls->asMutable<uint64_t>();
  forEachCombinedIndex(
      wrappers,
      size,
      [&](vector_size_t outer, vector_size_t inner, bool isNull) {
        if (isNull || (valueNulls && bits::isBitNull(valueNulls, inner))) {
          bits::setNull(rawNulls, outer);
        }
      });
  return nulls;
}

VectorPtr wrapInDictionary(
    std::vector<EncodingWrapper>& wrappers,
    vector_size_t size,
    const VectorPtr& values,
    memory::MemoryPool* pool) {
  if (wrappers.empty()) {
    VELOX_CHECK_LE(size, values->size());
    return values;
  }
  VELOX_CHECK_LE(size, wrappers.front().encoded->size());
  if (wrappers.size() == 1) {
    if (wrappers.front().encoded->valueVector() == values) {
      return wrappers.front().encoded;
    }
    if (wrappers.front().encoded->encoding() ==
        VectorEncoding::Simple::DICTIONARY) {
      return BaseVector::wrapInDictionary(
          wrappers.front().encoded->nulls(),
          wrappers.front().encoded->wrapInfo(),
          size,
          values);
    }
  }
  if (!wrappers.back().indices) {
    VELOX_CHECK_NULL(wrappers.back().nulls);
    combineWrappers(wrappers, size, pool);
  }
  return BaseVector::wrapInDictionary(
      wrappers.back().nulls, wrappers.back().indices, size, values);
}

VectorPtr pushDictionaryToRowVectorLeavesImpl(
    std::vector<EncodingWrapper>& wrappers,
    vector_size_t size,
    const VectorPtr& values,
    memory::MemoryPool* pool) {
  switch (values->encoding()) {
    case VectorEncoding::Simple::LAZY: {
      auto* lazy = values->asUnchecked<LazyVector>();
      VELOX_CHECK(lazy->isLoaded());
      return pushDictionaryToRowVectorLeavesImpl(
          wrappers, size, lazy->loadedVectorShared(), pool);
    }
    case VectorEncoding::Simple::ROW: {
      VELOX_CHECK_EQ(values->typeKind(), TypeKind::ROW);
      // Re-index the struct's own nulls through the wrappers to align with the
      // wrapped children. Needed whenever the struct has nulls (not only when a
      // wrapper does), else a null-free dictionary leaves them misaligned.
      auto nulls = values->nulls();
      bool anyWrapperNulls = false;
      for (const auto& wrapper : wrappers) {
        if (wrapper.encoded->nulls()) {
          anyWrapperNulls = true;
          break;
        }
      }
      if (!wrappers.empty() &&
          (values->rawNulls() != nullptr || anyWrapperNulls)) {
        nulls = combineNulls(wrappers, size, values->rawNulls(), pool);
      }
      auto children = values->asUnchecked<RowVector>()->children();
      for (auto& child : children) {
        if (child) {
          child =
              pushDictionaryToRowVectorLeavesImpl(wrappers, size, child, pool);
        }
      }
      return std::make_shared<RowVector>(
          pool, values->type(), std::move(nulls), size, std::move(children));
    }
    case VectorEncoding::Simple::CONSTANT:
    case VectorEncoding::Simple::DICTIONARY: {
      if (!values->valueVector()) {
        // This is constant primitive and there is no need to descend into it.
        // Just wrap this vector with all the known wrappers.
        VELOX_CHECK_EQ(values->encoding(), VectorEncoding::Simple::CONSTANT);
        return wrapInDictionary(wrappers, size, values, pool);
      }
      EncodingWrapper wrapper{values, nullptr, nullptr};
      wrappers.push_back(wrapper);
      auto result = pushDictionaryToRowVectorLeavesImpl(
          wrappers, size, values->valueVector(), pool);
      wrappers.pop_back();
      return result;
    }
    default:
      return wrapInDictionary(wrappers, size, values, pool);
  }
}

} // namespace

VectorPtr RowVector::pushDictionaryToRowVectorLeaves(const VectorPtr& input) {
  std::vector<EncodingWrapper> wrappers;
  return pushDictionaryToRowVectorLeavesImpl(
      wrappers, input->size(), input, input->pool());
}

namespace {

// Returns the next non-null non-empty array/map on or after `index'.
template <bool kHasNulls>
vector_size_t nextNonEmpty(
    vector_size_t i,
    vector_size_t size,
    const uint64_t* nulls,
    const vector_size_t* sizes) {
  while (i < size &&
         ((kHasNulls && bits::isBitNull(nulls, i)) || sizes[i] <= 0)) {
    ++i;
  }
  return i;
}

template <bool kHasNulls>
bool maybeHaveOverlappingRanges(
    vector_size_t size,
    const uint64_t* nulls,
    const vector_size_t* offsets,
    const vector_size_t* sizes) {
  vector_size_t curr = 0;
  curr = nextNonEmpty<kHasNulls>(curr, size, nulls, sizes);
  if (curr >= size) {
    return false;
  }
  for (;;) {
    auto next = nextNonEmpty<kHasNulls>(curr + 1, size, nulls, sizes);
    if (next >= size) {
      return false;
    }
    // This also implicitly ensures offsets[curr] <= offsets[next].
    if (offsets[curr] + sizes[curr] > offsets[next]) {
      return true;
    }
    curr = next;
  }
}

} // namespace

// static
bool ArrayVectorBase::hasOverlappingRanges(
    vector_size_t size,
    const uint64_t* nulls,
    const vector_size_t* offsets,
    const vector_size_t* sizes,
    std::vector<vector_size_t>& indices) {
  if (!(nulls
            ? maybeHaveOverlappingRanges<true>(size, nulls, offsets, sizes)
            : maybeHaveOverlappingRanges<false>(size, nulls, offsets, sizes))) {
    return false;
  }
  indices.clear();
  indices.reserve(size);
  for (vector_size_t i = 0; i < size; ++i) {
    const bool isNull = nulls && bits::isBitNull(nulls, i);
    if (!isNull && sizes[i] > 0) {
      indices.push_back(i);
    }
  }
  std::sort(indices.begin(), indices.end(), [&](auto i, auto j) {
    return offsets[i] < offsets[j];
  });
  for (vector_size_t i = 1; i < indices.size(); ++i) {
    auto j = indices[i - 1];
    auto k = indices[i];
    if (offsets[j] + sizes[j] > offsets[k]) {
      return true;
    }
  }
  return false;
}

void ArrayVectorBase::transferOrCopyTo(velox::memory::MemoryPool* pool) {
  BaseVector::transferOrCopyTo(pool);
  if (!offsets_->transferTo(pool)) {
    offsets_ = AlignedBuffer::copy<vector_size_t>(offsets_, pool);
    rawOffsets_ = offsets_->as<vector_size_t>();
  }
  if (!sizes_->transferTo(pool)) {
    sizes_ = AlignedBuffer::copy<vector_size_t>(sizes_, pool);
    rawSizes_ = sizes_->as<vector_size_t>();
  }
}

void ArrayVectorBase::ensureNullRowsEmpty() {
  if (!rawNulls_) {
    return;
  }
  auto* offsets = offsets_->asMutable<vector_size_t>();
  auto* sizes = sizes_->asMutable<vector_size_t>();
  bits::forEachUnsetBit(
      rawNulls_, 0, size(), [&](auto i) { offsets[i] = sizes[i] = 0; });
}

void ArrayVectorBase::validateArrayVectorBase(
    const VectorValidateOptions& options,
    vector_size_t minChildVectorSize) const {
  BaseVector::validate(options);
  auto bufferByteSize = byteSize<vector_size_t>(BaseVector::length_);
  VELOX_CHECK_GE(sizes_->size(), bufferByteSize);
  VELOX_CHECK_GE(offsets_->size(), bufferByteSize);
  for (auto i = 0; i < BaseVector::length_; ++i) {
    const bool isNull =
        BaseVector::rawNulls_ && bits::isBitNull(BaseVector::rawNulls_, i);
    if (isNull || rawSizes_[i] == 0) {
      continue;
    }
    // Verify index for a non-null position. It must be >= 0 and < size of the
    // base vector.
    VELOX_CHECK_GE(
        rawSizes_[i],
        0,
        "ArrayVectorBase size must be greater than zero. Index: {}.",
        i);
    VELOX_CHECK_GE(
        rawOffsets_[i],
        0,
        "ArrayVectorBase offset must be greater than zero. Index: {}.",
        i);
    VELOX_CHECK_LT(
        rawOffsets_[i] + rawSizes_[i] - 1,
        minChildVectorSize,
        "ArrayVectorBase must only point to indices within the base "
        "vector's size. Index: {}.",
        i);
  }
}

namespace {

struct IndexRange {
  vector_size_t begin;
  vector_size_t size;
};

std::optional<int32_t> compareArrays(
    const BaseVector& left,
    const BaseVector& right,
    IndexRange leftRange,
    IndexRange rightRange,
    CompareFlags flags) {
  if (flags.equalsOnly && leftRange.size != rightRange.size) {
    // return early if not caring about collation order.
    return 1;
  }
  auto compareSize = std::min(leftRange.size, rightRange.size);
  bool resultIsindeterminate = false;
  for (auto i = 0; i < compareSize; ++i) {
    auto result =
        left.compare(&right, leftRange.begin + i, rightRange.begin + i, flags);
    if (result == kIndeterminate) {
      VELOX_DCHECK(
          flags.equalsOnly,
          "Compare should have thrown when null is encountered in child.");
      resultIsindeterminate = true;
    } else if (result.value() != 0) {
      return result;
    }
  }
  if (resultIsindeterminate) {
    return kIndeterminate;
  }

  int result = leftRange.size - rightRange.size;
  return flags.ascending ? result : result * -1;
}

std::optional<int32_t> compareArrays(
    const BaseVector& left,
    const BaseVector& right,
    folly::Range<const vector_size_t*> leftRange,
    folly::Range<const vector_size_t*> rightRange,
    CompareFlags flags) {
  if (flags.equalsOnly && leftRange.size() != rightRange.size()) {
    // return early if not caring about collation order.
    return 1;
  }

  auto compareSize = std::min(leftRange.size(), rightRange.size());

  bool resultIsindeterminate = false;
  for (auto i = 0; i < compareSize; ++i) {
    auto result = left.compare(&right, leftRange[i], rightRange[i], flags);
    if (result == kIndeterminate) {
      VELOX_DCHECK(
          flags.equalsOnly,
          "Compare should have thrown when null is encountered in child.");
      resultIsindeterminate = true;
    } else if (result.value() != 0) {
      return result;
    }
  }

  if (resultIsindeterminate) {
    return kIndeterminate;
  }

  int result = leftRange.size() - rightRange.size();
  return flags.ascending ? result : result * -1;
}
} // namespace

bool ArrayVector::containsNullAt(vector_size_t idx) const {
  if (BaseVector::isNullAt(idx)) {
    return true;
  }

  const auto offset = rawOffsets_[idx];
  const auto size = rawSizes_[idx];
  for (auto i = 0; i < size; ++i) {
    if (elements_->containsNullAt(offset + i)) {
      return true;
    }
  }

  return false;
}

std::optional<int32_t> ArrayVector::compare(
    const BaseVector* other,
    vector_size_t index,
    vector_size_t otherIndex,
    CompareFlags flags) const {
  bool isNull = isNullAt(index);
  bool otherNull = other->isNullAt(otherIndex);
  if (isNull || otherNull) {
    return BaseVector::compareNulls(isNull, otherNull, flags);
  }
  auto otherValue = other->wrappedVector();
  auto wrappedOtherIndex = other->wrappedIndex(otherIndex);
  VELOX_CHECK_EQ(
      VectorEncoding::Simple::ARRAY,
      otherValue->encoding(),
      "Compare of ARRAY and non-ARRAY: {} and {}",
      BaseVector::toString(),
      other->BaseVector::toString());

  auto otherArray = otherValue->asUnchecked<ArrayVector>();
  auto otherElements = otherArray->elements_.get();

  VELOX_CHECK_EQ(
      elements_->typeKind(),
      otherElements->typeKind(),
      "Compare of arrays of different element type: {} and {}",
      BaseVector::toString(),
      otherArray->BaseVector::toString());

  if (flags.equalsOnly &&
      rawSizes_[index] != otherArray->rawSizes_[wrappedOtherIndex]) {
    return 1;
  }
  return compareArrays(
      *elements_,
      *otherArray->elements_,
      IndexRange{rawOffsets_[index], rawSizes_[index]},
      IndexRange{
          otherArray->rawOffsets_[wrappedOtherIndex],
          otherArray->rawSizes_[wrappedOtherIndex]},
      flags);
}

void ArrayVector::setType(const TypePtr& type) {
  BaseVector::setType(type);
  elements_->setType(type_->asArray().elementType());
}

uint64_t ArrayVector::hashValueAt(vector_size_t index) const {
  uint64_t hash = kNullHash;

  if (isNullAt(index)) {
    return hash;
  }

  const auto offset = rawOffsets_[index];
  const auto size = rawSizes_[index];

  for (auto i = 0; i < size; ++i) {
    auto elementHash = elements_->hashValueAt(offset + i);
    hash = bits::hashMix(hash, elementHash);
  }

  return hash;
}

std::unique_ptr<SimpleVector<uint64_t>> ArrayVector::hashAll() const {
  VELOX_NYI();
}

std::string ArrayVector::toString(vector_size_t index) const {
  VELOX_CHECK_LT(index, length_, "Vector index should be less than length.");
  if (isNullAt(index)) {
    return std::string(BaseVector::kNullValueString);
  }

  const auto offset = rawOffsets_[index];

  return stringifyTruncatedElementList(
      rawSizes_[index], [&](std::stringstream& ss, vector_size_t index) {
        ss << elements_->toString(offset + index);
      });
}

void ArrayVector::ensureWritable(const SelectivityVector& rows) {
  auto newSize = std::max<vector_size_t>(rows.end(), BaseVector::length_);
  if (offsets_ && !offsets_->isMutable()) {
    BufferPtr newOffsets =
        AlignedBuffer::allocate<vector_size_t>(newSize, BaseVector::pool_);
    auto rawNewOffsets = newOffsets->asMutable<vector_size_t>();

    // Copy the whole buffer. An alternative could be
    // (1) fill the buffer with zeros and copy over elements not in "rows";
    // (2) or copy over elements not in "rows" and mark "rows" elements as null
    // Leaving offsets or sizes of "rows" elements unspecified leaves the
    // vector in unusable state.
    memcpy(
        rawNewOffsets,
        rawOffsets_,
        byteSize<vector_size_t>(BaseVector::length_));

    offsets_ = std::move(newOffsets);
    rawOffsets_ = offsets_->as<vector_size_t>();
  }

  if (sizes_ && !sizes_->isMutable()) {
    BufferPtr newSizes =
        AlignedBuffer::allocate<vector_size_t>(newSize, BaseVector::pool_);
    auto rawNewSizes = newSizes->asMutable<vector_size_t>();
    memcpy(
        rawNewSizes, rawSizes_, byteSize<vector_size_t>(BaseVector::length_));

    sizes_ = std::move(newSizes);
    rawSizes_ = sizes_->asMutable<vector_size_t>();
  }

  // Vectors are write-once and nested elements are append only,
  // hence, all values already written must be preserved.
  BaseVector::ensureWritable(
      SelectivityVector::empty(),
      type()->childAt(0),
      BaseVector::pool_,
      elements_);
  BaseVector::ensureWritable(rows);
}

bool ArrayVector::isWritable() const {
  if (offsets_ && !offsets_->isMutable()) {
    return false;
  }

  if (sizes_ && !sizes_->isMutable()) {
    return false;
  }

  return isNullsWritable() && BaseVector::isVectorWritable(elements_);
}

void ArrayVector::transferOrCopyTo(velox::memory::MemoryPool* pool) {
  ArrayVectorBase::transferOrCopyTo(pool);
  elements_->transferOrCopyTo(pool);
}

uint64_t ArrayVector::estimateFlatSize() const {
  return BaseVector::retainedSizeImpl() + offsets_->capacity() +
      sizes_->capacity() + elements_->estimateFlatSize();
}

namespace {
void zeroOutBuffer(BufferPtr buffer) {
  memset(buffer->asMutable<char>(), 0, buffer->size());
}
} // namespace

void ArrayVectorBase::prepareForReuse() {
  BaseVector::prepareForReuse();

  if (!offsets_->isMutable()) {
    offsets_ = allocateOffsets(BaseVector::length_, pool_);
    rawOffsets_ = offsets_->as<vector_size_t>();
  } else {
    zeroOutBuffer(offsets_);
  }

  if (!sizes_->isMutable()) {
    sizes_ = allocateSizes(BaseVector::length_, pool_);
    rawSizes_ = sizes_->as<vector_size_t>();
  } else {
    zeroOutBuffer(sizes_);
  }
}

void ArrayVector::prepareForReuse() {
  ArrayVectorBase::prepareForReuse();
  BaseVector::prepareForReuse(elements_, 0);
}

VectorPtr ArrayVector::slice(vector_size_t offset, vector_size_t length) const {
  return std::make_shared<ArrayVector>(
      pool_,
      type_,
      sliceNulls(offset, length),
      length,
      offsets_ ? Buffer::slice<vector_size_t>(offsets_, offset, length, pool_)
               : offsets_,
      sizes_ ? Buffer::slice<vector_size_t>(sizes_, offset, length, pool_)
             : sizes_,
      elements_);
}

void ArrayVector::validate(const VectorValidateOptions& options) const {
  ArrayVectorBase::validateArrayVectorBase(options, elements_->size());
  elements_->validate(options);
}

void ArrayVector::copyRanges(
    const BaseVector* source,
    const folly::Range<const CopyRange*>& ranges) {
  copyRangesImpl(source, ranges, &elements_, nullptr);
}

bool MapVector::containsNullAt(vector_size_t idx) const {
  if (BaseVector::isNullAt(idx)) {
    return true;
  }

  const auto offset = rawOffsets_[idx];
  const auto size = rawSizes_[idx];
  for (auto i = 0; i < size; ++i) {
    if (keys_->containsNullAt(offset + i)) {
      return true;
    }

    if (values_->containsNullAt(offset + i)) {
      return true;
    }
  }

  return false;
}

std::optional<int32_t> MapVector::compare(
    const BaseVector* other,
    vector_size_t index,
    vector_size_t otherIndex,
    CompareFlags flags) const {
  VELOX_CHECK(
      flags.nullAsValue() || flags.equalsOnly, "Map is not orderable type");

  bool isNull = isNullAt(index);
  bool otherNull = other->isNullAt(otherIndex);
  if (isNull || otherNull) {
    return BaseVector::compareNulls(isNull, otherNull, flags);
  }

  auto otherValue = other->wrappedVector();
  auto wrappedOtherIndex = other->wrappedIndex(otherIndex);

  if (otherValue->encoding() == VectorEncoding::Simple::MAP) {
    auto otherMap = otherValue->as<MapVector>();

    if (keys_->typeKind() != otherMap->keys_->typeKind() ||
        values_->typeKind() != otherMap->values_->typeKind()) {
      VELOX_FAIL(
          "Compare of maps of different key/value types: {} and {}",
          BaseVector::toString(),
          otherMap->BaseVector::toString());
    }

    if (flags.equalsOnly &&
        rawSizes_[index] != otherMap->rawSizes_[wrappedOtherIndex]) {
      return 1;
    }

    // Maps holding the same entries in the same order are equal, and
    // comparing them in place avoids sorting both key sets, which dominates
    // equality checks of large maps. Other cases fall through to the sorted
    // comparison.
    if (flags.equalsOnly) {
      const IndexRange leftRange{rawOffsets_[index], rawSizes_[index]};
      const IndexRange rightRange{
          otherMap->rawOffsets_[wrappedOtherIndex],
          otherMap->rawSizes_[wrappedOtherIndex]};
      if (compareArrays(
              *keys_, *otherMap->keys_, leftRange, rightRange, flags) == 0 &&
          compareArrays(
              *values_, *otherMap->values_, leftRange, rightRange, flags) ==
              0) {
        return 0;
      }
    }

    auto leftIndices = sortedKeyIndices(index);
    auto rightIndices = otherMap->sortedKeyIndices(wrappedOtherIndex);

    auto result = compareArrays(
        *keys_, *otherMap->keys_, leftIndices, rightIndices, flags);
    VELOX_DCHECK(result.has_value(), "Keys may not have nulls or nested nulls");

    // Keys are not the same, values not compared.
    if (result.value()) {
      return result;
    }

    return compareArrays(
        *values_, *otherMap->values_, leftIndices, rightIndices, flags);
  } else if (otherValue->encoding() == VectorEncoding::Simple::FLAT_MAP) {
    auto otherFlatMap = otherValue->as<FlatMapVector>();

    // Reverse the order and compare the flat map to the map, this way we can
    // reuse the implementation in FlatMapVector.
    return otherFlatMap->compare(
        this, wrappedOtherIndex, index, CompareFlags::reverseDirection(flags));
  } else {
    VELOX_FAIL(
        "Compare of MAP and non-MAP: {} and {}",
        BaseVector::toString(),
        otherValue->BaseVector::toString());
  }
}

uint64_t MapVector::hashValueAt(vector_size_t index) const {
  uint64_t hash = BaseVector::kNullHash;

  if (isNullAt(index)) {
    return hash;
  }

  // We use a commutative hash mix, thus we do not sort first.
  auto offset = rawOffsets_[index];
  auto size = rawSizes_[index];

  for (auto i = 0; i < size; ++i) {
    auto elementHash = bits::hashMix(
        keys_->hashValueAt(offset + i), values_->hashValueAt(offset + i));

    hash = bits::commutativeHashMix(hash, elementHash);
  }

  return hash;
}

std::unique_ptr<SimpleVector<uint64_t>> MapVector::hashAll() const {
  VELOX_NYI();
}

bool MapVector::isSorted(vector_size_t index) const {
  if (isNullAt(index)) {
    return true;
  }
  auto offset = rawOffsets_[index];
  auto size = rawSizes_[index];
  for (auto i = 1; i < size; ++i) {
    if (keys_->compare(keys_.get(), offset + i - 1, offset + i) >= 0) {
      return false;
    }
  }
  return true;
}

void MapVector::setType(const TypePtr& type) {
  BaseVector::setType(type);
  const auto& mapType = type_->asMap();
  keys_->setType(mapType.keyType());
  values_->setType(mapType.valueType());
}

// static
void MapVector::canonicalize(
    const std::shared_ptr<MapVector>& map,
    bool useStableSort) {
  if (map->sortedKeys_) {
    return;
  }
  // This is not safe if 'this' is referenced from other
  // threads. The keys and values do not have to be uniquely owned
  // since they are not mutated but rather transposed, which is
  // non-destructive.
  VELOX_CHECK_EQ(map.use_count(), 1);
  BufferPtr indices;
  vector_size_t* indicesRange;
  for (auto i = 0; i < map->BaseVector::length_; ++i) {
    if (map->isSorted(i)) {
      continue;
    }
    if (!indices) {
      indices = map->elementIndices();
      indicesRange = indices->asMutable<vector_size_t>();
    }
    auto offset = map->rawOffsets_[i];
    auto size = map->rawSizes_[i];
    if (useStableSort) {
      std::stable_sort(
          indicesRange + offset,
          indicesRange + offset + size,
          [&](vector_size_t left, vector_size_t right) {
            return map->keys_->compare(map->keys_.get(), left, right) < 0;
          });
    } else {
      std::sort(
          indicesRange + offset,
          indicesRange + offset + size,
          [&](vector_size_t left, vector_size_t right) {
            return map->keys_->compare(map->keys_.get(), left, right) < 0;
          });
    }
  }
  if (indices) {
    map->keys_ = BaseVector::transpose(indices, std::move(map->keys_));
    map->values_ = BaseVector::transpose(indices, std::move(map->values_));
  }
  map->sortedKeys_ = true;
}

std::vector<vector_size_t> MapVector::sortedKeyIndices(
    vector_size_t index) const {
  std::vector<vector_size_t> indices(rawSizes_[index]);
  std::iota(indices.begin(), indices.end(), rawOffsets_[index]);
  if (!sortedKeys_) {
    keys_->sortIndices(indices, CompareFlags());
  }
  return indices;
}

BufferPtr MapVector::elementIndices() const {
  auto numElements = std::min<vector_size_t>(keys_->size(), values_->size());
  BufferPtr buffer =
      AlignedBuffer::allocate<vector_size_t>(numElements, BaseVector::pool_);
  auto data = buffer->asMutable<vector_size_t>();
  auto range = folly::Range(data, numElements);
  std::iota(range.begin(), range.end(), 0);
  return buffer;
}

std::string MapVector::toString(vector_size_t index) const {
  VELOX_CHECK_LT(index, length_, "Vector index should be less than length.");
  if (isNullAt(index)) {
    return std::string(BaseVector::kNullValueString);
  }

  const auto offset = rawOffsets_[index];

  return stringifyTruncatedElementList(
      rawSizes_[index], [&](std::stringstream& ss, vector_size_t index) {
        ss << keys_->toString(offset + index) << " => "
           << values_->toString(offset + index);
      });
}

void MapVector::ensureWritable(const SelectivityVector& rows) {
  auto newSize = std::max<vector_size_t>(rows.end(), BaseVector::length_);
  if (offsets_ && !offsets_->isMutable()) {
    BufferPtr newOffsets =
        AlignedBuffer::allocate<vector_size_t>(newSize, BaseVector::pool_);
    auto rawNewOffsets = newOffsets->asMutable<vector_size_t>();

    // Copy the whole buffer. An alternative could be
    // (1) fill the buffer with zeros and copy over elements not in "rows";
    // (2) or copy over elements not in "rows" and mark "rows" elements as null
    // Leaving offsets or sizes of "rows" elements unspecified leaves the
    // vector in unusable state.
    memcpy(
        rawNewOffsets,
        rawOffsets_,
        byteSize<vector_size_t>(BaseVector::length_));

    offsets_ = std::move(newOffsets);
    rawOffsets_ = offsets_->as<vector_size_t>();
  }

  if (sizes_ && !sizes_->isMutable()) {
    BufferPtr newSizes =
        AlignedBuffer::allocate<vector_size_t>(newSize, BaseVector::pool_);
    auto rawNewSizes = newSizes->asMutable<vector_size_t>();
    memcpy(
        rawNewSizes, rawSizes_, byteSize<vector_size_t>(BaseVector::length_));

    sizes_ = std::move(newSizes);
    rawSizes_ = sizes_->as<vector_size_t>();
  }

  // Vectors are write-once and nested elements are append only,
  // hence, all values already written must be preserved.
  BaseVector::ensureWritable(
      SelectivityVector::empty(), type()->childAt(0), BaseVector::pool_, keys_);
  BaseVector::ensureWritable(
      SelectivityVector::empty(),
      type()->childAt(1),
      BaseVector::pool_,
      values_);
  BaseVector::ensureWritable(rows);
}

bool MapVector::isWritable() const {
  if (offsets_ && !offsets_->isMutable()) {
    return false;
  }

  if (sizes_ && !sizes_->isMutable()) {
    return false;
  }

  return isNullsWritable() && BaseVector::isVectorWritable(keys_) &&
      BaseVector::isVectorWritable(values_);
}

void MapVector::transferOrCopyTo(velox::memory::MemoryPool* pool) {
  ArrayVectorBase::transferOrCopyTo(pool);
  keys_->transferOrCopyTo(pool);
  values_->transferOrCopyTo(pool);
}

uint64_t MapVector::estimateFlatSize() const {
  return BaseVector::retainedSizeImpl() + offsets_->capacity() +
      sizes_->capacity() + keys_->estimateFlatSize() +
      values_->estimateFlatSize();
}

void MapVector::prepareForReuse() {
  ArrayVectorBase::prepareForReuse();
  BaseVector::prepareForReuse(keys_, 0);
  BaseVector::prepareForReuse(values_, 0);
}

VectorPtr MapVector::slice(vector_size_t offset, vector_size_t length) const {
  return std::make_shared<MapVector>(
      pool_,
      type_,
      sliceNulls(offset, length),
      length,
      offsets_ ? Buffer::slice<vector_size_t>(offsets_, offset, length, pool_)
               : offsets_,
      sizes_ ? Buffer::slice<vector_size_t>(sizes_, offset, length, pool_)
             : sizes_,
      keys_,
      values_,
      std::nullopt,
      sortedKeys_);
}

void MapVector::validate(const VectorValidateOptions& options) const {
  ArrayVectorBase::validateArrayVectorBase(
      options, std::min(keys_->size(), values_->size()));
  keys_->validate(options);
  values_->validate(options);
}

void MapVector::copyRanges(
    const BaseVector* source,
    const folly::Range<const CopyRange*>& ranges) {
  // An UNKNOWN or null constant source may have no map under it, so check for
  // it first.
  if (detail::isAllNullVector(*source)) {
    BaseVector::setNulls(mutableRawNulls(), ranges, true);
    return;
  }

  switch (source->wrappedVector()->encoding()) {
    case VectorEncoding::Simple::MAP:
      copyRangesImpl(source, ranges, &values_, &keys_);
      return;
    case VectorEncoding::Simple::FLAT_MAP:
      copyFlatMapRanges(source, ranges);
      return;
    default:
      VELOX_FAIL(
          "MapVector::copyRanges expects a map source, got {}.",
          source->toString());
  }
}

// The entries of each copied row are appended after the existing ones. Each
// entry comes from the values vector of its key, so its value is copied with a
// range of its own.
void MapVector::copyFlatMapRanges(
    const BaseVector* source,
    const folly::Range<const CopyRange*>& ranges) {
  const auto* flatMap = source->wrappedVector()->asUnchecked<FlatMapVector>();
  const auto numKeys = flatMap->numDistinctKeys();

  // Keep the existing entries; new ones are appended after them.
  BaseVector::ensureWritable(
      SelectivityVector::empty(), keys_->type(), pool(), keys_);
  BaseVector::ensureWritable(
      SelectivityVector::empty(), values_->type(), pool(), values_);

  const bool setNotNulls = mayHaveNulls() || source->mayHaveNulls();
  auto* rawOffsets = mutableOffsets(length_)->asMutable<vector_size_t>();
  auto* rawSizes = mutableSizes(length_)->asMutable<vector_size_t>();

  // Next free position in keys_ and values_.
  vector_size_t numEntries = keys_->size();

  // Where each new entry's key comes from in the distinct keys.
  std::vector<CopyRange> keyRanges;

  // Where each new entry's value comes from, per key slot.
  std::vector<std::vector<CopyRange>> valueRanges(numKeys);

  // First pass: lay out the entries of each copied row.
  applyToEachRow(ranges, [&](auto targetIndex, auto sourceIndex) {
    if (source->isNullAt(sourceIndex)) {
      setNull(targetIndex, true);
      return;
    }
    if (setNotNulls) {
      setNull(targetIndex, false);
    }

    // Row in the flat map under any dictionary or constant wrapping.
    const auto row = source->wrappedIndex(sourceIndex);
    rawOffsets[targetIndex] = numEntries;

    // Each key present in this row becomes one entry.
    for (column_index_t slot = 0; slot < numKeys; ++slot) {
      if (flatMap->isInMap(slot, row)) {
        keyRanges.push_back({static_cast<vector_size_t>(slot), numEntries, 1});
        valueRanges[slot].push_back({row, numEntries, 1});
        ++numEntries;
      }
    }
    rawSizes[targetIndex] = numEntries - rawOffsets[targetIndex];
  });

  // Second pass: copy the keys and values into place.
  keys_->resize(numEntries);
  values_->resize(numEntries);

  keys_->copyRanges(flatMap->distinctKeys().get(), keyRanges);

  // Each key slot's values live in their own vector.
  for (column_index_t slot = 0; slot < numKeys; ++slot) {
    if (!valueRanges[slot].empty()) {
      values_->copyRanges(flatMap->mapValuesAt(slot).get(), valueRanges[slot]);
    }
  }
}

MapVectorPtr MapVector::update(
    const folly::Range<DecodedVector*>& others) const {
  for (auto& other : others) {
    VELOX_CHECK_EQ(size(), other.size());
  }
  DecodedVector decodedSelf(static_cast<const BaseVector&>(*this));
  std::vector<DecodedVector*> inputs;
  inputs.reserve(1 + others.size());
  inputs.push_back(&decodedSelf);
  for (auto& other : others) {
    inputs.push_back(&other);
  }
  SelectivityVector allRows(size(), true);
  auto result = std::dynamic_pointer_cast<MapVector>(
      mapConcat(pool(), type(), inputs, allRows, {}));
  VELOX_CHECK_NOT_NULL(result);
  return result;
}

MapVectorPtr MapVector::update(const std::vector<MapVectorPtr>& others) const {
  std::vector<DecodedVector> decoded;
  decoded.reserve(others.size());
  for (auto& other : others) {
    decoded.emplace_back(*other);
  }
  return update(folly::Range(decoded.data(), decoded.size()));
}

void RowVector::appendNulls(vector_size_t numberOfRows) {
  VELOX_CHECK_GE(numberOfRows, 0);
  if (numberOfRows == 0) {
    return;
  }
  const vector_size_t newSize = numberOfRows + BaseVector::length_;
  const vector_size_t oldSize = BaseVector::length_;
  BaseVector::resize(newSize, false);
  bits::fillBits(mutableRawNulls(), oldSize, newSize, bits::kNull);
}

} // namespace facebook::velox
