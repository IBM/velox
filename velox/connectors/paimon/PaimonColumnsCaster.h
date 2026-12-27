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

#include <vector>

#include "velox/connectors/paimon/PaimonSchemaEvolution.h"
#include "velox/dwio/common/ScanSpec.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::connector::paimon {

/// Casts the columns of a data file that read in types other than their own,
/// as schema changes changed their types in ways that readers do not convert.
/// Also casts the rowkind column, which reads the TINYINT _VALUE_KIND column
/// of a primary-key file, to the strings of the row kinds. The row reader
/// reads the batches of the file in inputType(), and cast() casts them to the
/// output type. The filters of the cast columns test the cast values, so they
/// are disabled in the readers while the file is read and test the cast
/// batches. The files of a scan share its ScanSpec, so the destructor enables
/// them again.
class PaimonColumnsCaster {
 public:
  /// 'scanSpec' is the ScanSpec of the scan, which must outlive this object.
  /// 'outputType' is the type of the batches the reader returns, whose columns
  /// have the channels of 'scanSpec'.
  PaimonColumnsCaster(
      std::vector<PaimonSchemaEvolution::CastColumn> columns,
      common::ScanSpec& scanSpec,
      const RowTypePtr& outputType);

  PaimonColumnsCaster(const PaimonColumnsCaster&) = delete;
  PaimonColumnsCaster& operator=(const PaimonColumnsCaster&) = delete;
  PaimonColumnsCaster(PaimonColumnsCaster&&) = delete;
  PaimonColumnsCaster& operator=(PaimonColumnsCaster&&) = delete;

  ~PaimonColumnsCaster();

  /// Returns 'rowType', a type of the columns of the file for the reader to
  /// read, with the cast columns in the types in which they read.
  RowTypePtr readType(const RowTypePtr& rowType) const;

  /// Type of the batches that the row reader returns: the output columns, with
  /// the cast columns in the types in which they read, and then the cast
  /// columns that the scan reads only to filter on.
  const RowTypePtr& inputType() const {
    return inputType_;
  }

  /// Returns the rows of 'input', a batch of inputType(), that pass the filters
  /// of the cast columns, in the output type, with the cast columns cast.
  RowVectorPtr cast(const RowVector& input, memory::MemoryPool* pool) const;

 private:
  // A cast column and the state that the read of the file changes for it.
  struct Column {
    // Name of the column, the type in which it reads and its table type.
    PaimonSchemaEvolution::CastColumn column;
    // ScanSpec of the column, whose filter tests the cast values.
    common::ScanSpec* spec{nullptr};
    // Channel in which the row reader returns the column, which is its channel
    // in inputType().
    column_index_t outputChannel{0};
    // Channel of the column in the ScanSpec before the file, which the
    // destructor restores.
    column_index_t originalChannel{0};
  };

  // Type of the batches that the reader returns.
  const RowTypePtr outputType_;
  // Value of inputType().
  const RowTypePtr inputType_;
  // ScanSpec of the scan, which the files of the scan share.
  common::ScanSpec& scanSpec_;
  // Columns that cast() casts, in the order that the constructor takes them.
  std::vector<Column> columns_;
};

} // namespace facebook::velox::connector::paimon
