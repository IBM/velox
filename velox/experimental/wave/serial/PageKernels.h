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

#pragma once

#include "velox/experimental/wave/common/Cuda.h"
#include "velox/experimental/wave/serial/PageFormat.h"

namespace facebook::velox::wave {

/// Queues on 'stream' the append of the rows of 'params' to their pages. A
/// thread block appends up to kPageBlockSize rows. The rows of a block that
/// go to one destination are one segment, with one reservation of rows, heap
/// and segment table entry. Rows that do not fit are marked
/// kPageRowNoSpace and counted in PageHeader::numNoSpace.
void launchPageWrite(const PageWriteParams& params, Stream& stream);

/// Queues on 'stream' counting the elements of each heap node in each
/// segment of 'params' into PageReadParams::counts. A thread block per
/// segment.
void launchPageCount(const PageReadParams& params, Stream& stream);

/// Queues on 'stream' writing the top-level values of the rows of the
/// segments of 'params' to the outputs and the string views and offsets of
/// the element operands. The element operands are set up by the host from
/// the counts. A thread block per segment.
void launchPageRead(const PageReadParams& params, Stream& stream);

} // namespace facebook::velox::wave
