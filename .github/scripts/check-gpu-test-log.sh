#!/usr/bin/env bash
# Copyright (c) Facebook, Inc. and its affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Checks the verbose ctest log of GPU tests for proof that they ran on the GPU.
# GPU tests skip without a GPU, and a skipped test passes, so a green run alone
# does not show that they ran. Fails unless the log has:
#   - a line '<banner>: <device>' that names a device, which the test binary
#     prints at start, and no '<banner>: none';
#   - at least one passed test and no skipped test;
#   - if <launch pattern> is given, a line matching it that ends in a number
#     greater than 0, e.g. the GPU kernel launches of a test.
#
# Usage: check-gpu-test-log.sh <ctest-log-path> <banner> [<launch pattern>]

set -euo pipefail

log=$1
banner=$2
launches=${3:-}

status=0
if ! grep -E "^([0-9]+: )?${banner}: " "$log"; then
  echo "::error::No '${banner}:' line: the GPU test binaries did not run"
  status=1
fi
if grep -qE "^([0-9]+: )?${banner}: none" "$log"; then
  echo "::error::The GPU test binaries found no GPU"
  status=1
fi
if grep -E '\[  SKIPPED \]' "$log"; then
  echo "::error::GPU tests skipped"
  status=1
fi
if ! grep -E '\[  PASSED  \] [1-9][0-9]* test' "$log"; then
  echo "::error::No GPU test passed"
  status=1
fi
if [[ -n $launches ]]; then
  if ! grep -E "${launches}.*[^0-9]0*[1-9][0-9]*$" "$log"; then
    echo "::error::No GPU kernel launches logged: the tests did not run on the GPU"
    status=1
  fi
fi
exit $status
