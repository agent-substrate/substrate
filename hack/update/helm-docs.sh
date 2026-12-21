#!/usr/bin/env bash

# Copyright 2026 The Agent Substrate Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Generate charts/substrate/README.md from README.md.gotmpl and the "# --"
# comments of values.yaml. Fail when a value in the table has no description.
set -o errexit -o nounset -o pipefail

ROOT="$(git rev-parse --show-toplevel)"
cd "${ROOT}"

CHART=charts/substrate

# helm-docs only logs a warning when it cannot parse a template or a values
# file, and keeps the old README. Fail on any warning or error.
out="$(hack/run-tool.sh helm-docs \
  --chart-search-root="${CHART}" \
  --template-files=README.md.gotmpl \
  --sort-values-order=file 2>&1)"
if grep -Eq 'level=(warning|error|fatal)' <<<"${out}"; then
  echo "${out}" >&2
  echo "helm-docs failed for ${CHART}." >&2
  exit 1
fi

# Each row of the values table ends with its description. A row with an empty
# description is a value without a "# --" comment, or one inside a map that has
# no comment.
if undocumented="$(grep -E '^\| .* \|  \|$' "${CHART}/README.md")"; then
  echo "${undocumented}" >&2
  echo "Add a \"# --\" comment to each value above in ${CHART}/values.yaml." >&2
  exit 1
fi
