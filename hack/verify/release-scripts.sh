#!/usr/bin/env bash

# Copyright 2026 The Agent Substrate Authors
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

set -o errexit -o nounset -o pipefail

# Fail closed in CI (or when REQUIRE_JQ=true); skip locally if jq is absent so
# contributors without jq can still run hack/verify-all.sh.
require_jq() {
  [[ "${CI:-}" == "true" || "${REQUIRE_JQ:-}" == "true" ]]
}

if ! command -v jq >/dev/null 2>&1; then
  if require_jq; then
    echo "release-scripts.sh: jq is required when CI=true or REQUIRE_JQ=true." >&2
    exit 1
  fi
  echo "release-scripts.sh: skipping cut-release_test.sh (jq not found on PATH; set REQUIRE_JQ=true to fail instead)." >&2
  exit 0
fi

ROOT="$(git rev-parse --show-toplevel)"
"${ROOT}/hack/release/cut-release_test.sh"
"${ROOT}/.github/scripts/nightly/plan-nightly_test.sh"
"${ROOT}/.github/scripts/nightly/prune-images_test.sh"
