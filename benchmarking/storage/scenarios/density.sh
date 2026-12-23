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

# Density scenario: steps up actors with external volumes via Locust /
# boomer-worker until a step fails or `max_actors` is reached.
#
# Usage: density.sh <out_dir|gs://...> <max_actors> [locust_flags...]
# Env: START (default 40), STEP (default 20), TEMPLATE (default glutton-storage),
#   DURATION (default 3h).

set -o errexit -o nounset -o pipefail

out="${1:?usage: density.sh <out_dir|gs://...> <max_actors> [locust_flags...]}"
max="${2:?usage: density.sh <out_dir|gs://...> <max_actors> [locust_flags...]}"
shift 2
S="$(cd "$(dirname "$0")" && pwd)"

"${S}/run_locust.sh" "${out}" "${DURATION:-3h}" storage_density \
  --storage-mode density \
  --storage-density-start "${START:-40}" \
  --storage-density-step "${STEP:-20}" \
  --storage-density-max "${max}" \
  --storage-create-concurrency 0 \
  --storage-template "${TEMPLATE:-glutton-storage}" \
  ${1+"$@"}
