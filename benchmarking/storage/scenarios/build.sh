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

# Build scenario: ACTORS actors at once, each cloning the Linux kernel from the
# git mirror, building it, editing 10 files and building again, with a suspend
# and resume between steps via Locust / boomer-worker.
#
# Usage: build.sh <out_dir|gs://...> [actors] [locust_flags...]
# Env: TEMPLATE (default coding-build), CHECKOUT_WORKERS (default 20),
#   JOBS (default 3), IDLE (default 60), DURATION (default 6h).

set -o errexit -o nounset -o pipefail

out="${1:?usage: build.sh <out_dir|gs://...> [actors] [locust_flags...]}"
actors="${2:-1}"
shift $(( $# >= 2 ? 2 : $# ))
S="$(cd "$(dirname "$0")" && pwd)"
mirror=git-mirror.benchmarking.svc.cluster.local
env_csv="MIRROR=http://${mirror},JOBS=${JOBS:-3},GIT_CONFIG_COUNT=1,GIT_CONFIG_KEY_0=checkout.workers,GIT_CONFIG_VALUE_0=${CHECKOUT_WORKERS:-20}"

"${S}/run_locust.sh" "${out}" "${DURATION:-6h}" "storage_build_${actors}" \
  --storage-mode script \
  --storage-script build \
  --storage-actors "${actors}" \
  --storage-create-concurrency 0 \
  --storage-template "${TEMPLATE:-coding-build}" \
  --storage-idle "${IDLE:-60}" \
  --storage-allow-http "${mirror}:80" \
  --storage-retry-contention true \
  --storage-env "${env_csv}" \
  ${1+"$@"}
