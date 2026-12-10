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

# Git repository scenario: one actor clones REPO (kubernetes or linux) with
# full history from the git mirror, checks out an older release, edits and
# commits 10 files and runs git grep, with a suspend and resume between steps
# via Locust / boomer-worker.
#
# Usage: gitrepos.sh <out_dir|gs://...> <kubernetes|linux> [locust_flags...]
# Env: CHECK_STAT (default default; set minimal for core.checkStat=minimal),
#   TEMPLATE (default coding-git), CHECKOUT_WORKERS (default 20),
#   IDLE (default 30), DURATION (default 6h).

set -o errexit -o nounset -o pipefail

out="${1:?usage: gitrepos.sh <out_dir|gs://...> <kubernetes|linux> [locust_flags...]}"
repo="${2:?usage: gitrepos.sh <out_dir|gs://...> <kubernetes|linux> [locust_flags...]}"
shift 2
S="$(cd "$(dirname "$0")" && pwd)"
mirror=git-mirror.benchmarking.svc.cluster.local

case "${repo}" in
  kubernetes) old_ref=origin/release-1.28 glob='*.go' ;;
  linux) old_ref=v6.6 glob='*.c' ;;
  *) echo "repo must be kubernetes or linux, got ${repo}" >&2; exit 1 ;;
esac

env_csv="MIRROR=http://${mirror},REPO=${repo},OLD_REF=${old_ref},SRC_GLOB=${glob},GIT_CONFIG_KEY_0=checkout.workers,GIT_CONFIG_VALUE_0=${CHECKOUT_WORKERS:-20}"
case "${CHECK_STAT:-default}" in
  default)
    env_csv="${env_csv},GIT_CONFIG_COUNT=1"
    ;;
  minimal)
    env_csv="${env_csv},GIT_CONFIG_COUNT=2,GIT_CONFIG_KEY_1=core.checkStat,GIT_CONFIG_VALUE_1=minimal"
    ;;
  *)
    echo "CHECK_STAT must be default or minimal, got ${CHECK_STAT}" >&2
    exit 1
    ;;
esac

"${S}/run_locust.sh" "${out}" "${DURATION:-6h}" "storage_git_${repo}" \
  --storage-mode script \
  --storage-script gitrepos \
  --storage-actors 1 \
  --storage-template "${TEMPLATE:-coding-git}" \
  --storage-idle "${IDLE:-30}" \
  --storage-allow-http "${mirror}:80" \
  --storage-retry-contention true \
  --storage-env "${env_csv}" \
  ${1+"$@"}
