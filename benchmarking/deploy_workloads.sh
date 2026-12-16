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

# Manual dev entrypoint for deploying or deleting benchmark workers and
# ActorTemplates. Delegates to benchmarking/automation/deploy_workloads.py so
# dev runs share the orchestrator's workers and workloads modules.

set -o errexit -o nounset -o pipefail

ROOT="$(git rev-parse --show-toplevel)"
cd "${ROOT}"

# Source the environment variables if configured, like the hack/ scripts;
# set NO_DEV_ENV to skip this and take every setting from the caller.
# Export sourced variables so unexported settings (e.g. EXTERNAL_VOLUME_CLASS,
# ATE_ENV_IMAGE, WORKLOAD_TEMPLATES) reach the Python CLI, matching deploy.sh.
if [[ -f .ate-dev-env.sh ]] && [[ -z "${NO_DEV_ENV:-}" ]]; then
  set -a
  # shellcheck disable=SC1091
  source .ate-dev-env.sh
  set +a
fi

# shellcheck source=hack/util/venv.sh
source hack/util/venv.sh

VENV="${ROOT}/benchmarking/automation/venv"
ensure_venv "${VENV}"
venv_sync_requirements "${VENV}" "${ROOT}/benchmarking/automation/requirements.txt"

exec "${VENV}/bin/python3" "${ROOT}/benchmarking/automation/deploy_workloads.py" "$@"
