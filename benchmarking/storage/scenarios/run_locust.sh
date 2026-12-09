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

# Runs the Locust storage benchmark (storage.py + storage_shape.py) inside the
# deployed locust pod (see benchmarking/deploy_locust.sh --user-class storage)
# and copies the output directory back to <out_dir>.
#
# Usage: run_locust.sh <out_dir> <duration> <tag> [locust_flags...]

set -o errexit -o nounset -o pipefail

out="${1:?usage: run_locust.sh <out_dir> <duration> <tag> [locust_flags...]}"
duration="${2:?usage: run_locust.sh <out_dir> <duration> <tag> [locust_flags...]}"
tag="${3:?usage: run_locust.sh <out_dir> <duration> <tag> [locust_flags...]}"
shift 3

ns="${LOCUST_NAMESPACE:-benchmarking}"
pod="$(kubectl get pods -n "${ns}" -l app=locust -o jsonpath='{.items[0].metadata.name}')"
if [[ -z "${pod}" ]]; then
  echo "no locust pod found in namespace ${ns}; deploy with: benchmarking/deploy_locust.sh --deploy --user-class storage" >&2
  exit 1
fi

remote_dir="/tmp/storage-${tag}-$$"
mkdir -p "${out}"

kubectl exec -n "${ns}" "${pod}" -c locust-master -- \
  python3 /app/runner.py \
  -f /app/tests/storage.py,/app/shapes/storage_shape.py \
  -u 1 \
  -t "${duration}" \
  --tag "${tag}" \
  --dest "${remote_dir}" \
  -- "$@"

kubectl cp -n "${ns}" -c locust-master "${pod}:${remote_dir}" "${out}"
kubectl exec -n "${ns}" "${pod}" -c locust-master -- rm -rf "${remote_dir}"
