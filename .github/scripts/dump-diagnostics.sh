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

# Prints the state of the kind cluster after a failed e2e or upgrade run:
# pods, worker pools, system workloads, recent events, current logs, and
# previous container logs.
#
# Used by .github/workflows/pr-workflow.yaml,
# .github/workflows/upgrade-e2e.yaml and
# .github/workflows/byo-ingress-e2e.yaml. Every command is best effort.

set -o nounset -o pipefail

KUBECTL_CONTEXT="${KUBECTL_CONTEXT:-kind-kind}"

kubectl --context "${KUBECTL_CONTEXT}" get pods -A -o wide || true
kubectl --context "${KUBECTL_CONTEXT}" get workerpool -A -o wide 2>/dev/null || true
kubectl --context "${KUBECTL_CONTEXT}" get ds,deploy -n ate-system -o wide 2>/dev/null || true

echo "=== events (last 200) ==="
kubectl --context "${KUBECTL_CONTEXT}" events -A 2>/dev/null | tail -n 200 || true

dump() {
  local ns="$1"
  local pod="$2"
  echo "=== logs: ${ns}/${pod} ==="
  kubectl --context "${KUBECTL_CONTEXT}" logs -n "${ns}" "${pod}" --all-containers --prefix --ignore-errors --tail=300 2>/dev/null || true

  local containers=""
  containers="$(kubectl --context "${KUBECTL_CONTEXT}" get pod -n "${ns}" "${pod}" \
    -o 'jsonpath={range .status.initContainerStatuses[*]}{.name}{"\n"}{end}{range .status.containerStatuses[*]}{.name}{"\n"}{end}' 2>/dev/null || true)"

  local container=""
  local prev=""
  while read -r container; do
    [[ -n "${container}" ]] || continue
    prev="$(kubectl --context "${KUBECTL_CONTEXT}" logs -n "${ns}" "${pod}" -c "${container}" --previous --tail=300 2>/dev/null || true)"
    if [[ -n "${prev}" ]]; then
      echo "=== previous logs: ${ns}/${pod}/${container} ==="
      printf '%s\n' "${prev}"
    fi
  done <<< "${containers}"
}

namespaces=(ate-system podcertificate-controller-system)
# The BYO ingress suite runs its router in a namespace of its own.
if [[ -n "${E2E_INGRESS_ROUTER_NAMESPACE:-}" ]]; then
  namespaces+=("${E2E_INGRESS_ROUTER_NAMESPACE}")
fi
for ns in "${namespaces[@]}"; do
  ns_pods="$(kubectl --context "${KUBECTL_CONTEXT}" get pods -n "${ns}" \
    -o 'custom-columns=:.metadata.name' --no-headers 2>/dev/null || true)"
  while read -r pod; do
    [[ -n "${pod}" ]] || continue
    dump "${ns}" "${pod}"
  done <<< "${ns_pods}"
done

# Every worker pod in any namespace: the demo pools plus the e2e suites'
# randomly-named per-test namespaces, which the suites keep on failure.
# The failing actor runs in one of these, so this is where its worker logs
# (and, for a microVM worker, the guest console tail) live.
worker_pods="$(kubectl --context "${KUBECTL_CONTEXT}" get pods -A -l ate.dev/worker-pool \
  -o 'custom-columns=:.metadata.namespace,:.metadata.name' --no-headers 2>/dev/null || true)"
while read -r ns name; do
  [[ -n "${ns}" && -n "${name}" ]] || continue
  dump "${ns}" "${name}"
done <<< "${worker_pods}"
