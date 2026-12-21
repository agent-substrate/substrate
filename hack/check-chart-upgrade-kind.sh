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

# Check that the bootstrap Job of a substrate release that
# hack/install-charts-kind.sh installed is idempotent. Upgrades the release
# with a change to the Job's pod template only, which runs a new Job, and
# fails when the key pools, the authentication config or the gvisor-default
# SandboxConfig changed.
set -o errexit -o nounset -o pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "${ROOT}"
KUBECTL_CONTEXT="kind-${KIND_CLUSTER_NAME:-kind}"
NAMESPACE=ate-system
PODCERT_NAMESPACE=podcertificate-controller-system

k() { kubectl --context "${KUBECTL_CONTEXT}" "$@"; }

state() {
  local secret
  for secret in actor-id-jwt-pool actor-id-ca-pool actor-id-ca-certs egress-mitm-ca-pool; do
    echo "${NAMESPACE}/${secret} $(k -n "${NAMESPACE}" get secret "${secret}" -o jsonpath='{.metadata.uid} {.data}' | sha256sum)"
  done
  for secret in service-dns-ca-pool pod-identity-ca-pool postgres-ca-pool; do
    echo "${PODCERT_NAMESPACE}/${secret} $(k -n "${PODCERT_NAMESPACE}" get secret "${secret}" -o jsonpath='{.metadata.uid} {.data}' | sha256sum)"
  done
  echo "ate-api-authentication $(k -n "${NAMESPACE}" get configmap ate-api-authentication -o jsonpath='{.metadata.uid} {.data}' | sha256sum)"
  echo "gvisor-default $(k get sandboxconfig gvisor-default -o jsonpath='{.metadata.uid} {.metadata.generation}')"
}


before="$(state)"
job_before="$(k -n "${NAMESPACE}" get jobs -o name | grep '/ate-bootstrap-')"

echo "Upgrading with a new bootstrap Job..."
hack/run-tool.sh helm --kube-context "${KUBECTL_CONTEXT}" upgrade substrate examples/substrate-dev \
  --namespace "${NAMESPACE}" --reuse-values --wait --wait-for-jobs --timeout=5m \
  --set core.bootstrap.resources.requests.memory=33Mi

job_after="$(k -n "${NAMESPACE}" get jobs -o name | grep '/ate-bootstrap-')"
if [[ "${job_after}" == "${job_before}" ]]; then
  echo "error: the upgrade did not run a new bootstrap Job (${job_after})" >&2
  exit 1
fi
after="$(state)"
if [[ "${before}" != "${after}" ]]; then
  echo "error: the bootstrap Job changed objects it must keep:" >&2
  diff <(echo "${before}") <(echo "${after}") >&2 || true
  exit 1
fi
echo "${job_after} kept the key pools, the authentication config and gvisor-default."
