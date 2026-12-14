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

set -o errexit -o nounset -o pipefail

# Test setup only: reinstall the egress gateway with
# --egress-upstream-ca-bundle-configmap, for TestEgressUpstreamCABundle. The
# bundle holds what the gateway trusted without the setting: the public roots
# of its image, and the CA of the suites' local origins, which
# hack/setup-e2e-egress-tls-kind.sh adds. Run it after that script, and with
# the settings of the install in the environment. ate-setup deploy atenet
# re-applies the ingress router too, so without ATE_INGRESS_ALLOWED_SPIFFE_IDS
# the router loses its allowlist.
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
context="${KUBECTL_CONTEXT:-kind-${KIND_CLUSTER_NAME:-kind}}"
kubectl_args=(--context "${context}" -n ate-system)
configmap="e2e-egress-roots"
default_roots="/etc/ssl/certs/ca-certificates.crt"

bundle="$(mktemp)"
container=""
cleanup() {
  rm -f "${bundle}"
  if [[ -n "${container}" ]]; then
    docker rm "${container}" > /dev/null
  fi
}
trap cleanup EXIT

# The gateway container is named after its dataplane.
dataplane="$(kubectl "${kubectl_args[@]}" get deployment atenet-egress \
  -o jsonpath='{.spec.template.spec.containers[0].name}')"
case "${dataplane}" in
  envoy)
    # The setting mounts the bundle at another path, so a rerun reads the same
    # file here.
    kubectl "${kubectl_args[@]}" exec deployment/atenet-egress -c envoy -- \
      cat "${default_roots}" > "${bundle}"
    ;;
  agentgateway)
    # The AgentGateway image has no cat, so copy the file out of the image.
    # That copy lacks the CA hack/setup-e2e-egress-tls-kind.sh adds in the pod.
    image="$(kubectl "${kubectl_args[@]}" get deployment atenet-egress \
      -o jsonpath='{.spec.template.spec.containers[0].image}')"
    container="$(docker create "${image}")"
    docker cp -L "${container}:${default_roots}" - | tar -xO > "${bundle}"
    echo >> "${bundle}"
    kubectl --context "${context}" get clustertrustbundle \
      servicedns.podcert.ate.dev:identity:primary-bundle \
      -o jsonpath='{.spec.trustBundle}' >> "${bundle}"
    ;;
  *)
    echo "error: atenet-egress runs \"${dataplane}\", want envoy or agentgateway" >&2
    exit 1
    ;;
esac

# A client-side apply would copy the bundle into the last-applied annotation,
# and annotations are limited to 256 KiB per object. The test edits the
# bundle, and a run that was interrupted leaves a field conflict behind.
kubectl "${kubectl_args[@]}" create configmap "${configmap}" \
  --from-file=ca.crt="${bundle}" --dry-run=client -o yaml |
  kubectl "${kubectl_args[@]}" apply --server-side --force-conflicts -f -

# deploy atenet installs the default dataplane unless it is told which one
# the cluster runs.
cd "${ROOT}"
go run ./cmd/ate-setup --kind --context "${context}" deploy atenet \
  --atenet-dataplane="${dataplane}" \
  --egress-upstream-ca-bundle-configmap="${configmap}"
