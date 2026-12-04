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

# Test setup only: keep public origin verification and also trust local origins
# signed by the cluster's service-DNS CA. Run after installing the unified egress
# gateway and before its local-origin TLS tests. No CA signing key is mounted on
# the gateway.
context="${KUBECTL_CONTEXT:-kind-${KIND_CLUSTER_NAME:-kind}}"
kubectl_args=(--context "${context}" -n ate-system)
gateway="$(kubectl "${kubectl_args[@]}" get deployment atenet-egress -o jsonpath='{.spec.template.spec.containers[?(@.name=="envoy")].name}')"
if [[ -z "${gateway}" ]]; then
  gateway="$(kubectl "${kubectl_args[@]}" get deployment atenet-egress -o jsonpath='{.spec.template.spec.containers[?(@.name=="agentgateway")].name}')"
fi
image="$(kubectl "${kubectl_args[@]}" get deployment atenet-egress -o jsonpath="{.spec.template.spec.containers[?(@.name==\"${gateway}\")].image}")"
sdsmint="$(kubectl "${kubectl_args[@]}" get deployment atenet-egress -o jsonpath='{.spec.template.spec.initContainers[?(@.name=="sdsmint")].name}')"
if [[ -z "${gateway}" || -z "${image}" ]]; then
  echo "error: install the unified Envoy or AgentGateway egress before configuring E2E TLS origins" >&2
  exit 1
fi
if [[ "${gateway}" == envoy && "${sdsmint}" != sdsmint ]]; then
  echo "error: the Envoy egress is missing its sdsmint certificate service" >&2
  exit 1
fi

# AgentGateway is distroless, so use the pinned Envoy image as a shell-capable
# init helper. Its public roots plus the service-DNS CA are mounted only for
# this E2E test setup; production keeps the gateway's normal root behavior.
root_image="${image}"
if [[ "${gateway}" == agentgateway ]]; then
  root_image="envoyproxy/envoy:v1.40.0@sha256:459f2a6404c340fe6afccd69d85527012d47f3c036765493e6f8f3113fa384de"
fi

# Use the helper image's public roots on every Pod start. The separate init
# container prevents re-runs from appending to an existing bundle.
kubectl "${kubectl_args[@]}" patch deployment atenet-egress --type=strategic --patch "$(cat <<EOF
spec:
  template:
    spec:
      initContainers:
      - name: e2e-egress-upstream-roots
        image: ${root_image}
        command:
        - sh
        - -ec
        - cat /etc/ssl/certs/ca-certificates.crt /run/servicedns.podcert.ate.dev/trust-bundle.pem > /run/e2e-egress-roots/ca-certificates.crt
        securityContext:
          allowPrivilegeEscalation: false
          readOnlyRootFilesystem: true
          capabilities:
            drop: [ALL]
        volumeMounts:
        - name: servicedns
          mountPath: /run/servicedns.podcert.ate.dev
          readOnly: true
        - name: e2e-egress-upstream-roots
          mountPath: /run/e2e-egress-roots
      containers:
      - name: ${gateway}
        volumeMounts:
        - name: e2e-egress-upstream-roots
          mountPath: /etc/ssl/certs/ca-certificates.crt
          subPath: ca-certificates.crt
          readOnly: true
      volumes:
      - name: e2e-egress-upstream-roots
        emptyDir: {}
EOF
)"
# The Envoy gateway's ext-proc also exchanges tokens at local origins, so it
# trusts the same signer for token exchange. Its container already mounts the
# bundle. Re-runs leave the flag as it is.
if [[ "${gateway}" == envoy ]]; then
  ca_flag=--token-exchange-ca-file=/run/servicedns.podcert.ate.dev/trust-bundle.pem
  containers="$(kubectl "${kubectl_args[@]}" get deployment atenet-egress -o jsonpath='{range .spec.template.spec.containers[*]}{.name}{"\n"}{end}')"
  index="$(grep -nx ext-proc <<<"${containers}" | cut -d: -f1 || true)"
  if [[ -z "${index}" ]]; then
    echo "error: the Envoy egress is missing its ext-proc container" >&2
    exit 1
  fi
  args_lines="$(kubectl "${kubectl_args[@]}" get deployment atenet-egress -o jsonpath='{range .spec.template.spec.containers[?(@.name=="ext-proc")].args[*]}{@}{"\n"}{end}')"
  if ! grep -qxF -- "${ca_flag}" <<<"${args_lines}"; then
    flag_index="$(grep -n '^--token-exchange-ca-file=' <<<"${args_lines}" | head -n1 | cut -d: -f1 || true)"
    if [[ -n "${flag_index}" ]]; then
      kubectl "${kubectl_args[@]}" patch deployment atenet-egress --type=json \
        --patch "[{\"op\":\"replace\",\"path\":\"/spec/template/spec/containers/$((index - 1))/args/$((flag_index - 1))\",\"value\":\"${ca_flag}\"}]"
    else
      kubectl "${kubectl_args[@]}" patch deployment atenet-egress --type=json \
        --patch "[{\"op\":\"add\",\"path\":\"/spec/template/spec/containers/$((index - 1))/args/-\",\"value\":\"${ca_flag}\"}]"
    fi
  fi
fi
kubectl "${kubectl_args[@]}" rollout status deployment/atenet-egress --timeout=120s
