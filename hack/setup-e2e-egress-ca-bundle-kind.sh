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

# Test setup only: reinstall the Envoy egress gateway with
# --egress-upstream-ca-bundle-configmap, for TestEgressUpstreamCABundle. The
# bundle is a copy of the roots file the gateway reads without the setting, so
# the gateway trusts the same origins as before. Run it after
# hack/setup-e2e-egress-tls-kind.sh, which adds the CA of the suites' local
# origins to that file, and with the settings of the install in the
# environment. ate-setup deploy atenet re-applies the ingress router too, so
# without ATE_INGRESS_ALLOWED_SPIFFE_IDS the router loses its allowlist.
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
context="${KUBECTL_CONTEXT:-kind-${KIND_CLUSTER_NAME:-kind}}"
kubectl_args=(--context "${context}" -n ate-system)
configmap="e2e-egress-roots"

bundle="$(mktemp)"
trap 'rm -f "${bundle}"' EXIT

# The setting mounts the bundle at another path, so a rerun reads the same
# file here.
kubectl "${kubectl_args[@]}" exec deployment/atenet-egress -c envoy -- \
  cat /etc/ssl/certs/ca-certificates.crt > "${bundle}"

# A client-side apply would copy the bundle into the last-applied annotation,
# and annotations are limited to 256 KiB per object. The test edits the
# bundle, and a run that was interrupted leaves a field conflict behind.
kubectl "${kubectl_args[@]}" create configmap "${configmap}" \
  --from-file=ca.crt="${bundle}" --dry-run=client -o yaml |
  kubectl "${kubectl_args[@]}" apply --server-side --force-conflicts -f -

cd "${ROOT}"
go run ./cmd/ate-setup --kind --context "${context}" deploy atenet \
  --egress-upstream-ca-bundle-configmap="${configmap}"
