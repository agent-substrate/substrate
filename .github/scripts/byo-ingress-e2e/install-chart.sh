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

# Installs the Helm chart on the kind cluster without the router of the
# release, plus the counter demo of SANDBOX, for the BYO ingress suite
# (internal/e2e/byoingress). The suite's router holds ate-api-server's role
# ingress_router, and the workers admit only that router.
#
#   .github/scripts/byo-ingress-e2e/install-chart.sh SANDBOX ROUTERS
#
# ROUTERS is replacement or none. With none, the list of routers is empty, so the
# workers admit no ingress client. On a cluster with replacement, that rolls
# each WorkerPool.

set -o errexit -o nounset -o pipefail

sandbox="${1:?usage: install-chart.sh gvisor|microvm replacement|none}"
routers="${2:?usage: install-chart.sh gvisor|microvm replacement|none}"

flags=()
case "${sandbox}" in
gvisor)
  demo=counter
  ;;
microvm)
  demo=counter-microvm
  # The values of the microVM lanes of helm-e2e.
  flags=(--set core.sandboxConfigs.microvm.enabled=true --set core.sandboxConfigs.microvm.assetBucket=s3://ate-snapshots)
  ;;
*)
  echo "unknown sandbox ${sandbox}, want gvisor or microvm" >&2
  exit 1
  ;;
esac

# The suite runs its router as this ServiceAccount.
router=spiffe://cluster.local/ns/ate-e2e-byo-router/sa/byo-router

case "${routers}" in
replacement)
  worker_ids="${router}"
  flags+=(
    --set-json "core.ateApi.ingressRouterSPIFFEIDs=[\"${router}\"]"
    --set-json "core.ateController.workerIngressAllowedSPIFFEIDs=[\"${router}\"]"
  )
  ;;
none)
  worker_ids=""
  # Unset, the workers would admit the ID of the router of the release.
  flags+=(--set-json "core.ateController.workerIngressAllowedSPIFFEIDs=[]")
  ;;
*)
  echo "unknown routers ${routers}, want replacement or none" >&2
  exit 1
  ;;
esac

# hack/e2e-chart-values points the chart at this collector.
kubectl --context "kind-${KIND_CLUSTER_NAME:-kind}" apply -f manifests/ate-install/kind/otel-collector.yaml

VALUES_OVERLAY=hack/e2e-chart-values hack/install-charts-kind.sh envoy \
  --set core.atenetRouter.enabled=false \
  ${flags[@]+"${flags[@]}"}

if [[ "${sandbox}" == microvm ]]; then
  # The chart installs the SandboxConfig, and this uploads its assets.
  go run ./cmd/ate-setup --kind deploy sandboxconfig --sandbox-classes=microvm
fi
go run ./cmd/ate-setup --kind deploy demo "${demo}"
"$(dirname "$0")/wait-worker-rolls.sh" "--atunnel-client-identity=${worker_ids}"
