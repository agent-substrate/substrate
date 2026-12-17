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

# Build the chart images into the local registry of a kind cluster that
# hack/create-kind-cluster.sh created, and install examples/substrate-dev, the
# substrate chart with a development PostgreSQL and RustFS, with the values in
# hack/kind-chart-values, and optionally an overlay.
set -o errexit -o nounset -o pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
usage() {
  echo "Usage: $0 envoy|agentgateway [HELM_FLAGS...]"
  echo "Build the chart images into the kind registry and install examples/substrate-dev"
  echo "with the values in hack/kind-chart-values and the given data plane. Extra flags"
  echo "go to helm upgrade --install. Values of the substrate chart go under core."
  echo
  echo "Configured through the environment:"
  echo "  KIND_CLUSTER_NAME   Name of the cluster (default: kind)."
  echo "  KIND_REGISTRY_PORT  Port of the local registry (default: 5001)."
  echo "  IMAGE_TAG           Tag of the built images (default: dev)."
  echo "  DOCKER_BUILD_FLAGS  Extra docker buildx build flags for envoy-dataplane."
  echo "  VALUES_OVERLAY      Directory of values files applied after the kind values,"
  echo "                      such as hack/e2e-chart-values (default: none)."
  echo "  ATE_PREVIEW         Comma-separated preview gates, or ALL (default: none)."
}
if [[ $# -lt 1 || "$1" == -h || "$1" == --help ]]; then
  usage >&2
  exit 1
fi
case "$1" in
  envoy|agentgateway) DATAPLANE="$1" ;;
  *)
    usage >&2
    exit 1
    ;;
esac
shift

KIND_CLUSTER_NAME="${KIND_CLUSTER_NAME:-kind}"
export KUBECTL_CONTEXT="kind-${KIND_CLUSTER_NAME}"
REPO="localhost:${KIND_REGISTRY_PORT:-5001}/substrate"
TAG="${IMAGE_TAG:-dev}"
PLATFORM="linux/$(go env GOARCH)"
cd "${ROOT}"

# The images that the chart runs, under the names a release publishes them by.
echo "Building the chart images into ${REPO}..."
KO_DOCKER_REPO="${REPO}" hack/run-tool.sh ko build --base-import-paths \
  --platform="${PLATFORM}" --tags="${TAG}" \
  ./cmd/ate-bootstrap ./cmd/ate-idp-server ./cmd/ateapi ./cmd/atecontroller ./cmd/atelet ./cmd/atenet \
  ./cmd/credential-provider/kubernetes-secrets ./cmd/objectstore-plugin ./cmd/podcertcontroller
# shellcheck disable=SC2086 # DOCKER_BUILD_FLAGS is a whitespace-separated list.
docker buildx build --platform="${PLATFORM}" --push ${DOCKER_BUILD_FLAGS:-} \
  -t "${REPO}/envoy-dataplane:${TAG}" cmd/dataplane/envoy

helm() { hack/run-tool.sh helm --kube-context "${KUBECTL_CONTEXT}" "$@"; }
VALUES=(-f hack/kind-chart-values/substrate-dev-values.yaml)
if [[ -n "${VALUES_OVERLAY:-}" ]]; then
  VALUES+=(-f "${VALUES_OVERLAY}/substrate-dev-values.yaml")
fi
PREVIEW_FLAGS=(${ATE_PREVIEW:+--set "core.preview={${ATE_PREVIEW}}"})

helm dependency build examples/substrate-dev
# The bootstrap Job creates the key pools and the SandboxConfigs. The pods wait
# for them, so --wait covers the Job too.
helm upgrade --install substrate examples/substrate-dev \
  --namespace ate-system --create-namespace --wait --wait-for-jobs --timeout=15m \
  "${VALUES[@]}" \
  --set core.atenetDataPlane="${DATAPLANE}" \
  --set core.image.registry="${REPO%/substrate}" \
  --set core.image.repository=substrate \
  --set core.image.tag="${TAG}" \
  ${PREVIEW_FLAGS[@]+"${PREVIEW_FLAGS[@]}"} \
  "$@"

echo "Waiting for the rollouts..."
kubectl --context "${KUBECTL_CONTEXT}" -n ate-system rollout status daemonset/atelet --timeout=5m
kubectl --context "${KUBECTL_CONTEXT}" -n ate-system wait deployment --all --for=condition=Available --timeout=10m
