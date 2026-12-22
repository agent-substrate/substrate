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

# Deploy the standalone Nydus (fusedev) image provider plugin DaemonSet to a
# local kind cluster and publish a Nydus RAFS v6 copy of the e2e probe image
# into KO_DOCKER_REPO for internal/e2e/suites/imageprovider.
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
context="${KUBECTL_CONTEXT:-kind-${KIND_CLUSTER_NAME:-kind}}"
ko_repo="${KO_DOCKER_REPO:-localhost:5001}"
ko_repo="${ko_repo%/}"
nydus_version="2.4.7"
overlay="manifests/image-provider/nydus/overlays/kind"

arch="$(uname -m)"
case "${arch}" in
  x86_64)
    nydus_arch="amd64"
    nydus_sha256="45cc550c7ed3eb235a1063b25b36e820a5578b3c5875f58a47b4feab74bde1d9"
    ;;
  aarch64 | arm64)
    nydus_arch="arm64"
    nydus_sha256="72ba26c7933488f490d39a1192b96b48ce83608a2d6d00b0140b517fe7e7db64"
    ;;
  *)
    echo "error: unsupported architecture ${arch}" >&2
    exit 1
    ;;
esac

cd "${ROOT}"

tmp_dir="$(mktemp -d)"
cleanup() {
  rm -rf "${tmp_dir}"
}
trap cleanup EXIT

snapshotter_image="${NYDUS_SNAPSHOTTER_IMAGE:-}"
if [[ -z "${snapshotter_image}" ]]; then
  snapshotter_tag="${ko_repo}/nydus-snapshotter:v0.16.1-nydusd${nydus_version}"
  docker buildx build --platform="linux/${nydus_arch}" --push \
    --metadata-file "${tmp_dir}/snapshotter-meta.json" \
    -t "${snapshotter_tag}" "${ROOT}/cmd/image-provider/nydus/snapshotter"
  snapshotter_digest="$(sed -n 's/.*"containerimage\.digest"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "${tmp_dir}/snapshotter-meta.json")"
  if [[ -z "${snapshotter_digest}" ]]; then
    echo "error: buildx metadata missing containerimage.digest" >&2
    exit 1
  fi
  snapshotter_image="${ko_repo}/nydus-snapshotter@${snapshotter_digest}"
fi

export KO_DOCKER_REPO="${ko_repo}"
export KO_DEFAULTPLATFORMS="linux/${nydus_arch}"
kubectl kustomize "${overlay}" \
  | awk -v img="${snapshotter_image}" '{ gsub(/\$\{NYDUS_SNAPSHOTTER_IMAGE\}/, img); print }' \
  | "${ROOT}/hack/run-tool.sh" ko resolve --insecure-registry -f - \
  | kubectl --context "${context}" apply -f -

kubectl --context "${context}" -n ate-system rollout status \
  daemonset/image-provider-nydus --timeout=180s

# Build the e2e probe image and convert a copy to Nydus RAFS v6 for
# internal/e2e/suites/imageprovider.
probe_image="$("${ROOT}/hack/run-tool.sh" ko build --insecure-registry \
  go.ate.dev/substrate/internal/e2e/fixtures/probe)"
nydus_target="${E2E_NYDUS_IMAGE:-${ko_repo}/e2e-nydus-probe:latest}"

if command -v nydusify > /dev/null 2>&1 && command -v nydus-image > /dev/null 2>&1; then
  nydusify_bin="nydusify"
  nydus_image_bin="nydus-image"
else
  if [[ "$(uname -s)" != "Linux" ]]; then
    echo "error: nydusify and nydus-image must be installed on PATH on $(uname -s)" >&2
    exit 1
  fi
  url="https://github.com/dragonflyoss/nydus/releases/download/v${nydus_version}/nydus-static-v${nydus_version}-linux-${nydus_arch}.tgz"
  curl -fsSL -o "${tmp_dir}/nydus.tgz" "${url}"
  echo "${nydus_sha256}  ${tmp_dir}/nydus.tgz" | sha256sum -c -
  tar -xzf "${tmp_dir}/nydus.tgz" -C "${tmp_dir}" \
    nydus-static/nydusify nydus-static/nydus-image
  nydusify_bin="${tmp_dir}/nydus-static/nydusify"
  nydus_image_bin="${tmp_dir}/nydus-static/nydus-image"
fi

"${nydusify_bin}" convert \
  --fs-version 6 \
  --platform "linux/${nydus_arch}" \
  --nydus-image "${nydus_image_bin}" \
  --work-dir "${tmp_dir}/work" \
  --source "${probe_image}" \
  --target "${nydus_target}" \
  --source-insecure \
  --target-insecure
