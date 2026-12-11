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

# Stage microVM SandboxConfig assets into in-cluster rustfs for IPv6-only CI
# clusters whose runners lack IPv6 internet egress to GitHub. Mirrors
# stage-gvisor-assets-kind.sh.

set -o errexit -o nounset -o pipefail

ROOT="$(git rev-parse --show-toplevel)"
KUBECTL_CONTEXT="${KUBECTL_CONTEXT:-kind-kind}"
BUCKET_NAME="${BUCKET_NAME:-ate-snapshots}"
ARCH="$(go env GOARCH)"
CACHE_DIR="${ROOT}/bin/microvm-assets/${ARCH}"

kubectl --context="${KUBECTL_CONTEXT}" -n ate-system wait \
  --for=condition=complete job/rustfs-bucket-init --timeout=120s

node="$(kubectl --context="${KUBECTL_CONTEXT}" -n ate-system get pod \
  -l app=rustfs --field-selector=status.phase=Running \
  -o jsonpath='{.items[0].spec.nodeName}')"
cluster_ip="$(kubectl --context="${KUBECTL_CONTEXT}" -n ate-system get service rustfs \
  -o jsonpath='{.spec.clusterIP}')"
aws_image="$(kubectl --context="${KUBECTL_CONTEXT}" -n ate-system get job rustfs-bucket-init \
  -o jsonpath='{.spec.template.spec.containers[0].image}')"

endpoint="http://${cluster_ip}:9000"
if [[ "${cluster_ip}" == *:* ]]; then
  endpoint="http://[${cluster_ip}]:9000"
fi
aws_cli=(
  docker run --rm -i
  --network "container:${node}"
  -e AWS_ACCESS_KEY_ID=rustfsadmin
  -e AWS_SECRET_ACCESS_KEY=rustfsadmin
  -e AWS_REGION=us-east-1
  -e "AWS_ENDPOINT_URL=${endpoint}"
  "${aws_image}"
)

mkdir -p "${CACHE_DIR}"
WORK="$(mktemp -d)"
trap 'rm -rf "${WORK}"' EXIT

sc_json="$(kubectl --context="${KUBECTL_CONTEXT}" get sandboxconfig microvm -o json)"
assets="$(jq -r --arg arch "${ARCH}" '
  .spec.versions | to_entries[] | select(.value.state != "Disabled") |
  .key as $idx | .value.name as $ver |
  (.value.assets[$arch] // {}) | to_entries[] |
  [$idx, $ver, .key, .value.url, .value.sha256, (.value.archivePath // "")] | @tsv
' <<<"${sc_json}")"
if [[ -z "${assets}" ]]; then
  echo "error: microvm has no enabled ${ARCH} assets" >&2
  exit 1
fi

declare -A downloaded_archives=()

while IFS=$'\t' read -r index version name url sha archive_path; do
  file="${CACHE_DIR}/${sha}-${name}"
  if [[ ! -f "${file}" ]] || [[ "$(sha256sum "${file}" | cut -d ' ' -f 1)" != "${sha}" ]]; then
    if [[ -z "${archive_path}" ]]; then
      curl --silent --show-error --fail --location --retry 5 --retry-all-errors "${url}" -o "${file}"
    else
      if [[ -z "${downloaded_archives[${url}]:-}" ]]; then
        archive_id="${#downloaded_archives[@]}"
        archive_file="${WORK}/archive-${archive_id}.tar.zst"
        archive_dir="${WORK}/archive-${archive_id}"
        mkdir -p "${archive_dir}"
        curl --silent --show-error --fail --location --retry 5 --retry-all-errors "${url}" -o "${archive_file}"
        tar --zstd -xf "${archive_file}" -C "${archive_dir}"
        rm -f "${archive_file}"
        downloaded_archives["${url}"]="${archive_dir}"
      fi
      src="$(readlink -f "${downloaded_archives[${url}]}/${archive_path}")"
      cp "${src}" "${file}"
    fi
  fi
  if [[ "$(sha256sum "${file}" | cut -d ' ' -f 1)" != "${sha}" ]]; then
    echo "error: checksum mismatch for ${name} (${url})" >&2
    exit 1
  fi

  key="microvm-assets/${ARCH}/${sha}"
  "${aws_cli[@]}" s3 cp - "s3://${BUCKET_NAME}/${key}" < "${file}"
  patch="[{\"op\":\"replace\",\"path\":\"/spec/versions/${index}/assets/${ARCH}/${name}/url\",\"value\":\"s3://${BUCKET_NAME}/${key}\"}"
  if [[ -n "${archive_path}" ]]; then
    patch="${patch},{\"op\":\"remove\",\"path\":\"/spec/versions/${index}/assets/${ARCH}/${name}/archivePath\"}"
  fi
  patch="${patch}]"
  kubectl --context="${KUBECTL_CONTEXT}" patch sandboxconfig microvm --type=json -p="${patch}"
  echo "Staged ${version}/${ARCH}/${name}"
done <<< "${assets}"
