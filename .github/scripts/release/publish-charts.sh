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

# Packages charts/substrate with a preview chart version, and the appVersion
# VERSION, which is the tag of the release images. The chart version is VERSION
# without its leading v and with -preview at the end: v1.1.1 gives 1.1.1-preview,
# and v1.2.0-rc.1 gives 1.2.0-rc.1-preview.
# Pushes it to the OCI repository CHART_REPO. A chart version that CHART_REPO
# already holds is not pushed again, unless OVERWRITE is true. With TOKEN set,
# logs in to the registry of CHART_REPO as GITHUB_ACTOR first.
#
#   VERSION=<tag> CHART_REPO=oci://<registry>/<path> [OVERWRITE=true] \
#     [HELM_FLAGS=--plain-http] [GITHUB_ACTOR=<user> TOKEN=<token>] \
#     .github/scripts/release/publish-charts.sh
#
# Used by the images and images-dry-run jobs in .github/workflows/release.yaml.

set -o errexit -o nounset -o pipefail

ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
helm() { "${ROOT}/hack/run-tool.sh" helm "$@"; }
# Semver puts X.Y.Z-preview below its X.Y.Z-rc.N-preview, and sorts rc.10
# below rc.2, so --devel and version ranges can pick the wrong chart of a
# release. Drop -preview, here and in draft-release.sh, when the chart is stable.
chart_version="${VERSION#v}-preview"
out="$(mktemp -d)"
trap 'rm -rf "${out}"' EXIT
read -r -a flags <<<"${HELM_FLAGS:-}"

if [[ -n "${TOKEN:-}" ]]; then
  registry="${CHART_REPO#oci://}"
  helm registry login "${registry%%/*}" --username "${GITHUB_ACTOR}" --password-stdin <<<"${TOKEN}"
fi

# published reports whether CHART_REPO holds version chart_version of chart $1.
# It fails on any error other than a missing chart or version.
published() {
  local out
  if out="$(helm show chart "${CHART_REPO}/$1" --version "${chart_version}" ${flags[@]+"${flags[@]}"} 2>&1)"; then
    return 0
  fi
  if [[ "${out}" == *": not found"* ]]; then
    return 1
  fi
  echo "${out}" >&2
  exit 1
}

if [[ "${OVERWRITE:-false}" != true ]] && published substrate; then
  echo "${CHART_REPO}/substrate:${chart_version} exists; not pushed. Set overwrite to replace it."
  exit 0
fi
helm package "${ROOT}/charts/substrate" --version "${chart_version}" --app-version "${VERSION}" --destination "${out}"
helm push "${out}/substrate-${chart_version}.tgz" "${CHART_REPO}" ${flags[@]+"${flags[@]}"}
