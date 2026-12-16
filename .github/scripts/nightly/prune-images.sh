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

# Prunes old nightly container image versions from GHCR for an organization.
# Iterates the repo's known published container packages directly (avoiding
# org-level GET /orgs/{org}/packages which GITHUB_TOKEN often lacks scope for),
# and deletes only package versions whose tags exclusively match the nightly
# format (vX.Y.0-nightly.YYYYMMDD.g<sha>) and are older than RETENTION_DAYS,
# while always keeping at least MIN_KEEP most recent nightly versions per
# package.
#
#   GH_ORG=<org> GH_TOKEN=<token> [RETENTION_DAYS=30] [MIN_KEEP=5] \
#     [DRY_RUN=false] .github/scripts/nightly/prune-images.sh
#
# Used by .github/workflows/nightly.yaml.

set -o errexit -o nounset -o pipefail

export LC_ALL=C

org="${GH_ORG:-agent-substrate}"
package_prefix="${PACKAGE_PREFIX:-substrate/}"
retention_days="${RETENTION_DAYS:-30}"
min_keep="${MIN_KEEP:-5}"
dry_run="${DRY_RUN:-false}"
nightly_tag_re='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.0-nightly\.[0-9]{8}\.g[0-9a-f]+$'

# Published release images (matches cmd/ate-setup/internal/images/images.go:
# released + releasedDockerfiles).
RELEASE_IMAGES=(
  ate-idp-server
  ateapi
  atecontroller
  atelet
  atenet
  ateworker-gvisor
  ateworker-microvm
  kubernetes-secrets
  objectstore-plugin
  podcertcontroller
  envoy-dataplane
)

ROOT="$(git rev-parse --show-toplevel)"
# shellcheck source=hack/util/gh-retry.sh
source "${ROOT}/hack/util/gh-retry.sh"

errfile="$(mktemp)"
trap 'rm -f "${errfile}"' EXIT

cutoff="$(date -u -d "${retention_days} days ago" +%Y-%m-%dT%H:%M:%SZ)"
echo "Pruning nightly GHCR versions in org '${org}' (prefix '${package_prefix}') older than ${cutoff} (keeping at least ${min_keep}, dry_run=${dry_run})."

deleted=0
for img in "${RELEASE_IMAGES[@]}"; do
  pkg="${package_prefix}${img}"
  encoded_pkg="$(jq -rn --arg s "${pkg}" '$s | @uri')"
  if ! versions_raw="$(gh_with_retries api --paginate "orgs/${org}/packages/container/${encoded_pkg}/versions?per_page=100" 2>"${errfile}")"; then
    if grep -q 'HTTP 404' "${errfile}"; then
      echo "Skipping ${pkg} (not found)."
      continue
    fi
    echo "error: listing versions for ${pkg}: $(<"${errfile}")" >&2
    exit 1
  fi
  versions_json="$(jq -s 'add // []' <<<"${versions_raw}")"

  # Select versions that have at least one tag, where EVERY tag is a nightly
  # tag (so a digest also tagged as a formal release is never touched), sorted
  # newest-first, skipping the first min_keep, and older than cutoff.
  mapfile -t to_delete < <(
    jq -r \
      --arg re "${nightly_tag_re}" \
      --arg cutoff "${cutoff}" \
      --argjson min_keep "${min_keep}" \
      '[ .[]
         | select((.metadata.container.tags // []) | length > 0)
         | select((.metadata.container.tags // []) | all(test($re)))
       ]
       | sort_by(.created_at) | reverse
       | .[$min_keep:]
       | .[]
       | select(.created_at < $cutoff)
       | "\(.id)\t\(.created_at)\t\(.metadata.container.tags | join(","))"' \
      <<<"${versions_json}"
  )

  for row in "${to_delete[@]}"; do
    [[ -n "${row}" ]] || continue
    IFS=$'\t' read -r vid created tags <<<"${row}"
    if [[ "${dry_run}" == true ]]; then
      echo "[dry-run] would delete ${pkg} version ${vid} (${created}, tags: ${tags})"
    else
      echo "Deleting ${pkg} version ${vid} (${created}, tags: ${tags})"
      gh_with_retries api -X DELETE "orgs/${org}/packages/container/${encoded_pkg}/versions/${vid}"
      deleted=$((deleted + 1))
    fi
  done
done

echo "Done (deleted ${deleted} package version(s), dry_run=${dry_run})."
