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

# Prunes expired nightly container image versions from GHCR, including their
# untagged per-platform child manifests (amd64/arm64 and any attestations).
#
# For each published release image:
#   1. Lists all GHCR package versions via the repo-scoped package endpoint.
#   2. Finds expired nightly indexes: versions where every tag matches
#      vX.Y.0-nightly.YYYYMMDD.g<sha>. Age and newest-first ordering use the
#      newest YYYYMMDD date among the version's nightly tags (not GHCR
#      created_at, so a reproducible rebuild that attaches a fresh nightly tag
#      to an older digest is not prematurely deleted). Excludes the newest
#      MIN_KEEP nightly versions and selects those strictly older than
#      CUTOFF_DATE (default: RETENTION_DAYS ago, UTC YYYYMMDD).
#   3. Fast-paths (zero registry inspects) if nothing is expired.
#   4. Otherwise, inspects every protected tagged version (all formal releases,
#      RCs, and kept nightlies) via `docker buildx imagetools inspect --raw` to
#      build a set of protected child digests. Validates that every response is
#      a real JSON manifest object and fails closed (skips deleting anything
#      for that package) if any protected manifest cannot be inspected.
#   5. For each expired nightly index, inspects its child digests, deletes
#      unreferenced untagged child manifests FIRST, and deletes the index LAST
#      only if all of its unreferenced children were deleted (so a failed child
#      delete leaves the index behind to be retried on the next run instead of
#      leaking permanent orphans). Continues across packages on individual
#      delete failures (e.g. GitHub's 5,000-download limit on public packages)
#      and exits non-zero at the end if any package failed.
#
#   GH_ORG=<org> GH_TOKEN=<token> [KO_DOCKER_REPO=ghcr.io/agent-substrate/substrate] \
#     [RETENTION_DAYS=30] [MIN_KEEP=5] [DRY_RUN=false] \
#     .github/scripts/nightly/prune-images.sh
#
# Used by .github/workflows/nightly.yaml.

set -o errexit -o nounset -o pipefail

export LC_ALL=C

org="${GH_ORG:-agent-substrate}"
package_prefix="${PACKAGE_PREFIX:-substrate/}"
image_repo="${KO_DOCKER_REPO:-ghcr.io/agent-substrate/substrate}"
retention_days="${RETENTION_DAYS:-30}"
min_keep="${MIN_KEEP:-5}"
dry_run="${DRY_RUN:-false}"
nightly_tag_re='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.0-nightly\.(?<date>[0-9]{8})\.g[0-9a-f]+$'

# Published release images (kept in sync with cmd/ate-setup/internal/images/images.go:
# released + releasedDockerfiles; verified by prune-images_test.sh).
RELEASE_IMAGES=(
  ate-bootstrap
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

if [[ -n "${IMAGES:-}" ]]; then
  IFS=',' read -r -a target_images <<<"${IMAGES}"
else
  target_images=("${RELEASE_IMAGES[@]}")
fi

ROOT="$(git rev-parse --show-toplevel)"
# shellcheck source=hack/util/gh-retry.sh
source "${ROOT}/hack/util/gh-retry.sh"

errfile="$(mktemp)"
trap 'rm -f "${errfile}"' EXIT

cutoff_date="${CUTOFF_DATE:-$(date -u -d "${retention_days} days ago" +%Y%m%d)}"
echo "Pruning nightly GHCR versions in org '${org}' (prefix '${package_prefix}') with newest nightly tag date < ${cutoff_date} (keeping at least ${min_keep}, dry_run=${dry_run})."

# inspect_child_digests <image_ref> verifies that the registry returns a valid
# OCI/Docker manifest JSON object (not empty or unexpected output) and prints
# every child digest referenced by .manifests[]?.digest (platform images,
# attestations), or nothing for a single-arch manifest.
inspect_child_digests() {
  local ref="$1"
  local raw
  if ! raw="$(docker buildx imagetools inspect --raw "${ref}" 2>"${errfile}")"; then
    echo "error: inspecting manifest ${ref}: $(<"${errfile}")" >&2
    return 1
  fi
  if [[ -z "${raw}" ]] || ! jq -e 'type == "object" and (.schemaVersion != null or .mediaType != null or (.manifests | type == "array") or (.config | type == "object"))' >/dev/null 2>&1 <<<"${raw}"; then
    echo "error: inspecting manifest ${ref}: empty or unrecognized manifest response" >&2
    return 1
  fi
  jq -r '.manifests[]?.digest // empty' <<<"${raw}"
}

delete_version() {
  local pkg="$1" encoded_pkg="$2" vid="$3" desc="$4"
  if [[ "${dry_run}" == true ]]; then
    echo "[dry-run] would delete ${pkg} version ${vid} (${desc})"
    return 0
  fi
  echo "Deleting ${pkg} version ${vid} (${desc})"
  if ! gh_with_retries api -X DELETE "orgs/${org}/packages/container/${encoded_pkg}/versions/${vid}" 2>"${errfile}"; then
    echo "error: failed to delete ${pkg} version ${vid} (${desc}): $(<"${errfile}")" >&2
    return 1
  fi
}

deleted_indexes=0
deleted_children=0
had_errors=0

for img in "${target_images[@]}"; do
  pkg="${package_prefix}${img}"
  encoded_pkg="$(jq -rn --arg s "${pkg}" '$s | @uri')"
  if ! versions_raw="$(gh_with_retries api --paginate "orgs/${org}/packages/container/${encoded_pkg}/versions?per_page=100" 2>"${errfile}")"; then
    if grep -q 'HTTP 404' "${errfile}"; then
      echo "Skipping ${pkg} (not found)."
      continue
    fi
    echo "error: listing versions for ${pkg}: $(<"${errfile}")" >&2
    had_errors=1
    continue
  fi
  versions_json="$(jq -s 'add // []' <<<"${versions_raw}")"

  # Expired nightly indexes: versions that have at least one tag, where EVERY
  # tag matches nightly_tag_re. Sort newest-first by the newest YYYYMMDD date
  # in the version's nightly tags (tie-breaking on created_at), skip the first
  # min_keep, and select those strictly older than cutoff_date.
  mapfile -t expired_indexes < <(
    jq -r \
      --arg re "${nightly_tag_re}" \
      --arg cutoff "${cutoff_date}" \
      --argjson min_keep "${min_keep}" \
      '[ .[]
         | select((.metadata.container.tags // []) | length > 0)
         | select((.metadata.container.tags // []) | all(test($re)))
         | . + {
             _max_tag_date: ([.metadata.container.tags[] | capture($re).date] | max)
           }
       ]
       | sort_by([._max_tag_date, .created_at]) | reverse
       | .[$min_keep:]
       | .[]
       | select(._max_tag_date < $cutoff)
       | "\(.id)\t\(.name)\t\(._max_tag_date)\t\(.metadata.container.tags | join(","))"' \
      <<<"${versions_json}"
  )

  if (( ${#expired_indexes[@]} == 0 )); then
    continue
  fi

  # Track expired index IDs so every OTHER tagged version is protected (all
  # formal releases, RCs, and kept nightlies).
  declare -A expired_ids=()
  for row in "${expired_indexes[@]}"; do
    [[ -n "${row}" ]] || continue
    IFS=$'\t' read -r vid _ _ _ <<<"${row}"
    expired_ids["${vid}"]=1
  done

  # Map untagged digest -> version ID (only untagged versions are eligible to
  # be deleted as child manifests).
  declare -A untagged_by_digest=()
  while IFS=$'\t' read -r vid digest; do
    [[ -n "${vid}" && -n "${digest}" ]] || continue
    untagged_by_digest["${digest}"]="${vid}"
  done < <(
    jq -r '.[] | select((.metadata.container.tags // []) | length == 0) | "\(.id)\t\(.name)"' \
      <<<"${versions_json}"
  )

  # Build the set of protected digests by inspecting every tagged version that
  # is NOT being deleted. Fail closed for this package if any protected
  # manifest fails to inspect so we never risk deleting a release child.
  declare -A protected_digests=()
  inspect_failed=0
  while IFS=$'\t' read -r vid digest; do
    [[ -n "${vid}" && -n "${digest}" ]] || continue
    if [[ -n "${expired_ids[${vid}]:-}" ]]; then
      continue
    fi
    protected_digests["${digest}"]=1
    if ! raw_children="$(inspect_child_digests "${image_repo}/${img}@${digest}")"; then
      inspect_failed=1
      break
    fi
    while IFS= read -r c_digest; do
      [[ -n "${c_digest}" ]] || continue
      protected_digests["${c_digest}"]=1
    done <<<"${raw_children}"
  done < <(
    jq -r '.[] | select((.metadata.container.tags // []) | length > 0) | "\(.id)\t\(.name)"' \
      <<<"${versions_json}"
  )

  if (( inspect_failed != 0 )); then
    echo "error: aborting prune for ${pkg} due to protected manifest inspect failure" >&2
    had_errors=1
    unset expired_ids untagged_by_digest protected_digests
    continue
  fi

  # For each expired nightly index, delete unreferenced untagged child
  # manifests FIRST, then delete the index LAST only if all children succeeded.
  for row in "${expired_indexes[@]}"; do
    [[ -n "${row}" ]] || continue
    IFS=$'\t' read -r vid digest tag_date tags <<<"${row}"

    if ! raw_children="$(inspect_child_digests "${image_repo}/${img}@${digest}")"; then
      echo "warning: skipping ${pkg} version ${vid} (${tags}) because manifest inspect failed" >&2
      had_errors=1
      continue
    fi

    child_failed=0
    while IFS= read -r c_digest; do
      [[ -n "${c_digest}" ]] || continue
      if [[ -n "${protected_digests[${c_digest}]:-}" ]]; then
        echo "Preserving shared child digest ${c_digest} for ${pkg} (referenced by a protected version)."
        continue
      fi
      c_vid="${untagged_by_digest[${c_digest}]:-}"
      if [[ -z "${c_vid}" ]]; then
        continue
      fi
      if delete_version "${pkg}" "${encoded_pkg}" "${c_vid}" "child ${c_digest} of ${tags}"; then
        unset "untagged_by_digest[${c_digest}]"
        if [[ "${dry_run}" != true ]]; then
          deleted_children=$((deleted_children + 1))
        fi
      else
        child_failed=1
        had_errors=1
      fi
    done <<<"${raw_children}"

    if (( child_failed != 0 )); then
      echo "warning: keeping index ${pkg} version ${vid} (${tags}) because one or more child deletes failed; will retry on next run" >&2
      continue
    fi

    if delete_version "${pkg}" "${encoded_pkg}" "${vid}" "index date=${tag_date}, tags: ${tags}"; then
      if [[ "${dry_run}" != true ]]; then
        deleted_indexes=$((deleted_indexes + 1))
      fi
    else
      had_errors=1
    fi
  done

  unset expired_ids untagged_by_digest protected_digests
done

echo "Done (deleted ${deleted_indexes} index version(s) and ${deleted_children} child version(s), dry_run=${dry_run}, errors=${had_errors})."
(( had_errors == 0 ))
