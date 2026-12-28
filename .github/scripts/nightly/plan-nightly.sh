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

# Plans a nightly build from HEAD (normally main) and writes outputs to
# GITHUB_OUTPUT:
#   should_publish=true|false
#   version=vX.Y.0-nightly.YYYYMMDD.g<short-sha>
#   sha=<40-char commit sha>
#
# Base version resolution (evaluated at the selected commit):
#   1. Newest vX.Y.0-dev tag merged into the commit (standard tag placed on
#      main when cutting release-X.(Y-1)).
#   2. Fallback: highest release-X.Y branch incremented to vX.(Y+1).0.
#
# Quality gate (skipped when SKIP_CI_CHECK=true):
#   Walks up to MAX_COMMITS (default: 25) commits back from HEAD on BRANCH
#   (default: main) and picks the newest commit where both required GitHub
#   Actions check suites succeeded (matching hack/release/cut-release.sh):
#     - CI: ci / run-tests, ci / verify, ci / e2e-test (also matches unprefixed)
#     - upgrade-e2e: Plan upgrade lanes, Upgrade e2e (* (excluding from-input*)
#   Walking recent commits avoids skipping a nightly when a PR merges to main
#   between upgrade-e2e's 05:23 UTC cron and nightly's 07:00 UTC cron.
#   If no inspected commit is green, writes should_publish=false and exits 0 so
#   scheduled runs skip cleanly.
#
# Used by .github/workflows/nightly.yaml.

set -o errexit -o nounset -o pipefail

export LC_ALL=C

ROOT="$(git rev-parse --show-toplevel)"
REPO="${GITHUB_REPOSITORY:-agent-substrate/substrate}"
BRANCH="${BRANCH:-main}"
SKIP_CI_CHECK="${SKIP_CI_CHECK:-false}"
MAX_COMMITS="${MAX_COMMITS:-25}"
NIGHTLY_DATE="${NIGHTLY_DATE:-$(date -u +%Y%m%d)}"

# Matches REQUIRED_SUITES in hack/release/cut-release.sh:
#   <label>|<check-run names>[|<disqualifying names>[|<optional caller-job prefix>]]
REQUIRED_SUITES=(
  "CI|run-tests,verify,e2e-test||ci"
  "upgrade-e2e|Plan upgrade lanes,Upgrade e2e (*|Upgrade e2e (from-input*"
)

tmpdir="$(mktemp -d)"
errfile="${tmpdir}/err"
runs_file="${tmpdir}/runs.json"
trap 'rm -rf "${tmpdir}"' EXIT

# shellcheck source=hack/util/gh-retry.sh
source "${ROOT}/hack/util/gh-retry.sh"

api() {
  local step="$1"
  shift
  if ! gh_with_retries api "$@" 2>"${errfile}"; then
    echo "error: ${step}: $(<"${errfile}")" >&2
    return 1
  fi
}

write_output() {
  local key="$1" val="$2"
  echo "${key}=${val}"
  if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
    echo "${key}=${val}" >> "${GITHUB_OUTPUT}"
  fi
}

resolve_next_minor() {
  local ref_commit="$1"
  local dev_tag
  dev_tag="$(
    git -c versionsort.suffix=- tag -l 'v[0-9]*.[0-9]*.0-dev' --merged "${ref_commit}" --sort=-v:refname \
      | grep -E '^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.0-dev$' \
      | head -n 1 || true
  )"
  if [[ -n "${dev_tag}" ]]; then
    printf '%s' "${dev_tag%-dev}"
    return 0
  fi

  # Fallback when main has not been tagged with vX.Y.0-dev yet: derive
  # vX.(Y+1).0 from the highest release-X.Y branch.
  local best_major=-1 best_minor=-1 ref branch m n
  while IFS= read -r ref; do
    [[ -n "${ref}" ]] || continue
    branch="${ref#refs/remotes/origin/}"
    branch="${branch#refs/heads/}"
    if [[ "${branch}" =~ ^release-(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]; then
      m="${BASH_REMATCH[1]}"
      n="${BASH_REMATCH[2]}"
      if (( 10#${m} > best_major || (10#${m} == best_major && 10#${n} > best_minor) )); then
        best_major=$((10#${m}))
        best_minor=$((10#${n}))
      fi
    fi
  done < <(git for-each-ref --format='%(refname)' 'refs/remotes/origin/release-*' 'refs/heads/release-*')

  if (( best_major >= 0 )); then
    printf 'v%d.%d.0' "${best_major}" "$((best_minor + 1))"
    return 0
  fi

  echo "error: could not determine next minor version (no vX.Y.0-dev tag on ${ref_commit} and no release-X.Y branch found)" >&2
  return 1
}

# commit_is_green <sha> returns 0 if all REQUIRED_SUITES succeeded on <sha>
# for BRANCH, or 1 otherwise (populating LAST_FAILED_CHECKS).
LAST_FAILED_CHECKS=()
commit_is_green() {
  local sha="$1"
  local short_sha="${sha:0:7}"
  LAST_FAILED_CHECKS=()

  local suites_json
  suites_json="$(
    api "reading check suites for ${sha}" \
      "repos/${REPO}/commits/${sha}/check-suites?per_page=100" --paginate \
      | jq -s --arg branch "${BRANCH}" \
        '[.[].check_suites[]
          | select(.app.slug == "github-actions" and .head_branch == $branch)
          | {id, status, conclusion}]'
  )"
  api "reading check runs for ${sha}" \
    "repos/${REPO}/commits/${sha}/check-runs?per_page=100" --paginate \
    | jq -s '[.[].check_runs[] | {id, name, status, conclusion, suite_id: .check_suite.id}]' \
    >"${runs_file}"

  local entry label check_csv exclude_csv prefix suite_summary status detail
  for entry in "${REQUIRED_SUITES[@]}"; do
    IFS='|' read -r label check_csv exclude_csv prefix <<<"${entry}"
    suite_summary="$(
      jq -r --slurpfile runs_wrap "${runs_file}" --arg csv "${check_csv}" --arg exclude_csv "${exclude_csv}" --arg prefix "${prefix}" \
        '($runs_wrap[0]) as $runs
         | ($csv | split(",")) as $want
         | ($exclude_csv | split(",") | map(select(. != ""))) as $exclude
         | def matches_one($w): if ($w | endswith("*")) then startswith($w[:-1]) else . == $w end;
           def matches($w): matches_one($w) or ($prefix != "" and startswith($prefix + " / ") and (ltrimstr($prefix + " / ") | matches_one($w)));
         [ .[] as $s
             | ($runs | map(select(.suite_id == $s.id))) as $sruns
             | select($sruns | any(.name as $n | $want | any(. as $w | $n | matches($w))))
             | select($sruns | any(.name as $n | $exclude | any(. as $w | $n | matches($w))) | not)
             | {suite: $s, runs: $sruns}
           ]
         | if length == 0 then
             "missing|none"
           else
             (max_by(.suite.id) as $latest
              | if $latest.suite.status != "completed" then
                  ($latest.suite.status // "none") + "|none"
                elif $latest.suite.conclusion != "success" then
                  "completed|" + ($latest.suite.conclusion // "none")
                else
                  ([ $want[] as $w
                     | ($latest.runs | map(select(.name | matches($w)))) as $m
                     | if ($m | length) == 0 then
                         ($w + ": missing")
                       else
                         ($m | group_by(.name) | map(max_by(.id)) | .[]
                          | if .status != "completed" then (.name + ": " + (.status // "none"))
                            elif .conclusion != "success" then (.name + ": " + (.conclusion // "none"))
                            else empty
                            end)
                       end
                   ]) as $bad
                  | if ($bad | length) > 0 then
                      "bad_runs|" + ($bad | join("; "))
                    else
                      "completed|success"
                    end
                end)
           end' <<<"${suites_json}"
    )"
    IFS='|' read -r status detail <<<"${suite_summary}"
    if [[ "${status}" == "missing" ]]; then
      LAST_FAILED_CHECKS+=("${label}: missing (no GitHub Actions suite on ${BRANCH} for ${short_sha})")
    elif [[ "${status}" == "bad_runs" ]]; then
      LAST_FAILED_CHECKS+=("${label}: ${detail}")
    elif [[ "${status}" != "completed" ]]; then
      LAST_FAILED_CHECKS+=("${label}: ${status}")
    elif [[ "${detail}" != "success" ]]; then
      LAST_FAILED_CHECKS+=("${label}: ${detail}")
    fi
  done

  (( ${#LAST_FAILED_CHECKS[@]} == 0 ))
}

head_sha="$(git rev-parse HEAD)"

if [[ "${SKIP_CI_CHECK}" == true ]]; then
  short_sha="$(git rev-parse --short=7 "${head_sha}")"
  next_minor="$(resolve_next_minor "${head_sha}")"
  version="${next_minor}-nightly.${NIGHTLY_DATE}.g${short_sha}"
  echo "Skipping CI quality gate (SKIP_CI_CHECK=true) for ${version} (${head_sha})."
  write_output "sha" "${head_sha}"
  write_output "version" "${version}"
  write_output "should_publish" "true"
  exit 0
fi

selected_sha=""
head_failed_checks=()
while IFS= read -r candidate_sha; do
  [[ -n "${candidate_sha}" ]] || continue
  if commit_is_green "${candidate_sha}"; then
    selected_sha="${candidate_sha}"
    break
  fi
  if [[ "${candidate_sha}" == "${head_sha}" ]]; then
    head_failed_checks=("${LAST_FAILED_CHECKS[@]}")
  fi
done < <(git rev-list --max-count="${MAX_COMMITS}" HEAD)

if [[ -z "${selected_sha}" ]]; then
  short_head="$(git rev-parse --short=7 "${head_sha}")"
  next_minor="$(resolve_next_minor "${head_sha}")"
  version="${next_minor}-nightly.${NIGHTLY_DATE}.g${short_head}"
  echo "::notice::Skipping nightly publish: no green commit found in last ${MAX_COMMITS} commits on ${BRANCH}. HEAD (${short_head}) status:"
  printf '  - %s\n' "${head_failed_checks[@]}"
  write_output "sha" "${head_sha}"
  write_output "version" "${version}"
  write_output "should_publish" "false"
  exit 0
fi

short_sha="$(git rev-parse --short=7 "${selected_sha}")"
next_minor="$(resolve_next_minor "${selected_sha}")"
version="${next_minor}-nightly.${NIGHTLY_DATE}.g${short_sha}"

if [[ "${selected_sha}" != "${head_sha}" ]]; then
  echo "HEAD (${head_sha:0:7}) did not have all required green suites; selected newest green commit ${short_sha} on ${BRANCH}."
fi
echo "All required CI suites passed on ${BRANCH} (${short_sha}); proceeding with ${version}."
write_output "sha" "${selected_sha}"
write_output "version" "${version}"
write_output "should_publish" "true"
