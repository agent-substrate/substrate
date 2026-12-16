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

# Plans the upgrade-e2e matrix targets and writes them to GITHUB_OUTPUT as
# targets=<json array of {"lane": ..., "from": ..., "allow_controller_roll": ...}>.
#
#   FROM=<tag or commit, may be empty> TO=<branch> EVENT=<event name> \
#     .github/scripts/upgrade-e2e/pick-from.sh
#
# Rules:
# - When FROM is set: emits one from-input target using FROM.
# - On release-X.Y:
#     same-minor:     newest earlier vX.Y.* tag merged into HEAD (omitted before
#                     the branch's first tag)
#     previous-minor: newest vX.(Y-1).* tag not containing HEAD (when Y > 0;
#                     fails if none exists)
# - On any other branch (including nightly on main):
#     newest-tag:     scopes to the highest release minor X.Y not containing
#                     HEAD (across tags and release-X.Y branches), picking its
#                     newest final tag, else its newest pre-release tag, else
#                     the release-X.Y branch tip. Fails if none exists.
#
# Each target also sets allow_controller_roll, which the workflow passes to the
# suite as E2E_ALLOW_CONTROLLER_POOL_ROLL. It is false only for a patch upgrade
# (TO is release-X.Y and FROM is a final vX.Y.Z tag), because patch releases
# must not change the worker pod template.
#
# When targets is empty (only possible on release-X.0 before its first tag), a
# push writes targets=[] so upgrade skips cleanly; a manual run fails.
#
# Runs in a full-history checkout of the release under test. Used by
# .github/workflows/upgrade-e2e.yaml.

set -o errexit -o nounset -o pipefail

export LC_ALL=C

pick_newest() {
  local tags="$1"
  local picked
  picked="$(grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' <<<"${tags}" | head -n 1 || true)"
  if [[ -z "${picked}" ]]; then
    picked="$(grep -E '^v[0-9]+\.[0-9]+\.[0-9]+-rc\.[1-9][0-9]*$' <<<"${tags}" | head -n 1 || true)"
  fi
  printf '%s' "${picked}"
}

# Prints false for a patch upgrade from $1 to TO, true otherwise.
allow_controller_roll() {
  local from="${1#refs/tags/}"
  if [[ "${TO}" =~ ^release-(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]; then
    local to_major="${BASH_REMATCH[1]}" to_minor="${BASH_REMATCH[2]}"
    if [[ "${from}" =~ ^v${to_major}\.${to_minor}\.(0|[1-9][0-9]*)$ ]]; then
      echo false
      return
    fi
  fi
  echo true
}

targets='[]'
add_target() {
  local lane="$1" from="$2" allow
  allow="$(allow_controller_roll "${from}")"
  echo "Planned ${from} -> ${TO} (${lane}, allow_controller_roll=${allow})"
  targets="$(jq -cn --argjson arr "${targets}" --arg lane "${lane}" --arg from "${from}" \
    --argjson allow "${allow}" \
    '$arr + [{lane: $lane, from: $from, allow_controller_roll: $allow}]')"
}

if [[ -n "${FROM:-}" ]]; then
  add_target "from-input" "${FROM}"
elif [[ "${TO}" =~ ^release-(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]; then
  major="${BASH_REMATCH[1]}"
  minor="${BASH_REMATCH[2]}"

  # versionsort.suffix sorts a pre-release (v1.0.0-rc.1) below its release.
  same_tags="$(git -c versionsort.suffix=- tag -l "v${major}.${minor}.*" --merged HEAD --no-contains HEAD --sort=-v:refname)"
  same_from=""
  if [[ -n "${same_tags}" ]]; then
    same_from="$(pick_newest "${same_tags}")"
  fi
  if [[ -n "${same_from}" ]]; then
    add_target "same-minor" "${same_from}"
  else
    echo "::notice::No earlier release on ${TO} for lane same-minor yet."
  fi

  if (( 10#${minor} > 0 )); then
    prev_minor=$((10#${minor} - 1))
    # Previous-minor tags live on release-X.(Y-1), outside HEAD's ancestry,
    # so do not filter with --merged HEAD.
    prev_tags="$(git -c versionsort.suffix=- tag -l "v${major}.${prev_minor}.*" --no-contains HEAD --sort=-v:refname)"
    prev_from=""
    if [[ -n "${prev_tags}" ]]; then
      prev_from="$(pick_newest "${prev_tags}")"
    fi
    if [[ -z "${prev_from}" ]]; then
      echo "::error::Nothing to upgrade ${TO} from for lane previous-minor (no v${major}.${prev_minor}.* tag found)."
      exit 1
    fi
    add_target "previous-minor" "${prev_from}"
  fi
else
  # Scope to the highest release minor not containing HEAD across both tags
  # and release-X.Y branches so main never skips a minor after a branch cut.
  best_major=-1
  best_minor=-1
  consider_minor() {
    local m="$1" n="$2"
    if (( 10#${m} > best_major || (10#${m} == best_major && 10#${n} > best_minor) )); then
      best_major=$((10#${m}))
      best_minor=$((10#${n}))
    fi
  }

  all_tags="$(git tag -l 'v[0-9]*.[0-9]*.[0-9]*' --no-contains HEAD)"
  while IFS= read -r tag; do
    if [[ "${tag}" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-rc\.[1-9][0-9]*)?$ ]]; then
      consider_minor "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}"
    fi
  done <<<"${all_tags}"

  all_refs="$(git for-each-ref --no-contains HEAD --format='%(refname)' 'refs/remotes/origin/release-*' 'refs/heads/release-*')"
  while IFS= read -r ref; do
    branch="${ref#refs/remotes/origin/}"
    branch="${branch#refs/heads/}"
    if [[ "${branch}" =~ ^release-(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]; then
      consider_minor "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}"
    fi
  done <<<"${all_refs}"

  newest_from=""
  if (( best_major >= 0 )); then
    minor_tags="$(git -c versionsort.suffix=- tag -l "v${best_major}.${best_minor}.*" --no-contains HEAD --sort=-v:refname)"
    if [[ -n "${minor_tags}" ]]; then
      newest_from="$(pick_newest "${minor_tags}")"
    fi
    if [[ -z "${newest_from}" ]]; then
      newest_from="release-${best_major}.${best_minor}"
    fi
  fi

  if [[ -z "${newest_from}" ]]; then
    echo "::error::Nothing to upgrade ${TO} from (lane newest-tag): set the from input."
    exit 1
  fi
  add_target "newest-tag" "${newest_from}"
fi

if [[ "${targets}" == '[]' ]]; then
  if [[ "${EVENT}" == push ]]; then
    echo "::notice::No earlier release on ${TO} to upgrade from yet."
    echo "targets=[]" >> "${GITHUB_OUTPUT}"
    exit 0
  fi
  echo "::error::Nothing to upgrade ${TO} from: set the from input."
  exit 1
fi

echo "targets=${targets}" >> "${GITHUB_OUTPUT}"
