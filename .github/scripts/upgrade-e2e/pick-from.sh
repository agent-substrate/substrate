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

# Picks the release to upgrade from and writes it to GITHUB_OUTPUT as tag=.
#
#   FROM=<tag or commit, may be empty> TO=<branch> EVENT=<event name> \
#     LANE=<same-minor|previous-minor|newest-tag|from-input> \
#     .github/scripts/upgrade-e2e/pick-from.sh
#
# FROM wins when set. Otherwise LANE picks the newest release tag, falling
# back to a pre-release when no final release exists for that scope:
#   same-minor:     newest earlier vX.Y.* tag merged into HEAD (release-X.Y)
#   previous-minor: newest vX.(Y-1).* tag not containing HEAD (release-X.Y, Y>0)
#   newest-tag:     newest release tag not containing HEAD (main)
#   from-input:     requires FROM to be set
#
# With nothing to upgrade from, a same-minor push writes an empty tag so a
# freshly cut release branch skips until its first tag; every other lane and
# every manual run fails.
#
# Runs in the checkout of the release under test. Used by
# .github/workflows/upgrade-e2e.yaml.

set -o errexit -o nounset -o pipefail

LANE="${LANE:-same-minor}"

case "${LANE}" in
same-minor | previous-minor | newest-tag | from-input) ;;
*)
  echo "::error::Unknown LANE ${LANE}: want same-minor, previous-minor, newest-tag, or from-input."
  exit 1
  ;;
esac

pick_newest() {
  local tags="$1"
  local picked
  picked="$(grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' <<<"${tags}" | head -n 1 || true)"
  if [[ -z "${picked}" ]]; then
    picked="$(grep -E '^v[0-9]+\.[0-9]+\.[0-9]+-.+$' <<<"${tags}" | head -n 1 || true)"
  fi
  printf '%s' "${picked}"
}

if [[ -z "${FROM}" ]]; then
  tags=""
  case "${LANE}" in
  same-minor)
    if [[ "${TO}" =~ ^release-([0-9]+)\.([0-9]+)$ ]]; then
      # versionsort.suffix sorts a pre-release (v1.0.0-rc.1) below its release.
      tags="$(git -c versionsort.suffix=- tag -l "v${BASH_REMATCH[1]}.${BASH_REMATCH[2]}.*" --merged HEAD --no-contains HEAD --sort=-v:refname)"
    fi
    ;;
  previous-minor)
    if [[ "${TO}" =~ ^release-([0-9]+)\.([0-9]+)$ ]]; then
      major="${BASH_REMATCH[1]}"
      minor="${BASH_REMATCH[2]}"
      if (( 10#${minor} > 0 )); then
        prev_minor=$((10#${minor} - 1))
        # Previous-minor tags live on release-X.(Y-1), outside HEAD's ancestry,
        # so do not filter with --merged HEAD.
        tags="$(git -c versionsort.suffix=- tag -l "v${major}.${prev_minor}.*" --no-contains HEAD --sort=-v:refname)"
      fi
    fi
    ;;
  newest-tag)
    # Release tags live on release branches, outside main's ancestry.
    tags="$(git -c versionsort.suffix=- tag -l "v[0-9]*.[0-9]*.[0-9]*" --no-contains HEAD --sort=-v:refname)"
    ;;
  from-input)
    ;;
  esac
  if [[ -n "${tags}" ]]; then
    FROM="$(pick_newest "${tags}")"
  fi
fi

if [[ -z "${FROM}" ]]; then
  if [[ "${EVENT}" == push && "${LANE}" == same-minor ]]; then
    echo "::notice::No earlier release on ${TO} to upgrade from yet."
    echo "tag=" >> "${GITHUB_OUTPUT}"
    exit 0
  fi
  echo "::error::Nothing to upgrade ${TO} from (lane ${LANE}): set the from input."
  exit 1
fi
echo "Upgrading ${FROM} -> ${TO} (${LANE})"
echo "tag=${FROM}" >> "${GITHUB_OUTPUT}"
