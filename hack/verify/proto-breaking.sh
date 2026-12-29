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

# Rejects breaking proto changes across each proto package.
#
# ateapi stores resources as binary protobuf in bytea columns, and atepg.go
# unmarshals them with DiscardUnknown. kubectl-ate parses and prints resource
# manifests as protojson, and atelet writes ateletpb.Snapshot to disk as
# protojson. External callers and plugins import the generated Go packages
# under api/ and pkg/proto/.
#
# buf.yaml checks the protos under api/, internal/proto/, and pkg/proto/ with
# buf's PACKAGE rules. Within a proto package, declarations may move between
# .proto files, but messages, enums, services, RPCs, fields, enum values, and
# reserved ranges cannot be deleted, renamed, renumbered, or retyped.
#
# The baseline is a release tag, including release candidates. Only protos
# that shipped in a release can be in stored data or on a user's node. Main
# gives no compatibility guarantee between commits, so protos added since the
# last release may still change.
#
# Release tags are v1.0.0 or later and live on release-X.Y branches, which are
# cut from main. On main, the newest release branch, or a newly cut one, the
# baseline is the newest tag. On an older release branch, it is the newest tag
# in HEAD's history. HEAD is on an older release branch when that tag is on an
# older X.Y line and HEAD's merge base with the newest tag is at or before it.
# This works for any local branch name, and for a tag on the commit a release
# branch was cut from.
#
# proto-breaking-allowed.txt lists findings to accept. Entries are only for
# APIs behind a preview gate, which docs/reference/preview-gates.md puts
# outside the compatibility policy. Each entry is buf's message without the
# path:line:col: prefix, under a comment naming the gate. An entry that matches
# no finding fails the check, unless a base-ref is given.

set -o errexit -o nounset -o pipefail

ROOT="$(git rev-parse --show-toplevel)"
cd "${ROOT}"

if (( $# > 1 )); then
  echo "Usage: $0 [base-ref]" >&2
  echo "  base-ref is compared as is. To compare against a branch point, pass" >&2
  echo "  \"\$(git merge-base HEAD upstream/main)\"." >&2
  exit 2
fi

if (( $# == 1 )); then
  BASELINE="ref=$(git rev-parse --verify "${1}^{commit}")"
else
  TAG_PATTERN='refs/tags/v[1-9]*.[0-9]*.[0-9]*'
  # versionsort.suffix sorts v1.0.0-rc.3 below v1.0.0.
  NEWEST="$(git -c versionsort.suffix=- for-each-ref --count=1 --sort=-v:refname \
    --format='%(refname:lstrip=2)' "${TAG_PATTERN}")"
  if [ -z "${NEWEST}" ]; then
    echo "proto-breaking: no release tag found; fetch tags (git fetch upstream --tags)" >&2
    exit 1
  fi
  MERGED="$(git -c versionsort.suffix=- for-each-ref --count=1 --sort=-v:refname \
    --format='%(refname:lstrip=2)' --merged HEAD "${TAG_PATTERN}")"
  # X.Y line of each tag: strip the release candidate, then the patch (v1.2.0-rc.1 -> v1.2).
  MERGED_MINOR="${MERGED%%-*}"
  MERGED_MINOR="${MERGED_MINOR%.*}"
  NEWEST_MINOR="${NEWEST%%-*}"
  NEWEST_MINOR="${NEWEST_MINOR%.*}"
  if [ -n "${MERGED}" ] && [ "${MERGED_MINOR}" != "${NEWEST_MINOR}" ] && \
     MB="$(git merge-base HEAD "refs/tags/${NEWEST}" 2>/dev/null)" && \
     git merge-base --is-ancestor "${MB}" "refs/tags/${MERGED}"; then
    # Older release branch: HEAD shares no history with NEWEST after MERGED.
    TAG="${MERGED}"
  else
    # Main, the newest release branch, or a newly cut one.
    TAG="${NEWEST}"
  fi
  echo "proto-breaking: comparing against ${TAG}" >&2
  BASELINE="tag=${TAG}"
fi

# The input is the working tree, so an incompatible edit is reported before it
# is ever committed. --against-config reads the baseline with the current
# buf.yaml, so a baseline commit without one still builds.
BIN="$("${ROOT}"/hack/run-tool.sh --print-bin-path buf)"
RC=0
FINDINGS="$("${BIN}" breaking --against ".git#${BASELINE}" --against-config buf.yaml)" || RC=$?
# buf exits 100 and prints to stdout when it reports findings. Anything else
# is a build or usage error.
if (( RC != 0 )) && { (( RC != 100 )) || [ -z "${FINDINGS}" ]; }; then
  if [ -n "${FINDINGS}" ]; then
    echo "${FINDINGS}"
  fi
  exit "${RC}"
fi

ALLOWED="hack/verify/proto-breaking-allowed.txt"
ENTRIES="$(sed -e '/^[[:space:]]*$/d' -e '/^#/d' "${ALLOWED}")"

STATUS=0
MESSAGES=""
while IFS= read -r FINDING; do
  if [ -z "${FINDING}" ]; then
    continue
  fi
  MESSAGE="${FINDING#*:*:*:}"
  MESSAGES+="${MESSAGE}"$'\n'
  if ! grep -qxF -e "${MESSAGE}" <<<"${ENTRIES}"; then
    echo "${FINDING}"
    STATUS=1
  fi
done <<<"${FINDINGS}"

# The entries describe the release tag baseline, so they can be stale against a base-ref.
if (( $# == 0 )); then
  while IFS= read -r ENTRY; do
    if [ -z "${ENTRY}" ]; then
      continue
    fi
    if ! grep -qxF -e "${ENTRY}" <<<"${MESSAGES}"; then
      echo "proto-breaking: ${ALLOWED} entry matches no finding, remove it: ${ENTRY}" >&2
      STATUS=1
    fi
  done <<<"${ENTRIES}"
fi
exit "${STATUS}"
