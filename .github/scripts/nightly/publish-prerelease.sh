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

# Publishes kubectl-ate binaries from <dir> to the rolling "nightly" GitHub
# pre-release, moving the non-semver "nightly" tag to SHA without creating any
# v* git tags.
#
#   GITHUB_REPOSITORY=<owner/repo> VERSION=<version> SHA=<sha> \
#     KO_DOCKER_REPO=<repo> GH_TOKEN=<token> \
#     .github/scripts/nightly/publish-prerelease.sh <dir>
#
# Used by .github/workflows/nightly.yaml.

set -o errexit -o nounset -o pipefail

[[ $# -eq 1 ]] || {
  echo "usage: GITHUB_REPOSITORY=<owner/repo> VERSION=<version> SHA=<sha> $0 <dir>" >&2
  exit 2
}
dir="$1"
repo="${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is required}"
version="${VERSION:?VERSION is required}"
sha="${SHA:?SHA is required}"
image_repo="${KO_DOCKER_REPO:-ghcr.io/agent-substrate/substrate}"
release_tag="nightly"

ROOT="$(git rev-parse --show-toplevel)"
# shellcheck source=hack/util/gh-retry.sh
source "${ROOT}/hack/util/gh-retry.sh"

tmpdir="$(mktemp -d)"
notes_file="${tmpdir}/notes.md"
errfile="${tmpdir}/err"
trap 'rm -rf "${tmpdir}"' EXIT

cat >"${notes_file}" <<EOF
Automated nightly build from \`main\` for early preview testing.

- **Version:** \`${version}\`
- **Commit:** \`${sha}\`
- **Images:** \`${image_repo}/<component>:${version}\`

> **Ephemeral / 30-day retention:** Nightly builds are best-effort, unsupported, and have no version-skew or rollback guarantees. Nightly images are **automatically deleted after 30 days** — do not pin production or long-lived clusters to a nightly tag. Use fresh test clusters and migrate to a formal release (\`vX.Y.Z\`) when available.

### Install images

From a checkout of \`${sha}\`, with Go, install the nightly images into the current kubectl context (see [Installing pre-built images](https://github.com/${repo}/blob/${sha}/cmd/ate-setup/commands.md#installing-pre-built-images) for the flags):

\`\`\`sh
git clone --depth 1 https://github.com/${repo}.git
cd substrate
git fetch --depth 1 origin ${sha} && git checkout ${sha}
go run ./cmd/ate-setup deploy ate-system \\
  --image-repo ${image_repo} --image-tag ${version} \\
  --storage-bucket-name=<bucket> \\
  --credential-provider='{"name":"k8s.io"}' \\
  --ingress-allowed-spiffe-ids=<SPIFFE IDs of your ingress clients>
\`\`\`

### Install \`kubectl-ate\`

Download the binary and matching \`.sha256\` file for your platform from the assets below, then verify and install:

\`\`\`sh
shasum -a 256 -c kubectl-ate-linux-amd64.sha256
install -m 0755 kubectl-ate-linux-amd64 ~/.local/bin/kubectl-ate
\`\`\`
EOF

release_exists=false
if gh_with_retries api "repos/${repo}/releases/tags/${release_tag}" --silent 2>"${errfile}"; then
  release_exists=true
elif ! grep -q 'HTTP 404' "${errfile}"; then
  echo "error: checking release ${release_tag}: $(<"${errfile}")" >&2
  exit 1
fi

if [[ "${release_exists}" == true ]]; then
  # Move the rolling non-semver "nightly" tag to the newly built commit.
  gh_with_retries api -X PATCH "repos/${repo}/git/refs/tags/${release_tag}" \
    -f "sha=${sha}" -F force=true >/dev/null
  gh_with_retries release edit "${release_tag}" \
    --repo "${repo}" \
    --title "Nightly ${version}" \
    --notes-file "${notes_file}" \
    --prerelease \
    --latest=false
  gh_with_retries release upload "${release_tag}" "${dir}"/* --repo "${repo}" --clobber
else
  gh_with_retries release create "${release_tag}" "${dir}"/* \
    --repo "${repo}" \
    --target "${sha}" \
    --title "Nightly ${version}" \
    --notes-file "${notes_file}" \
    --prerelease \
    --latest=false
fi
