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

# Hermetic unit tests for .github/scripts/nightly/prune-images.sh.

set -o errexit -o nounset -o pipefail

ROOT="$(git rev-parse --show-toplevel)"
PRUNE_SCRIPT="${ROOT}/.github/scripts/nightly/prune-images.sh"
IMAGES_GO="${ROOT}/cmd/ate-setup/internal/images/images.go"

tmpdir="$(mktemp -d)"
trap 'rm -rf "${tmpdir}"' EXIT

pass=0
fail=0

assert_eq() {
  local name="$1" got="$2" want="$3"
  if [[ "${got}" == "${want}" ]]; then
    echo "PASS: ${name}"
    pass=$((pass + 1))
  else
    echo "FAIL: ${name}: got '${got}', want '${want}'" >&2
    fail=$((fail + 1))
  fi
}

# Test 1: RELEASE_IMAGES in prune-images.sh stays in sync with images.go
# (uses POSIX-portable sed so it works under mawk, gawk, and macOS).
go_images="$(
  {
    sed -n '/^var released = \[\]string{/,/^}/p' "${IMAGES_GO}" \
      | sed -nE 's/^[[:space:]]*"([^"]+)".*/\1/p' \
      | sed 's|.*/||'
    sed -nE 's/^var EnvoyDataplane = DockerfileImage\{Name: *"([^"]+)".*/\1/p' "${IMAGES_GO}"
  } | sort
)"
script_images="$(
  sed -n '/^RELEASE_IMAGES=(/,/^)/p' "${PRUNE_SCRIPT}" \
    | sed -nE 's/^[[:space:]]+([a-z0-9-]+)[[:space:]]*$/\1/p' \
    | sort
)"
assert_eq "RELEASE_IMAGES matches cmd/ate-setup/internal/images/images.go" \
  "${script_images}" "${go_images}"

# Fake gh and docker binaries for hermetic pruning tests.
fakebin="${tmpdir}/bin"
mkdir -p "${fakebin}"

cat >"${fakebin}/gh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
# Handle: gh api [--paginate] <endpoint>  OR  gh api -X DELETE <endpoint>
shift # api
if [[ "${1:-}" == "-X" ]]; then
  method="$2"
  endpoint="$3"
  if [[ -n "${FAKE_FAIL_DELETE_ID:-}" && "${endpoint}" == */versions/"${FAKE_FAIL_DELETE_ID}" ]]; then
    echo "gh: simulated refusal (HTTP 400)" >&2
    exit 1
  fi
  echo "${method} ${endpoint}" >> "${FAKE_DELETE_LOG}"
  exit 0
fi
if [[ "${1:-}" == "--paginate" ]]; then
  shift
fi
endpoint="$1"
if [[ "${endpoint}" == *"versions"* ]]; then
  cat "${FAKE_VERSIONS_FILE}"
  exit 0
fi
echo "unexpected gh call: $*" >&2
exit 1
EOF
chmod +x "${fakebin}/gh"

cat >"${fakebin}/docker" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
# Expect: docker buildx imagetools inspect --raw <ref>
ref="${*: -1}"
digest="${ref##*@}"
echo "${digest}" >> "${FAKE_INSPECT_LOG}"
if [[ -n "${FAKE_FAIL_DIGEST:-}" && "${digest}" == "${FAKE_FAIL_DIGEST}" ]]; then
  echo "simulated registry error for ${digest}" >&2
  exit 1
fi
if [[ -n "${FAKE_EMPTY_DIGEST:-}" && "${digest}" == "${FAKE_EMPTY_DIGEST}" ]]; then
  exit 0
fi
jq -c --arg d "${digest}" '.[$d] // {}' "${FAKE_MANIFESTS_FILE}"
EOF
chmod +x "${fakebin}/docker"

# Test 2: Fast-path when no nightlies are expired (0 inspects, 0 deletes).
versions_none="${tmpdir}/versions_none.json"
cat >"${versions_none}" <<'EOF'
[
  {"id":1,"name":"sha256:rel1","created_at":"2026-10-01T00:00:00Z","metadata":{"container":{"tags":["v1.1.0"]}}},
  {"id":2,"name":"sha256:n1","created_at":"2026-12-20T00:00:00Z","metadata":{"container":{"tags":["v1.2.0-nightly.20261220.g1111111"]}}}
]
EOF
del_log="${tmpdir}/del2.log"
ins_log="${tmpdir}/ins2.log"
: >"${del_log}"
: >"${ins_log}"
(
  cd "${ROOT}"
  PATH="${fakebin}:${PATH}" \
  IMAGES="atelet" \
  CUTOFF_DATE="20261123" \
  MIN_KEEP="1" \
  FAKE_VERSIONS_FILE="${versions_none}" \
  FAKE_MANIFESTS_FILE="${tmpdir}/empty.json" \
  FAKE_DELETE_LOG="${del_log}" \
  FAKE_INSPECT_LOG="${ins_log}" \
    "${PRUNE_SCRIPT}" >/dev/null
)
assert_eq "fast-path performs 0 inspects when nothing expired" "$(wc -l <"${ins_log}" | tr -d ' ')" "0"
assert_eq "fast-path performs 0 deletes when nothing expired" "$(wc -l <"${del_log}" | tr -d ' ')" "0"

# Test 3: Expired nightly deletes unshared children FIRST, then index LAST,
# preserving:
#   - formal release (v1.1.0) and its shared child
#   - kept nightly (within MIN_KEEP) and its shared child
#   - version carrying both a nightly tag and a formal release tag
#   - old digest re-tagged with a fresh nightly tag (newest tag date >= cutoff)
versions_mix="${tmpdir}/versions_mix.json"
cat >"${versions_mix}" <<'EOF'
[
  {"id":10,"name":"sha256:rel_idx","created_at":"2026-10-01T00:00:00Z","metadata":{"container":{"tags":["v1.1.0"]}}},
  {"id":11,"name":"sha256:rel_amd64","created_at":"2026-10-01T00:00:00Z","metadata":{"container":{"tags":[]}}},
  {"id":20,"name":"sha256:dual_idx","created_at":"2026-10-02T00:00:00Z","metadata":{"container":{"tags":["v1.1.1","v1.2.0-nightly.20261002.gaaaaaaa"]}}},
  {"id":30,"name":"sha256:kept_idx","created_at":"2026-10-10T00:00:00Z","metadata":{"container":{"tags":["v1.2.0-nightly.20261010.gbbbbbbb"]}}},
  {"id":31,"name":"sha256:kept_arm64","created_at":"2026-10-10T00:00:00Z","metadata":{"container":{"tags":[]}}},
  {"id":35,"name":"sha256:retag_idx","created_at":"2026-10-01T00:00:00Z","metadata":{"container":{"tags":["v1.2.0-nightly.20261001.gddddddd","v1.2.0-nightly.20261222.geeeeeee"]}}},
  {"id":40,"name":"sha256:exp_idx","created_at":"2026-10-05T00:00:00Z","metadata":{"container":{"tags":["v1.2.0-nightly.20261005.gccccccc"]}}},
  {"id":41,"name":"sha256:exp_only_amd64","created_at":"2026-10-05T00:00:00Z","metadata":{"container":{"tags":[]}}},
  {"id":42,"name":"sha256:exp_only_arm64","created_at":"2026-10-05T00:00:00Z","metadata":{"container":{"tags":[]}}}
]
EOF
manifests_mix="${tmpdir}/manifests_mix.json"
cat >"${manifests_mix}" <<'EOF'
{
  "sha256:rel_idx":   {"schemaVersion":2,"manifests":[{"digest":"sha256:rel_amd64"}]},
  "sha256:dual_idx":  {"schemaVersion":2,"manifests":[]},
  "sha256:kept_idx":  {"schemaVersion":2,"manifests":[{"digest":"sha256:kept_arm64"}]},
  "sha256:retag_idx": {"schemaVersion":2,"manifests":[]},
  "sha256:exp_idx":   {"schemaVersion":2,"manifests":[{"digest":"sha256:exp_only_amd64"},{"digest":"sha256:exp_only_arm64"},{"digest":"sha256:rel_amd64"},{"digest":"sha256:kept_arm64"}]}
}
EOF
del_log3="${tmpdir}/del3.log"
ins_log3="${tmpdir}/ins3.log"
: >"${del_log3}"
: >"${ins_log3}"
(
  cd "${ROOT}"
  PATH="${fakebin}:${PATH}" \
  IMAGES="atelet" \
  CUTOFF_DATE="20261123" \
  MIN_KEEP="2" \
  FAKE_VERSIONS_FILE="${versions_mix}" \
  FAKE_MANIFESTS_FILE="${manifests_mix}" \
  FAKE_DELETE_LOG="${del_log3}" \
  FAKE_INSPECT_LOG="${ins_log3}" \
    "${PRUNE_SCRIPT}" >/dev/null
)
want_deletes=$'DELETE orgs/agent-substrate/packages/container/substrate%2Fatelet/versions/41\nDELETE orgs/agent-substrate/packages/container/substrate%2Fatelet/versions/42\nDELETE orgs/agent-substrate/packages/container/substrate%2Fatelet/versions/40'
assert_eq "deletes unshared children first, then index last (preserving re-tagged and shared)" \
  "$(cat "${del_log3}")" "${want_deletes}"

# Test 4: DRY_RUN=true deletes nothing.
del_log4="${tmpdir}/del4.log"
ins_log4="${tmpdir}/ins4.log"
: >"${del_log4}"
: >"${ins_log4}"
(
  cd "${ROOT}"
  PATH="${fakebin}:${PATH}" \
  IMAGES="atelet" \
  CUTOFF_DATE="20261123" \
  MIN_KEEP="2" \
  DRY_RUN="true" \
  FAKE_VERSIONS_FILE="${versions_mix}" \
  FAKE_MANIFESTS_FILE="${manifests_mix}" \
  FAKE_DELETE_LOG="${del_log4}" \
  FAKE_INSPECT_LOG="${ins_log4}" \
    "${PRUNE_SCRIPT}" >/dev/null
)
assert_eq "DRY_RUN=true performs 0 deletes" "$(wc -l <"${del_log4}" | tr -d ' ')" "0"

# Test 5: Fail closed if inspecting a protected formal release fails (0 deletes, non-zero exit).
del_log5="${tmpdir}/del5.log"
ins_log5="${tmpdir}/ins5.log"
: >"${del_log5}"
: >"${ins_log5}"
rc5=0
(
  cd "${ROOT}"
  PATH="${fakebin}:${PATH}" \
  IMAGES="atelet" \
  CUTOFF_DATE="20261123" \
  MIN_KEEP="2" \
  FAKE_FAIL_DIGEST="sha256:rel_idx" \
  FAKE_VERSIONS_FILE="${versions_mix}" \
  FAKE_MANIFESTS_FILE="${manifests_mix}" \
  FAKE_DELETE_LOG="${del_log5}" \
  FAKE_INSPECT_LOG="${ins_log5}" \
    "${PRUNE_SCRIPT}" >/dev/null 2>&1
) || rc5=$?
assert_eq "fails closed when protected manifest inspect fails" "$(( rc5 != 0 ))" "1"
assert_eq "deletes nothing on protected inspect failure" "$(wc -l <"${del_log5}" | tr -d ' ')" "0"

# Test 6: Fail closed if inspecting a protected formal release returns empty output with exit 0.
del_log6="${tmpdir}/del6.log"
ins_log6="${tmpdir}/ins6.log"
: >"${del_log6}"
: >"${ins_log6}"
rc6=0
(
  cd "${ROOT}"
  PATH="${fakebin}:${PATH}" \
  IMAGES="atelet" \
  CUTOFF_DATE="20261123" \
  MIN_KEEP="2" \
  FAKE_EMPTY_DIGEST="sha256:rel_idx" \
  FAKE_VERSIONS_FILE="${versions_mix}" \
  FAKE_MANIFESTS_FILE="${manifests_mix}" \
  FAKE_DELETE_LOG="${del_log6}" \
  FAKE_INSPECT_LOG="${ins_log6}" \
    "${PRUNE_SCRIPT}" >/dev/null 2>&1
) || rc6=$?
assert_eq "fails closed when protected inspect returns empty output" "$(( rc6 != 0 ))" "1"
assert_eq "deletes nothing on empty protected inspect output" "$(wc -l <"${del_log6}" | tr -d ' ')" "0"

# Test 7: If a child delete fails, keeps the index for retry, continues to the
# second image, and exits non-zero.
del_log7="${tmpdir}/del7.log"
ins_log7="${tmpdir}/ins7.log"
: >"${del_log7}"
: >"${ins_log7}"
rc7=0
(
  cd "${ROOT}"
  PATH="${fakebin}:${PATH}" \
  IMAGES="atelet,ateapi" \
  CUTOFF_DATE="20261123" \
  MIN_KEEP="2" \
  FAKE_FAIL_DELETE_ID="41" \
  FAKE_VERSIONS_FILE="${versions_mix}" \
  FAKE_MANIFESTS_FILE="${manifests_mix}" \
  FAKE_DELETE_LOG="${del_log7}" \
  FAKE_INSPECT_LOG="${ins_log7}" \
    "${PRUNE_SCRIPT}" >/dev/null 2>&1
) || rc7=$?
want_deletes7=$'DELETE orgs/agent-substrate/packages/container/substrate%2Fatelet/versions/42\nDELETE orgs/agent-substrate/packages/container/substrate%2Fateapi/versions/42'
assert_eq "exits non-zero when a child delete is refused" "$(( rc7 != 0 ))" "1"
assert_eq "keeps index on refused child delete and continues to next image" \
  "$(cat "${del_log7}")" "${want_deletes7}"

echo "Summary: ${pass} passed, ${fail} failed."
(( fail == 0 ))
