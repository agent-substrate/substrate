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

# Hermetic unit tests for .github/scripts/nightly/plan-nightly.sh and
# .github/scripts/upgrade-e2e/pick-from.sh (-dev handling).

set -o errexit -o nounset -o pipefail

ROOT="$(git rev-parse --show-toplevel)"
PLAN_SCRIPT="${ROOT}/.github/scripts/nightly/plan-nightly.sh"
PICK_SCRIPT="${ROOT}/.github/scripts/upgrade-e2e/pick-from.sh"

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

# Set up a fake gh CLI returning canned check-suites / check-runs JSON.
# When FAKE_GREEN_SHA is set, only that commit returns green; other commits
# return FAKE_SUITES_FILE / FAKE_RUNS_FILE (or empty suites).
fakebin="${tmpdir}/bin"
mkdir -p "${fakebin}"
cat >"${fakebin}/gh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
# Expect: gh api <endpoint> [--paginate]
shift # api
endpoint="$1"
case "${endpoint}" in
  *check-suites*)
    if [[ -n "${FAKE_GREEN_SHA:-}" && "${endpoint}" == *"/${FAKE_GREEN_SHA}/"* ]]; then
      cat "${FAKE_GREEN_SUITES_FILE}"
    else
      cat "${FAKE_SUITES_FILE}"
    fi
    ;;
  *check-runs*)
    if [[ -n "${FAKE_GREEN_SHA:-}" && "${endpoint}" == *"/${FAKE_GREEN_SHA}/"* ]]; then
      cat "${FAKE_GREEN_RUNS_FILE}"
    else
      cat "${FAKE_RUNS_FILE}"
    fi
    ;;
  *)
    echo "unexpected gh api call: ${endpoint}" >&2
    exit 1
    ;;
esac
EOF
chmod +x "${fakebin}/gh"

# Create a scratch git repo with hack/util/gh-retry.sh copied in.
repo="${tmpdir}/repo"
mkdir -p "${repo}/hack/util"
cp "${ROOT}/hack/util/gh-retry.sh" "${repo}/hack/util/gh-retry.sh"
git -C "${repo}" init -q -b main
git -C "${repo}" config user.name "Test"
git -C "${repo}" config user.email "test@example.com"

echo "init" >"${repo}/file.txt"
git -C "${repo}" add .
git -C "${repo}" commit -q -m "initial"
git -C "${repo}" tag v0.6.0

# Cut release-1.1 with a unique commit and tag v1.1.0.
git -C "${repo}" checkout -q -b release-1.1
echo "rel" >"${repo}/rel.txt"
git -C "${repo}" add rel.txt
git -C "${repo}" commit -q -m "release-1.1 commit"
git -C "${repo}" tag v1.1.0

# Advance main without a -dev tag yet.
git -C "${repo}" checkout -q main
echo "main1" >"${repo}/main.txt"
git -C "${repo}" add main.txt
git -C "${repo}" commit -q -m "main commit 1"
main_sha="$(git -C "${repo}" rev-parse --short=7 HEAD)"

# Test 1: Fallback to release-1.1 -> v1.2.0-nightly when no -dev tag on main.
out1="${tmpdir}/out1"
(
  cd "${repo}"
  PATH="${fakebin}:${PATH}" \
  NIGHTLY_DATE="20261217" \
  SKIP_CI_CHECK="true" \
  GITHUB_OUTPUT="${out1}" \
    "${PLAN_SCRIPT}" >/dev/null
)
assert_eq "fallback derives v1.2.0-nightly from release-1.1" \
  "$(grep '^version=' "${out1}")" \
  "version=v1.2.0-nightly.20261217.g${main_sha}"
assert_eq "SKIP_CI_CHECK sets should_publish=true" \
  "$(grep '^should_publish=' "${out1}")" \
  "should_publish=true"

# Tag main with v1.2.0-dev and advance one commit.
git -C "${repo}" tag v1.2.0-dev
echo "main2" >"${repo}/main.txt"
git -C "${repo}" add main.txt
git -C "${repo}" commit -q -m "main commit 2"
main_sha2="$(git -C "${repo}" rev-parse --short=7 HEAD)"

# Test 2: Green pr-workflow + upgrade-e2e -> should_publish=true using v1.2.0-dev tag.
suites_green="${tmpdir}/suites_green.json"
runs_green="${tmpdir}/runs_green.json"
cat >"${suites_green}" <<'EOF'
{"check_suites":[
  {"id":10,"app":{"slug":"github-actions"},"head_branch":"main","status":"completed","conclusion":"success"},
  {"id":20,"app":{"slug":"github-actions"},"head_branch":"main","status":"completed","conclusion":"success"}
]}
EOF
cat >"${runs_green}" <<'EOF'
{"check_runs":[
  {"id":101,"name":"ci / run-tests","status":"completed","conclusion":"success","check_suite":{"id":10}},
  {"id":102,"name":"ci / verify","status":"completed","conclusion":"success","check_suite":{"id":10}},
  {"id":103,"name":"ci / e2e-test","status":"completed","conclusion":"success","check_suite":{"id":10}},
  {"id":201,"name":"Plan upgrade lanes","status":"completed","conclusion":"success","check_suite":{"id":20}},
  {"id":202,"name":"Upgrade e2e (newest-tag, gvisor)","status":"completed","conclusion":"success","check_suite":{"id":20}}
]}
EOF

out2="${tmpdir}/out2"
(
  cd "${repo}"
  PATH="${fakebin}:${PATH}" \
  FAKE_SUITES_FILE="${suites_green}" \
  FAKE_RUNS_FILE="${runs_green}" \
  NIGHTLY_DATE="20261217" \
  GITHUB_OUTPUT="${out2}" \
    "${PLAN_SCRIPT}" >/dev/null
)
assert_eq "v1.2.0-dev tag on main produces expected version" \
  "$(grep '^version=' "${out2}")" \
  "version=v1.2.0-nightly.20261217.g${main_sha2}"
assert_eq "green CI suites set should_publish=true" \
  "$(grep '^should_publish=' "${out2}")" \
  "should_publish=true"

# Test 3: Failed upgrade-e2e -> should_publish=false (exit 0).
suites_red="${tmpdir}/suites_red.json"
cat >"${suites_red}" <<'EOF'
{"check_suites":[
  {"id":10,"app":{"slug":"github-actions"},"head_branch":"main","status":"completed","conclusion":"success"},
  {"id":20,"app":{"slug":"github-actions"},"head_branch":"main","status":"completed","conclusion":"failure"}
]}
EOF

out3="${tmpdir}/out3"
(
  cd "${repo}"
  PATH="${fakebin}:${PATH}" \
  FAKE_SUITES_FILE="${suites_red}" \
  FAKE_RUNS_FILE="${runs_green}" \
  NIGHTLY_DATE="20261217" \
  GITHUB_OUTPUT="${out3}" \
    "${PLAN_SCRIPT}" >/dev/null
)
assert_eq "failed upgrade-e2e sets should_publish=false" \
  "$(grep '^should_publish=' "${out3}")" \
  "should_publish=false"

# Test 4: When HEAD has no upgrade-e2e yet (e.g. merged between 05:23 and 07:00
# UTC), plan-nightly.sh walks back and picks the previous green commit.
prev_green_full_sha="$(git -C "${repo}" rev-parse HEAD)"
echo "main3" >"${repo}/main.txt"
git -C "${repo}" add main.txt
git -C "${repo}" commit -q -m "main commit 3 (merged after upgrade-e2e)"

suites_empty="${tmpdir}/suites_empty.json"
runs_empty="${tmpdir}/runs_empty.json"
echo '{"check_suites":[]}' >"${suites_empty}"
echo '{"check_runs":[]}' >"${runs_empty}"

out_walk="${tmpdir}/out_walk"
(
  cd "${repo}"
  PATH="${fakebin}:${PATH}" \
  FAKE_GREEN_SHA="${prev_green_full_sha}" \
  FAKE_GREEN_SUITES_FILE="${suites_green}" \
  FAKE_GREEN_RUNS_FILE="${runs_green}" \
  FAKE_SUITES_FILE="${suites_empty}" \
  FAKE_RUNS_FILE="${runs_empty}" \
  NIGHTLY_DATE="20261217" \
  GITHUB_OUTPUT="${out_walk}" \
    "${PLAN_SCRIPT}" >/dev/null
)
assert_eq "walks back to previous green commit when HEAD lacks upgrade-e2e" \
  "$(grep '^sha=' "${out_walk}")" \
  "sha=${prev_green_full_sha}"
assert_eq "walked-back commit produces its own version" \
  "$(grep '^version=' "${out_walk}")" \
  "version=v1.2.0-nightly.20261217.g${main_sha2}"
assert_eq "walked-back green commit sets should_publish=true" \
  "$(grep '^should_publish=' "${out_walk}")" \
  "should_publish=true"

# Test 5: pick-from.sh ignores v1.2.0-dev on main and still picks v1.1.0.
out4="${tmpdir}/out4"
(
  cd "${repo}"
  FROM="" TO="main" EVENT="schedule" GITHUB_OUTPUT="${out4}" \
    "${PICK_SCRIPT}" >/dev/null
)
picked_from="$(grep '^targets=' "${out4}" | sed 's/^targets=//' | jq -r '.[0].from')"
assert_eq "pick-from.sh ignores v1.2.0-dev and picks v1.1.0" \
  "${picked_from}" \
  "v1.1.0"

echo "Summary: ${pass} passed, ${fail} failed."
(( fail == 0 ))
