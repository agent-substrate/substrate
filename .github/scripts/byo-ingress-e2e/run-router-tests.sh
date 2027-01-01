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

# Sends five ingress tests of the networking suite through the router copy that
# the BYO ingress suite left: a GET, HTTP/2 to an HTTP/1.1 actor, CONNECT to
# another port, gRPC, and WebSocket. With the argument built-in, the tests go
# through atenet-router.
#
#   .github/scripts/byo-ingress-e2e/run-router-tests.sh [built-in]

set -o errexit -o nounset -o pipefail

case "${1:-}" in
built-in)
  unset E2E_INGRESS_ROUTER_NAMESPACE E2E_INGRESS_ROUTER_SERVICE
  ;;
"")
  # Without the two variables the tests reach atenet-router, not the copy.
  : "${E2E_INGRESS_ROUTER_NAMESPACE:?}" "${E2E_INGRESS_ROUTER_SERVICE:?}"
  ;;
*)
  echo "unknown argument ${1}, want built-in or none" >&2
  exit 1
  ;;
esac

tests=(TestActorDirectAccess TestIngressProtocolDowngrade TestActorArbitraryPortAccess TestIngressGRPC TestWebsocketIngressPing)
pattern="^($(
  IFS='|'
  echo "${tests[*]}"
))\$"

hack/run-e2e-kind.sh ./internal/e2e/suites/networking -run "${pattern}" -args --no-color --preview=""

# go test passes when a name of the pattern matches no test. In CI, where
# hack/run-e2e.sh writes the record of the run, that record must hold a pass
# of each test.
if [[ -n "${E2E_JUNIT_FILE:-}" ]]; then
  events="${E2E_JUNIT_FILE%.xml}.json"
  for name in "${tests[@]}"; do
    if ! grep -q -E "\"Action\":\"pass\".*\"Test\":\"${name}\"" "${events}"; then
      echo "run-router-tests.sh: ${events} has no pass event of ${name}" >&2
      exit 1
    fi
  done
fi
