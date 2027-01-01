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

# Installs Agent Substrate by ate-setup on the kind cluster, with or without
# atenet-router, plus the counter demo of SANDBOX, for the BYO ingress suite
# (internal/e2e/byoingress). The suite's router holds ate-api-server's role
# ingress_router, and the workers admit that router.
#
#   .github/scripts/byo-ingress-e2e/install-ate-setup.sh SANDBOX ROUTERS
#
# ROUTERS is both or replacement. With both, atenet-router is
# installed too, and the workers admit the two routers: step 1 of a move to
# the suite's router. With replacement, atenet-router is not installed: a new
# install, or step 2 of a move, which rolls each WorkerPool.

set -o errexit -o nounset -o pipefail

sandbox="${1:?usage: install-ate-setup.sh gvisor|microvm both|replacement}"
routers="${2:?usage: install-ate-setup.sh gvisor|microvm both|replacement}"

case "${sandbox}" in
gvisor)
  demo=counter
  # No microVM worker runs, so the install stages no microVM assets.
  classes=gvisor
  ;;
microvm)
  demo=counter-microvm
  classes=gvisor,microvm
  ;;
*)
  echo "unknown sandbox ${sandbox}, want gvisor or microvm" >&2
  exit 1
  ;;
esac

# The suite runs its router as this ServiceAccount.
router=spiffe://cluster.local/ns/ate-e2e-byo-router/sa/byo-router

case "${routers}" in
both)
  # atenet-router admits the client of the e2e suites, as in pr-workflow.
  router_flags=(--ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/ate-e2e-router-client/sa/router-client)
  worker_ids="spiffe://cluster.local/ns/ate-system/sa/atenet-router,${router}"
  ;;
replacement)
  router_flags=(--no-atenet-router)
  worker_ids="${router}"
  ;;
*)
  echo "unknown routers ${routers}, want both or replacement" >&2
  exit 1
  ;;
esac

go run ./cmd/ate-setup --kind deploy ate-system \
  --e2e-tuning \
  "${router_flags[@]}" \
  "--sandbox-classes=${classes}" \
  '--credential-provider={"name":"k8s.io"}' \
  "--ingress-router-extra-spiffe-ids=${router}" \
  "--worker-ingress-router-spiffe-ids=${worker_ids}"
go run ./cmd/ate-setup --kind deploy demo "${demo}"
"$(dirname "$0")/wait-worker-rolls.sh" "--atunnel-client-identity=${worker_ids}"
