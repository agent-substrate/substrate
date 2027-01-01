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

# Waits until each worker Deployment of the kind cluster holds the argument
# WORKER_ARG and has finished its rollout. ate-controller renders a new worker
# pod template a moment after its own rollout, so a rollout status alone can
# report the old template.
#
#   .github/scripts/byo-ingress-e2e/wait-worker-rolls.sh WORKER_ARG

set -o errexit -o nounset -o pipefail

want="${1:?usage: wait-worker-rolls.sh WORKER_ARG}"
context="kind-${KIND_CLUSTER_NAME:-kind}"
deadline=$((SECONDS + 900))

while :; do
  pools="$(kubectl --context "${context}" get deployments -A -l ate.dev/worker-pool -o json)"
  # Empty when at least one Deployment exists and each holds the argument.
  pending="$(jq -r --arg want "${want}" '
    if (.items | length) == 0 then "no worker Deployment"
    else .items[] | select([.spec.template.spec.containers[].args[]?] | index($want) | not)
      | .metadata.namespace + "/" + .metadata.name
    end' <<<"${pools}")"
  if [[ -z "${pending}" ]]; then
    break
  fi
  if ((SECONDS > deadline)); then
    echo "wait-worker-rolls.sh: ${want} is not in: ${pending}" >&2
    exit 1
  fi
  sleep 2
done

jq -r '.items[] | .metadata.namespace + " " + .metadata.name' <<<"${pools}" |
  while read -r namespace name; do
    kubectl --context "${context}" -n "${namespace}" rollout status "deployment/${name}" --timeout=15m
  done
