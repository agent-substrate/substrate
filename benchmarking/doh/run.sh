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

# Measures how many DNS over HTTPS requests the egress gateway answers, with a
# client that talks to it directly. See README.md.
#
# Usage:
#   run.sh setup                 Create the benchmark actor and its credential.
#   run.sh load LABEL NAME CONNECTIONS IN_FLIGHT DURATION
#                                One run; prints a JSON line with the load
#                                result and the CPU the gateway and the
#                                cluster's DNS used.
#   run.sh cache on|off          Turn the gateway's policy cache on (5s) or
#                                off, and restart the gateway.
#   run.sh all [-n REPEATS] [-o DIR]
#                                Every case in README.md with the cache on,
#                                then off. Puts the cache back when it exits.
#   run.sh table DIR             Print the medians of the runs in DIR.
#
# The cluster comes from KUBECONFIG and KUBECTL_CONTEXT. KO_DOCKER_REPO must
# name a registry the cluster pulls from. DOHBENCH_NODE_SELECTOR, a JSON
# object such as {"ate.dev/dohbench":"true"}, places the load pod; the pod
# tolerates a taint with the key ate.dev/dohbench.

set -o errexit -o nounset -o pipefail

ROOT="$(git rev-parse --show-toplevel)"
HERE="${ROOT}/benchmarking/doh"
cd "${ROOT}"

NAMESPACE=doh-bench
SYSTEM_NAMESPACE="${SYSTEM_NAMESPACE:-ate-system}"
ATESPACE=ate-demo-egress
ACTOR=doh-bench
GATEWAY="atenet-egress.${SYSTEM_NAMESPACE}.svc:443"
ALLOWED_NAME=kubernetes.default.svc.cluster.local.
BLOCKED_NAME=blocked.example.

k() {
  kubectl ${KUBECTL_CONTEXT:+--context "${KUBECTL_CONTEXT}"} "$@"
}

ate() {
  go run ./cmd/kubectl-ate ${KUBECTL_CONTEXT:+--context "${KUBECTL_CONTEXT}"} "$@"
}

# The benchmark actor exists so the gateway's "actor is placed on a worker"
# check passes. The credential is signed by the cluster's actor-identity CA,
# as ate-api-server signs the one atunnel uses.
setup() {
  k create namespace "${NAMESPACE}" --dry-run=client -o yaml | k apply -f -

  ate suspend actor "${ACTOR}" -a "${ATESPACE}" >/dev/null 2>&1 || true
  ate delete actor "${ACTOR}" -a "${ATESPACE}" >/dev/null 2>&1 || true
  ate create actor "${ACTOR}" -a "${ATESPACE}" --template egress
  ate create egress-policy "${ACTOR}" -a "${ATESPACE}" -f "${HERE}/egress-policy.yaml"
  ate resume actor "${ACTOR}" -a "${ATESPACE}"

  local tmp
  tmp="$(mktemp -d)"
  k -n "${SYSTEM_NAMESPACE}" get secret actor-id-ca-pool -o jsonpath='{.data.pool}' | base64 -d >"${tmp}/pool"
  go run ./benchmarking/doh/cmd/dohbench mint --ca-pool "${tmp}/pool" \
    --atespace "${ATESPACE}" --actor "${ACTOR}" --lifetime 12h >"${tmp}/credential-bundle.pem"
  k -n "${NAMESPACE}" create secret generic dohbench-actor-credential \
    --from-file=credential-bundle.pem="${tmp}/credential-bundle.pem" --dry-run=client -o yaml | k apply -f -
  rm -rf "${tmp}"
}

# pods_cpu prints the CPU seconds the pods matching a label selector have
# used, from the kubelet's cAdvisor metrics. With a container name it counts
# that container alone.
pods_cpu() {
  local namespace="$1" selector="$2" container="${3:-}"
  local total=0 pod node used
  while read -r pod node; do
    [[ -n "${pod}" ]] || continue
    used="$(k get --raw "/api/v1/nodes/${node}/proxy/metrics/cadvisor" |
      awk -v pod="${pod}" -v namespace="${namespace}" -v container="${container}" '
        /^container_cpu_usage_seconds_total/ && index($0, "pod=\"" pod "\"") && index($0, "namespace=\"" namespace "\"") {
          if (container != "" && !index($0, "container=\"" container "\"")) next
          if (container == "" && (index($0, "container=\"\"") || index($0, "container=\"POD\""))) next
          sum += $(NF-1)
        }
        END { print sum + 0 }')"
    total="$(awk -v a="${total}" -v b="${used}" 'BEGIN { print a + b }')"
  done < <(k -n "${namespace}" get pod -l "${selector}" --field-selector=status.phase=Running -o json |
    jq -r '.items[] | select(.metadata.deletionTimestamp == null) | "\(.metadata.name) \(.spec.nodeName)"')
  echo "${total}"
}

# cpu_snapshot prints "envoy ext-proc dns": the CPU seconds of the gateway's
# two containers and of the cluster's DNS pods.
cpu_snapshot() {
  echo "$(pods_cpu "${SYSTEM_NAMESPACE}" app=atenet-egress envoy) $(pods_cpu "${SYSTEM_NAMESPACE}" app=atenet-egress ext-proc) $(pods_cpu kube-system k8s-app=kube-dns)"
}

load() {
  local label="$1" name="$2" connections="$3" in_flight="$4" duration="$5"
  local job
  job="dohbench-$(date +%s)"
  k -n "${NAMESPACE}" delete job -l app=dohbench --ignore-not-found >/dev/null

  local node_selector="${DOHBENCH_NODE_SELECTOR:-}"
  if [[ -z "${node_selector}" ]]; then
    node_selector='{}'
  fi

  local before after
  before="$(cpu_snapshot)"
  # shellcheck disable=SC2016 # envsubst takes the variable names literally.
  JOB_NAME="${job}" GATEWAY="${GATEWAY}" QUERY_NAME="${name}" CONNECTIONS="${connections}" \
    IN_FLIGHT="${in_flight}" DURATION="${duration}" NODE_SELECTOR="${node_selector}" \
    envsubst '${JOB_NAME} ${GATEWAY} ${QUERY_NAME} ${CONNECTIONS} ${IN_FLIGHT} ${DURATION} ${NODE_SELECTOR}' <"${HERE}/job.yaml.tmpl" |
    hack/run-tool.sh ko resolve -f - | k apply -f - >/dev/null
  # Something removes the finished pod soon after it exits, so follow its
  # output while it runs.
  local out
  out="$(mktemp)"
  k -n "${NAMESPACE}" wait --for=create pod -l "job-name=${job}" --timeout=120s >/dev/null
  k -n "${NAMESPACE}" wait --for=jsonpath='{.status.phase}'=Running pod -l "job-name=${job}" --timeout=300s >/dev/null
  k -n "${NAMESPACE}" logs -f "job/${job}" >"${out}" 2>&1 || true
  if ! k -n "${NAMESPACE}" wait --for=condition=complete "job/${job}" --timeout=120s >/dev/null; then
    cat "${out}" >&2
    echo "load job ${job} did not complete" >&2
    return 1
  fi
  # The kubelet refreshes its CPU counters every 10 to 15 seconds. The
  # gateway is idle now, so waiting loses nothing and reads the whole run.
  sleep "${DOHBENCH_SETTLE_SECONDS:-20}"
  after="$(cpu_snapshot)"

  tail -1 "${out}" |
    jq -c --arg label "${label}" --arg cache "$(cache_is)" --arg before "${before}" --arg after "${after}" '
        ($before | split(" ") | map(tonumber)) as $b
        | ($after | split(" ") | map(tonumber)) as $a
        | {label: $label, cache: $cache} + . + {
            envoyCPUSeconds: ($a[0] - $b[0]),
            extProcCPUSeconds: ($a[1] - $b[1]),
            dnsCPUSeconds: ($a[2] - $b[2])
          }'
  rm -f "${out}"
}

cache_on='"cache_ttl":"5s"}'
cache_off='"cache_ttl":"0s"}'

# cache_is prints "on" or "off": whether the gateway answers DNS from a stored
# policy without calling ext_proc.
cache_is() {
  if k -n "${SYSTEM_NAMESPACE}" get configmap atenet-egress -o json |
    jq -e --arg off "\"stage\":\"lookup\",${cache_off}" '.data["envoy.yaml"] | contains($off)' >/dev/null; then
    echo off
  else
    echo on
  fi
}

# set_cache switches the policy cache of the egress PEP and of the DNS lookup
# stage together, as ate-setup's --egress-pep-cache-ttl does.
set_cache() {
  local want="$1" from="${cache_off}" to="${cache_on}"
  if [[ "$(cache_is)" == "${want}" ]]; then
    return
  fi
  if [[ "${want}" == off ]]; then
    from="${cache_on}" to="${cache_off}"
  fi
  k -n "${SYSTEM_NAMESPACE}" get configmap atenet-egress -o json |
    jq --arg from "${from}" --arg to "${to}" '.data["envoy.yaml"] |= gsub($from; $to; "g")' |
    jq --arg from "${from}" 'if (.data["envoy.yaml"] | contains($from)) then error("cache setting not replaced") else . end' |
    k apply -f - >/dev/null
  k -n "${SYSTEM_NAMESPACE}" rollout restart deploy/atenet-egress >/dev/null
  k -n "${SYSTEM_NAMESPACE}" rollout status deploy/atenet-egress --timeout=300s >/dev/null
  # Until the kubelet reports the new pod's CPU counters, a run would start
  # from a reading of zero.
  sleep "${DOHBENCH_SETTLE_SECONDS:-20}"
}

# all runs every case: a blocked and an allowed name at each load, with the
# cache on and then off.
all() {
  local repeats=3 out
  out="benchmarking/doh/runs/$(date -u +%Y%m%dT%H%M%SZ)"
  local OPTIND opt
  while getopts "n:o:" opt; do
    case "${opt}" in
      n) repeats="${OPTARG}" ;;
      o) out="${OPTARG}" ;;
      *) exit 2 ;;
    esac
  done
  mkdir -p "${out}"
  local duration="${DOHBENCH_DURATION:-30s}"
  local loads="${DOHBENCH_LOADS:-1x1 1x64 16x64 32x64 64x64}"

  local original
  original="$(cache_is)"
  # shellcheck disable=SC2064 # expand now: the cache state to put back.
  trap "set_cache '${original}' || true" EXIT

  local cache repeat shape label name
  for cache in on off; do
    set_cache "${cache}"
    for repeat in $(seq 1 "${repeats}"); do
      for shape in ${loads}; do
        for label in blocked allowed; do
          name="${BLOCKED_NAME}"
          if [[ "${label}" == allowed ]]; then
            name="${ALLOWED_NAME}"
          fi
          echo "=== cache ${cache}, repeat ${repeat}: ${label} ${shape}" >&2
          load "${label}" "${name}" "${shape%x*}" "${shape#*x}" "${duration}" | tee -a "${out}/results.jsonl"
        done
      done
    done
  done
  table "${out}" | tee "${out}/summary.md"
}

# table prints the median of each case's runs as a Markdown table.
table() {
  local dir="$1"
  jq -rs '
    def median: sort | if length == 0 then 0 else .[(length - 1) / 2 | floor] end;
    def r(n): . * pow(10; n) | round / pow(10; n);
    "| cache | name | connections x in flight | lookups/s | p50 ms | p99 ms | Envoy CPU (cores) | ext-proc CPU (cores) | cluster DNS CPU (cores) | Envoy µs/lookup | client CPU (cores of N) | not 200 | errors |",
    "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    (group_by([.cache, .label, .connections, .inFlight])
     | sort_by([(.[0].cache != "on"), (.[0].label != "blocked"), .[0].connections, .[0].inFlight])
     | .[]
     # Only a 200 carries a DNS answer.
     | (map((.statuses["200"] // 0) / .seconds) | median) as $rps
     # The CPU counters cover the warm-up too, which runs the same load.
     | (map(.envoyCPUSeconds / (.seconds + .warmupSeconds)) | median) as $envoy
     | "| \(.[0].cache) | \(.[0].label) | \(.[0].connections) x \(.[0].inFlight) | \($rps | round) | \(map(.p50Micros) | median / 1000 | r(2)) | \(map(.p99Micros) | median / 1000 | r(2)) | \($envoy | r(2)) | \(map(.extProcCPUSeconds / (.seconds + .warmupSeconds)) | median | r(2)) | \(map(.dnsCPUSeconds / (.seconds + .warmupSeconds)) | median | r(2)) | \(if $rps > 0 then ($envoy * 1e6 / $rps | round) else 0 end) | \(map(.clientCPUSeconds / .seconds) | median | r(2)) of \(.[0].clientCPUs) | \(map(.requests - (.statuses["200"] // 0)) | add) | \(map(.errors) | add) |")
  ' "${dir}/results.jsonl"
}

case "${1:-}" in
  setup) setup ;;
  load) shift; load "$@" ;;
  cache) set_cache "${2:?on or off}" ;;
  all) shift; all "$@" ;;
  table) table "${2:?results directory}" ;;
  *)
    sed -n '17,37p' "$0" | sed 's/^# \{0,1\}//'
    exit 1
    ;;
esac
