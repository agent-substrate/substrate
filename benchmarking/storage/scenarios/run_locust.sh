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

# Runs the Locust storage benchmark (storage.py + storage_shape.py) in a
# one-shot pod using the deployed locust image and pod-identity volumes
# (see benchmarking/locust/deploy.sh --user-class storage).
#
# Usage: run_locust.sh <out_dir|gs://...> <duration> <tag> [locust_flags...]
# Env: LOCUST_NAMESPACE (default benchmarking), LOCUST_IMAGE (optional image
#   override).

set -o errexit -o nounset -o pipefail

out="${1:?usage: run_locust.sh <out_dir|gs://...> <duration> <tag> [locust_flags...]}"
duration="${2:?usage: run_locust.sh <out_dir|gs://...> <duration> <tag> [locust_flags...]}"
tag="${3:?usage: run_locust.sh <out_dir|gs://...> <duration> <tag> [locust_flags...]}"
shift 3

ns="${LOCUST_NAMESPACE:-benchmarking}"
pod=""
pod_created=0
pod_finished=0
tmp_log=""
err_file=""
last_file=""

cleanup() {
  local rc=$?
  rm -f "${err_file}" "${last_file}"
  if [[ "${pod_created}" -eq 1 ]]; then
    if [[ "${pod_finished}" -eq 1 ]]; then
      kubectl delete pod "${pod}" -n "${ns}" --ignore-not-found >/dev/null 2>&1 || true
    else
      echo "leaving unfinished runner pod ${pod} in namespace ${ns}" >&2
      echo "delete it with: kubectl delete pod ${pod} -n ${ns}" >&2
      echo "deleting a running pod stops boomer-worker before cleanup and may leave storage-* actors in atespace benchmark" >&2
    fi
  fi
  if [[ -n "${tmp_log}" ]]; then
    if [[ "${rc}" -eq 0 ]]; then
      rm -f "${tmp_log}"
    else
      echo "kept run log at ${tmp_log}" >&2
    fi
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

err_file="$(mktemp)"
last_file="$(mktemp)"
if ! deploy_json="$(kubectl get deployment locust -n "${ns}" -o json 2>"${err_file}")"; then
  deploy_err="$(cat "${err_file}")"
  if [[ "${deploy_err}" == *"NotFound"* ]]; then
    echo "locust deployment not found in namespace ${ns}; deploy with: benchmarking/locust/deploy.sh --deploy --user-class storage" >&2
  else
    echo "failed to get locust deployment in namespace ${ns}: ${deploy_err}" >&2
  fi
  exit 1
fi

image="${LOCUST_IMAGE:-$(printf '%s' "${deploy_json}" | jq -r '.spec.template.spec.containers[0].image // ""')}"
if [[ -z "${image}" ]]; then
  echo "could not determine locust image from deployment/locust in namespace ${ns}" >&2
  exit 1
fi

safe_tag="$(printf '%s' "${tag}" | tr '[:upper:]_' '[:lower:]-' | tr -cd 'a-z0-9-')"
safe_tag="${safe_tag:0:40}"
pod="storage-runner-${safe_tag}-$$"

if [[ "${out}" == gs://* ]]; then
  tmp_log="$(mktemp)"
  log_file="${tmp_log}"
else
  mkdir -p "${out}"
  log_file="${out}/logs.txt"
  : > "${log_file}"
fi

# Without --dest, runner.py skips uploads.
args_json="$(jq -cn \
  --arg duration "${duration}" \
  --arg tag "${tag}" \
  --arg out "${out}" \
  '["-u", "/app/runner.py",
    "-f", "/app/tests/storage.py,/app/shapes/storage_shape.py",
    "-u", "1",
    "-t", $duration,
    "--tag", $tag,
    "--name", $tag,
    "--no-cluster-facts",
    "--no-phase-breakdown",
    "--atelet-lag-s", "0"]
    + (if $out | startswith("gs://") then ["--dest", $out] else [] end)
    + $ARGS.positional' \
  --args -- ${1+"$@"})"

default_node_selector='{}'
infra_nodes="$(kubectl get nodes -l bench-role=infra -o name)"
if [[ -n "${infra_nodes}" ]]; then
  default_node_selector='{"bench-role":"infra"}'
fi

printf '%s' "${deploy_json}" | jq \
  --arg pod "${pod}" \
  --arg ns "${ns}" \
  --arg image "${image}" \
  --argjson args "${args_json}" \
  --argjson default_node_selector "${default_node_selector}" \
  '{
    apiVersion: "v1",
    kind: "Pod",
    metadata: {name: $pod, namespace: $ns},
    spec: {
      restartPolicy: "Never",
      serviceAccountName: (.spec.template.spec.serviceAccountName // "default"),
      tolerations: (.spec.template.spec.tolerations // []),
      nodeSelector: (
        (.spec.template.spec.nodeSelector // {}) as $sel
        | if ($sel | length) > 0 then $sel else $default_node_selector end
      ),
      volumes: ((.spec.template.spec.volumes // []) | map(select(.name == "servicedns-ca" or .name == "podidentity"))),
      containers: [{
        name: "runner",
        image: $image,
        imagePullPolicy: (.spec.template.spec.containers[0].imagePullPolicy // "Always"),
        command: ["python3"],
        args: $args,
        env: (.spec.template.spec.containers[0].env // []),
        resources: {
          requests: {cpu: "250m", memory: "256Mi"}
        },
        volumeMounts: ((.spec.template.spec.containers[0].volumeMounts // []) | map(select(.name == "servicedns-ca" or .name == "podidentity")))
      }]
    }
  }' | kubectl create -f - >/dev/null
pod_created=1

# Wait up to 120s for the pod to start or exit.
phase=""
for i in $(seq 1 61); do
  phase="$(kubectl get pod "${pod}" -n "${ns}" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  case "${phase}" in
    Running|Succeeded|Failed) break ;;
  esac
  if [[ "${i}" -lt 61 ]]; then
    sleep 2
  fi
done

if [[ "${phase}" != "Running" && "${phase}" != "Succeeded" && "${phase}" != "Failed" ]]; then
  echo "runner pod ${pod} did not start within 120s (phase=${phase:-unknown})" >&2
  kubectl describe pod "${pod}" -n "${ns}" >&2 || true
  exit 1
fi

# Appends the pod's log to log_file, starting after the last line already
# there. It uses the timestamps in the log, so the local clock doesn't matter.
# --since-time has a resolution of one second, so awk drops the repeated lines.
append_logs() {
  local last
  last="$(cat "${last_file}")"
  kubectl logs --timestamps ${last:+--since-time="${last}"} "$@" -n "${ns}" "${pod}" \
    | awk -v last="${last}" -v last_file="${last_file}" '
        !/^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T/ { print; fflush(); next }
        $1 <= last { next }
        {
          print $1 > last_file
          close(last_file)
          sub(/^[^ ]+ ?/, "")
          print
          fflush()
        }' \
    | tee -a "${log_file}"
}

# Stream logs and reconnect on apiserver stream drops until the pod exits.
missing=0
while true; do
  append_logs -f || true

  if phase="$(kubectl get pod "${pod}" -n "${ns}" -o jsonpath='{.status.phase}' 2>"${err_file}")"; then
    missing=0
  else
    pod_err="$(cat "${err_file}")"
    phase=""
    if [[ "${pod_err}" == *"NotFound"* ]]; then
      echo "runner pod ${pod} disappeared: ${pod_err}" >&2
      pod_created=0
      break
    fi
    missing=$((missing + 1))
    if [[ "${missing}" -ge 30 ]]; then
      echo "lost contact with runner pod ${pod}: ${pod_err}" >&2
      break
    fi
  fi

  if [[ "${phase}" == "Succeeded" || "${phase}" == "Failed" ]]; then
    # The stream can end before the last lines arrive, so always read the rest.
    for _ in 1 2 3 4 5; do
      if append_logs; then
        pod_finished=1
        break
      fi
      sleep 2
    done
    if [[ "${pod_finished}" -eq 0 ]]; then
      echo "could not read the end of the logs of runner pod ${pod}" >&2
    fi
    break
  fi
  sleep 2
done

if [[ "${phase}" != "Succeeded" ]]; then
  echo "runner pod ${pod} finished with phase=${phase:-unknown}" >&2
  exit 1
fi

if ! grep -Eq 'summary[[:space:]]+StorageRunDone[[:space:]]+[1-9][0-9]*[[:space:]]+0\(0\.00%\)' "${log_file}"; then
  echo "storage benchmark did not complete cleanly (no passing StorageRunDone in logs)" >&2
  exit 1
fi
