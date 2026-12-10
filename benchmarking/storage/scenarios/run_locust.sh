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
# Usage: run_locust.sh <out_dir> <duration> <tag> [locust_flags...]

set -o errexit -o nounset -o pipefail

out="${1:?usage: run_locust.sh <out_dir> <duration> <tag> [locust_flags...]}"
duration="${2:?usage: run_locust.sh <out_dir> <duration> <tag> [locust_flags...]}"
tag="${3:?usage: run_locust.sh <out_dir> <duration> <tag> [locust_flags...]}"
shift 3

ns="${LOCUST_NAMESPACE:-benchmarking}"
image="${LOCUST_IMAGE:-$(kubectl get deployment locust -n "${ns}" -o jsonpath='{.spec.template.spec.containers[0].image}')}"
if [[ -z "${image}" ]]; then
  echo "locust deployment not found in namespace ${ns}; deploy with: benchmarking/locust/deploy.sh --deploy --user-class storage" >&2
  exit 1
fi

pod="storage-runner-$(echo "${tag}" | tr '_' '-')-$$"
mkdir -p "${out}"

cleanup() {
  kubectl delete pod "${pod}" -n "${ns}" --ignore-not-found >/dev/null 2>&1 || true
}
trap cleanup EXIT

args_json="$(jq -cn \
  --arg duration "${duration}" \
  --arg tag "${tag}" \
  '["-u", "/app/runner.py",
    "-f", "/app/tests/storage.py,/app/shapes/storage_shape.py",
    "-u", "1",
    "-t", $duration,
    "--tag", $tag,
    "--name", $tag,
    "--no-cluster-facts",
    "--atelet-lag-s", "0",
    "--dest", "/tmp/out"] + $ARGS.positional' \
  --args -- "$@")"

kubectl get deployment locust -n "${ns}" -o json | jq \
  --arg pod "${pod}" \
  --arg ns "${ns}" \
  --arg image "${image}" \
  --argjson args "${args_json}" \
  '{
    apiVersion: "v1",
    kind: "Pod",
    metadata: {name: $pod, namespace: $ns},
    spec: {
      restartPolicy: "Never",
      serviceAccountName: (.spec.template.spec.serviceAccountName // "default"),
      tolerations: (.spec.template.spec.tolerations // []),
      nodeSelector: (.spec.template.spec.nodeSelector // {}),
      volumes: (.spec.template.spec.volumes | map(select(.name == "servicedns-ca" or .name == "podidentity"))),
      containers: [{
        name: "runner",
        image: $image,
        imagePullPolicy: "Always",
        command: ["python3"],
        args: $args,
        volumeMounts: (.spec.template.spec.containers[0].volumeMounts | map(select(.name == "servicedns-ca" or .name == "podidentity")))
      }]
    }
  }' | kubectl apply -f - >/dev/null

kubectl wait --for=condition=Ready "pod/${pod}" -n "${ns}" --timeout=120s >/dev/null 2>&1 || true
kubectl logs -f -n "${ns}" "${pod}" | tee "${out}/logs.txt"

phase=""
for _ in $(seq 1 30); do
  phase="$(kubectl get pod "${pod}" -n "${ns}" -o jsonpath='{.status.phase}')"
  if [[ "${phase}" == "Succeeded" || "${phase}" == "Failed" ]]; then
    break
  fi
  sleep 2
done

if [[ "${phase}" != "Succeeded" ]]; then
  echo "runner pod ${pod} finished with phase=${phase}" >&2
  exit 1
fi
