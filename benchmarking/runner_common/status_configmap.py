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

"""Status ConfigMap writer shared across benchmark runners."""

from kubernetes import client, config

STATUS_CONFIGMAP_NAMESPACE = "benchmarking"
STATUS_CONFIGMAP_TIMEOUT_SECONDS = 15
CONFIGMAP_MAX_BYTES = 1_048_576


def write_status_configmap(
    cm_name: str, status_json: str, stats_jsonl: str | None = None
) -> None:
    """Write status.json (and stats.jsonl when within 1 MiB) to a ConfigMap."""
    try:
        config.load_incluster_config()
    except config.ConfigException:
        try:
            config.load_kube_config()
        except config.ConfigException:
            raise RuntimeError("no Kubernetes credentials available") from None

    data = {"status.json": status_json}
    if stats_jsonl is not None:
        stats_bytes = len(stats_jsonl.encode("utf-8"))
        total_bytes = len(status_json.encode("utf-8")) + stats_bytes
        if total_bytes <= CONFIGMAP_MAX_BYTES:
            data["stats.jsonl"] = stats_jsonl
        else:
            print(
                f"Warning: omitting stats.jsonl from status ConfigMap {cm_name} "
                f"({stats_bytes} bytes; total {total_bytes} > {CONFIGMAP_MAX_BYTES})",
                flush=True,
            )

    v1 = client.CoreV1Api()
    body = client.V1ConfigMap(
        metadata=client.V1ObjectMeta(
            name=cm_name,
            namespace=STATUS_CONFIGMAP_NAMESPACE,
            labels={"app": "substrate-benchmark-runner"},
        ),
        data=data,
    )
    v1.create_namespaced_config_map(
        STATUS_CONFIGMAP_NAMESPACE,
        body,
        _request_timeout=STATUS_CONFIGMAP_TIMEOUT_SECONDS,
    )
