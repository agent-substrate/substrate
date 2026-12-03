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

"""Cluster values that workload manifests fill in, read the way
benchmarking/workloads/deploy.sh reads them. A workload hydrates its
manifests with string.Template(manifest).substitute({**cluster_values(), ...}),
which raises on a placeholder without a value."""

import subprocess

from util import run_no_check


def cluster_values() -> dict[str, str]:
    """OTLP_ENDPOINT: the address the control plane sends telemetry to, from
    the ate-otel-config ConfigMap. Raises RuntimeError if it can't be read,
    because a default would send actor telemetry to the wrong collector."""
    got = run_no_check(
        [
            "kubectl", "get", "configmap", "ate-otel-config", "--namespace=ate-system",
            "-o", "jsonpath={.data.OTEL_EXPORTER_OTLP_ENDPOINT}",
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    endpoint = got.stdout.strip() if got.returncode == 0 else ""
    if not endpoint:
        raise RuntimeError("cannot read OTEL_EXPORTER_OTLP_ENDPOINT from the ate-otel-config ConfigMap in ate-system")
    return {"OTLP_ENDPOINT": endpoint}
