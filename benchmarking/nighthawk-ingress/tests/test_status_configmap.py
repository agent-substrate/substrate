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

"""Unit tests for benchmarking/runner_common/status_configmap.py."""

import sys
from pathlib import Path
from unittest import mock

import pytest
from kubernetes import client, config

_BENCH_DIR = Path(__file__).resolve().parents[2]
if (_BENCH_DIR / "runner_common").is_dir() and str(_BENCH_DIR) not in sys.path:
    sys.path.append(str(_BENCH_DIR))

from runner_common import status_configmap  # noqa: E402


def test_write_status_configmap_creates_configmap_and_handles_auth():
    v1 = mock.Mock()
    with (
        mock.patch.object(status_configmap.config, "load_incluster_config") as incluster,
        mock.patch.object(status_configmap.config, "load_kube_config") as kubeconfig,
        mock.patch.object(status_configmap.client, "CoreV1Api", return_value=v1),
    ):
        status_configmap.write_status_configmap("job-1", '{"converged": true}')
    incluster.assert_called_once_with()
    kubeconfig.assert_not_called()
    ns, body = v1.create_namespaced_config_map.call_args.args
    assert ns == "benchmarking"
    assert v1.create_namespaced_config_map.call_args.kwargs == {"_request_timeout": 15}
    assert body.metadata.name == "job-1"
    assert body.metadata.namespace == "benchmarking"
    assert body.metadata.labels == {"app": "substrate-benchmark-runner"}
    assert body.data == {"status.json": '{"converged": true}'}

    v1.reset_mock()
    with (
        mock.patch.object(status_configmap.config, "load_incluster_config", side_effect=config.ConfigException("no")),
        mock.patch.object(status_configmap.config, "load_kube_config") as kubeconfig,
        mock.patch.object(status_configmap.client, "CoreV1Api", return_value=v1),
    ):
        status_configmap.write_status_configmap("job-2", "{}")
    kubeconfig.assert_called_once_with()
    v1.create_namespaced_config_map.assert_called_once()

    with (
        mock.patch.object(status_configmap.config, "load_incluster_config", side_effect=config.ConfigException("no")),
        mock.patch.object(status_configmap.config, "load_kube_config", side_effect=config.ConfigException("no")),
        pytest.raises(RuntimeError, match="no Kubernetes credentials available"),
    ):
        status_configmap.write_status_configmap("job-3", "{}")

    v1.create_namespaced_config_map.side_effect = client.ApiException(status=403, reason="Forbidden")
    with (
        mock.patch.object(status_configmap.config, "load_incluster_config"),
        mock.patch.object(status_configmap.client, "CoreV1Api", return_value=v1),
        pytest.raises(client.ApiException),
    ):
        status_configmap.write_status_configmap("job-4", "{}")


@pytest.mark.parametrize(
    ("stats_jsonl", "want_stats"),
    [
        pytest.param(None, False, id="omitted"),
        pytest.param('{"metric": "nighthawk_testing"}\n', True, id="small"),
        pytest.param("", True, id="empty"),
        pytest.param(
            "é" * ((1_048_576 - len(b"{}")) // 2) + "a" * ((1_048_576 - len(b"{}")) % 2),
            True,
            id="exact-limit",
        ),
        pytest.param(
            "é" * ((1_048_576 - len(b"{}")) // 2) + "a" * ((1_048_576 - len(b"{}")) % 2 + 1),
            False,
            id="over-limit",
        ),
    ],
)
def test_write_status_configmap_stats_jsonl_limit(capsys, stats_jsonl, want_stats):
    v1 = mock.Mock()
    with (
        mock.patch.object(status_configmap.config, "load_incluster_config"),
        mock.patch.object(status_configmap.client, "CoreV1Api", return_value=v1),
    ):
        status_configmap.write_status_configmap("job-1", "{}", stats_jsonl)
    body = v1.create_namespaced_config_map.call_args.args[1]
    assert body.data["status.json"] == "{}"
    if want_stats:
        assert body.data["stats.jsonl"] == stats_jsonl
    else:
        assert body.data == {"status.json": "{}"}
        if stats_jsonl is not None:
            assert str(len(stats_jsonl.encode("utf-8"))) in capsys.readouterr().out


if __name__ == "__main__":
    sys.exit(pytest.main([__file__]))
