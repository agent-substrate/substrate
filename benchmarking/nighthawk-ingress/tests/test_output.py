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

"""Unit tests for AdaptiveLoadSessionOutput -> rows/records/summary.

Uses a canned dict in the exact shape json_format.MessageToDict(
preserving_proto_field_name=True) produces from a real session output
(uint64 counters as strings, Durations as '30s' strings)."""

import json
import sys
from pathlib import Path
from unittest import mock

import pytest
from kubernetes import client, config

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from nighthawk_common import output as output_mod


def benchmark_result(
    rps: int, http_2xx: int, http_5xx: int = 0, failed_metric: str | None = None
) -> dict:
    total = http_2xx + http_5xx
    return {
        "nighthawk_service_output": {
            "options": {"requests_per_second": rps, "concurrency": "4"},
            "results": [
                {
                    "name": "global",
                    "execution_duration": "10s",
                    "counters": [
                        {"name": "benchmark.http_2xx", "value": str(http_2xx)},
                        {"name": "benchmark.http_5xx", "value": str(http_5xx)},
                        {"name": "upstream_rq_total", "value": str(total)},
                    ],
                    "statistics": [
                        {
                            "id": output_mod.LATENCY_STAT_ID,
                            "count": str(total),
                            "mean": "0.004s",
                            "min": "0.001s",
                            "max": "0.100s",
                            "percentiles": [
                                {"percentile": 0.5, "duration": "0.003s"},
                                {"percentile": 0.95, "duration": "0.008s"},
                                {"percentile": 0.990625, "duration": "0.020s"},
                            ],
                        }
                    ],
                }
            ],
        },
        "start_time": "2026-08-14T00:00:00Z",
        "end_time": "2026-08-14T00:00:10Z",
        "metric_evaluations": [
            {
                "metric_id": "nighthawk.builtin/success-rate",
                "metric_value": http_2xx / total if total else 0.0,
                "threshold_score": 1.0,
            },
            # informational metrics: no threshold_score field at all
            {
                "metric_id": "nighthawk.builtin/attempted-rps",
                "metric_value": float(rps * 4),
            },
            {
                "metric_id": "nighthawk.builtin/achieved-rps",
                "metric_value": total / 10.0,
            },
            {
                "metric_id": "nighthawk.builtin/send-rate",
                "metric_value": (total / 10.0) / (rps * 4) if rps else 0.0,
            },
        ] + ([
            {
                "metric_id": f"nighthawk.builtin/{failed_metric}",
                "metric_value": 999.0,
                "threshold_score": -1.0,
            }
        ] if failed_metric else []),
    }


SESSION = {
    "session_status": {},
    "adjusting_stage_results": [
        benchmark_result(rps=125, http_2xx=5000),
        benchmark_result(rps=250, http_2xx=9990, http_5xx=10),
    ],
    "testing_stage_result": benchmark_result(rps=200, http_2xx=8000),
}


def test_stage_rows():
    rows = output_mod.stage_rows(SESSION)
    assert [r["stage"] for r in rows] == [
        "adjusting_000",
        "adjusting_001",
        "testing",
    ]
    first = rows[0]
    assert first["metric_nighthawk.builtin_attempted_rps"] == 500.0
    assert first["metric_nighthawk.builtin_achieved_rps"] == 500.0
    assert first["metric_nighthawk.builtin_success_rate"] == 1.0
    assert first["metric_nighthawk.builtin_send_rate"] == 1.0
    assert first["p50_ms"] == 3.0
    assert first["p95_ms"] == 8.0
    # 0.990625 is the first HdrHistogram point at/above 0.99.
    assert first["p99_ms"] == 20.0
    assert first["latency_mean_ms"] == 4.0

    degraded = rows[1]
    assert degraded["metric_nighthawk.builtin_attempted_rps"] == 1000.0
    assert degraded["metric_nighthawk.builtin_achieved_rps"] == 1000.0  # sent counts errors too
    assert degraded["http_5xx"] == 10
    assert 0.998 < degraded["metric_nighthawk.builtin_success_rate"] < 1.0


def test_stats_records_shape():
    rows = output_mod.stage_rows(SESSION)
    records = output_mod.stats_records(rows, tag="abc123", test_name="cap2")
    assert len(records) == 3
    rec = records[-1]
    assert rec["metric"] == "nighthawk_testing"
    assert rec["tag"] == "abc123"
    assert rec["test_name"] == "cap2"
    assert rec["timestamp"] == "2026-08-14T00:00:00Z"
    assert rec["measurements"]["metric_nighthawk.builtin_attempted_rps"] == 800.0
    assert "stage" not in rec["measurements"]


def test_capacity_summary_converged():
    summary = output_mod.capacity_summary(
        SESSION, envoy_cpu=4, actors=100,
        client_concurrency=16, tail_latency_slo_ms=25,
    )
    assert summary["converged"] is True
    assert summary["envoy_cpu"] == 4
    assert summary["client_concurrency"] == 16
    assert summary["tail_latency_slo_ms"] == 25
    assert summary["adjusting_stages"] == 2
    assert "max_total_rps" not in summary
    assert summary["metric_nighthawk.builtin_attempted_rps"] == 800.0
    assert summary["metric_nighthawk.builtin_achieved_rps"] == 800.0
    assert summary["p99_ms"] == 20.0
    # slo_max = achieved-rps of the highest-attempted clean stage
    # (adjusting_001: 10000 sent / 10s).
    assert summary["binding_threshold"] == []
    assert summary["slo_max_stage"] == "adjusting_001"
    assert summary["slo_max_rps"] == 1000.0


def test_failed_thresholds_and_binding():
    session = {
        "session_status": {},
        "adjusting_stage_results": [
            benchmark_result(rps=125, http_2xx=5000),
            benchmark_result(
                rps=500, http_2xx=9000,
                failed_metric="latency-ns-mean-plus-2stdev",
            ),
            benchmark_result(rps=250, http_2xx=9000, failed_metric="send-rate"),
        ],
        "testing_stage_result": benchmark_result(rps=200, http_2xx=8000),
    }
    rows = output_mod.stage_rows(session)
    assert rows[0]["failed_thresholds"] == []
    assert rows[1]["failed_thresholds"] == ["latency-ns-mean-plus-2stdev"]
    # Threshold fields use short native names, not measurement keys.
    assert rows[2]["failed_thresholds"] == ["send-rate"]
    summary = output_mod.capacity_summary(session, envoy_cpu=2, actors=100)
    assert summary["binding_threshold"] == [
        "latency-ns-mean-plus-2stdev", "send-rate",
    ]
    # Failing stages are skipped; testing (800 attempted) is clean.
    assert summary["slo_max_stage"] == "testing"
    assert summary["slo_max_rps"] == 800.0


def test_capacity_summary_no_testing_stage():
    session = {
        "session_status": {"code": 4, "message": "convergence deadline"},
        "adjusting_stage_results": [benchmark_result(rps=125, http_2xx=100)],
    }
    summary = output_mod.capacity_summary(session, envoy_cpu=2, actors=10)
    assert summary["converged"] is False
    assert "max_total_rps" not in summary


def test_rates_use_the_exact_stage_duration():
    stage = {
        "nighthawk_service_output": {
            "results": [
                {
                    "name": "global",
                    # Exact: 1950 requests / 19.5 s = 100 rps, send rate 1.0.
                    "execution_duration": "19.5s",
                    "counters": [{"name": "upstream_rq_total", "value": "1950"}],
                }
            ],
        },
        "metric_evaluations": [
            {"metric_id": "nighthawk.builtin/attempted-rps", "metric_value": 100.0},
            # Nighthawk cuts the duration to whole seconds (metrics_plugin_impl.cc,
            # DurationToSeconds): 1950 requests / 19 s = 102.6 rps, send rate 1.026.
            {"metric_id": "nighthawk.builtin/achieved-rps", "metric_value": 102.6},
            {"metric_id": "nighthawk.builtin/send-rate", "metric_value": 1.026},
        ],
    }
    session = {"session_status": {}, "adjusting_stage_results": [stage], "testing_stage_result": stage}

    row = output_mod.stage_rows(session)[0]
    assert row["metric_nighthawk.builtin_achieved_rps"] == 100.0
    assert row["metric_nighthawk.builtin_send_rate"] == 1.0

    summary = output_mod.capacity_summary(session, envoy_cpu=2, actors=100)
    assert summary["slo_max_rps"] == 100.0
    assert summary["metric_nighthawk.builtin_achieved_rps"] == 100.0
    assert summary["metric_nighthawk.builtin_send_rate"] == 1.0


@pytest.mark.parametrize("testing_stage", [True, False])
def test_write_artifacts(tmp_path, monkeypatch, testing_stage):
    session = dict(SESSION)
    if not testing_stage:
        del session["testing_stage_result"]
    monkeypatch.setattr(output_mod, "parse_output_textproto", lambda text, desc_path: session)
    output_path = tmp_path / "output.textproto"
    output_path.write_text("textproto")

    # The keyword set of the nighthawk-ingress runner, plus extra.
    summary, got_testing_stage = output_mod.write_artifacts(
        output_path,
        "nighthawk.desc",
        tag="abc123",
        name="cap2",
        envoy_cpu=4,
        actors=100,
        client_concurrency=16,
        tail_latency_slo_ms=None,
        extra={"mode": "http"},
    )

    assert got_testing_stage is testing_stage
    assert summary["mode"] == "http"
    results = (tmp_path / "results.json").read_text()
    assert results.endswith("}\n")
    assert json.loads(results) == session
    capacity = (tmp_path / "capacity.json").read_text()
    assert capacity.endswith("}\n")
    assert json.loads(capacity) == summary
    stats = [json.loads(line) for line in (tmp_path / "stats.jsonl").read_text().splitlines()]
    assert [rec["metric"] for rec in stats] == [
        "nighthawk_adjusting_000",
        "nighthawk_adjusting_001",
    ] + (["nighthawk_testing"] if testing_stage else [])
    assert {(rec["tag"], rec["test_name"]) for rec in stats} == {("abc123", "cap2")}


def test_write_status_configmap_creates_configmap_and_handles_auth():
    v1 = mock.Mock()
    with (
        mock.patch.object(output_mod.config, "load_incluster_config") as incluster,
        mock.patch.object(output_mod.config, "load_kube_config") as kubeconfig,
        mock.patch.object(output_mod.client, "CoreV1Api", return_value=v1),
    ):
        output_mod.write_status_configmap("job-1", '{"converged": true}')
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
        mock.patch.object(output_mod.config, "load_incluster_config", side_effect=config.ConfigException("no")),
        mock.patch.object(output_mod.config, "load_kube_config") as kubeconfig,
        mock.patch.object(output_mod.client, "CoreV1Api", return_value=v1),
    ):
        output_mod.write_status_configmap("job-2", "{}")
    kubeconfig.assert_called_once_with()
    v1.create_namespaced_config_map.assert_called_once()

    with (
        mock.patch.object(output_mod.config, "load_incluster_config", side_effect=config.ConfigException("no")),
        mock.patch.object(output_mod.config, "load_kube_config", side_effect=config.ConfigException("no")),
        pytest.raises(RuntimeError, match="no Kubernetes credentials available"),
    ):
        output_mod.write_status_configmap("job-3", "{}")

    v1.create_namespaced_config_map.side_effect = client.ApiException(status=403, reason="Forbidden")
    with (
        mock.patch.object(output_mod.config, "load_incluster_config"),
        mock.patch.object(output_mod.client, "CoreV1Api", return_value=v1),
        pytest.raises(client.ApiException),
    ):
        output_mod.write_status_configmap("job-4", "{}")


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
        mock.patch.object(output_mod.config, "load_incluster_config"),
        mock.patch.object(output_mod.client, "CoreV1Api", return_value=v1),
    ):
        output_mod.write_status_configmap("job-1", "{}", stats_jsonl)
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
