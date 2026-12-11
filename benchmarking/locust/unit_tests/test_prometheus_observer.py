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

"""Unit tests for PrometheusObserver."""

import io
import json
import sys
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.observers import OBSERVERS, finish_observers, start_observers
from common.observers.prometheus import DEFAULT_PROMETHEUS_URL, PrometheusObserver, _query_instant


class PrometheusObserverTest(unittest.TestCase):
    def test_registered_in_observers(self):
        self.assertIs(OBSERVERS["prometheus"], PrometheusObserver)

    def test_config_validation(self):
        with tempfile.TemporaryDirectory() as td:
            out = Path(td) / "prometheus"
            for bad_cfg, pattern in (
                ({}, "queries"),
                ({"queries": []}, "queries"),
                ({"url": "ftp://prom:9090", "queries": [{"name": "q", "promql": "up"}]}, "invalid prometheus url"),
                ({"queries": [{"name": "bad-name", "promql": "up"}]}, "must match"),
                ({"queries": [{"name": "q", "promql": "   "}]}, "non-empty"),
                ({"queries": [{"name": "q", "promql": "${UNKNOWN_VAR}"}]}, "unknown template variable"),
                ({"queries": [{"name": "q", "promql": "up"}, {"name": "q", "promql": "up"}]}, "duplicate query name"),
                ({"queries": [{"name": "q", "promql": "up"}], "extra": 1}, "Extra inputs"),
            ):
                with self.subTest(bad_cfg=bad_cfg), self.assertRaisesRegex(ValueError, pattern):
                    PrometheusObserver().start("prom", bad_cfg, out)

    def test_final_observation_uses_server_summary_windows_and_prom_url(self):
        with tempfile.TemporaryDirectory() as td:
            artifacts = Path(td)
            (artifacts / "server_summary.json").write_text(
                json.dumps(
                    {
                        "metadata": {
                            "prom_url": "http://custom-prom:9090/",
                            "start_ts": 900,
                            "end_ts": 1180,
                            "steady_start_ts": 1000,
                            "steady_end_ts": 1180,
                        }
                    }
                ),
                encoding="utf-8",
            )
            seen_queries: list[tuple[str, str, int]] = []

            def fake_query(url, promql, eval_ts, _timeout):
                seen_queries.append((url, promql, eval_ts))
                if "TimeToWake" in promql:
                    return "vector", [{"metric": {"name": "TimeToWake"}, "value": [1180, "412.5"]}]
                if "throttled" in promql:
                    return "scalar", [1180, "0.025"]
                if "multi" in promql:
                    return "vector", [
                        {"metric": {"op": "a"}, "value": [1180, "10"]},
                        {"metric": {"op": "b"}, "value": [1180, "NaN"]},
                    ]
                return "vector", []

            entries = [
                {
                    "name": "runner_prom",
                    "type": "prometheus",
                    "config": {
                        "queries": [
                            {
                                "name": "wake_p90_ms",
                                "promql": 'histogram_quantile(0.9, increase(b{pod="${POD}",name="TimeToWake"}[${STEADY_WINDOW_S}s]))',
                            },
                            {
                                "name": "cpu_throttled",
                                "promql": 'rate(throttled[${RUN_DURATION_S}s])',
                            },
                            {"name": "multi_ops", "promql": "multi"},
                            {"name": "empty_q", "promql": "empty_metric"},
                        ],
                    },
                }
            ]

            with mock.patch.dict("os.environ", {"KUBERNETES_SERVICE_HOST": "10.0.0.1", "HOSTNAME": "runner-pod-1"}), \
                 mock.patch("common.observers.prometheus._query_instant", side_effect=fake_query):
                started = start_observers(entries, artifacts, lambda _m: None)
                status, rows = finish_observers(
                    started, "2026-12-10T00:00:00Z", "t1", "bench", lambda _m: None
                )

            self.assertEqual(status, {"runner_prom": {"status": "ok"}})
            self.assertEqual(rows[0]["metric"], "observer_prometheus_runner_prom")
            self.assertEqual(rows[0]["measurements"], {"queries": "4", "succeeded": "4", "failed": "0"})
            self.assertEqual(
                seen_queries[0],
                (
                    "http://custom-prom:9090",
                    'histogram_quantile(0.9, increase(b{pod="runner-pod-1",name="TimeToWake"}[180s]))',
                    1180,
                ),
            )
            # RUN_DURATION_S comes from server_summary.json (1180 - 900 = 280), not post-lag wall clock.
            self.assertEqual(seen_queries[1][1], "rate(throttled[280s])")

            out_file = artifacts / "prometheus" / "runner_prom.json"
            data = json.loads(out_file.read_text(encoding="utf-8"))
            self.assertEqual(data["url"], "http://custom-prom:9090")
            self.assertTrue(data["metadata"]["steady_window_from_summary"])
            self.assertEqual(data["metadata"]["run_duration_s"], 280)
            self.assertEqual(data["metadata"]["steady_window_s"], 180)
            self.assertEqual(data["values"]["wake_p90_ms"], 412.5)
            self.assertEqual(data["values"]["cpu_throttled"], 0.025)
            self.assertIsNone(data["values"]["multi_ops"])
            self.assertIsNone(data["values"]["empty_q"])
            self.assertEqual(data["series"]["multi_ops"][0]["value"], 10.0)
            self.assertIsNone(data["series"]["multi_ops"][1]["value"])
            self.assertEqual(data["errors"], {})

    def test_unsupported_result_types_and_corrupt_summary_handled(self):
        with tempfile.TemporaryDirectory() as td:
            artifacts = Path(td)
            # Corrupt non-dict JSON in server_summary.json should not crash final_observation.
            (artifacts / "server_summary.json").write_text("[]", encoding="utf-8")
            out = artifacts / "prometheus"
            obs = PrometheusObserver()
            obs.start(
                "prom",
                {
                    "queries": [
                        {"name": "ok_q", "promql": "up"},
                        {"name": "mat_q", "promql": "up[5m]"},
                        {"name": "str_q", "promql": "str"},
                        {"name": "err_q", "promql": "broken"},
                    ]
                },
                out,
            )

            def fake_query(url, promql, _eval_ts, _timeout):
                self.assertEqual(url, DEFAULT_PROMETHEUS_URL)
                if promql == "broken":
                    raise RuntimeError("connection refused")
                if promql == "up[5m]":
                    return "matrix", [{"metric": {}, "values": [[100, "1"]]}]
                if promql == "str":
                    return "string", [100, "hello"]
                return "vector", [{"metric": {}, "value": [100, "1"]}]

            with mock.patch("common.observers.prometheus._query_instant", side_effect=fake_query):
                res = obs.final_observation()

            self.assertEqual(res.status, "error")
            self.assertEqual(res.counts, {"queries": 4, "succeeded": 1, "failed": 3})
            data = json.loads((out / "prom.json").read_text(encoding="utf-8"))
            self.assertFalse(data["metadata"]["steady_window_from_summary"])
            self.assertEqual(data["values"]["ok_q"], 1.0)
            self.assertIn("unsupported prometheus resultType 'matrix'", data["errors"]["mat_q"])
            self.assertIn("unsupported prometheus resultType 'string'", data["errors"]["str_q"])
            self.assertEqual(data["errors"]["err_q"], "connection refused")

    def test_query_instant_surfaces_http_error_json_detail(self):
        body = io.BytesIO(json.dumps({"status": "error", "error": "parse error at char 5"}).encode())
        http_err = urllib.error.HTTPError("http://prom/api/v1/query", 400, "Bad Request", {}, body)
        with mock.patch("common.observers.prometheus.urllib.request.urlopen", side_effect=http_err), \
             self.assertRaisesRegex(ValueError, "prometheus HTTP 400: parse error at char 5"):
            _query_instant("http://prom:9090", "bad((", 100, 5.0)


if __name__ == "__main__":
    unittest.main()
