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

"""Unit tests for benchmarking/automation/summary.py."""

import json
import unittest

import summary


class RenderSummaryTest(unittest.TestCase):
    def test_render_status_line_and_details(self):
        locust_row = json.dumps({
            "timestamp": "2026-10-11T07:26:30Z",
            "tag": "abc1234",
            "test_name": "locust_smoke",
            "metric": "server_summary",
            "measurements": {
                "request_count": "42",
                "p50": "12",
                "prom_cpu": None,
            },
        })
        nh_row = json.dumps({
            "timestamp": "2026-10-11T07:26:30Z",
            "tag": "abc1234",
            "test_name": "nh_cap",
            "metric": "nighthawk_testing",
            "measurements": {
                "duration_s": 10.0,
                "per_worker_rps": 250,
                "failed_thresholds": ["send-rate", "success-rate"],
                "empty_list": [],
            },
        })
        bad_measurements_row = json.dumps({
            "timestamp": "2026-10-11T07:26:30Z",
            "tag": "abc1234",
            "test_name": "nh_cap",
            "metric": "broken",
            "measurements": ["not-an-object"],
        })

        cases = [
            (
                "locust row with strings and None, with out and uri, stats enabled",
                summary.TestSummary(
                    name="locust_smoke",
                    status="complete",
                    duration=12.5,
                    tag="abc1234",
                    stats_jsonl=locust_row + "\n",
                    out_dir="/tmp/out/runs/locust_smoke/run_date=2026-10-11/run_ts=1/run_tag=abc1234",
                    uri="gs://b/p/runs/locust_smoke/run_date=2026-10-11/run_ts=1/run_tag=abc1234",
                ),
                "  locust_smoke: complete (12.50s) tag=abc1234",
                True,
                [
                    "  locust_smoke:",
                    "    out: /tmp/out/runs/locust_smoke/run_date=2026-10-11/run_ts=1/run_tag=abc1234",
                    "    uri: gs://b/p/runs/locust_smoke/run_date=2026-10-11/run_ts=1/run_tag=abc1234",
                    "    server_summary",
                    "      request_count: 42",
                    "      p50: 12",
                ],
            ),
            (
                "stats disabled omits stats.jsonl rows while keeping out and uri",
                summary.TestSummary(
                    name="locust_with_dest",
                    status="complete",
                    duration=12.5,
                    tag="abc1234",
                    stats_jsonl=locust_row + "\n",
                    out_dir="/tmp/out/runs/locust_with_dest/run_date=2026-10-11/run_ts=1/run_tag=abc1234",
                    uri="gs://b/p/runs/locust_with_dest/run_date=2026-10-11/run_ts=1/run_tag=abc1234",
                ),
                "  locust_with_dest: complete (12.50s) tag=abc1234",
                False,
                [
                    "  locust_with_dest:",
                    "    out: /tmp/out/runs/locust_with_dest/run_date=2026-10-11/run_ts=1/run_tag=abc1234",
                    "    uri: gs://b/p/runs/locust_with_dest/run_date=2026-10-11/run_ts=1/run_tag=abc1234",
                ],
            ),
            (
                "nighthawk row with numbers and list, no dest",
                summary.TestSummary(
                    name="nh_cap",
                    status="complete",
                    duration=30.0,
                    tag="abc1234",
                    stats_jsonl=nh_row + "\n",
                ),
                "  nh_cap: complete (30.00s) tag=abc1234",
                True,
                [
                    "  nh_cap:",
                    "    nighthawk_testing",
                    "      duration_s: 10.0",
                    "      per_worker_rps: 250",
                    "      failed_thresholds: [send-rate, success-rate]",
                    "      empty_list: []",
                ],
            ),
            (
                "missing stats.jsonl",
                summary.TestSummary(
                    name="oversize_or_failed",
                    status="complete",
                    duration=5.0,
                    tag="abc1234",
                    stats_jsonl=None,
                ),
                "  oversize_or_failed: complete (5.00s) tag=abc1234",
                True,
                [
                    "  oversize_or_failed:",
                    "    stats.jsonl not returned",
                ],
            ),
            (
                "empty stats.jsonl",
                summary.TestSummary(
                    name="empty_stats",
                    status="complete",
                    duration=5.0,
                    tag="abc1234",
                    stats_jsonl="",
                ),
                "  empty_stats: complete (5.00s) tag=abc1234",
                True,
                [
                    "  empty_stats:",
                    "    stats.jsonl is empty",
                ],
            ),
            (
                "malformed line and non-object measurements continue printing",
                summary.TestSummary(
                    name="bad_lines",
                    status="complete",
                    duration=4.0,
                    tag="abc1234",
                    stats_jsonl=f"{{not json\n{bad_measurements_row}\n{locust_row}\n",
                ),
                "  bad_lines: complete (4.00s) tag=abc1234",
                True,
                [
                    "  bad_lines:",
                    "    warning: stats.jsonl line 1 is not valid JSON",
                    "    warning: stats.jsonl line 2 measurements is not a JSON object",
                    "    server_summary",
                    "      request_count: 42",
                    "      p50: 12",
                ],
            ),
            (
                "incomplete run with dest marks URI incomplete",
                summary.TestSummary(
                    name="nh_fail",
                    status="failed",
                    duration=9.25,
                    tag="abc1234",
                    failure_msg="Test finished with status: failed",
                    stats_jsonl=None,
                    uri="gs://b/p/runs/nh_fail/run_date=2026-10-11/run_ts=1/run_tag=abc1234",
                ),
                "  nh_fail: failed (9.25s) tag=abc1234: Test finished with status: failed",
                True,
                [
                    "  nh_fail:",
                    "    uri: gs://b/p/runs/nh_fail/run_date=2026-10-11/run_ts=1/run_tag=abc1234 (files may be incomplete)",
                    "    stats.jsonl not returned",
                ],
            ),
            (
                "pre-run failure omits uri and stats.jsonl line",
                summary.TestSummary(
                    name="nh_sweep",
                    status="sweep-error",
                    duration=0.0,
                    tag="abc1234",
                    failure_msg="not run; sweep failed",
                    uri="gs://b/p/runs/nh_sweep/run_date=2026-10-11/run_ts=1/run_tag=abc1234",
                    ran=False,
                ),
                "  nh_sweep: sweep-error (0.00s) tag=abc1234: not run; sweep failed",
                True,
                [],
            ),
        ]

        for label, item, want_status, stats, want_details in cases:
            with self.subTest(label=label):
                self.assertEqual(summary.render_status_line(item), want_status)
                self.assertEqual(summary.render_test_details(item, stats=stats), want_details)


if __name__ == "__main__":
    unittest.main()
