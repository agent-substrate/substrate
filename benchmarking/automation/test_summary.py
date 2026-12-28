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
from unittest import mock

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

    def test_render_test_details_with_stats_query(self):
        row_a = json.dumps({
            "metric": "server_summary",
            "measurements": {"request_count": 42, "p50": 12},
        })
        row_b = json.dumps({
            "metric": "trial_summary",
            "measurements": {"actors_per_node": 10},
        })
        row_str = json.dumps({
            "metric": "bad_type",
            "measurements": {"p50": "not-a-number"},
        })

        cases = [
            (
                "filters matching row and pretty-prints with 2-space indent",
                summary.TestSummary(
                    name="locust_smoke",
                    status="complete",
                    duration=12.5,
                    tag="abc1234",
                    stats_jsonl=f"{row_a}\n{row_b}\n",
                    uri="gs://b/p/runs/locust_smoke/run_date=2026-10-11/run_ts=1/run_tag=abc1234",
                ),
                True,
                'select(.metric == "server_summary") | {metric, p50: .measurements.p50}',
                [
                    "  locust_smoke:",
                    "    uri: gs://b/p/runs/locust_smoke/run_date=2026-10-11/run_ts=1/run_tag=abc1234",
                    "    {",
                    '      "metric": "server_summary",',
                    '      "p50": 12',
                    "    }",
                ],
            ),
            (
                "matches multiple rows in order",
                summary.TestSummary(
                    name="multi",
                    status="complete",
                    duration=5.0,
                    tag="abc1234",
                    stats_jsonl=f"{row_a}\n{row_b}\n",
                ),
                True,
                ".metric",
                [
                    "  multi:",
                    '    "server_summary"',
                    '    "trial_summary"',
                ],
            ),
            (
                "no matching rows prints clear message",
                summary.TestSummary(
                    name="no_match",
                    status="complete",
                    duration=5.0,
                    tag="abc1234",
                    stats_jsonl=f"{row_a}\n",
                ),
                True,
                'select(.metric == "missing")',
                [
                    "  no_match:",
                    "    stats.jsonl query matched no rows",
                ],
            ),
            (
                "missing stats.jsonl",
                summary.TestSummary(
                    name="no_stats",
                    status="complete",
                    duration=5.0,
                    tag="abc1234",
                    stats_jsonl=None,
                ),
                True,
                ".",
                [
                    "  no_stats:",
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
                    stats_jsonl=" \n",
                ),
                True,
                ".",
                [
                    "  empty_stats:",
                    "    stats.jsonl is empty",
                ],
            ),
            (
                "malformed JSON line warns and still filters valid rows",
                summary.TestSummary(
                    name="mixed",
                    status="complete",
                    duration=5.0,
                    tag="abc1234",
                    stats_jsonl=f"{{bad\n{row_a}\n",
                ),
                True,
                ".metric",
                [
                    "  mixed:",
                    "    warning: stats.jsonl line 1 is not valid JSON",
                    '    "server_summary"',
                ],
            ),
            (
                "stats disabled omits queried stats while keeping uri",
                summary.TestSummary(
                    name="disabled",
                    status="complete",
                    duration=5.0,
                    tag="abc1234",
                    stats_jsonl=f"{row_a}\n",
                    uri="gs://b/p/runs/disabled/run_date=2026-10-11/run_ts=1/run_tag=abc1234",
                ),
                False,
                ".metric",
                [
                    "  disabled:",
                    "    uri: gs://b/p/runs/disabled/run_date=2026-10-11/run_ts=1/run_tag=abc1234",
                ],
            ),
        ]

        for label, item, stats, query, want in cases:
            with self.subTest(label=label):
                self.assertEqual(
                    summary.render_test_details(item, stats=stats, stats_query=query),
                    want,
                )

        # Runtime jq error on one line warns with the original line number and continues.
        err_item = summary.TestSummary(
            name="runtime_err",
            status="complete",
            duration=5.0,
            tag="abc1234",
            stats_jsonl=f"\n{row_str}\n{row_a}\n",
        )
        got = summary.render_test_details(err_item, stats=True, stats_query=".measurements.p50 + 1")
        self.assertEqual(got[0], "  runtime_err:")
        self.assertIn("warning: stats.jsonl line 2 query error:", got[1])
        self.assertEqual(got[2:], ["    13"])

    def test_validate_stats_query(self):
        for valid in (
            ".",
            'select(.metric == "server_summary")',
            '.metric | startswith("ladder_step_")',
            "-1",
        ):
            with self.subTest(valid=valid):
                summary.validate_stats_query(valid)

        for bad, pattern in (
            ("", "must not be empty"),
            ("   ", "must not be empty"),
            (".[bad", "invalid --stats-query"),
            ("no_such_jq_fn", "invalid --stats-query"),
        ):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, pattern):
                summary.validate_stats_query(bad)

        with mock.patch("summary.subprocess.run", side_effect=FileNotFoundError):
            with self.assertRaisesRegex(ValueError, "requires jq on PATH"):
                summary.validate_stats_query(".")
            item = summary.TestSummary(
                name="no_jq",
                status="complete",
                duration=1.0,
                tag="abc1234",
                stats_jsonl='{"metric": "m"}\n',
            )
            self.assertEqual(
                summary.render_test_details(item, stats=True, stats_query="."),
                [
                    "  no_jq:",
                    "    warning: stats.jsonl query failed: jq not found on PATH",
                ],
            )


if __name__ == "__main__":
    unittest.main()
