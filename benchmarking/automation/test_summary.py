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
import os
import shutil
import subprocess
import unittest
from unittest import mock

import summary


def jq_required() -> bool:
    return os.environ.get("CI") == "true" or os.environ.get("REQUIRE_JQ") == "true"


def require_jq(case: unittest.TestCase) -> None:
    if shutil.which("jq") is not None:
        return
    if jq_required():
        case.fail("jq not found on PATH and required (CI=true or REQUIRE_JQ=true)")
    case.skipTest("jq not found on PATH (install jq, or set REQUIRE_JQ=true to fail instead)")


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

    def _summary(self, name="t1", stats_jsonl=None, **kwargs):
        defaults = dict(status="complete", duration=1.0, tag="abc1234", stats_jsonl=stats_jsonl)
        defaults.update(kwargs)
        return summary.TestSummary(name=name, **defaults)

    def test_render_stats_query_with_jq(self):
        require_jq(self)
        locust_row = json.dumps({"metric": "ResumeActor", "measurements": {"p50": "12", "p99": "45"}})
        nh_row = json.dumps({"metric": "SuspendActor", "measurements": {"p50": 5, "per_worker_rps": 250}})
        bad_row = json.dumps({"metric": "broken", "measurements": ["not-an-object"]})

        cases = [
            (
                "filters matching rows and pretty-prints with 2-space indent",
                self._summary("locust_smoke", f"{locust_row}\n{nh_row}\n", out_dir="/tmp/out/run"),
                'select(.metric == "ResumeActor") | {metric, p99: .measurements.p99}',
                [
                    "  locust_smoke:",
                    "    out: /tmp/out/run",
                    "    {",
                    '      "metric": "ResumeActor",',
                    '      "p99": "45"',
                    "    }",
                ],
            ),
            (
                "dash-leading filter is protected from jq option parsing",
                self._summary("neg_len", f"{nh_row}\n"),
                "-length",
                ["  neg_len:", "    -2"],
            ),
            (
                "single row producing multiple outputs",
                self._summary("multi", f"{locust_row}\n"),
                ".measurements | keys[]",
                ["  multi:", '    "p50"', '    "p99"'],
            ),
            (
                "no matching rows",
                self._summary("no_match", f"{locust_row}\n"),
                'select(.metric == "missing")',
                ["  no_match:", "    stats.jsonl query matched no rows"],
            ),
            ("missing stats.jsonl", self._summary("missing", None), ".", ["  missing:", "    stats.jsonl not returned"]),
            ("empty stats.jsonl", self._summary("empty", "   \n"), ".", ["  empty:", "    stats.jsonl is empty"]),
            (
                "malformed JSON line warns and continues",
                self._summary("bad_line", f"{{not json\n{locust_row}\n"),
                ".metric",
                ["  bad_line:", "    warning: stats.jsonl line 1 is not valid JSON", '    "ResumeActor"'],
            ),
            ("pre-run failure omits details", self._summary("not_run", ran=False), ".", []),
            (
                "empty query returns warning",
                self._summary("empty_query", f"{locust_row}\n"),
                "   ",
                ["  empty_query:", "    warning: invalid stats_query: query must not be empty"],
            ),
        ]

        for label, item, query, want in cases:
            with self.subTest(label=label):
                self.assertEqual(summary.render_test_details(item, stats=True, stats_query=query), want)

        # Runtime jq error (including halt_error(3) mentioning "compile error") warns
        # for the failing line and still processes subsequent lines.
        runtime_cases = [
            ("type error", f"{bad_row}\n{locust_row}\n", ".measurements.p50", ['    "12"']),
            (
                "halt_error(3) with compile error text",
                f"{bad_row}\n{locust_row}\n",
                'if .metric == "broken" then "compile error" | halt_error(3) else .metric end',
                ['    "ResumeActor"'],
            ),
        ]
        for label, payload, query, want_tail in runtime_cases:
            with self.subTest(label=label):
                got = summary.render_test_details(self._summary("err", payload), stats=True, stats_query=query)
                self.assertEqual(got[0], "  err:")
                self.assertIn("warning: stats.jsonl line 1:", got[1])
                self.assertEqual(got[2:], want_tail)

    def test_validate_stats_query_with_jq(self):
        require_jq(self)
        for valid in (".", 'select(.metric == "a")', "-length", "-.measurements.p50", ".measurements.p99 | tonumber"):
            with self.subTest(valid=valid):
                summary.validate_stats_query(valid)
        for invalid in ("", "   ", "select(", "--version", "-r"):
            with self.subTest(invalid=invalid):
                with self.assertRaisesRegex(ValueError, "invalid --stats-query"):
                    summary.validate_stats_query(invalid)

    def test_jq_error_handling_without_binary(self):
        row = json.dumps({"metric": "m", "measurements": {"v": 1}})
        item = self._summary("t1", f"{row}\n{row}\n")

        with (
            mock.patch(
                "summary.subprocess.run",
                return_value=subprocess.CompletedProcess([], 2, stdout="", stderr="  \n"),
            ),
            self.assertRaisesRegex(ValueError, "invalid --stats-query: jq exited with status 2"),
        ):
            summary.validate_stats_query(".")

        with (
            mock.patch("summary.subprocess.run", side_effect=FileNotFoundError("jq")),
            self.assertRaisesRegex(ValueError, "--stats-query requires jq on PATH"),
        ):
            summary.validate_stats_query(".")

        with mock.patch("summary.subprocess.run", side_effect=FileNotFoundError("jq")) as run_mock:
            got_missing = summary.render_test_details(item, stats=True, stats_query=".")
        self.assertEqual(run_mock.call_count, 1)
        self.assertEqual(got_missing, ["  t1:", "    warning: jq not found on PATH"])

        with mock.patch(
            "summary.subprocess.run",
            side_effect=[
                subprocess.TimeoutExpired(["jq"], 10),
                subprocess.CompletedProcess([], 0, stdout="1\n", stderr=""),
            ],
        ):
            got_timeout = summary.render_test_details(item, stats=True, stats_query=".measurements.v")
        self.assertEqual(
            got_timeout,
            ["  t1:", "    warning: stats.jsonl line 1: jq timed out after 10s", "    1"],
        )


if __name__ == "__main__":
    unittest.main()
