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

"""Tests for collect.py and report.py.

Run with: python3 -m unittest discover -s .agents/skills/detect-flaky-tests/scripts -p '*_test.py'
"""

import unittest

from collect import lane_of, parse_log
from report import analyze, gate_entries

UNIT_LOG = """\
2026-12-14T03:05:16.3243397Z     actor_test.go:330: errors = map[], want HTTP 503 counted
2026-12-14T03:05:16.3243712Z --- FAIL: TestNon200IsAnError (0.03s)
2026-12-14T03:05:16.5097632Z ✖  cmd/benchmarking/egress/internal/cmd/actor (396ms)
2026-12-14T03:06:44.0137264Z ##[error]Process completed with exit code 1.
2026-12-14T03:06:44.3532109Z --- FAIL: go.ate.dev/substrate/cmd/benchmarking/egress/internal/cmd/actor TestNon200IsAnError
2026-12-14T03:06:44.3533058Z     actor_test.go:330: errors = map[], want HTTP 503 counted
2026-12-14T03:06:44.3544723Z ##[error]actor_test.go:330: errors = map[], want HTTP 503 counted
"""

E2E_LOG = """\
2026-12-14T03:05:16.1Z === RUN   TestRequestParking
2026-12-14T03:05:16.2Z     --- FAIL: TestRequestParking/BudgetExhaustion (2.10s)
2026-12-14T03:05:16.3Z     --- PASS: TestRequestParking/Wake (1.00s)
2026-12-14T03:05:16.4Z --- FAIL: TestRequestParking (3.10s)
2026-12-14T03:05:17.0Z --- PASS: TestGoldenBoot (0.50s)
"""


def run(n, event="push", branch="main", day=None):
    return {"id": n, "event": event, "branch": branch, "created": f"2026-12-{day or n:02d}T00:00:00Z"}


def job(run_id, tests, name="e2e (envoy, gvisor)", attempt=1, conclusion="failure"):
    return {
        "run": str(run_id),
        "attempt": attempt,
        "name": name,
        "lane": lane_of(name),
        "conclusion": conclusion,
        "failed_step": "",
        "tests": tests,
        "failures": [],
        "errors": [],
    }


class ParseLogTest(unittest.TestCase):
    def test_unit(self):
        got = parse_log(UNIT_LOG)
        self.assertEqual(got["tests"], {"TestNon200IsAnError": "FAIL"})
        self.assertEqual(
            got["failures"],
            [
                {
                    "package": "cmd/benchmarking/egress/internal/cmd/actor",
                    "test": "TestNon200IsAnError",
                    "message": ["actor_test.go:330: errors = map[], want HTTP 503 counted"],
                }
            ],
        )
        self.assertIn("actor_test.go:330: errors = map[], want HTTP 503 counted", got["errors"])

    def test_e2e(self):
        self.assertEqual(
            parse_log(E2E_LOG)["tests"],
            {
                "TestRequestParking/BudgetExhaustion": "FAIL",
                "TestRequestParking/Wake": "PASS",
                "TestRequestParking": "FAIL",
                "TestGoldenBoot": "PASS",
            },
        )

    def test_lane_of(self):
        for name, want in [
            ("run-tests", "unit"),
            ("e2e (envoy, gvisor)", "e2e-gvisor"),
            ("e2e (agentgateway, microvm, ipv6, preview)", "e2e-microvm"),
            ("verify", None),
        ]:
            self.assertEqual(lane_of(name), want)


class GateTest(unittest.TestCase):
    def gate(self, runs, jobs):
        runs = {str(r["id"]): r for r in runs}
        return gate_entries(analyze(runs, jobs), runs)

    def test_states(self):
        fail, ok = {"TestA": "FAIL"}, {"TestA": "PASS"}
        # newest is the day of the latest gate run, which has no result for the test.
        for name, results, newest, want in [
            ("active", [fail, ok, fail, fail], 4, "ACTIVE"),
            ("stale", [fail, fail, fail, ok], 9, "STALE"),
            ("broken", [fail] * 5, 5, "BROKEN"),
            ("old streak", [fail] * 5, 12, "STALE"),
        ]:
            with self.subTest(name):
                runs = [run(i + 1) for i in range(len(results))] + [run(99, day=newest)]
                jobs = [job(i + 1, r) for i, r in enumerate(results)]
                self.assertEqual(self.gate(runs, jobs)[("TestA", "e2e-gvisor", "")]["state"], want)

    def test_pr_branch_failures_do_not_count(self):
        runs = [run(i, event="pull_request", branch=f"pr{i}") for i in (1, 2, 3)]
        self.assertEqual(self.gate(runs, [job(i, {"TestA": "FAIL"}) for i in (1, 2, 3)]), {})

    def test_rerun_does_not_hide_a_failure(self):
        runs = [run(i, event="merge_group", branch=f"gh-readonly-queue/main/pr-{i}-abc") for i in (1, 2, 3)]
        jobs = [job(i, {"TestA": "FAIL"}) for i in (1, 2, 3)] + [job(i, {"TestA": "PASS"}, attempt=2) for i in (1, 2, 3)]
        got = self.gate(runs, jobs)[("TestA", "e2e-gvisor", "")]
        self.assertEqual((got["failed_runs"], got["sources"]), (["1", "2", "3"], ["pr-1", "pr-2", "pr-3"]))

    def test_subtest_replaces_parent(self):
        runs = [run(i) for i in (1, 2, 3)] + [run(4, event="pull_request", branch="x")]
        jobs = [job(i, {"TestA": "FAIL", "TestA/sub": "FAIL"}) for i in (1, 2, 3)]
        jobs.append(job(4, {"TestA": "FAIL", "TestA/other": "FAIL"}))
        self.assertEqual(list(self.gate(runs, jobs)), [("TestA/sub", "e2e-gvisor", "")])

    def test_pr_runs_do_not_age_a_failure(self):
        runs = [run(i) for i in (1, 2, 3)] + [run(99, event="pull_request", branch="x", day=12)]
        got = self.gate(runs, [job(i, {"TestA": "FAIL"}) for i in (1, 2, 3)])
        self.assertEqual(got[("TestA", "e2e-gvisor", "")]["state"], "ACTIVE")

    def test_parent_stays_when_no_subtest_explains_it(self):
        runs = [run(i) for i in range(1, 5)]
        jobs = [job(i, {"TestA": "FAIL", "TestA/x" if i < 3 else "TestA/y": "FAIL"}) for i in range(1, 5)]
        self.assertEqual(list(self.gate(runs, jobs)), [("TestA", "e2e-gvisor", "")])

    def test_merge_queue_of_another_branch_is_not_the_gate(self):
        runs = [run(i, event="merge_group", branch=f"gh-readonly-queue/release-1.1/pr-{i}-abc") for i in (1, 2, 3)]
        self.assertEqual(self.gate(runs, [job(i, {"TestA": "FAIL"}) for i in (1, 2, 3)]), {})

    def test_unit_tests_are_named_with_their_package(self):
        runs = [run(i) for i in (1, 2, 3, 4, 5)]
        jobs = [job(4, {}, name="run-tests", conclusion="success"), job(5, {}, name="run-tests")]
        for i, package in [(1, "internal/a"), (2, "internal/a"), (3, "cmd/b")]:
            j = job(i, {"TestA": "FAIL"}, name="run-tests")
            j["failures"] = [{"package": p, "test": "TestA", "message": []} for p in (package, "internal/c")]
            jobs.append(j)
        tests = analyze({str(r["id"]): r for r in runs}, jobs)
        self.assertEqual(len(tests[("TestA", "unit", "internal/a")]["failed"]), 2)
        # Run 3 listed its failures without internal/a. Run 5 failed without a report.
        self.assertEqual(tests[("TestA", "unit", "internal/a")]["clean"], {"3", "4"})
        self.assertEqual(list(self.gate(runs, jobs)), [("TestA", "unit", "internal/c")])

    def test_not_a_test(self):
        for title in ["build failed", "failed outside of a test", "did not finish: TestA, TestB and 3 more"]:
            got = parse_log(f"--- FAIL: go.ate.dev/substrate/internal/a {title}\n    a.go:1: undefined: x\n")
            self.assertEqual((got["failures"], got["errors"]), ([], [f"internal/a: {title}"]))

    def test_cancelled_job_does_not_fail_a_test(self):
        runs = [run(i) for i in (1, 2, 3)]
        jobs = [job(i, {"TestA": "FAIL"}, conclusion="cancelled") for i in (1, 2, 3)]
        self.assertEqual(self.gate(runs, jobs), {})

    def test_blocking(self):
        runs = [run(i) for i in (1, 2, 3)]
        jobs = [job(i, {"TestA": "FAIL"}, name="e2e (agentgateway, gvisor)") for i in (1, 2, 3)]
        self.assertFalse(self.gate(runs, jobs)[("TestA", "e2e-gvisor", "")]["blocking"])
        jobs.append(job(3, {"TestA": "FAIL"}))
        self.assertTrue(self.gate(runs, jobs)[("TestA", "e2e-gvisor", "")]["blocking"])


if __name__ == "__main__":
    unittest.main()
