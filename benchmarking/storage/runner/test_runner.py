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

"""Unit tests for runner.py: python3 benchmarking/storage/runner/test_runner.py"""

import io
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import runner


def first_resume(failed=0, running=None, create_failed=0):
    phase = {"phase": "first-resume", "failed": failed}
    if running is not None:
        phase["states_after"] = {"ACTOR_STATE_RUNNING": running}
    return {"phases": [{"phase": "create", "failed": create_failed}, phase]}


class ParseArgsTest(unittest.TestCase):
    BASE = ["--name", "t", "--tag", "c", "--dest", "/d"]

    def test_store_prefix(self):
        now = datetime(2026, 1, 2, tzinfo=timezone.utc)
        for extra, want in (
            ([], "/d/runs/t/run_date=2026-01-02/run_ts=1767312000/run_tag=c"),
            (["--run-ts", "1700000000"], "/d/runs/t/run_date=2023-11-14/run_ts=1700000000/run_tag=c"),
        ):
            with self.subTest(extra=extra):
                args = runner.parse_args(self.BASE + extra + ["--scenario", "latency"])
                self.assertEqual(runner.store_prefix(args, now), want)

    def test_flags_after_separator_go_to_wakestorm(self):
        args = runner.parse_args(self.BASE + ["--scenario", "latency", "--", "-repeat", "5"])
        self.assertEqual(args.extra, ["-repeat", "5"])

    def test_density_needs_max_actors(self):
        with mock.patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit):
            runner.parse_args(self.BASE + ["--scenario", "density", "--max-actors", "0", "--"])


class DensityStepsTest(unittest.TestCase):
    def test_steps(self):
        for max_actors, want in [(10, [10]), (40, [40]), (50, [40, 50]), (100, [40, 60, 80, 100])]:
            with self.subTest(max_actors=max_actors):
                self.assertEqual(runner.density_steps(max_actors), want)


class StepResultTest(unittest.TestCase):
    def test_results(self):
        cases = [
            ("ok", first_resume(running=20)),
            ("limit", first_resume(failed=1)),
            ("limit", first_resume(running=19)),
            ("error", first_resume()),
            ("error", first_resume(failed=20, create_failed=20)),
            ("error", {"phases": [{"phase": "create", "failed": 0}]}),
            ("error", {"phases": [{"phase": "first-resume", "failed": 0, "states_after": {"ACTOR_STATE_RUNNING": 20}}]}),
        ]
        for want, summary in cases:
            with self.subTest(want=want, summary=summary):
                self.assertEqual(runner.step_result(summary, 20), want)


class OpRecordsTest(unittest.TestCase):
    def test_per_op_ms_over_successful_calls(self):
        with tempfile.TemporaryDirectory() as d:
            calls = Path(d, "calls.csv")
            calls.write_text(
                "phase,cycle,op,actor,node,start_s,end_s,latency_s,ok,code,retries,err\n"
                "create,1,CreateActor,a,,0,0.1,0.100,true,,0,\n"
                "first-resume,1,ResumeActorFirstResume,a,n,0,2,2.000,true,,0,\n"
                "create,2,CreateActor,b,,0,0.3,0.300,true,,0,\n"
                "create,3,CreateActor,c,,0,9,9.000,false,Unavailable,0,boom\n"
            )
            records = runner.op_records(calls, "density_0040", "ts", "c", "t", {"actors": "40"})
        self.assertEqual(
            [r["metric"] for r in records], ["density_0040_create_actor", "density_0040_resume_actor_first_resume"]
        )
        self.assertEqual(set(records[0]), {"timestamp", "tag", "test_name", "metric", "measurements"})
        m = records[0]["measurements"]
        self.assertEqual(m["actors"], "40")
        self.assertEqual((m["num_requests"], m["failure_count"]), (3, 1))
        self.assertAlmostEqual(m["p50"], 100)
        self.assertAlmostEqual(m["max"], 300)
        self.assertAlmostEqual(m["mean"], 200)


class RunDensityTest(unittest.TestCase):
    def run_density(self, summaries, max_actors=100, rcs=None):
        """Runs run_density with a fake wakestorm that writes summaries in
        order for the create steps. Returns (ok, the -phase of each call,
        the metric prefix of each call)."""
        calls = []
        rcs = list(rcs) if rcs is not None else []

        def fake(flags, out, extra, logs):
            calls.append(flags[1])
            if flags[1] == "create":
                summary = summaries.pop(0)
                if summary is not None:
                    out.mkdir()
                    (out / "summary.json").write_text(json.dumps(summary))
                return rcs.pop(0) if rcs else 0
            return 0

        args = runner.parse_args(["--name", "t", "--tag", "c", "--dest", "/d", "--scenario", "density", "--max-actors", str(max_actors)])
        with tempfile.TemporaryDirectory() as d, mock.patch("runner.wakestorm", side_effect=fake):
            ok, outs = runner.run_density(args, Path(d), io.StringIO())
        self.metrics = [m for _, m, _ in outs]
        return ok, calls

    def test_runs_to_max_actors(self):
        ok, calls = self.run_density([first_resume(running=40), first_resume(running=10)], max_actors=50)
        self.assertTrue(ok)
        self.assertEqual(calls, ["create", "create", "delete"])
        self.assertEqual(self.metrics, ["density_0040", "density_0050", "density_delete"])

    def test_limit_stops_and_still_passes(self):
        ok, calls = self.run_density([first_resume(running=40), first_resume(failed=3)], rcs=[0, 1])
        self.assertTrue(ok)
        self.assertEqual(calls, ["create", "create", "delete"])

    def test_missing_summary_fails_and_still_deletes(self):
        ok, calls = self.run_density([None])
        self.assertFalse(ok)
        self.assertEqual(calls, ["create", "delete"])

    def test_create_failure_fails_and_still_deletes(self):
        ok, calls = self.run_density([first_resume(failed=40, create_failed=40)], rcs=[1])
        self.assertFalse(ok)
        self.assertEqual(calls, ["create", "delete"])

    def test_interrupted_wakestorm_fails_and_still_deletes(self):
        ok, calls = self.run_density([first_resume(failed=3)], rcs=[130])
        self.assertFalse(ok)
        self.assertEqual(calls, ["create", "delete"])


class MainTest(unittest.TestCase):
    def main(self, write_err=None):
        """Runs main for a passing latency run into a temporary --dest, with
        writing the status ConfigMap failing with write_err. Returns the
        exit code."""
        dest = self.enterContext(tempfile.TemporaryDirectory())
        argv = ["runner.py", "--name", "t", "--tag", "c", "--dest", dest, "--status-configmap", "job-1",
                "--scenario", "latency"]
        self.write = self.enterContext(mock.patch("runner.write_status_configmap", side_effect=write_err))
        with (
            mock.patch("sys.argv", argv),
            mock.patch("runner.run_latency", return_value=(True, [])),
            # The run's own work directory, not the one under /tmp.
            mock.patch("runner.Path", side_effect=lambda p: Path(dest, "work") if p.endswith("-runner") else Path(p)),
            mock.patch("sys.stdout", io.StringIO()),
            mock.patch("sys.stderr", io.StringIO()),
            self.assertRaises(SystemExit) as exit_,
        ):
            runner.main()
        return exit_.exception.code

    def test_writes_the_status_configmap(self):
        self.assertEqual(self.main(), 0)
        self.write.assert_called_once_with("job-1", json.dumps({"ok": True, "stats_generated": False}))

    def test_failed_status_configmap_fails_the_run(self):
        self.assertEqual(self.main(RuntimeError("forbidden")), 1)


if __name__ == "__main__":
    unittest.main()
