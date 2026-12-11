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

"""Unit tests for orchestrator-driven sweep search and artifact promotion."""

import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from alerts import AlarmBell, SweepAbort, load_alarm_bells
import sweep


def _base_test(**overrides):
    test = {
        "name": "density_sweep",
        "type": "locust",
        "targetCluster": "dev",
        "file": "/app/tests/agentsession.py",
        "duration": "60m",
        "users": 256,
        "flags": ["--spawn-rate", "10", "--lifecycle-mode", "none"],
        "sweep": {"start": 8, "resolution": 8, "stepDuration": "3m"},
        "evaluations": [
            {
                "name": "gates",
                "variables": [],
                "conditions": [
                    {
                        "name": "ok",
                        "cel": "true",
                        "alerts": [{"action": "fail_step", "message": "gate failed"}],
                    }
                ],
            }
        ],
    }
    test.update(overrides)
    return test


def _alert(action="fail_step", message="gate failed", *, status="fail", contexts=None, evaluation="gates", condition="ok"):
    return {
        "evaluation": evaluation,
        "condition": condition,
        "status": status,
        "action": action,
        "message": message,
        "contexts": list(contexts) if contexts is not None else ["*"],
        "config": {},
    }


def _ok_step(*alerts):
    return ("complete", {"locust_exit_code": 0, "stats_generated": True, "alerts": list(alerts)}, None)


class _AbortBell(AlarmBell):
    action = "abort_sweep"
    sweep_control = True

    @staticmethod
    def Act(message, config):
        raise SweepAbort(message)


class ValidateSweepTest(unittest.TestCase):
    def test_valid_configs_pass(self):
        sweep.validate(_base_test())
        for mode in ("full", "on_fail", "none"):
            sweep.validate(_base_test(sweep={"stepDuration": "3m", "cleanup": mode}))
        sweep.validate(_base_test(users=8, sweep={"start": 8, "resolution": 1, "stepDuration": "3m"}))

    def test_rejects_invalid_shape_bounds_and_cleanup(self):
        for overrides, pattern in (
            ({"type": "nighthawk-ingress"}, "only for type locust"),
            ({"sweep": None}, "'sweep' must be a mapping"),
            ({"sweep": {"stepDuration": "3m", "bogus": 1}}, "unknown key 'bogus'"),
            ({"sweep": {"start": 8}}, "requires a string 'stepDuration'"),
            ({"duration": "2m", "sweep": {"stepDuration": "3m"}}, "exceeds test duration"),
            ({"duration": "bogus"}, "invalid duration"),
            ({"users": 16, "sweep": {"start": 32, "stepDuration": "3m"}}, "must be <= users"),
            ({"sweep": {"start": True, "stepDuration": "3m"}}, "sweep.start must be a positive integer"),
            ({"sweep": {"resolution": 0, "stepDuration": "3m"}}, "sweep.resolution must be a positive integer"),
            ({"sweep": {"stepDuration": "3m", "cleanup": "bogus"}}, "sweep.cleanup must be one of"),
            ({"file": "/app/tests/agentsession.py,/app/shapes/ladder_shape.py"}, "LoadTestShape"),
            ({"flags": ["--spawn-rate", "fast"]}, "invalid --spawn-rate"),
        ):
            with self.subTest(overrides=overrides), self.assertRaisesRegex(ValueError, pattern):
                sweep.validate(_base_test(**overrides))

    def test_rejects_conflicting_flags(self):
        for bad_flags in (["-u", "10"], ["--users=10"], ["-t", "5m"], ["--run-time", "5m"], ["--staging-subdir", "x"], ["-u10"]):
            with self.subTest(bad_flags=bad_flags), self.assertRaisesRegex(ValueError, "cannot be set in flags"):
                sweep.validate(_base_test(flags=bad_flags))

    def test_requires_matching_sweep_control_alert_and_blocks_non_sweep(self):
        no_fail_step = _base_test(
            evaluations=[{"name": "gates", "conditions": [{"name": "ok", "cel": "true", "alerts": [{"action": "exit_err", "message": "m"}]}]}]
        )
        with self.assertRaisesRegex(ValueError, "sweep-control action"):
            sweep.validate(no_fail_step)

        bad_conds = _base_test(evaluations=[{"name": "gates", "conditions": 42}])
        with self.assertRaisesRegex(ValueError, "sweep-control action"):
            sweep.validate(bad_conds)

        release_only = _base_test(
            evaluations=[{"name": "gates", "conditions": [{"name": "ok", "cel": "true", "alerts": [{"action": "fail_step", "message": "m", "contexts": ["Release"]}]}]}]
        )
        with self.assertRaisesRegex(ValueError, "no sweep-control alert matches"):
            sweep.validate(release_only, run_context="Nightly")
        sweep.validate(release_only, run_context="Release")

        non_sweep = copy.deepcopy(_base_test())
        non_sweep.pop("sweep")
        with self.assertRaisesRegex(ValueError, "only valid on tests with a 'sweep' block"):
            sweep.validate_non_sweep_alerts(non_sweep)


class BuildStepAndClassifyTest(unittest.TestCase):
    def test_extends_duration_for_ramp_and_defaults_spawn_rate_to_one(self):
        step = sweep.build_step_test(_base_test(), 25, "u0025")
        self.assertNotIn("sweep", step)
        self.assertEqual((step["users"], step["duration"]), (25, "183s"))
        self.assertEqual(step["flags"][-2:], ["--staging-subdir", "u0025"])
        self.assertEqual(sweep.build_step_test(_base_test(flags=["-r5"]), 12, "u0012")["duration"], "183s")
        self.assertEqual(sweep.build_step_test(_base_test(flags=[]), 20, "u0020")["duration"], "200s")

    def test_classify_step_outcomes_and_custom_alarm_bell(self):
        self.assertEqual(sweep.classify_step("failed", None, "job failed", None), ("abort", "job failed", []))
        self.assertEqual(sweep.classify_step("complete", {"evaluation_error": "bad cel"}, None, None), ("abort", "evaluation error: bad cel", []))

        outcome, reason, _ = sweep.classify_step("complete", {"alerts": [_alert("fail_step", "missing", status="invalid")]}, None, None)
        self.assertEqual(outcome, "abort")
        self.assertIn("invalid gating evaluation", reason)

        outcome, reason, other = sweep.classify_step(
            "complete",
            {"alerts": [_alert("fail_step", "p90 > 1024", condition="p90"), _alert("exit_err", "warn", condition="w")]},
            None,
            "Nightly",
        )
        self.assertEqual((outcome, [a["action"] for a in other]), ("fail", ["exit_err"]))
        self.assertIn("p90 > 1024", reason)

        registry = {**load_alarm_bells(), _AbortBell.action: _AbortBell}
        outcome, reason, _ = sweep.classify_step(
            "complete", {"alerts": [_alert("abort_sweep", "loadgen saturated")]}, None, None, alarm_bells=registry
        )
        self.assertEqual(outcome, "abort")
        self.assertIn("loadgen saturated", reason)

        other_ctx = {"alerts": [_alert("fail_step", "p90", contexts=["Release"])]}
        self.assertEqual(sweep.classify_step("complete", other_ctx, None, "Nightly"), ("pass", None, []))


class RunSweepAndPromoteTest(unittest.TestCase):
    RUN_TS = 1796838121

    def _run(self, test, run_job, *, dest, deploy=None, teardown=None, tag="t1", clock=None):
        kwargs = {
            "deploy": deploy or (lambda _st: None),
            "run_job": run_job,
            "teardown": teardown or (lambda _st: None),
            "dest": str(dest),
            "tag": tag,
            "run_ts": self.RUN_TS,
            "run_context": None,
        }
        if clock is not None:
            kwargs["clock"] = clock
        return sweep.run_sweep(test, **kwargs)

    def _write_step_artifacts(self, root: Path, test_name: str, tag: str, subdir: str, u: int):
        step_dir = Path(sweep.run_prefix_uri(str(root), test_name, self.RUN_TS, tag, root="staging")) / subdir
        (step_dir / "pprof").mkdir(parents=True, exist_ok=True)
        (step_dir / "stats.jsonl").write_text(
            json.dumps({"metric": "trial_summary", "measurements": {"live_actors": str(u)}}) + "\n",
            encoding="utf-8",
        )
        (step_dir / "server_summary.json").write_text(json.dumps({"u": u}), encoding="utf-8")
        (step_dir / "pprof" / "heap.pb.gz").write_bytes(b"pprof-bytes")
        (step_dir / "status.json").write_text(json.dumps({"locust_exit_code": 0}), encoding="utf-8")

    def _read_rows(self, root: Path, test_name: str, tag: str = "t1") -> dict[str, dict]:
        run_dir = Path(sweep.run_prefix_uri(str(root), test_name, self.RUN_TS, tag))
        return {
            json.loads(line)["metric"]: json.loads(line)["measurements"]
            for line in (run_dir / "stats.jsonl").read_text(encoding="utf-8").splitlines()
            if line.strip()
        }

    def test_doubling_and_bisection_full_cleanup_promotes_winner_locally(self):
        with tempfile.TemporaryDirectory() as td:
            dest = Path(td)
            test = _base_test(
                users=128,
                flags=["--spawn-rate", "10"],
                sweep={"start": 16, "resolution": 8, "stepDuration": "1m", "cleanup": "full"},
            )
            seen_u, counts, now = [], [0, 0], [0.0]

            def run_job(st):
                u = st["users"]
                seen_u.append(u)
                self._write_step_artifacts(dest, test["name"], "abc1234", st["flags"][-1], u)
                now[0] += 10.0
                if u <= 40:
                    return _ok_step(_alert("notify", f"note u={u}", evaluation="obs", condition="note"))
                return _ok_step(_alert("fail_step", f"p90 breached at u={u}", condition="p90"))

            status, data, err = self._run(
                test,
                run_job,
                dest=dest,
                tag="abc1234",
                deploy=lambda _st: counts.__setitem__(0, counts[0] + 1),
                teardown=lambda _st: (counts.__setitem__(1, counts[1] + 1), None)[1],
                clock=lambda: now[0],
            )
            self.assertEqual((status, err), ("complete", None))
            self.assertEqual(seen_u, [16, 32, 64, 48, 40])
            self.assertEqual(counts, [5, 5])
            self.assertEqual(data["alerts"][0]["message"], "note u=40")

            run_dir = Path(sweep.run_prefix_uri(str(dest), test["name"], self.RUN_TS, "abc1234"))
            self.assertEqual(json.loads((run_dir / "server_summary.json").read_text())["u"], 40)
            self.assertEqual((run_dir / "pprof" / "heap.pb.gz").read_bytes(), b"pprof-bytes")
            rows = self._read_rows(dest, test["name"], "abc1234")
            self.assertEqual(
                (rows["trial_summary"]["live_actors"], rows["density_limit"]["max_users"], rows["density_limit"]["first_failed_users"]),
                ("40", "40", "48"),
            )
            self.assertEqual(rows["density_step_005"]["users"], "40")

    def test_cleanup_modes_on_fail_and_none(self):
        for mode, want_events in (
            (
                "on_fail",
                ["deploy:16", "run:16", "run:32", "run:64", "teardown:64", "deploy:48", "run:48", "teardown:48", "deploy:40", "run:40", "teardown:40"],
            ),
            (
                "none",
                ["deploy:16", "run:16", "run:32", "run:64", "run:48", "run:40", "teardown:16"],
            ),
        ):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as td:
                test = _base_test(users=128, sweep={"start": 16, "resolution": 8, "stepDuration": "1m", "cleanup": mode})
                events: list[str] = []

                def run_job(st):
                    u = st["users"]
                    events.append(f"run:{u}")
                    return _ok_step() if u <= 40 else _ok_step(_alert("fail_step", "slow"))

                status, _data, err = self._run(
                    test,
                    run_job,
                    dest=td,
                    deploy=lambda st: events.append(f"deploy:{st['users']}"),
                    teardown=lambda st: (events.append(f"teardown:{st['users']}"), None)[1],
                )
                rows = self._read_rows(Path(td), test["name"])
                self.assertEqual((status, err, rows["density_limit"]["max_users"]), ("complete", None, "40"))
                self.assertEqual(events, want_events)

    def test_deploy_and_teardown_error_handling(self):
        # Partial deploy failure still tears down once.
        with tempfile.TemporaryDirectory() as td:
            test = _base_test(sweep={"start": 16, "resolution": 8, "stepDuration": "1m", "cleanup": "on_fail"})
            td_calls = []
            status, data, err = self._run(
                test,
                lambda _st: _ok_step(),
                dest=td,
                deploy=lambda _st: (_ for _ in ()).throw(RuntimeError("deploy boom")),
                teardown=lambda st: (td_calls.append(st["users"]), None)[1],
            )
            self.assertEqual((status, data, td_calls), ("error", None, [16]))
            self.assertIn("deploy boom", err)

        # Final teardown error after convergence preserves promoted alerts.
        with tempfile.TemporaryDirectory() as td:
            test = _base_test(users=16, sweep={"start": 16, "resolution": 8, "stepDuration": "1m", "cleanup": "on_fail"})
            status, data, err = self._run(
                test,
                lambda _st: _ok_step(_alert("exit_err", "warn")),
                dest=td,
                teardown=lambda _st: "uninstalling workloads failed: stuck",
            )
            self.assertEqual((status, [a["action"] for a in data["alerts"]]), ("error", ["exit_err"]))
            self.assertIn("uninstalling workloads failed: stuck", err)

        # Unexpected exception from teardown does not double-teardown or escape.
        with tempfile.TemporaryDirectory() as td:
            test = _base_test(users=32, sweep={"start": 16, "resolution": 8, "stepDuration": "1m"})
            td_calls = []

            def bad_td(st):
                td_calls.append(st["users"])
                raise RuntimeError("kubectl crashed")

            status, data, err = self._run(test, lambda _st: _ok_step(), dest=td, teardown=bad_td)
            self.assertEqual((status, data, td_calls), ("error", None, [16]))
            self.assertIn("teardown crashed: kubectl crashed", err)

    def test_step_one_fail_budget_overhead_and_abort(self):
        with tempfile.TemporaryDirectory() as td:
            test = _base_test(sweep={"start": 16, "resolution": 8, "stepDuration": "1m"})
            status, data, err = self._run(test, lambda _st: _ok_step(_alert("fail_step", "s1"), _alert("exit_err", "floor")), dest=td)
            rows = self._read_rows(Path(td), test["name"])
            self.assertEqual((status, err, rows["density_limit"]["max_users"], data["stats_generated"]), ("complete", None, "0", False))
            self.assertEqual([a["action"] for a in data["alerts"]], ["exit_err"])

        # Budget guard accounts for observed deploy/teardown overhead.
        with tempfile.TemporaryDirectory() as td:
            test = _base_test(duration="5m", users=64, sweep={"start": 16, "resolution": 8, "stepDuration": "1m"})
            now = [0.0]

            def slow_job(_st):
                now[0] += 180.0
                return _ok_step()

            status, _data, err = self._run(test, slow_job, dest=td, clock=lambda: now[0])
            rows = self._read_rows(Path(td), test["name"])
            self.assertEqual((status, err, rows["density_limit"]["stop_reason"], rows["density_limit"]["steps_run"]), ("complete", None, "budget exhausted", "1"))

        # Abort after passing step 1 does not promote winner or report locust_exit_code=0.
        with tempfile.TemporaryDirectory() as td:
            dest, calls = Path(td), []
            test = _base_test(users=64, sweep={"start": 16, "resolution": 8, "stepDuration": "1m"})

            def crash_second(st):
                calls.append(st["users"])
                if len(calls) == 1:
                    self._write_step_artifacts(dest, test["name"], "abort", "u0016", 16)
                    return _ok_step()
                return ("failed", None, "Test finished with status: failed")

            status, data, err = self._run(test, crash_second, dest=dest, tag="abort")
            self.assertEqual((status, data), ("error", None))
            self.assertIn("sweep aborted", err)
            run_dir = Path(sweep.run_prefix_uri(str(dest), test["name"], self.RUN_TS, "abort"))
            self.assertFalse((run_dir / "server_summary.json").exists())
            top_status = json.loads((run_dir / "status.json").read_text())
            self.assertEqual((top_status["locust_exit_code"], top_status["stats_generated"]), (1, False))
            abort_rows = self._read_rows(dest, test["name"], "abort")
            self.assertEqual(abort_rows["density_limit"]["max_users"], "0")
            self.assertIn("u=32", abort_rows["density_limit"]["abort_reason"])

    def test_promote_gcs_checks_ls_errors_and_uploads_status_last(self):
        run_prefix = sweep.run_prefix_uri("gs://b/p", "t", self.RUN_TS, "tag1")
        src_prefix = f"{sweep.run_prefix_uri('gs://b/p', 't', self.RUN_TS, 'tag1', root='staging')}/u0032"
        cmds: list[list[str]] = []

        def fake_run(cmd, **_kwargs):
            cmds.append(cmd)
            if cmd[:3] == ["gcloud", "storage", "ls"]:
                return mock.Mock(
                    returncode=0,
                    stderr="",
                    stdout=f"{src_prefix}/logs.txt\n{src_prefix}/logs.txt\n{src_prefix}/pprof/heap.pb.gz\n{src_prefix}/stats.jsonl\n{src_prefix}/status.json\n",
                )
            if cmd[:3] == ["gcloud", "storage", "cp"] and cmd[3].startswith("gs://") and cmd[3].endswith("/stats.jsonl"):
                Path(cmd[4]).write_text(json.dumps({"metric": "trial_summary", "measurements": {}}) + "\n")
            return mock.Mock(returncode=0, stdout="", stderr="")

        with mock.patch("sweep.subprocess.run", side_effect=fake_run):
            sweep.promote_results(
                dest="gs://b/p",
                test_name="t",
                run_ts=self.RUN_TS,
                tag="tag1",
                winner_subdir="u0032",
                summary_rows=[{"metric": "density_limit", "measurements": {"max_users": "32"}}],
                status_payload={"locust_exit_code": 0, "stats_generated": True, "alerts": []},
            )

        cp_dsts = [c[4] for c in cmds if c[:3] == ["gcloud", "storage", "cp"]]
        self.assertEqual(cp_dsts.count(f"{run_prefix}/logs.txt"), 1)
        self.assertIn(f"{run_prefix}/pprof/heap.pb.gz", cp_dsts)
        self.assertEqual(cp_dsts[-2:], [f"{run_prefix}/stats.jsonl", f"{run_prefix}/status.json"])

        for rc, stderr, pattern in (
            (1, "AccessDeniedException", "gcloud storage ls failed.*AccessDeniedException"),
            (0, "", "no winning step artifacts found"),
        ):
            with self.subTest(rc=rc), mock.patch(
                "sweep.subprocess.run", return_value=mock.Mock(returncode=rc, stdout="", stderr=stderr)
            ), self.assertRaisesRegex(RuntimeError, pattern):
                sweep.promote_results(
                    dest="gs://b/p", test_name="t", run_ts=self.RUN_TS, tag="tag1",
                    winner_subdir="u0032", summary_rows=[], status_payload={},
                )


if __name__ == "__main__":
    unittest.main()
