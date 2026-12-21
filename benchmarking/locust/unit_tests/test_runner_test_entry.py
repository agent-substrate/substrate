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

"""Unit tests for runner.py's --test-entry and --run-ts, and the artifacts it stores."""

import argparse
import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from kubernetes.client.rest import ApiException

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.append(str(Path(__file__).resolve().parents[2]))

import runner  # noqa: E402


class TestEntryTest(unittest.TestCase):
    def test_json_object(self):
        self.assertEqual(runner.json_object('{"name": "t", "observers": []}'), {"name": "t", "observers": []})
        for bad in ("{oops", "[]"):
            with self.subTest(bad=bad), self.assertRaises(argparse.ArgumentTypeError):
                runner.json_object(bad)

    def test_the_run_config_shows_the_whole_entry(self):
        a = argparse.Namespace(name="t", tag="c", file="tests/glutton.py", duration="1m", users=1,
                               allow_empty_stats=False, locust_extra=[],
                               test_entry={"name": "t", "evaluations": [{"name": "e"}]})
        logs = io.StringIO()
        with contextlib.redirect_stdout(io.StringIO()):
            runner.log_run_config(a, "d", Path("w"), logs)
        self.assertIn('  test entry:\n    {\n      "name": "t",\n      "evaluations": [\n', logs.getvalue())

    def test_run_test_forwards_workload_config_to_boomer(self):
        tasks = [
            {"template": "sweperf-astropy-7336", "steps": 21},
            {"template": "sweperf-django-11099", "steps": 15},
        ]
        args = argparse.Namespace(
            file="/app/tests/sweperf.py",
            duration="1m",
            users=2,
            locust_extra=["--sweperf-num-cycles", "4"],
            actors_per_user=None,
            total_actors=None,
            spawn_concurrency=None,
            actor_deadline=None,
        )
        launched = []

        def fake_popen(cmd, **_kwargs):
            launched.append(cmd)
            proc = mock.Mock()
            proc.stdout = io.StringIO("")
            proc.wait.return_value = 0
            proc.returncode = 0
            return proc

        with mock.patch.dict(os.environ, {"WORKLOAD_CONFIG": json.dumps({"sweperf_tasks": tasks})}), \
             mock.patch.object(runner.subprocess, "Popen", side_effect=fake_popen), \
             contextlib.redirect_stdout(io.StringIO()):
            rc = runner.run_test(args, Path("/tmp/c"), io.StringIO(), io.StringIO())
        self.assertEqual(rc, 0)
        boomer_cmd = launched[1]
        cfg_idx = boomer_cmd.index("--config-json") + 1
        self.assertEqual(
            json.loads(boomer_cmd[cfg_idx]),
            {"sweperf_num_cycles": 4, "sweperf_tasks": tasks},
        )

    def test_run_test_rejects_malformed_workload_config_before_spawning(self):
        args = argparse.Namespace(
            file="/app/tests/sweperf.py",
            duration="1m",
            users=2,
            locust_extra=[],
            actors_per_user=None,
            total_actors=None,
            spawn_concurrency=None,
            actor_deadline=None,
        )
        with mock.patch.dict(os.environ, {"WORKLOAD_CONFIG": "[]"}), \
             mock.patch.object(runner.subprocess, "Popen") as popen:
            with self.assertRaisesRegex(ValueError, "must be a JSON object"):
                runner.run_test(args, Path("/tmp/c"), io.StringIO(), io.StringIO())
        popen.assert_not_called()


class StoredArtifactsTest(unittest.TestCase):
    ARGV = ["runner.py", "-f", "tests/glutton.py", "-t", "1m", "-u", "10", "--tag", "unit", "--name", "unit-run",
            "--no-cluster-facts", "--no-phase-breakdown", "--allow-empty-stats"]

    @staticmethod
    def locust(_args, csv_prefix, _logs, _traces):
        """What locust leaves: its CSVs, named after the --csv prefix."""
        Path(f"{csv_prefix}_stats.csv").write_text("Type,Name,Request Count\nPOST,CreateActor,3\n")
        Path(f"{csv_prefix}_failures.csv").write_text("Method,Name,Error,Occurrences\n")
        return 0

    def stored(self, *flags: str) -> list[str]:
        uploaded = []
        with mock.patch.object(runner, "run_test", self.locust), \
             mock.patch.object(runner, "upload", lambda src, dest: uploaded.append(dest)), \
             mock.patch.object(runner, "append_trial_summary"), \
             mock.patch.object(runner, "extract_and_record_server_telemetry"), \
             mock.patch.object(runner, "append_ladder_steps", return_value=0), \
             mock.patch.object(sys, "argv", self.ARGV + list(flags)), \
             contextlib.redirect_stdout(io.StringIO()):
            runner.main()
        return uploaded

    def test_artifacts_are_stored_by_name_under_the_run_ts(self):
        prefix = "/dest/runs/unit-run/run_date=2026-10-11/run_ts=1791701190/run_tag=unit"
        self.assertEqual(self.stored("--dest", "/dest", "--run-ts", "1791701190"), [
            f"{prefix}/{name}" for name in
            ("failures.csv", "logs.txt", "stats.csv", "stats.jsonl", "status.json", "traces.txt")])

    def _run_with_uploads(self, *flags: str) -> tuple[dict[str, bytes], list[str]]:
        uploaded: dict[str, bytes] = {}
        order: list[str] = []

        def fake_upload(src: Path, dest: str) -> None:
            uploaded[Path(dest).name] = src.read_bytes()
            order.append(f"upload:{Path(dest).name}")

        with mock.patch.object(runner, "run_test", self.locust), \
             mock.patch.object(runner, "upload", fake_upload), \
             mock.patch.object(runner, "append_trial_summary"), \
             mock.patch.object(runner, "extract_and_record_server_telemetry"), \
             mock.patch.object(runner, "append_ladder_steps", return_value=0), \
             mock.patch.object(sys, "argv", self.ARGV + list(flags)), \
             contextlib.redirect_stdout(io.StringIO()), \
             contextlib.redirect_stderr(io.StringIO()):
            runner.main()
        return uploaded, order

    def test_status_json_includes_alerts(self):
        with tempfile.TemporaryDirectory() as tmp:
            dest = str(Path(tmp) / "dest")
            evs_fail = [{
                "name": "health",
                "variables": [{"name": "r", "source": "run_results",
                               "source_cfg": {"metric": "POST_CreateActor", "measurements": ["request_count"]}}],
                "conditions": [{
                    "name": "min_req",
                    "cel": "r.request_count >= 10",
                    "alerts": [{"action": "exit_err", "message": "count={{r.request_count}}"}],
                }],
            }]
            uploaded, _ = self._run_with_uploads(
                "--dest", dest, "--run-ts", "1791701190",
                "--test-entry", json.dumps({"name": "unit-run", "evaluations": evs_fail}),
            )
            status = json.loads(uploaded["status.json"])
            self.assertEqual(status["locust_exit_code"], 0)
            self.assertTrue(status["stats_generated"])
            self.assertEqual(len(status["alerts"]), 1)
            self.assertEqual(status["alerts"][0]["action"], "exit_err")
            self.assertEqual(status["alerts"][0]["message"], "count=3")
            self.assertNotIn("evaluation_error", status)

            # Passing evaluations yield alerts: [].
            evs_pass = [{
                "name": "health",
                "variables": [{"name": "r", "source": "run_results",
                               "source_cfg": {"metric": "POST_CreateActor", "measurements": ["request_count"]}}],
                "conditions": [{
                    "name": "min_req",
                    "cel": "r.request_count >= 1",
                    "alerts": [{"action": "exit_err", "message": "count={{r.request_count}}"}],
                }],
            }]
            uploaded_pass, _ = self._run_with_uploads(
                "--dest", dest, "--run-ts", "1791701190",
                "--test-entry", json.dumps({"name": "unit-run", "evaluations": evs_pass}),
            )
            self.assertEqual(json.loads(uploaded_pass["status.json"])["alerts"], [])

            # Absent evaluations yield alerts: [].
            uploaded_none, _ = self._run_with_uploads("--dest", dest, "--run-ts", "1791701190")
            self.assertEqual(json.loads(uploaded_none["status.json"])["alerts"], [])

    def test_status_json_includes_evaluation_error_on_config_error(self):
        uploaded, _ = self._run_with_uploads(
            "--dest", "/dest", "--run-ts", "1791701190",
            "--test-entry", json.dumps({"name": "unit-run", "evaluations": [{"name": "Bad"}]}),
        )
        status = json.loads(uploaded["status.json"])
        self.assertEqual(status["alerts"], [])
        self.assertIn("evaluation_error", status)
        self.assertTrue(status["evaluation_error"].startswith("config:"))

    def test_status_json_includes_evaluation_error_on_import_error(self):
        with mock.patch.dict(sys.modules, {"evaluate": None}):
            uploaded, _ = self._run_with_uploads(
                "--dest", "/dest", "--run-ts", "1791701190",
                "--test-entry", json.dumps({"name": "unit-run", "evaluations": [{"name": "e"}]}),
            )
        status = json.loads(uploaded["status.json"])
        self.assertEqual(status["alerts"], [])
        self.assertIn("evaluation_error", status)
        self.assertTrue(status["evaluation_error"].startswith("ImportError:"))

    def test_status_json_includes_evaluation_error_on_runtime_exception(self):
        with mock.patch.object(runner, "run_evaluations", side_effect=RuntimeError("eval crash")):
            uploaded, _ = self._run_with_uploads(
                "--dest", "/dest", "--run-ts", "1791701190",
                "--test-entry", json.dumps({"name": "unit-run", "evaluations": [{"name": "e"}]}),
            )
        status = json.loads(uploaded["status.json"])
        self.assertEqual(status["alerts"], [])
        self.assertEqual(status["evaluation_error"], "RuntimeError: eval crash")

    def test_omitting_status_configmap_makes_no_k8s_calls(self):
        with mock.patch.object(runner, "write_status_configmap") as write_cm:
            self._run_with_uploads("--dest", "/dest", "--run-ts", "1791701190")
        write_cm.assert_not_called()

    def test_status_configmap_writes_after_upload_and_exits_on_failure(self):
        events: list[str] = []

        def fake_upload(_src: Path, dest: str) -> None:
            events.append(f"upload:{Path(dest).name}")

        def fake_write(cm_name, status_json, stats_jsonl=None):
            events.append(f"cm:{cm_name}")
            raise RuntimeError("apiserver down")

        with mock.patch.object(runner, "run_test", self.locust), \
             mock.patch.object(runner, "upload", fake_upload), \
             mock.patch.object(runner, "append_trial_summary"), \
             mock.patch.object(runner, "extract_and_record_server_telemetry"), \
             mock.patch.object(runner, "append_ladder_steps", return_value=0), \
             mock.patch.object(runner, "write_status_configmap", fake_write), \
             mock.patch.object(sys, "argv", [*self.ARGV, "--dest", "/dest", "--run-ts", "1791701190",
                                             "--status-configmap", "job-1"]), \
             contextlib.redirect_stdout(io.StringIO()), \
             contextlib.redirect_stderr(io.StringIO()), \
             self.assertRaises(SystemExit) as exit_:
            runner.main()
        self.assertEqual(exit_.exception.code, 1)
        self.assertIn("upload:status.json", events)
        self.assertEqual(events[-1], "cm:job-1")

    def test_status_configmap_missing_kube_creds_exits_after_upload(self):
        uploaded: list[str] = []

        def fake_upload(_src: Path, dest: str) -> None:
            uploaded.append(Path(dest).name)

        with mock.patch.object(runner, "run_test", self.locust), \
             mock.patch.object(runner, "upload", fake_upload), \
             mock.patch.object(runner, "append_trial_summary"), \
             mock.patch.object(runner, "extract_and_record_server_telemetry"), \
             mock.patch.object(runner, "append_ladder_steps", return_value=0), \
             mock.patch.object(runner, "load_kube_config", return_value=False), \
             mock.patch.object(sys, "argv", [*self.ARGV, "--dest", "/dest", "--run-ts", "1791701190",
                                             "--status-configmap", "job-1"]), \
             contextlib.redirect_stdout(io.StringIO()), \
             contextlib.redirect_stderr(io.StringIO()), \
             self.assertRaises(SystemExit) as exit_:
            runner.main()
        self.assertEqual(exit_.exception.code, 1)
        self.assertIn("status.json", uploaded)

    def test_optional_dest_and_configmap_stats(self):
        cases = [
            # label, extra_flags, run_fn, want_exit, want_uploads, want_stats_in_cm
            ("with dest and stats", ["--dest", "/dest"], self.locust, 0, True, True),
            ("no dest with stats", [], self.locust, 0, False, True),
            ("empty dest with stats", ["--dest", ""], self.locust, 0, False, True),
            ("failed run without stats", [], lambda *_args: 1, 1, False, False),
        ]
        for label, extra_flags, run_fn, want_exit, want_uploads, want_stats_in_cm in cases:
            with self.subTest(label=label), tempfile.TemporaryDirectory() as tmp:
                uploaded: list[str] = []
                cm_calls: list[tuple[str, str, str | None]] = []

                def fake_upload(_src: Path, dest: str) -> None:
                    uploaded.append(dest)

                def fake_write_cm(cm_name: str, status_json: str, stats_jsonl: str | None = None) -> None:
                    cm_calls.append((cm_name, status_json, stats_jsonl))

                argv = [
                    "runner.py", "-f", "tests/glutton.py", "-t", "1m", "-u", "10",
                    "--tag", "unit", "--name", "unit-run", "--no-cluster-facts",
                    "--no-phase-breakdown", "--run-ts", "1791701190",
                    "--status-configmap", "job-1", *extra_flags,
                ]
                out = io.StringIO()
                with mock.patch.object(runner, "run_test", run_fn), \
                     mock.patch.object(runner, "upload", fake_upload), \
                     mock.patch.object(runner, "append_trial_summary"), \
                     mock.patch.object(runner, "extract_and_record_server_telemetry"), \
                     mock.patch.object(runner, "append_ladder_steps", return_value=0), \
                     mock.patch.object(runner, "write_status_configmap", fake_write_cm), \
                     mock.patch.object(sys, "argv", argv), \
                     contextlib.redirect_stdout(out), \
                     contextlib.redirect_stderr(io.StringIO()):
                    if want_exit == 0:
                        runner.main(work_root=Path(tmp))
                    else:
                        with self.assertRaises(SystemExit) as exit_:
                            runner.main(work_root=Path(tmp))
                        self.assertEqual(exit_.exception.code, want_exit)

                self.assertEqual(bool(uploaded), want_uploads)
                if not want_uploads:
                    self.assertIn("dest_prefix:    (none, uploads skipped)", out.getvalue())
                    self.assertNotIn("no-dest", out.getvalue())
                self.assertEqual(len(cm_calls), 1)
                cm_name, status_json, stats_jsonl = cm_calls[0]
                self.assertEqual(cm_name, "job-1")
                status = json.loads(status_json)
                self.assertEqual(set(status), {"locust_exit_code", "stats_generated", "alerts"})
                if want_stats_in_cm:
                    self.assertIsNotNone(stats_jsonl)
                    self.assertIn("POST_CreateActor", stats_jsonl)
                else:
                    self.assertIsNone(stats_jsonl)

    def test_from_test_without_dest_stays_invalid(self):
        evs = [{
            "name": "health",
            "variables": [{"name": "v", "source": "cel", "source_cfg": {
                "inputs": [{"name": "one_user", "from_test": "t1", "reader": "json_lines",
                            "reader_cfg": {"file": "logs.txt"}}],
                "values": [{"name": "u", "cel": "one_user.uri"}],
            }}],
            "conditions": [{"name": "ok", "cel": "v.u != ''"}],
        }]
        with tempfile.TemporaryDirectory() as tmp:
            cm_calls: list[tuple[str, str, str | None]] = []
            argv = [
                *self.ARGV, "--run-ts", "1791701190", "--status-configmap", "job-1",
                "--test-entry", json.dumps({"name": "unit-run", "evaluations": evs}),
            ]
            with mock.patch.object(runner, "run_test", self.locust), \
                 mock.patch.object(runner, "upload") as upload_mock, \
                 mock.patch.object(runner, "append_trial_summary"), \
                 mock.patch.object(runner, "extract_and_record_server_telemetry"), \
                 mock.patch.object(runner, "append_ladder_steps", return_value=0), \
                 mock.patch.object(runner, "write_status_configmap",
                                   side_effect=lambda *a: cm_calls.append(a)), \
                 mock.patch.object(sys, "argv", argv), \
                 contextlib.redirect_stdout(io.StringIO()):
                runner.main(work_root=Path(tmp))
            upload_mock.assert_not_called()
            eval_files = list(Path(tmp).rglob("evaluation.json"))
            self.assertEqual(len(eval_files), 1)
            report = json.loads(eval_files[0].read_text())
            self.assertEqual(report["summary"]["status"], "invalid")
            reason = report["evaluations"][0]["variables"][0]["invalid_reason"]
            self.assertEqual(reason, "input 'one_user': no run of t1: from_test needs --dest")
            self.assertNotIn("no-dest", cm_calls[0][2] or "")
            self.assertEqual(json.loads(cm_calls[0][1])["alerts"], [])

    def test_this_run_uri_without_dest_is_empty(self):
        evs = [{
            "name": "health",
            "variables": [{"name": "v", "source": "cel", "source_cfg": {
                "inputs": [{"name": "logs", "reader": "json_lines",
                            "reader_cfg": {"file": "logs.txt"}}],
                "values": [{"name": "u", "cel": "logs.uri"}],
            }}],
            "conditions": [{"name": "ok", "cel": "v.u == ''"}],
        }]
        with tempfile.TemporaryDirectory() as tmp:
            cm_calls: list[tuple[str, str, str | None]] = []
            argv = [
                *self.ARGV, "--run-ts", "1791701190", "--status-configmap", "job-1",
                "--test-entry", json.dumps({"name": "unit-run", "evaluations": evs}),
            ]
            with mock.patch.object(runner, "run_test", self.locust), \
                 mock.patch.object(runner, "upload") as upload_mock, \
                 mock.patch.object(runner, "append_trial_summary"), \
                 mock.patch.object(runner, "extract_and_record_server_telemetry"), \
                 mock.patch.object(runner, "append_ladder_steps", return_value=0), \
                 mock.patch.object(runner, "write_status_configmap",
                                   side_effect=lambda *a: cm_calls.append(a)), \
                 mock.patch.object(sys, "argv", argv), \
                 contextlib.redirect_stdout(io.StringIO()):
                runner.main(work_root=Path(tmp))
            upload_mock.assert_not_called()
            eval_files = list(Path(tmp).rglob("evaluation.json"))
            self.assertEqual(len(eval_files), 1)
            report = json.loads(eval_files[0].read_text())
            self.assertEqual(report["evaluations"][0]["variables"][0]["values"]["u"], "")
            self.assertNotIn("no-dest", cm_calls[0][2] or "")


class StatusConfigMapTest(unittest.TestCase):
    def test_write_status_configmap_creates(self):
        v1 = mock.MagicMock()
        with mock.patch.object(runner, "load_kube_config", return_value=True), \
             mock.patch("kubernetes.client.CoreV1Api", return_value=v1):
            runner.write_status_configmap("job-1", '{"ok": true}\n')
            v1.create_namespaced_config_map.assert_called_once()
            body = v1.create_namespaced_config_map.call_args.args[1]
            self.assertEqual(body.metadata.name, "job-1")
            self.assertEqual(body.metadata.namespace, "benchmarking")
            self.assertEqual(body.metadata.labels, {"app": "substrate-benchmark-runner"})
            self.assertEqual(body.data, {"status.json": '{"ok": true}\n'})

            v1.create_namespaced_config_map.side_effect = ApiException(status=409)
            with self.assertRaises(ApiException):
                runner.write_status_configmap("job-1", '{"ok": true}\n')

    def test_write_status_configmap_missing_kube_config_raises(self):
        with mock.patch.object(runner, "load_kube_config", return_value=False), \
             self.assertRaisesRegex(RuntimeError, "no Kubernetes credentials"):
            runner.write_status_configmap("job-1", '{"ok": true}\n')

    def test_write_status_configmap_stats_jsonl_and_size_limit(self):
        status = '{"ok": true}\n'
        status_len = len(status.encode("utf-8"))
        # 'é' is 2 bytes in UTF-8, so byte count differs from character count.
        exact = "é" * ((1_048_576 - status_len) // 2) + "a" * ((1_048_576 - status_len) % 2)
        over = exact + "a"
        cases = [
            ("omitted", None, False),
            ("small stats", '{"metric": "m"}\n', True),
            ("empty stats", "", True),
            ("exact 1 MiB limit", exact, True),
            ("over 1 MiB limit", over, False),
        ]
        for label, stats_jsonl, want_stats in cases:
            with self.subTest(label=label):
                v1 = mock.MagicMock()
                out = io.StringIO()
                with mock.patch.object(runner, "load_kube_config", return_value=True), \
                     mock.patch("kubernetes.client.CoreV1Api", return_value=v1), \
                     contextlib.redirect_stdout(out):
                    runner.write_status_configmap("job-1", status, stats_jsonl)
                body = v1.create_namespaced_config_map.call_args.args[1]
                self.assertEqual(body.data["status.json"], status)
                if want_stats:
                    self.assertEqual(body.data["stats.jsonl"], stats_jsonl)
                else:
                    self.assertEqual(body.data, {"status.json": status})
                    if stats_jsonl is not None:
                        self.assertIn(str(len(stats_jsonl.encode("utf-8"))), out.getvalue())


if __name__ == "__main__":
    unittest.main()
