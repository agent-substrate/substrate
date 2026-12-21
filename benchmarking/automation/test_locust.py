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

"""Unit tests for testtypes/locust.py:
python3 benchmarking/automation/test_locust.py"""

import contextlib
import glob
import io
import json
import os
import re
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import yaml

import controlplane
import orchestrator
import workers
from testtypes import locust
from workloads import ate_env, glutton, storage, sweperf

REPO_ROOT = Path(__file__).resolve().parents[2]


def entry(**fields):
    return {
        "name": "t",
        "file": "/app/tests/resumepaused.py,/app/shapes/ladder_shape.py",
        "duration": "21m",
        "users": 200,
        **fields,
    }


CONTROL_PLANE = {"apiServer": {"cpu": 2}}


class ValidateTest(unittest.TestCase):
    def test_without_control_plane(self):
        locust.validate(entry())
        self.assertIsNone(locust.control_plane_config(entry()))

    def test_with_control_plane(self):
        test = entry(runnerCpu="8", runnerMemory="2Gi", controlPlane=CONTROL_PLANE)
        locust.validate(test)
        self.assertEqual(locust.control_plane_config(test), controlplane.config(CONTROL_PLANE))

    # controlplane checks the block; its error names the test.
    def test_invalid_control_plane_names_the_test(self):
        with self.assertRaisesRegex(ValueError, "locust test 't': needs controlPlane.apiServer.cpu"):
            locust.validate(entry(controlPlane={"apiServer": {}}))

    def test_missing_required(self):
        test = entry()
        del test["users"]
        with self.assertRaises(ValueError):
            locust.validate(test)

    # Shape only: the runner validates the rest (benchmarking/evaluate).
    def test_evaluations_shape(self):
        locust.validate(entry(evaluations=[{"name": "e", "anything": "else"}]))
        for bad in ({"evaluations": {"name": "e"}}, {"evaluations": [{"name": ""}]}, {"evaluations": ["e"]}):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "locust test 't': evaluations must"):
                locust.validate(entry(**bad))

    def test_observers_shape(self):
        for ok_obs in (
            None,
            [],
            [{"name": "cp", "type": "pprof"}],
            [{"name": "cp", "type": "pprof", "config": None}],
            [{"name": "cp_1", "type": "custom", "config": {"anything": True}}],
        ):
            with self.subTest(valid=ok_obs):
                locust.validate(entry(observers=ok_obs))

        with self.subTest(bad="non-list"), self.assertRaisesRegex(ValueError, "'observers' must be a list"):
            locust.validate(entry(observers="pprof"))

        bad_items = [
            ("non-dict entry", ["bad"], r"observers\[0\] must be a mapping"),
            ("missing name", [{"type": "pprof"}], r"observers\[0\]\.name must match"),
            ("empty name", [{"name": "", "type": "pprof"}], r"observers\[0\]\.name must match"),
            ("hyphenated name", [{"name": "cp-1", "type": "pprof"}], r"observers\[0\]\.name must match"),
            (
                "duplicate name",
                [{"name": "cp", "type": "pprof"}, {"name": "cp", "type": "custom"}],
                r"observers\[1\]\.name 'cp' is duplicated",
            ),
            ("missing type", [{"name": "cp"}], r"observers\[0\]\.type must be a non-empty string"),
            ("empty type", [{"name": "cp", "type": ""}], r"observers\[0\]\.type must be a non-empty string"),
            (
                "unknown key",
                [{"name": "cp", "type": "pprof", "namespace": "x"}],
                r"observers\[0\] has unknown key 'namespace'; allowed keys are name, type, config",
            ),
            (
                "non-mapping config",
                [{"name": "cp", "type": "pprof", "config": ["a"]}],
                r"observers\[0\]\.config must be a mapping",
            ),
        ]
        for label, bad_obs, pattern in bad_items:
            with self.subTest(bad=label), self.assertRaisesRegex(ValueError, pattern):
                locust.validate(entry(observers=bad_obs))


class PreTestTest(unittest.TestCase):
    def shaped(self, test):
        calls = []
        patcher = mock.patch.object(controlplane, "shape", calls.append)
        patcher.start()
        self.addCleanup(patcher.stop)
        locust.pre_test(test)
        return calls

    def test_without_control_plane_leaves_the_cluster(self):
        self.assertEqual(self.shaped(entry()), [])

    def test_shapes_the_control_plane(self):
        self.assertEqual(self.shaped(entry(controlPlane=CONTROL_PLANE)), [controlplane.config(CONTROL_PLANE)])


class JobTest(unittest.TestCase):
    def render(self, test):
        subs = {
            "JOB_NAME": "j", "NAME": "t", "TAG": "c", "IMAGE": "i", "RUN_TS": 1,
            **locust.job_subs(test),
        }
        tmpl = locust.job_tmpl(os.path.join(os.path.dirname(__file__), "manifests"))
        text = orchestrator.render_template(tmpl, subs, test.get("flags", []))
        self.assertNotIn("${", text)
        jobs = [d for d in yaml.safe_load_all(text) if d and d["kind"] == "Job"]
        self.assertEqual(len(jobs), 1)
        return jobs[0]["spec"]["template"]["spec"]

    def test_defaults_render(self):
        test = entry()
        pod = self.render(test)
        self.assertNotIn("affinity", pod)
        self.assertEqual(
            pod["containers"][0]["resources"],
            {"requests": {"cpu": "500m", "memory": "512Mi"}},
        )
        # monitoring.yaml's boomer-worker job scrapes this port.
        self.assertIn(
            {"name": "boomer-metrics", "containerPort": 8001},
            pod["containers"][0]["ports"],
        )
        args = pod["containers"][0]["args"]
        self.assertEqual(args[args.index("--status-configmap") + 1], "j")

    def test_sized_runner_renders(self):
        test = entry(runnerCpu="8", runnerMemory="2Gi", controlPlane=CONTROL_PLANE,
                     flags=["--actors", "200"])
        pod = self.render(test)
        self.assertEqual(
            pod["containers"][0]["resources"]["requests"],
            {"cpu": "8", "memory": "2Gi"},
        )
        self.assertEqual(pod["containers"][0]["args"][-2:], ["--actors", "200"])


class TestsYamlTest(unittest.TestCase):
    def test_entries_validate(self):
        here = os.path.dirname(__file__)
        paths = [os.path.join(here, "tests.yaml"),
                 *glob.glob(os.path.join(here, "baselines", "*.yaml"))]
        for path in paths:
            with self.subTest(path=os.path.relpath(path, here)), open(path) as f:
                orchestrator.validate_and_normalize_tests(yaml.safe_load(f)["tests"])

    def test_baseline_entries_name_their_version(self):
        # A baseline file's results are compared by version, so each entry
        # must carry the version of the file it is in.
        here = os.path.dirname(__file__)
        for path in glob.glob(os.path.join(here, "baselines", "*.yaml")):
            version = re.search(r"-(v\d+)\.yaml$", path).group(1)
            with open(path) as f:
                tests = yaml.safe_load(f)["tests"]
            for test in tests:
                with self.subTest(test=test["name"]):
                    _, md = orchestrator.split_metadata_flag(test)
                    self.assertEqual(md.get("baseline_version"), version)
                    self.assertIn(f"_{version}_", test["name"])


class ValidateWorkersTest(unittest.TestCase):
    def test_bad_worker_settings_fail_validate(self):
        with self.assertRaisesRegex(ValueError, "workerCount"):
            locust.validate(entry(workerCount="2"))


class StubPathTest(unittest.TestCase):
    def test_picks_the_tests_entry(self):
        self.assertEqual(locust.stub_path(entry()), "benchmarking/locust/tests/resumepaused.py")

    def test_needs_one_tests_entry(self):
        for file in ("/app/shapes/ladder_shape.py", "/app/tests/a.py,/app/tests/b.py"):
            with self.subTest(file=file), self.assertRaises(ValueError):
                locust.validate(entry(file=file))


class WorkloadsTest(unittest.TestCase):
    def setUp(self):
        # Stub paths are relative to the repo root, where the orchestrator runs.
        cwd = os.getcwd()
        os.chdir(REPO_ROOT)
        self.addCleanup(os.chdir, cwd)
        # The orchestrator image has no locust; make importing it fail here too.
        patcher = mock.patch.dict(sys.modules, {"locust": None})
        patcher.start()
        self.addCleanup(patcher.stop)

    def calls(self, hook, test):
        """What hook(test) asks of the workloads and workers, by name. The
        order of the calls is left in self.order."""
        self.order = []

        def record(name):
            return lambda *args: self.order.append(name)

        with mock.patch.object(glutton, "install", side_effect=record("glutton.install")) as glut, \
             mock.patch.object(glutton, "uninstall", side_effect=record("glutton.uninstall")) as unglut, \
             mock.patch.object(ate_env, "install", side_effect=record("ate_env.install")) as env_in, \
             mock.patch.object(ate_env, "uninstall", side_effect=record("ate_env.uninstall")) as env_out, \
             mock.patch.object(storage, "install", side_effect=record("storage.install")) as stor_in, \
             mock.patch.object(storage, "uninstall", side_effect=record("storage.uninstall")) as stor_out, \
             mock.patch.object(sweperf, "install", side_effect=record("sweperf.install")) as swe, \
             mock.patch.object(sweperf, "uninstall", side_effect=record("sweperf.uninstall")) as unswe, \
             mock.patch.object(workers, "install", side_effect=record("workers.install")) as pool, \
             mock.patch.object(workers, "teardown", side_effect=record("workers.teardown")) as unpool:
            hook(test)
        got = {
            "glutton.install": [c.args[0] for c in glut.call_args_list],
            "glutton.uninstall": [c.args[0] for c in unglut.call_args_list],
            "ate_env.install": [c.args[0] for c in env_in.call_args_list],
            "ate_env.uninstall": [c.args[0] for c in env_out.call_args_list],
            "storage.install": [c.args[0] for c in stor_in.call_args_list],
            "storage.uninstall": [c.args[0] for c in stor_out.call_args_list],
            "sweperf.install": [c.args[0] for c in swe.call_args_list],
            "sweperf.uninstall": [c.args[0] for c in unswe.call_args_list],
            "workers.install": [c.args[0] for c in pool.call_args_list],
            "workers.teardown": [c.args for c in unpool.call_args_list],
        }
        return {k: v for k, v in got.items() if v}

    def installed(self, test):
        return self.calls(locust.workloads, test)

    def test_every_tests_yaml_stub_loads_without_locust(self):
        with open(REPO_ROOT / "benchmarking/automation/tests.yaml") as f:
            tests = yaml.safe_load(f)["tests"]
        for test in tests:
            if test["type"] != "locust":
                continue
            with self.subTest(test=test["name"]):
                installed = self.installed(test)
                self.assertEqual(installed["workers.install"], [test])
                self.assertEqual(self.order[0], "workers.install")
                self.assertEqual(len(installed["glutton.install"]), 1)
                self.assertEqual(
                    self.calls(locust.uninstall_workloads, test),
                    {"glutton.uninstall": installed["glutton.install"]},
                )
        self.assertNotIn(locust.NO_USERS_ENV, os.environ)

    def test_glutton_stubs_install_workers_then_glutton(self):
        for stub in ("glutton.py", "spawn.py", "agentsession.py", "resumepaused.py"):
            with self.subTest(stub=stub):
                test = entry(file=f"/app/tests/{stub}", actorMemory="1536Mi", actorCPU="250m", workerWaitTimeout="600")
                want_cfg = {"actorMemory": "1536Mi", "actorCPU": "250m", "workerWaitTimeout": 600}
                self.assertEqual(self.installed(test), {"workers.install": [test], "glutton.install": [want_cfg]})
                self.assertEqual(self.order, ["workers.install", "glutton.install"])
                self.assertEqual(self.calls(locust.uninstall_workloads, test), {"glutton.uninstall": [want_cfg]})

    def test_durdir_stub_selects_template_from_flag(self):
        for flags, want in (
            ([], "glutton-durdir-data"),
            (["--durdir-template", "glutton-durdir-full"], "glutton-durdir-full"),
            (["--durdir-template=glutton-storage"], "glutton-storage"),
            (["--durdir-template", "glutton-durdir-full", "--durdir-template=glutton-durdir-data"], "glutton-durdir-data"),
        ):
            with self.subTest(flags=flags):
                test = entry(file="/app/tests/durdir.py", flags=flags)
                self.assertEqual(
                    self.installed(test),
                    {"workers.install": [test], "glutton.install": [{"templates": [want]}]},
                )

    def test_durdir_stub_invalid_flag(self):
        for flags, want in (
            (["--durdir-template"], "--durdir-template needs a value"),
            (["--durdir-template", "no-such-template"], "unknown template 'no-such-template'"),
        ):
            with self.subTest(flags=flags), self.assertRaisesRegex(ValueError, want):
                locust.check_workloads(entry(file="/app/tests/durdir.py", flags=flags))

    def test_ate_env_stub_installs_workers_then_ate_env(self):
        test = entry(file="/app/tests/ate_env.py", actorMemory="512Mi", actorCPU=2)
        want_cfg = {"actorMemory": "512Mi", "actorCPU": 2}
        self.assertEqual(self.installed(test), {"workers.install": [test], "ate_env.install": [want_cfg]})
        self.assertEqual(self.order, ["workers.install", "ate_env.install"])
        self.assertEqual(self.calls(locust.uninstall_workloads, test), {"ate_env.uninstall": [want_cfg]})

    def test_storage_stub_checks_and_installs_workers_then_storage(self):
        cfg = {"externalVolumeClassName": "storage-bench", "actorCPU": "95m"}
        test = entry(file="/app/tests/storage.py,/app/shapes/storage_shape.py", workloads=cfg)
        locust.check_workloads(test)
        self.assertEqual(self.installed(test), {"workers.install": [test], "storage.install": [cfg]})
        self.assertEqual(self.order, ["workers.install", "storage.install"])
        self.assertEqual(self.calls(locust.uninstall_workloads, test), {"storage.uninstall": [cfg]})

    def test_storage_stub_rejects_invalid_workloads_block(self):
        for block, want in (
            (5, "workloads must be a mapping"),
            ({"externalVolumeClassName": "BAD_NAME"}, "externalVolumeClassName"),
            ({"externalVolumeClassName": "evc", "csiController": "ns/deploy"}, "unknown config"),
        ):
            with self.subTest(block=block), self.assertRaisesRegex(ValueError, want):
                locust.check_workloads(entry(file="/app/tests/storage.py", workloads=block))

    def test_sweperf_installs_workers_then_the_selected_tasks(self):
        test = entry(file="/app/tests/sweperf.py", workloads={"tasks": ["astropy-7336"]}, workerWaitTimeout="900")
        config = {"tasks": ["astropy-7336"], "workerWaitTimeout": 900}
        self.assertEqual(self.installed(test), {"sweperf.install": [config], "workers.install": [test]})
        self.assertEqual(self.order, ["workers.install", "sweperf.install"])
        # The workers outlive the uninstall; teardown_workloads removes them.
        self.assertEqual(self.calls(locust.uninstall_workloads, test), {"sweperf.uninstall": [config]})

    def test_sweperf_returns_workload_config_and_job_subs_serializes_it(self):
        test = entry(file="/app/tests/sweperf.py", workloads={"tasks": ["astropy-7336", "django-11099"]})
        want_cfg = {
            "sweperf_tasks": [
                {"template": "sweperf-astropy-7336", "steps": 21},
                {"template": "sweperf-django-11099", "steps": 15},
            ]
        }
        with mock.patch.object(workers, "install"), \
             mock.patch.object(sweperf, "install", return_value=want_cfg):
            got = locust.workloads(test)
        self.assertEqual(got, want_cfg)
        self.assertEqual(json.loads(locust.job_subs(test, got)["WORKLOAD_CONFIG"]), want_cfg)
        self.assertEqual(locust.job_subs(test)["WORKLOAD_CONFIG"], "{}")

    def test_failed_uninstall_leaves_the_workers_for_the_retry(self):
        test = entry(file="/app/tests/sweperf.py", workloads={"tasks": ["astropy-7336"]})
        with mock.patch.object(sweperf, "uninstall", side_effect=RuntimeError("ate-api down")), \
             mock.patch.object(workers, "teardown") as unpool:
            with self.assertRaisesRegex(RuntimeError, "ate-api down"):
                locust.uninstall_workloads(test)
        unpool.assert_not_called()

    def test_every_uninstall_failure_is_printed(self):
        configs = [
            {"tasks": ["astropy-7336"]},
            {"tasks": ["django-11099"]},
        ]
        out = io.StringIO()
        # Uninstalls run in reverse, so django's runs first.
        with mock.patch.object(locust, "_stub_workloads", return_value=[("sweperf", c) for c in configs]), \
             mock.patch.object(sweperf, "uninstall", side_effect=[RuntimeError("django down"), RuntimeError("astropy down")]), \
             contextlib.redirect_stdout(out):
            with self.assertRaisesRegex(RuntimeError, "django down"):
                locust.uninstall_workloads(entry(file="/app/tests/sweperf.py"))
        self.assertIn("workloads.sweperf failed: django down", out.getvalue())
        self.assertIn("workloads.sweperf failed: astropy down", out.getvalue())

    def test_sweperf_invalid_workloads_block(self):
        for block, want in (
            ({"tasks": ["*"], "workerWaitTimeout": 1200}, r"takes only tasks, got \['workerWaitTimeout'\]"),
            (5, "workloads must be a mapping"),
            (["astropy-7336"], "workloads must be a mapping"),
            ([], "workloads must be a mapping"),
            (False, "workloads must be a mapping"),
        ):
            with self.subTest(block=block), self.assertRaisesRegex(ValueError, want):
                locust.check_workloads(entry(file="/app/tests/sweperf.py", workloads=block))

    def test_sweperf_rejects_disallowed_task_flags_and_empty_tasks(self):
        for fields, want in (
            ({"flags": ["--sweperf-template", "sweperf-django-11099"]}, "--sweperf-template cannot be set in flags"),
            ({"flags": ["--sweperf-template=sweperf-django-11099"]}, "--sweperf-template cannot be set in flags"),
            ({"flags": ["--sweperf-total-steps", "15"]}, "--sweperf-total-steps cannot be set in flags"),
            ({"flags": ["--sweperf-total-steps=15"]}, "--sweperf-total-steps cannot be set in flags"),
            ({"workloads": {"tasks": []}}, "tasks must be a non-empty list"),
        ):
            with self.subTest(fields=fields), self.assertRaisesRegex(ValueError, want):
                locust.check_workloads(entry(file="/app/tests/sweperf.py", **fields))

    def test_glutton_template_picks_the_workload(self):
        for fields, want in (
            ({}, ("glutton", {})),
            ({"flags": ["--glutton-template", "glutton-durdir-data"]}, ("glutton", {"templates": ["glutton-durdir-data"]})),
            (
                {"flags": ["--glutton-template", "glutton-node"], "actorMemory": "1Gi", "workerWaitTimeout": "900"},
                ("glutton", {"templates": ["glutton-node"], "actorMemory": "1Gi", "workerWaitTimeout": 900}),
            ),
            (
                {"flags": ["--glutton-template=glutton-node", "--mem-target", "512Mi"]},
                ("glutton", {"templates": ["glutton-node"]}),
            ),
        ):
            with self.subTest(fields=fields):
                test = entry(file="/app/tests/glutton.py", **fields)
                name, cfg = want
                self.assertEqual(self.installed(test), {f"{name}.install": [cfg], "workers.install": [test]})
                self.assertEqual(self.order, ["workers.install", f"{name}.install"])

    def test_glutton_invalid_template_or_timeout(self):
        for fields, want in (
            ({"flags": ["--glutton-template"]}, "--glutton-template needs a value"),
            ({"flags": ["--glutton-template", "glutton-nod"]}, "unknown template 'glutton-nod'"),
            ({"flags": ["--glutton-template", "glutton-node"], "actorMemory": "1GB"}, "is not a memory quantity"),
        ):
            with self.subTest(fields=fields), self.assertRaisesRegex(ValueError, want):
                locust.check_workloads(entry(file="/app/tests/glutton.py", **fields))

    def test_sweperf_requires_workloads_tasks(self):
        for fields in ({}, {"workloads": {}}):
            with self.subTest(fields=fields), self.assertRaisesRegex(ValueError, r"workloads\.tasks is required"):
                locust.check_workloads(entry(file="/app/tests/sweperf.py", **fields))
        test = entry(file="/app/tests/sweperf.py", workloads={"tasks": ["*"]})
        self.assertEqual(self.installed(test)["sweperf.install"], [{"tasks": ["*"]}])

    def test_invalid_config_fails_before_workers(self):
        test = entry(file="/app/tests/sweperf.py", workloads={"tasks": ["astropy-7336", "no-such-task"]})
        with mock.patch.object(workers, "install") as pool:
            with self.assertRaisesRegex(ValueError, "no task matches 'no-such-task'"):
                locust.workloads(test)
        pool.assert_not_called()

    def test_check_workloads(self):
        tests = []
        for path in ("tests.yaml", *glob.glob("baselines/*.yaml", root_dir=REPO_ROOT / "benchmarking/automation")):
            with open(REPO_ROOT / "benchmarking/automation" / path) as f:
                tests += yaml.safe_load(f)["tests"]
        for test in tests:
            if test["type"] == "locust":
                with self.subTest(test=test["name"]):
                    locust.check_workloads(test)
        with tempfile.TemporaryDirectory() as d:
            Path(d, "typo.py").write_text('def workloads(test):\n    return [("deploy-sh", test)]\n')
            with mock.patch.object(locust, "REPO_STUB_DIR", d):
                with self.assertRaisesRegex(ValueError, "locust test 't': unknown workload 'deploy-sh'"):
                    locust.check_workloads(entry(file="/app/tests/typo.py"))

    def test_stub_that_needs_locust_fails(self):
        with tempfile.TemporaryDirectory() as d:
            Path(d, "pure.py").write_text("from locust import User\n")
            with mock.patch.object(locust, "REPO_STUB_DIR", d):
                with self.assertRaisesRegex(ValueError, "must load without locust"):
                    self.installed(entry(file="/app/tests/pure.py"))

    def test_stub_without_workloads_fails(self):
        with tempfile.TemporaryDirectory() as d:
            Path(d, "bare.py").write_text("")
            with mock.patch.object(locust, "REPO_STUB_DIR", d):
                with self.assertRaisesRegex(ValueError, "does not define workloads"):
                    self.installed(entry(file="/app/tests/bare.py"))


if __name__ == "__main__":
    unittest.main()
