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

import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import yaml

import controlplane
import orchestrator
from testtypes import locust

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
            "JOB_NAME": "j", "NAME": "t", "TAG": "c", "IMAGE": "i", "DEST": "d", "RUN_TS": 1,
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

    def test_status_configmap_rbac_is_least_privilege(self):
        subs = {
            "JOB_NAME": "j", "NAME": "t", "TAG": "c", "IMAGE": "i", "DEST": "d", "RUN_TS": 1,
            **locust.job_subs(entry()),
        }
        tmpl = locust.job_tmpl(os.path.join(os.path.dirname(__file__), "manifests"))
        docs = [d for d in yaml.safe_load_all(orchestrator.render_template(tmpl, subs)) if d]
        roles = [d for d in docs if d["kind"] == "Role" and d["metadata"]["name"] == "benchmark-runner-status"]
        bindings = [
            d for d in docs if d["kind"] == "RoleBinding" and d["metadata"]["name"] == "benchmark-runner-status"
        ]
        self.assertEqual(len(roles), 1)
        self.assertEqual(roles[0]["metadata"]["namespace"], "benchmarking")
        self.assertEqual(
            roles[0]["rules"],
            [{"apiGroups": [""], "resources": ["configmaps"], "verbs": ["create"]}],
        )
        self.assertEqual(len(bindings), 1)
        self.assertEqual(bindings[0]["metadata"]["namespace"], "benchmarking")
        self.assertEqual(
            bindings[0]["subjects"],
            [{"kind": "ServiceAccount", "name": "benchmark-runner", "namespace": "benchmarking"}],
        )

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
        path = os.path.join(os.path.dirname(__file__), "tests.yaml")
        with open(path) as f:
            tests = yaml.safe_load(f)["tests"]
        orchestrator.validate_and_normalize_tests(tests)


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

    def installed(self, test):
        with mock.patch("testtypes.locust.install_all") as install_all:
            locust.workloads(test)
        install_all.assert_called_once()
        return install_all.call_args.args[0]

    def test_every_tests_yaml_stub_loads_without_locust(self):
        with open(REPO_ROOT / "benchmarking/automation/tests.yaml") as f:
            tests = yaml.safe_load(f)["tests"]
        for test in tests:
            if test["type"] != "locust":
                continue
            with self.subTest(test=test["name"]):
                self.assertEqual(self.installed(test), [("deploy_sh", test)])
        self.assertNotIn(locust.NO_USERS_ENV, os.environ)

    def test_check_workloads(self):
        with open(REPO_ROOT / "benchmarking/automation/tests.yaml") as f:
            tests = yaml.safe_load(f)["tests"]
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
