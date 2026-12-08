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

"""Unit tests for testtypes/wakestorm.py:
python3 benchmarking/automation/test_wakestorm.py"""

import os
import unittest
from pathlib import Path
from unittest import mock

import yaml

import orchestrator
from testtypes import wakestorm

REPO_ROOT = Path(__file__).resolve().parents[2]


def entry(**fields):
    return {
        "name": "t",
        "type": "wakestorm",
        "targetCluster": "dev",
        "duration": "1h",
        "scenario": "latency",
        "externalVolumeClassName": "evc",
        "ateArgs": ["--preview=ExternalVolumes"],
        **fields,
    }


class ValidateTest(unittest.TestCase):
    def test_valid(self):
        for test in (
            entry(),
            entry(flags=["-n", "2"]),
            entry(scenario="density", maxActors=100, flags=["-settle", "30s"]),
            entry(ateArgs=["--preview", "Other, ExternalVolumes"]),
            entry(ateArgs=["--preview=ALL"]),
            entry(ateArgs=["--preview=Other", "--preview=ExternalVolumes"]),
            entry(ateArgs=["--cordon-system-infra-components"]),
            entry(flags=None, ateArgs=None),
        ):
            with self.subTest(test=test):
                wakestorm.validate(test)

    def test_invalid(self):
        latency = entry()
        del latency["externalVolumeClassName"]
        cases = [
            ("missing 'externalVolumeClassName'", latency),
            ("scenario 'wsr'", entry(scenario="wsr")),
            ("scenario None", entry(scenario=None)),
            ("needs maxActors", entry(scenario="density")),
            ("needs maxActors", entry(scenario="density", maxActors=0)),
            ("needs maxActors", entry(scenario="density", maxActors=True)),
            ("for scenario 'density' only", entry(maxActors=10)),
            ("flag '-n' is set by runner.py", entry(scenario="density", maxActors=10, flags=["-n", "5"])),
            ("flag '--start=3' is set", entry(scenario="density", maxActors=10, flags=["--start=3"])),
            ("flag '-prefix' is set", entry(scenario="density", maxActors=10, flags=["-prefix", "x"])),
            ("flag '-atespace' is set", entry(flags=["-atespace", "other"])),
            ("flag '-template=x' is set", entry(flags=["-template=x"])),
            ("flag '--template-atespace' is set", entry(flags=["--template-atespace", "other"])),
            ("flag '-phase' is set", entry(flags=["-phase", "create"])),
            ("flag '-out' is set", entry(flags=["-out", "/tmp/x"])),
            ("flag '-endpoint' is set", entry(scenario="density", maxActors=10, flags=["-endpoint", "x:443"])),
            ("flag '-token-file' is set", entry(flags=["-token-file", "/t"])),
            ("--preview in ateArgs must include", entry(ateArgs=["--preview=Other"])),
            ("--preview in ateArgs must include", entry(ateArgs=["--preview=ExternalVolumesX"])),
            ("--preview in ateArgs must include", entry(ateArgs=["--preview=ExternalVolumes", "--preview="])),
            ("--preview in ateArgs must include", entry(ateArgs=["--preview"])),
        ]
        for want, test in cases:
            with self.subTest(want=want), self.assertRaisesRegex(ValueError, want):
                wakestorm.validate(test)


class WorkloadsTest(unittest.TestCase):
    def setUp(self):
        self.order = mock.Mock()
        for name, target in (
            ("workers_install", "workers.install"),
            ("workers_teardown", "workers.teardown"),
            ("install", "workloads.storage.install"),
            ("uninstall", "workloads.storage.uninstall"),
            ("validate", "workloads.storage.validate"),
        ):
            self.order.attach_mock(self.enterContext(mock.patch(target)), name)

    def test_storage_fields_go_to_the_workload(self):
        test = entry(actorCPU="95m", csiController="ns/csi", csiDriver="c.yaml", workerCount=2)
        want = {"externalVolumeClassName": "evc", "actorCPU": "95m", "csiController": "ns/csi", "csiDriver": "c.yaml"}
        wakestorm.workloads(test)
        self.assertEqual(
            self.order.mock_calls,
            [mock.call.workers_install(test), mock.call.validate(want), mock.call.install(want)],
        )

    def test_uninstall_leaves_the_workers(self):
        # The workers outlive the uninstall; teardown_workloads removes them.
        wakestorm.uninstall_workloads(entry())
        self.assertEqual(
            self.order.mock_calls,
            [
                mock.call.validate({"externalVolumeClassName": "evc"}),
                mock.call.uninstall({"externalVolumeClassName": "evc"}),
            ],
        )

    def test_failed_uninstall_leaves_the_workers_for_the_retry(self):
        self.order.uninstall.side_effect = RuntimeError("code = Unavailable")
        with self.assertRaisesRegex(RuntimeError, "Unavailable"):
            wakestorm.uninstall_workloads(entry())
        self.order.workers_teardown.assert_not_called()

    def test_teardown_workloads_removes_the_workers(self):
        wakestorm.teardown_workloads()
        self.assertEqual(self.order.mock_calls, [mock.call.workers_teardown()])

    def test_check_workloads_names_the_test(self):
        self.order.validate.side_effect = ValueError("storage: externalVolumeClass x.yaml not found")
        with self.assertRaisesRegex(ValueError, "wakestorm test 't': storage: externalVolumeClass x.yaml not found"):
            wakestorm.check_workloads(entry(externalVolumeClass="x.yaml"))


class JobTest(unittest.TestCase):
    def render(self, test):
        tmpl = wakestorm.job_tmpl(os.path.join(os.path.dirname(__file__), "manifests"))
        subs = {"JOB_NAME": "j", "IMAGE": "i", "TAG": "c", "NAME": "t", "DEST": "gs://b/p", "RUN_TS": 1700000000}
        subs.update(wakestorm.job_subs(test))
        docs = yaml.safe_load_all(orchestrator.render_template(tmpl, subs, test.get("flags", [])))
        job = next(d for d in docs if d["kind"] == "Job")
        return job["spec"]["template"]["spec"]["containers"][0]["args"]

    def test_latency(self):
        self.assertEqual(
            self.render(entry()),
            [
                "--name", "t", "--tag", "c", "--dest", "gs://b/p", "--run-ts", "1700000000",
                "--status-configmap", "j", "--scenario", "latency", "--max-actors", "0", "--",
            ],
        )

    def test_density_flags_follow_the_separator(self):
        args = self.render(entry(scenario="density", maxActors=500, flags=["-settle", "30s"]))
        self.assertEqual(args[args.index("--max-actors") + 1], "500")
        self.assertEqual(args[args.index("--") :], ["--", "-settle", "30s"])


class TestsYamlTest(unittest.TestCase):
    # The storage entries are commented out; uncomment them to check that
    # the examples still validate.
    def test_commented_storage_entries_validate(self):
        with open(os.path.join(os.path.dirname(__file__), "tests.yaml")) as f:
            text = f.read()
        # The manifest paths are relative to the repo root.
        cwd = os.getcwd()
        os.chdir(REPO_ROOT)
        self.addCleanup(os.chdir, cwd)
        block = text[text.index("  # - name: storage_latency_gvisor") :]
        tests = yaml.safe_load(block.replace("  # ", "  "))
        self.assertEqual([t["name"] for t in tests], ["storage_latency_gvisor", "storage_density_gvisor"])
        orchestrator.validate_and_normalize_tests(tests)
        for t in tests:
            wakestorm.check_workloads(t)


if __name__ == "__main__":
    unittest.main()
