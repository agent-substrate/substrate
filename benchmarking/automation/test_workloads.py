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

"""Unit tests for workloads/: python3 benchmarking/automation/test_workloads.py"""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import yaml

import workloads
from workloads import deploy_sh, sweperf

REPO_ROOT = Path(__file__).resolve().parents[2]


class InstallAllTest(unittest.TestCase):
    def setUp(self):
        self.installed = []
        fake = mock.Mock(install=self.installed.append)
        patcher = mock.patch.dict(workloads.WORKLOADS, {"a": fake, "b": fake})
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_installs_in_order(self):
        workloads.install_all([("b", {"x": 1}), ("a", {"x": 2})])
        self.assertEqual(self.installed, [{"x": 1}, {"x": 2}])

    def test_rejects_before_installing_anything(self):
        with self.assertRaisesRegex(ValueError, "unknown workload 'nope'"):
            workloads.install_all([("a", {}), ("nope", {})])
        self.assertEqual(self.installed, [])

    def test_merges_runner_config_and_rejects_conflicts(self):
        w1 = mock.Mock(install=mock.Mock(return_value={"a": 1}))
        w2 = mock.Mock(install=mock.Mock(return_value={"b": 2}))
        w3 = mock.Mock(install=mock.Mock(return_value={"a": 3}))
        with mock.patch.dict(workloads.WORKLOADS, {"w1": w1, "w2": w2, "w3": w3}, clear=True):
            self.assertEqual(workloads.install_all([("w1", {}), ("w2", {})]), {"a": 1, "b": 2})
            with self.assertRaisesRegex(ValueError, "conflicting runner config keys"):
                workloads.install_all([("w1", {}), ("w3", {})])


class ResolveTest(unittest.TestCase):
    def setUp(self):
        self.validated = []
        fake = mock.Mock(validate=self.validated.append)
        patcher = mock.patch.dict(workloads.WORKLOADS, {"a": fake, "b": fake})
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_validates_in_order(self):
        resolved = workloads.resolve([("b", {"x": 1}), ("a", {"x": 2})])
        self.assertEqual(self.validated, [{"x": 1}, {"x": 2}])
        self.assertEqual([config for _, config in resolved], [{"x": 1}, {"x": 2}])

    def test_unknown_name(self):
        with self.assertRaisesRegex(ValueError, "unknown workload 'nope'"):
            workloads.resolve([("a", {}), ("nope", {})])


class SweepAllTest(unittest.TestCase):
    def test_a_failed_sweep_does_not_stop_the_others(self):
        swept = []
        bad = mock.Mock(sweep=mock.Mock(side_effect=RuntimeError("down")))
        good = mock.Mock(sweep=lambda: swept.append("good"))
        with mock.patch.dict(workloads.WORKLOADS, {"bad": bad, "good": good}, clear=True):
            failures = workloads.sweep_all()
        self.assertEqual(swept, ["good"])
        self.assertEqual(failures, ["sweeping workload 'bad' failed: down"])


class SweperfTest(unittest.TestCase):
    def setUp(self):
        # The catalog and templates are read relative to the repo root.
        cwd = os.getcwd()
        os.chdir(REPO_ROOT)
        self.addCleanup(os.chdir, cwd)
        catalog = json.loads((sweperf.SWEPERF_DIR / "sweperf-images.json").read_text())
        self.all_names = [t["name"] for t in catalog]

    def names(self, config):
        return [t["name"] for t in sweperf.tasks(config)]

    def test_selection(self):
        first, second = self.all_names[:2]
        for config, want in (
            ({"tasks": ["*"]}, self.all_names),
            ({"tasks": [first]}, [first]),
            # Catalog order, whatever the selector order.
            ({"tasks": [second, first]}, [first, second]),
            ({"tasks": [first.split("-")[0] + "-*"]}, [first]),
        ):
            with self.subTest(config=config):
                self.assertEqual(self.names(config), want)

    def test_invalid(self):
        first = self.all_names[0]
        for config in (
            {"tasks": ["no-such-task"]},
            {"tasks": [first, "no-such-task"]},
            {},
            {"tasks": []},
            {"tasks": "*"},
            {"tasks": [1]},
            {"tasks": [1, first]},
            {"task": ["*"]},
            {"tasks": ["*"], "template": f"sweperf-{first}"},
            {"tasks": [first], "workerWaitTimeout": 0},
            {"tasks": [first], "workerWaitTimeout": "600"},
        ):
            with self.subTest(config=config), self.assertRaisesRegex(ValueError, "sweperf: "):
                sweperf.validate(config)

    def test_missing_generated_template(self):
        with mock.patch.object(sweperf, "SWEPERF_DIR", Path(self.enterContext(tempfile.TemporaryDirectory()))):
            (sweperf.SWEPERF_DIR / "sweperf-images.json").write_text('[{"name": "x-1", "steps": 1}]')
            with self.assertRaisesRegex(ValueError, "sweperf-x-1-template.yaml.tmpl not found"):
                sweperf.validate({"tasks": ["*"]})

    def test_sweep_deletes_every_sweperf_template(self):
        with mock.patch("actortemplates.names", return_value=["sleep", "sweperf-a-1", "sweperf-b-2"]), \
             mock.patch("actortemplates.delete") as delete:
            sweperf.sweep()
        delete.assert_called_once_with(["sweperf-a-1", "sweperf-b-2"])

    def test_uninstall_deletes_the_selected_templates(self):
        with mock.patch("actortemplates.delete") as delete:
            sweperf.uninstall({"tasks": self.all_names[:1]})
        delete.assert_called_once_with([f"sweperf-{self.all_names[0]}"])

    def test_install_applies_the_generated_templates(self):
        catalog = json.loads((sweperf.SWEPERF_DIR / "sweperf-images.json").read_text())
        with mock.patch("actortemplates.apply") as apply:
            runner_config = sweperf.install({"tasks": self.all_names[:2], "workerWaitTimeout": 900})
        self.assertEqual(apply.call_args.args[1], 900)
        manifests = apply.call_args.args[0]
        self.assertEqual(
            [yaml.safe_load(m)["metadata"]["name"] for m in manifests],
            [f"sweperf-{n}" for n in self.all_names[:2]],
        )
        for m in manifests:
            self.assertNotIn("${", m)
        self.assertEqual(
            runner_config,
            {
                "sweperf_tasks": [
                    {"template": f"sweperf-{t['name']}", "steps": t["steps"]}
                    for t in catalog[:2]
                ]
            },
        )


class DeployShTest(unittest.TestCase):
    def cmd(self, test):
        with mock.patch("workloads.deploy_sh.run") as run:
            deploy_sh.install(test)
        run.assert_called_once()
        return run.call_args.args[0]

    def test_defaults_omit_optional_flags(self):
        self.assertEqual(
            self.cmd({"name": "t"}),
            ["benchmarking/workloads/deploy.sh", "--deploy", "--worker-count", "1", "--sandbox-class", "gvisor"],
        )

    def test_whole_core_actor_cpu_is_a_string(self):
        cmd = self.cmd({"actorCPU": 1})
        self.assertEqual(cmd[cmd.index("--actor-cpu") + 1], "1")

    def test_fake_atelet_tuning(self):
        cmd = self.cmd({"isolate": {"delay": "500ms"}})
        self.assertEqual(cmd[cmd.index("--fake-atelet-env") + 1], "FAKE_ATELET_DELAY=500ms")

    def test_worker_resources_and_node_affinity_are_json(self):
        cmd = self.cmd(
            {
                "workerResources": {"requests": {"cpu": 2}, "limits": {"cpu": "128"}},
                "workerNodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": []}},
            }
        )
        self.assertEqual(
            cmd[cmd.index("--worker-resources") + 1], '{"requests": {"cpu": "2"}, "limits": {"cpu": "128"}}'
        )
        self.assertEqual(
            cmd[cmd.index("--worker-node-affinity") + 1],
            '{"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": []}}',
        )

    def test_all_options(self):
        self.assertEqual(
            self.cmd(
                {
                    "workerCount": 3,
                    "sandboxClass": "microvm",
                    "actorMemory": "1536Mi",
                    "workerWaitTimeout": 600,
                    "workerMemory": "5Gi",
                    "actorCPU": "250m",
                }
            ),
            [
                "benchmarking/workloads/deploy.sh",
                "--deploy",
                "--worker-count", "3",
                "--sandbox-class", "microvm",
                "--actor-memory", "1536Mi",
                "--actor-cpu", "250m",
                "--worker-memory", "5Gi",
                "--wait-timeout", "600",
            ],
        )


if __name__ == "__main__":
    unittest.main()
