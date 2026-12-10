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
from workloads import deploy_sh, glutton_node, sweperf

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
        template = f"sweperf-{first}"
        for config, want in (
            ({"tasks": ["*"], "template": template}, self.all_names),
            ({"tasks": [first], "template": template}, [first]),
            # Catalog order, whatever the selector order.
            ({"tasks": [second, first], "template": template}, [first, second]),
            ({"tasks": [first.split("-")[0] + "-*"], "template": template}, [first]),
        ):
            with self.subTest(config=config):
                self.assertEqual(self.names(config), want)

    def test_invalid(self):
        first, second = self.all_names[:2]
        template = f"sweperf-{first}"
        for config in (
            {"tasks": ["no-such-task"], "template": template},
            {"tasks": [first, "no-such-task"], "template": template},
            {"template": template},
            {"tasks": [], "template": template},
            {"tasks": "*", "template": template},
            {"tasks": [1], "template": template},
            {"tasks": [1, first], "template": template},
            {"task": ["*"], "template": template},
            {"tasks": ["*"]},
            {"tasks": ["*"], "template": 1},
            {"tasks": [second], "template": template},
            {"tasks": ["*"], "template": "sweperf-no-such-task"},
            {"tasks": [first], "template": template, "workerWaitTimeout": 0},
            {"tasks": [first], "template": template, "workerWaitTimeout": "600"},
        ):
            with self.subTest(config=config), self.assertRaisesRegex(ValueError, "sweperf: "):
                sweperf.validate(config)

    def test_missing_generated_template(self):
        with mock.patch.object(sweperf, "SWEPERF_DIR", Path(self.enterContext(tempfile.TemporaryDirectory()))):
            (sweperf.SWEPERF_DIR / "sweperf-images.json").write_text('[{"name": "x-1", "steps": 1}]')
            with self.assertRaisesRegex(ValueError, "sweperf-x-1-template.yaml.tmpl not found"):
                sweperf.validate({"tasks": ["*"], "template": "sweperf-x-1"})

    def test_sweep_deletes_every_sweperf_template(self):
        with mock.patch("actortemplates.names", return_value=["sleep", "sweperf-a-1", "sweperf-b-2"]), \
             mock.patch("actortemplates.delete") as delete:
            sweperf.sweep()
        delete.assert_called_once_with(["sweperf-a-1", "sweperf-b-2"])

    def test_uninstall_deletes_the_selected_templates(self):
        with mock.patch("actortemplates.delete") as delete:
            sweperf.uninstall({"tasks": self.all_names[:1], "template": f"sweperf-{self.all_names[0]}"})
        delete.assert_called_once_with([f"sweperf-{self.all_names[0]}"])

    def test_install_applies_the_generated_templates(self):
        with mock.patch("actortemplates.apply") as apply:
            sweperf.install(
                {"tasks": self.all_names[:2], "template": f"sweperf-{self.all_names[0]}", "workerWaitTimeout": 900}
            )
        self.assertEqual(apply.call_args.args[1], 900)
        manifests = apply.call_args.args[0]
        self.assertEqual(
            [yaml.safe_load(m)["metadata"]["name"] for m in manifests],
            [f"sweperf-{n}" for n in self.all_names[:2]],
        )
        for m in manifests:
            self.assertNotIn("${", m)


class GluttonNodeTest(unittest.TestCase):
    def setUp(self):
        # The sources and template are read relative to the repo root.
        cwd = os.getcwd()
        os.chdir(REPO_ROOT)
        self.addCleanup(os.chdir, cwd)

    def test_invalid(self):
        for config in (
            {"actorMemory": "1GB"},
            {"actorMemory": 512},
            {"actorCPU": "1.2345"},
            {"actorCPU": True},
            {"workerWaitTimeout": 0},
            {"workerWaitTimeout": "600"},
            {"tasks": ["*"]},
        ):
            with self.subTest(config=config), self.assertRaisesRegex(ValueError, "glutton_node: "):
                glutton_node.validate(config)

    def test_install_builds_the_image_and_applies_the_template(self):
        with mock.patch.dict(os.environ, {"KO_DOCKER_REPO": "repo"}), \
             mock.patch.object(glutton_node, "build_and_push", side_effect=lambda image, *_, **__: image) as build, \
             mock.patch.object(glutton_node, "worker_arch", return_value="arm64"), \
             mock.patch.object(glutton_node, "run", return_value=mock.Mock(
                 stdout="other/glutton-node@sha256:aa\nrepo/glutton-node@sha256:bb\n")), \
             mock.patch("actortemplates.apply") as apply:
            glutton_node.install({"actorMemory": "1Gi", "actorCPU": "1.5", "workerWaitTimeout": 900})
        build.assert_called_once_with(
            f"repo/glutton-node:{glutton_node.source_hash()}-arm64",
            "benchmarking/workloads/glutton-node/Dockerfile",
            platform="linux/arm64",
        )
        (manifest,), timeout = apply.call_args.args
        self.assertEqual(timeout, 900)
        self.assertNotIn("${", manifest)
        template = yaml.safe_load(manifest)
        self.assertEqual(template["metadata"]["name"], "glutton-node")
        container = template["containers"][0]
        self.assertEqual(container["image"], "repo/glutton-node@sha256:bb")
        self.assertIn("--max-old-space-size=1024", container["command"])
        self.assertEqual(template["resources"]["limits"], {"cpuMillicores": "1500", "memoryBytes": str(2**30)})

    def test_no_pushed_digest(self):
        with mock.patch.object(glutton_node, "run", return_value=mock.Mock(stdout="")), \
             self.assertRaisesRegex(RuntimeError, "no repo/glutton-node digest"):
            glutton_node.pushed_digest("repo/glutton-node", "repo/glutton-node:t")

    def test_uninstall_and_sweep_delete_the_template(self):
        for call in (lambda: glutton_node.uninstall({}), glutton_node.sweep):
            with mock.patch("actortemplates.delete") as delete:
                call()
            delete.assert_called_once_with(["glutton-node"])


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
