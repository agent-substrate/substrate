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

"""Unit tests for deploy_workloads.py: python3 benchmarking/automation/test_deploy_workloads.py"""

import io
import json
import os
import subprocess
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest import mock

import deploy_workloads
from workloads import ate_env, glutton, sweperf

REPO_ROOT = Path(__file__).resolve().parents[2]


class DeployWorkloadsTest(unittest.TestCase):
    def setUp(self):
        cwd = os.getcwd()
        os.chdir(REPO_ROOT)
        self.addCleanup(os.chdir, cwd)
        catalog = json.loads((sweperf.SWEPERF_DIR / "sweperf-images.json").read_text())
        self.first_sweperf = catalog[0]["name"]

    def test_deploy_defaults_installs_workers_and_glutton_defaults(self):
        with mock.patch("workers.install") as workers_install, \
             mock.patch.object(glutton, "install") as glutton_install, \
             mock.patch.object(ate_env, "install") as ate_env_install, \
             mock.patch.object(sweperf, "install") as sweperf_install:
            rc = deploy_workloads.run_cli(["--deploy"], env={})

        self.assertEqual(rc, 0)
        workers_install.assert_called_once_with({
            "name": "deploy_workloads",
            "workerCount": 1,
            "sandboxClass": "gvisor",
            "workerWaitTimeout": 300,
        })
        glutton_install.assert_called_once_with({
            "templates": ["sleep", "glutton", "glutton-durdir-data", "glutton-durdir-full"],
            "actorMemory": "256Mi",
            "actorCPU": "1",
            "workerWaitTimeout": 300,
        })
        ate_env_install.assert_not_called()
        sweperf_install.assert_not_called()

    def test_deploy_includes_optional_defaults_from_env_and_flags(self):
        with mock.patch("workers.install") as workers_install, \
             mock.patch.object(glutton, "install") as glutton_install, \
             mock.patch.object(ate_env, "install") as ate_env_install:
            rc = deploy_workloads.run_cli(
                [
                    "--deploy",
                    "--worker-count", "4",
                    "--sandbox-class", "microvm",
                    "--worker-memory", "8Gi",
                    "--actor-memory", "1Gi",
                    "--actor-cpu", "500m",
                    "--otlp-endpoint", "http://meter:4317",
                    "--external-volume-class", "csi-nfs",
                    "--wait-timeout", "600",
                ],
                env={"ATE_ENV_IMAGE": "gcr.io/p/ate-env@sha256:abc"},
            )

        self.assertEqual(rc, 0)
        workers_install.assert_called_once_with({
            "name": "deploy_workloads",
            "workerCount": 4,
            "sandboxClass": "microvm",
            "workerMemory": "8Gi",
            "workerWaitTimeout": 600,
        })
        glutton_install.assert_called_once_with({
            "templates": [
                "sleep",
                "glutton",
                "glutton-durdir-data",
                "glutton-durdir-full",
                "glutton-storage",
            ],
            "actorMemory": "1Gi",
            "actorCPU": "500m",
            "workerWaitTimeout": 600,
            "otlpEndpoint": "http://meter:4317",
            "externalVolumeClass": "csi-nfs",
        })
        ate_env_install.assert_called_once_with({
            "actorMemory": "1Gi",
            "actorCPU": "500m",
            "workerWaitTimeout": 600,
            "image": "gcr.io/p/ate-env@sha256:abc",
        })

    def test_deploy_worker_resources_node_affinity_and_fake_atelet_env(self):
        resources = {"requests": {"cpu": "2"}, "limits": {"memory": "16Gi"}}
        affinity = {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": []}}
        with mock.patch("workers.install") as workers_install, \
             mock.patch.object(glutton, "install"):
            deploy_workloads.run_cli(
                [
                    "--deploy",
                    "--worker-count", "200",
                    "--worker-resources", json.dumps(resources),
                    "--worker-node-affinity", json.dumps(affinity),
                    "--fake-atelet-env", "FAKE_ATELET_DELAY=500ms",
                    "--fake-atelet-env", "FAKE_ATELET_MINT_ACTOR_CERTIFICATE=false",
                ],
                env={},
            )

        workers_install.assert_called_once_with({
            "name": "deploy_workloads",
            "workerCount": 200,
            "sandboxClass": "gvisor",
            "workerWaitTimeout": 300,
            "workerResources": resources,
            "workerNodeAffinity": affinity,
            "isolate": {
                "delay": "500ms",
                "mintActorCertificate": False,
            },
        })

    def test_deploy_explicit_sweperf_and_ate_env_templates(self):
        sweperf_name = f"sweperf-{self.first_sweperf}"
        with mock.patch("workers.install"), \
             mock.patch.object(glutton, "install") as glutton_install, \
             mock.patch.object(ate_env, "install") as ate_env_install, \
             mock.patch.object(sweperf, "install") as sweperf_install:
            deploy_workloads.run_cli(
                [
                    "--deploy",
                    "--template", sweperf_name,
                    "--template", "ate-env",
                    "--ate-env-image", "gcr.io/p/ate-env@sha256:def",
                ],
                env={},
            )

        glutton_install.assert_not_called()
        ate_env_install.assert_called_once_with({
            "actorMemory": "256Mi",
            "actorCPU": "1",
            "workerWaitTimeout": 300,
            "image": "gcr.io/p/ate-env@sha256:def",
        })
        sweperf_install.assert_called_once_with({
            "tasks": [self.first_sweperf],
            "template": sweperf_name,
            "workerWaitTimeout": 300,
        })

    def test_deploy_sweperf_forwards_explicit_actor_memory(self):
        sweperf_name = f"sweperf-{self.first_sweperf}"
        with mock.patch("workers.install"), \
             mock.patch.object(sweperf, "install") as sweperf_install:
            deploy_workloads.run_cli(
                [
                    "--deploy",
                    "--template", sweperf_name,
                    "--actor-memory", "512Mi",
                ],
                env={},
            )

        sweperf_install.assert_called_once_with({
            "tasks": [self.first_sweperf],
            "template": sweperf_name,
            "workerWaitTimeout": 300,
            "actorMemory": "512Mi",
        })

    def test_deploy_reads_workload_templates_env(self):
        sweperf_name = f"sweperf-{self.first_sweperf}"
        with mock.patch("workers.install"), \
             mock.patch.object(glutton, "install") as glutton_install, \
             mock.patch.object(sweperf, "install") as sweperf_install:
            deploy_workloads.run_cli(
                ["--deploy"],
                env={"WORKLOAD_TEMPLATES": f"glutton {sweperf_name}"},
            )

        glutton_install.assert_called_once()
        self.assertEqual(glutton_install.call_args.args[0]["templates"], ["glutton"])
        sweperf_install.assert_called_once_with({
            "tasks": [self.first_sweperf],
            "template": sweperf_name,
            "workerWaitTimeout": 300,
        })

    def test_deploy_preflight_rejects_bad_configs_before_cluster_calls(self):
        bad_cases = [
            (["--deploy", "--worker-memory", "8Gi", "--worker-resources", '{"limits":{"memory":"8Gi"}}'], {}),
            (["--deploy", "--worker-resources", "not-json"], {}),
            (["--deploy", "--worker-node-affinity", "[]"], {}),
            (["--deploy", "--wait-timeout", "0"], {}),
            (["--deploy", "--fake-atelet-env", "NOT_AN_ENTRY"], {}),
            (["--deploy", "--fake-atelet-env", "FAKE_ATELET_UNKNOWN=1s"], {}),
            (["--deploy", "--fake-atelet-env", "FAKE_ATELET_MINT_ACTOR_CERTIFICATE=maybe"], {}),
            (["--deploy", "--fake-atelet-env", "FAKE_ATELET_DELAY=fast"], {}),
            (["--deploy", "--template", "no-such-template"], {}),
            (["--deploy", "--template", "glutton-storage"], {}),
            (["--deploy", "--template", "ate-env"], {}),
            (["--deploy", "--template", "sweperf-no-such-task"], {}),
            (["--deploy", "--template", "sweperf-*"], {}),
            (["--deploy", "--template", "sweperf-astropy-?"], {}),
            (["--deploy", "--template", "sweperf-[a-z]*"], {}),
            (["--delete", "--template", "sweperf-*"], {}),
            (["--deploy"], {"STORAGE_CLASS_NAME": "old-class"}),
        ]
        for argv, env in bad_cases:
            with self.subTest(argv=argv, env=env), \
                 mock.patch("workers.install") as workers_install, \
                 mock.patch("actortemplates.apply") as apply, \
                 self.assertRaises(ValueError):
                deploy_workloads.run_cli(argv, env=env)
            workers_install.assert_not_called()
            apply.assert_not_called()

    def test_delete_default_sweeps_all_and_tears_down_workers(self):
        order: list[str] = []
        with mock.patch("workloads.sweep_all", side_effect=lambda: (order.append("sweep"), [])[1]), \
             mock.patch("actortemplates.delete_atespace", side_effect=lambda: order.append("atespace")), \
             mock.patch("workers.teardown", side_effect=lambda: order.append("workers")):
            rc = deploy_workloads.run_cli(["--delete"], env={})

        self.assertEqual(rc, 0)
        self.assertEqual(order, ["sweep", "atespace", "workers"])

    def test_delete_still_tears_down_workers_when_sweep_fails(self):
        with mock.patch("workloads.sweep_all", return_value=["sweeping workload 'glutton' failed: boom"]), \
             mock.patch("actortemplates.delete_atespace") as del_ns, \
             mock.patch("workers.teardown") as teardown, \
             self.assertRaisesRegex(RuntimeError, "glutton"):
            deploy_workloads.run_cli(["--delete"], env={})

        del_ns.assert_called_once_with()
        teardown.assert_called_once_with()

    def test_delete_explicit_templates_uninstalls_only_selected(self):
        sweperf_name = f"sweperf-{self.first_sweperf}"
        with mock.patch.object(glutton, "uninstall") as glutton_uninstall, \
             mock.patch.object(sweperf, "uninstall") as sweperf_uninstall, \
             mock.patch("workloads.sweep_all") as sweep_all, \
             mock.patch("actortemplates.delete_atespace") as del_ns, \
             mock.patch("workers.teardown") as teardown:
            rc = deploy_workloads.run_cli(
                ["--delete", "--template", "glutton", "--template", sweperf_name],
                env={},
            )

        self.assertEqual(rc, 0)
        glutton_uninstall.assert_called_once()
        self.assertEqual(glutton_uninstall.call_args.args[0]["templates"], ["glutton"])
        sweperf_uninstall.assert_called_once_with({
            "tasks": [self.first_sweperf],
            "template": sweperf_name,
            "workerWaitTimeout": 300,
        })
        sweep_all.assert_not_called()
        del_ns.assert_called_once_with()
        teardown.assert_called_once_with()

    def test_delete_explicit_templates_still_tears_down_when_uninstall_fails(self):
        sweperf_name = f"sweperf-{self.first_sweperf}"
        with mock.patch.object(glutton, "uninstall", side_effect=RuntimeError("glutton boom")), \
             mock.patch.object(sweperf, "uninstall") as sweperf_uninstall, \
             mock.patch("actortemplates.delete_atespace") as del_ns, \
             mock.patch("workers.teardown") as teardown, \
             self.assertRaisesRegex(RuntimeError, "uninstalling workload 'glutton' failed: glutton boom"):
            deploy_workloads.run_cli(
                ["--delete", "--template", "glutton", "--template", sweperf_name],
                env={},
            )

        sweperf_uninstall.assert_called_once()
        del_ns.assert_called_once_with()
        teardown.assert_called_once_with()

    def test_delete_reads_workload_templates_env(self):
        sweperf_name = f"sweperf-{self.first_sweperf}"
        with mock.patch.object(glutton, "uninstall") as glutton_uninstall, \
             mock.patch.object(sweperf, "uninstall") as sweperf_uninstall, \
             mock.patch("workloads.sweep_all") as sweep_all, \
             mock.patch("actortemplates.delete_atespace") as del_ns, \
             mock.patch("workers.teardown") as teardown:
            rc = deploy_workloads.run_cli(
                ["--delete"],
                env={"WORKLOAD_TEMPLATES": f"glutton {sweperf_name}"},
            )

        self.assertEqual(rc, 0)
        glutton_uninstall.assert_called_once()
        self.assertEqual(glutton_uninstall.call_args.args[0]["templates"], ["glutton"])
        sweperf_uninstall.assert_called_once_with({
            "tasks": [self.first_sweperf],
            "template": sweperf_name,
            "workerWaitTimeout": 300,
        })
        sweep_all.assert_not_called()
        del_ns.assert_called_once_with()
        teardown.assert_called_once_with()

    def test_deploy_template_splits_whitespace_dedups_and_overrides_env(self):
        with mock.patch("workers.install"), \
             mock.patch.object(glutton, "install") as glutton_install, \
             mock.patch.object(ate_env, "install") as ate_env_install:
            deploy_workloads.run_cli(
                ["--deploy", "--template", "sleep glutton", "--template", "glutton"],
                env={"WORKLOAD_TEMPLATES": "ate-env", "ATE_ENV_IMAGE": "gcr.io/p/ate-env@sha256:abc"},
            )

        glutton_install.assert_called_once()
        self.assertEqual(glutton_install.call_args.args[0]["templates"], ["sleep", "glutton"])
        ate_env_install.assert_not_called()

    def test_deploy_all_three_template_families_together(self):
        sweperf_name = f"sweperf-{self.first_sweperf}"
        with mock.patch("workers.install"), \
             mock.patch.object(glutton, "install") as glutton_install, \
             mock.patch.object(ate_env, "install") as ate_env_install, \
             mock.patch.object(sweperf, "install") as sweperf_install:
            deploy_workloads.run_cli(
                [
                    "--deploy",
                    "--template", "glutton",
                    "--template", "ate-env",
                    "--template", sweperf_name,
                    "--ate-env-image", "gcr.io/p/ate-env@sha256:abc",
                ],
                env={},
            )

        glutton_install.assert_called_once()
        self.assertEqual(glutton_install.call_args.args[0]["templates"], ["glutton"])
        ate_env_install.assert_called_once()
        self.assertEqual(ate_env_install.call_args.args[0]["image"], "gcr.io/p/ate-env@sha256:abc")
        sweperf_install.assert_called_once_with({
            "tasks": [self.first_sweperf],
            "template": sweperf_name,
            "workerWaitTimeout": 300,
        })

    def test_deploy_fake_atelet_env_on_real_data_plane_mentions_flag(self):
        with mock.patch("workers._fake_data_plane", return_value=False), \
             self.assertRaisesRegex(RuntimeError, "--fake-atelet-env needs substrate installed with --fake-data-plane"):
            deploy_workloads.run_cli(
                ["--deploy", "--fake-atelet-env", "FAKE_ATELET_DELAY=500ms"],
                env={},
            )

    def test_main_prints_error_and_returns_one_on_value_error(self):
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            rc = deploy_workloads.main(["--deploy", "--template", "no-such-template"])

        self.assertEqual(rc, 1)
        self.assertIn("Error: unknown template 'no-such-template'", stderr.getvalue())

    def test_main_prints_error_and_returns_one_on_called_process_error(self):
        stderr = io.StringIO()
        err = subprocess.CalledProcessError(1, ["kubectl", "wait"])
        with mock.patch("workers.install", side_effect=err), redirect_stderr(stderr):
            rc = deploy_workloads.main(["--deploy"])

        self.assertEqual(rc, 1)
        self.assertIn("Error: Command '['kubectl', 'wait']' returned non-zero exit status 1.", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
