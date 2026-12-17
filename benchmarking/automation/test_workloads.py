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

import contextlib
import io
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import yaml

import workloads
from workloads import ate_env, glutton, storage, sweperf
from workloads.util import cpu_millicores, memory_bytes, wait_timeout

REPO_ROOT = Path(__file__).resolve().parents[2]


class MergeRunnerConfigTest(unittest.TestCase):
    def test_merges_workload_config_and_rejects_conflicts(self):
        target: dict[str, object] = {}
        workloads.merge_workload_config(target, None)
        workloads.merge_workload_config(target, {})
        workloads.merge_workload_config(target, {"a": 1})
        workloads.merge_workload_config(target, {"b": 2})
        self.assertEqual(target, {"a": 1, "b": 2})
        with self.assertRaisesRegex(ValueError, "conflicting workload config keys"):
            workloads.merge_workload_config(target, {"a": 3})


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


class SizingTest(unittest.TestCase):
    def test_cpu_millicores(self):
        for raw, want in (
            (0, 0),
            ("0", 0),
            ("0m", 0),
            ("250m", 250),
            ("1", 1000),
            (1, 1000),
            ("1.5", 1500),
            (1.5, 1500),
            ("0.25", 250),
            ("0.005", 5),
        ):
            with self.subTest(raw=raw):
                self.assertEqual(cpu_millicores(raw), want)

    def test_cpu_millicores_invalid(self):
        for bad in (-1, "-1", "-250m", True, False, None, "", "1.2345", "1c", float("nan"), float("inf")):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                cpu_millicores(bad)

    def test_memory_bytes(self):
        for raw, want in (
            (0, 0),
            ("0", 0),
            ("0Mi", 0),
            ("1024", 1024),
            (1024, 1024),
            ("1Ki", 1024),
            ("256Mi", 256 * 1024**2),
            ("1Gi", 1024**3),
            ("2Ti", 2 * 1024**4),
        ):
            with self.subTest(raw=raw):
                self.assertEqual(memory_bytes(raw), want)

    def test_memory_bytes_invalid(self):
        for bad in (-1, "-1Gi", True, False, None, "", "256MB", "1.5Gi", 1.5):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                memory_bytes(bad)

    def test_wait_timeout(self):
        self.assertEqual(wait_timeout(None), 300)
        self.assertEqual(wait_timeout(600), 600)
        for bad in (0, -5, True, "600", 1.5):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                wait_timeout(bad)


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
            {"tasks": [first], "actorMemory": "bad"},
            {"tasks": [first], "actorMemory": "256MB"},
            {"tasks": [first], "actorMemory": ""},
            {"tasks": [first], "actorMemory": True},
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
            workload_config = sweperf.install({"tasks": self.all_names[:2], "workerWaitTimeout": 900})
        self.assertEqual(apply.call_args.args[1], 900)
        manifests = apply.call_args.args[0]
        self.assertEqual(
            [yaml.safe_load(m)["metadata"]["name"] for m in manifests],
            [f"sweperf-{n}" for n in self.all_names[:2]],
        )
        for m in manifests:
            self.assertNotIn("${", m)
            self.assertEqual(yaml.safe_load(m)["resources"]["limits"]["memoryBytes"], 4 * 1024**3)
        self.assertEqual(
            workload_config,
            {
                "sweperf_tasks": [
                    {"template": f"sweperf-{t['name']}", "steps": t["steps"]}
                    for t in catalog[:2]
                ]
            },
        )

    def test_install_overrides_actor_memory(self):
        catalog = json.loads((sweperf.SWEPERF_DIR / "sweperf-images.json").read_text())
        with mock.patch("actortemplates.apply") as apply:
            workload_config = sweperf.install(
                {
                    "tasks": self.all_names[:2],
                    "actorMemory": "256Mi",
                }
            )
        manifests = apply.call_args.args[0]
        self.assertEqual(len(manifests), 2)
        for m in manifests:
            self.assertNotIn("${", m)
            doc = yaml.safe_load(m)
            self.assertEqual(doc["resources"]["limits"]["memoryBytes"], 256 * 1024**2)
            self.assertEqual(doc["resources"]["limits"]["cpuMillicores"], 2000)
        self.assertEqual(
            workload_config,
            {
                "sweperf_tasks": [
                    {"template": f"sweperf-{t['name']}", "steps": t["steps"]}
                    for t in catalog[:2]
                ]
            },
        )


class GluttonTest(unittest.TestCase):
    def setUp(self):
        cwd = os.getcwd()
        os.chdir(REPO_ROOT)
        self.addCleanup(os.chdir, cwd)

    def test_validate_valid(self):
        for cfg in (
            {},
            {"templates": ["glutton"], "actorMemory": "1536Mi", "actorCPU": "250m", "workerWaitTimeout": 600},
            {"templates": ["glutton-durdir-data", "glutton-durdir-full"], "actorCPU": 2},
            {"templates": ["glutton-storage"]},
            {"templates": ["sleep"]},
            {"actorCPU": "0m", "actorMemory": "0Mi"},
        ):
            with self.subTest(cfg=cfg):
                glutton.validate(cfg)

    def test_validate_invalid(self):
        for bad in (
            {"unknown": 1},
            {"templates": []},
            {"templates": "glutton"},
            {"templates": [1]},
            {"templates": ["not-a-template"]},
            {"actorMemory": "256MB"},
            {"actorCPU": "-1"},
            {"workerWaitTimeout": "600"},
            {"workerWaitTimeout": 0},
        ):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "glutton: "):
                glutton.validate(bad)

    def test_render_substitutes_all_templates(self):
        for name in glutton.TEMPLATES:
            with self.subTest(name=name):
                cfg = {"templates": [name], "actorMemory": "1536Mi", "actorCPU": "250m"}
                rendered, = glutton.render(
                    cfg, otlp_endpoint="otel:4317", external_volume_class="csi-nfs", glutton_node_image="repo/n@sha256:aa"
                )
                self.assertNotIn("${", rendered)
                doc = yaml.safe_load(rendered)
                self.assertEqual(doc["metadata"]["name"], name)
                self.assertEqual(doc["metadata"]["atespace"], "benchmark-workloads")
                self.assertEqual(
                    doc["resources"]["limits"],
                    {"cpuMillicores": "250", "memoryBytes": str(1536 * 1024**2)},
                )

    def test_install_uses_explicit_otlp_and_external_volume_class(self):
        with mock.patch.dict(os.environ, {}, clear=True), \
             mock.patch("actortemplates.otlp_endpoint") as otlp, \
             mock.patch("actortemplates.apply") as apply:
            glutton.install({
                "templates": ["glutton-storage"],
                "otlpEndpoint": "http://meter:4317",
                "externalVolumeClass": "csi-nfs",
            })
        otlp.assert_not_called()
        self.assertEqual(apply.call_args.kwargs, {"preview": True})
        doc = yaml.safe_load(apply.call_args.args[0][0])
        self.assertIn({"name": "OTEL_EXPORTER_OTLP_ENDPOINT", "value": "http://meter:4317"}, doc["containers"][0]["env"])
        self.assertEqual(doc["volumes"][0]["external"]["template"]["externalVolumeClass"]["name"], "csi-nfs")

    def test_install_glutton_reads_otlp_and_applies(self):
        with mock.patch("actortemplates.otlp_endpoint", return_value="otel:4317") as otlp, \
             mock.patch("actortemplates.apply") as apply:
            glutton.install({"actorMemory": "1536Mi", "actorCPU": "500m", "workerWaitTimeout": 600})
        otlp.assert_called_once_with()
        manifests, timeout = apply.call_args.args
        self.assertEqual(timeout, 600)
        self.assertEqual(apply.call_args.kwargs, {"preview": False})
        doc = yaml.safe_load(manifests[0])
        self.assertEqual(doc["metadata"]["name"], "glutton")
        self.assertEqual(doc["resources"]["limits"], {"cpuMillicores": "500", "memoryBytes": str(1536 * 1024**2)})
        self.assertIn({"name": "OTEL_EXPORTER_OTLP_ENDPOINT", "value": "otel:4317"}, doc["containers"][0]["env"])

    def test_install_durdir_skips_otlp(self):
        for name in ("glutton-durdir-data", "glutton-durdir-full", "sleep"):
            with self.subTest(name=name), \
                 mock.patch("actortemplates.otlp_endpoint") as otlp, \
                 mock.patch("actortemplates.apply") as apply:
                glutton.install({"templates": [name]})
                otlp.assert_not_called()
                doc = yaml.safe_load(apply.call_args.args[0][0])
                self.assertEqual(doc["metadata"]["name"], name)
                self.assertEqual(apply.call_args.kwargs, {"preview": False})

    def test_install_storage_uses_preview_and_env(self):
        with mock.patch.dict(os.environ, {"EXTERNAL_VOLUME_CLASS": "csi-nfs"}), \
             mock.patch("actortemplates.otlp_endpoint", return_value="otel:4317"), \
             mock.patch("actortemplates.apply") as apply:
            glutton.install({"templates": ["glutton-storage"]})
        self.assertEqual(apply.call_args.kwargs, {"preview": True})
        doc = yaml.safe_load(apply.call_args.args[0][0])
        self.assertEqual(doc["volumes"][0]["external"]["template"]["externalVolumeClass"]["name"], "csi-nfs")

    def test_install_storage_without_env_fails(self):
        with mock.patch.dict(os.environ, {}, clear=True), \
             mock.patch("actortemplates.otlp_endpoint", return_value="otel:4317"), \
             self.assertRaisesRegex(RuntimeError, "EXTERNAL_VOLUME_CLASS"):
            glutton.install({"templates": ["glutton-storage"]})

    def test_uninstall_deletes_selected_templates(self):
        with mock.patch("actortemplates.delete") as delete:
            glutton.uninstall({"templates": ["glutton-durdir-full"]})
        delete.assert_called_once_with(["glutton-durdir-full"])

    def test_sweep_deletes_only_glutton_templates(self):
        with mock.patch("actortemplates.names", return_value=["glutton", "glutton-node", "sleep", "ate-env", "sweperf-a-1"]), \
             mock.patch("actortemplates.delete") as delete:
            glutton.sweep()
        delete.assert_called_once_with(["glutton", "glutton-node", "sleep"])


class AteEnvTest(unittest.TestCase):
    def setUp(self):
        cwd = os.getcwd()
        os.chdir(REPO_ROOT)
        self.addCleanup(os.chdir, cwd)

    def test_validate_invalid(self):
        for bad in ({"templates": ["ate-env"]}, {"actorMemory": "bad"}, {"actorCPU": "-1"}, {"workerWaitTimeout": 0}):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "ate_env: "):
                ate_env.validate(bad)

    def test_render_substitutes_manifest(self):
        rendered = ate_env.render({"actorMemory": "512Mi", "actorCPU": 2}, image="gcr.io/p/ate-env@sha256:abc")
        self.assertNotIn("${", rendered)
        doc = yaml.safe_load(rendered)
        self.assertEqual(doc["metadata"]["name"], "ate-env")
        self.assertEqual(doc["metadata"]["atespace"], "benchmark-workloads")
        self.assertEqual(doc["containers"][0]["image"], "gcr.io/p/ate-env@sha256:abc")
        self.assertEqual(
            doc["resources"]["limits"],
            {"cpuMillicores": "2000", "memoryBytes": str(512 * 1024**2)},
        )

    def test_install_uses_explicit_image_over_env(self):
        with mock.patch.dict(os.environ, {}, clear=True), \
             mock.patch("actortemplates.apply") as apply:
            ate_env.install({"image": "gcr.io/p/ate-env@sha256:xyz"})
        doc = yaml.safe_load(apply.call_args.args[0][0])
        self.assertEqual(doc["containers"][0]["image"], "gcr.io/p/ate-env@sha256:xyz")

    def test_install_reads_image_env_and_applies(self):
        with mock.patch.dict(os.environ, {"ATE_ENV_IMAGE": "gcr.io/p/ate-env@sha256:abc"}), \
             mock.patch("actortemplates.apply") as apply:
            ate_env.install({"actorMemory": "512Mi", "workerWaitTimeout": 450})
        manifests, timeout = apply.call_args.args
        self.assertEqual(timeout, 450)
        doc = yaml.safe_load(manifests[0])
        self.assertEqual(doc["metadata"]["name"], "ate-env")
        self.assertEqual(doc["containers"][0]["image"], "gcr.io/p/ate-env@sha256:abc")

    def test_install_without_image_fails(self):
        with mock.patch.dict(os.environ, {}, clear=True), \
             self.assertRaisesRegex(RuntimeError, "ATE_ENV_IMAGE"):
            ate_env.install({})

    def test_uninstall_and_sweep(self):
        with mock.patch("actortemplates.delete") as delete:
            ate_env.uninstall({})
        delete.assert_called_once_with(["ate-env"])

        with mock.patch("actortemplates.names", return_value=["glutton", "ate-env"]), \
             mock.patch("actortemplates.delete") as delete:
            ate_env.sweep()
        delete.assert_called_once_with(["ate-env"])


class GluttonNodeTest(unittest.TestCase):
    def setUp(self):
        # The sources and template are read relative to the repo root.
        cwd = os.getcwd()
        os.chdir(REPO_ROOT)
        self.addCleanup(os.chdir, cwd)

    def test_install_builds_the_image_and_applies_the_template(self):
        with mock.patch.dict(os.environ, {"KO_DOCKER_REPO": "repo"}), \
             mock.patch.object(glutton, "build_and_push", side_effect=lambda image, *_, **__: image) as build, \
             mock.patch.object(glutton, "worker_arch", return_value="arm64"), \
             mock.patch.object(glutton, "run", return_value=mock.Mock(
                 stdout="other/glutton-node@sha256:aa\nrepo/glutton-node@sha256:bb\n")), \
             mock.patch("actortemplates.apply") as apply:
            glutton.install({"templates": ["glutton-node"], "actorMemory": "1Gi", "actorCPU": "1.5", "workerWaitTimeout": 900})
        build.assert_called_once_with(
            f"repo/glutton-node:{glutton.glutton_node_source_hash()}-arm64",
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

    def test_install_without_repo_fails(self):
        with mock.patch.dict(os.environ, {}, clear=True), \
             mock.patch("actortemplates.apply") as apply, \
             self.assertRaisesRegex(RuntimeError, "KO_DOCKER_REPO"):
            glutton.install({"templates": ["glutton-node"]})
        apply.assert_not_called()

    def test_other_templates_build_no_image(self):
        with mock.patch.object(glutton, "build_and_push") as build, \
             mock.patch("actortemplates.otlp_endpoint", return_value="otel:4317"), \
             mock.patch("actortemplates.apply"):
            glutton.install({})
        build.assert_not_called()

    def test_no_pushed_digest(self):
        with mock.patch.object(glutton, "run", return_value=mock.Mock(stdout="")), \
             self.assertRaisesRegex(RuntimeError, "no repo/glutton-node digest"):
            glutton.pushed_digest("repo/glutton-node", "repo/glutton-node:t")


EVC_MANIFEST = """metadata:
  name: ${EXTERNAL_VOLUME_CLASS}
csi:
  csiDriver:
    name: filestore
  parameters:
    volume-pool: projects/${PROJECT_ID}/locations/${REGION}/volumePools/${POOL}
"""
DRIVER_MANIFEST = """metadata:
  name: filestore
driverName: filestore.csi.storage.gke.io
controllerEndpoint:
  host: csi.${POOL}.svc
  port: 10000
"""
NOT_FOUND = "rpc error: code = NotFound desc = not found"
EVC_ENV = {"PROJECT_ID": "p", "REGION": "r", "POOL": "pool"}
# What a full install records.
CREATED = [("csi-driver", "filestore", "uid-filestore"), ("external-volume-class", "evc", "uid-evc")]


class StorageTest(unittest.TestCase):
    def setUp(self):
        # Templates are read relative to the repo root.
        cwd = os.getcwd()
        os.chdir(REPO_ROOT)
        self.addCleanup(os.chdir, cwd)
        tmpdir = self.enterContext(tempfile.TemporaryDirectory())
        self.evc_manifest = os.path.join(tmpdir, "evc.yaml")
        Path(self.evc_manifest).write_text(EVC_MANIFEST)
        self.driver_manifest = os.path.join(tmpdir, "driver.yaml")
        Path(self.driver_manifest).write_text(DRIVER_MANIFEST)
        self.install_hook = os.path.join(tmpdir, "csi-install.sh")
        Path(self.install_hook).write_text("#!/bin/sh\n")
        os.chmod(self.install_hook, 0o755)
        self.uninstall_hook = os.path.join(tmpdir, "csi-uninstall.sh")
        Path(self.uninstall_hook).write_text("#!/bin/sh\n")
        os.chmod(self.uninstall_hook, 0o755)
        self.non_exec_hook = os.path.join(tmpdir, "not-exec.sh")
        Path(self.non_exec_hook).write_text("#!/bin/sh\n")
        os.chmod(self.non_exec_hook, 0o644)
        self.enterContext(mock.patch.dict(os.environ, EVC_ENV))
        self.enterContext(mock.patch.object(storage, "_created", []))
        self.enterContext(mock.patch.object(storage, "_uninstall_hooks", []))
        self.apply = self.enterContext(mock.patch("actortemplates.apply"))
        self.delete = self.enterContext(mock.patch("actortemplates.delete"))
        self.otlp = self.enterContext(mock.patch("actortemplates.otlp_endpoint", return_value="http://collector:4317"))
        self.api_server = self.enterContext(mock.patch("actortemplates.api_server_installed", return_value=True))

    def config(self, **kw):
        return {
            "externalVolumeClassName": "evc", "externalVolumeClass": self.evc_manifest,
            "csiDriver": self.driver_manifest, **kw,
        }

    def hooks(self):
        return {"csiInstall": self.install_hook, "csiUninstall": self.uninstall_hook}

    def cmds(
        self,
        fn,
        config,
        existing=(),
        csi_driver=True,
        ate_errors=None,
        run_errors=None,
    ):
        """Run fn with every command faked, and return the commands passed to
        run. The Kubernetes CSIDriver is missing unless csi_driver. existing
        names the ate resources, as (resource, name), that get finds.
        ate_errors maps the start of a kubectl-ate command to its stderr,
        which fails it. run_errors maps the start of a run command to an
        Exception or a list of Exception/None results per call. The
        kubectl-ate commands go in self.ate_cmds and their input in
        self.ate_inputs."""
        self.run_cmds = []
        self.run_envs = []
        self.ate_cmds = []
        self.ate_inputs = []
        ate_errors = ate_errors or {}
        run_errors = {k: list(v) if isinstance(v, list) else v for k, v in (run_errors or {}).items()}

        def fake_run(cmd, **kwargs):
            self.assertNotIn("capture_output", kwargs)
            self.run_cmds.append(cmd)
            self.run_envs.append(kwargs.get("env"))
            for prefix, err in run_errors.items():
                if tuple(cmd[: len(prefix)]) == prefix:
                    if isinstance(err, list):
                        exc = err.pop(0) if err else None
                    else:
                        exc = err
                    if exc is not None:
                        raise exc
            out = ""
            if cmd[:3] == ["kubectl", "get", "csidriver"]:
                out = f"csidriver.storage.k8s.io/{cmd[3]}" if csi_driver else ""
            return subprocess.CompletedProcess(cmd, 0, stdout=out)

        def fake_ate(*args, input=None):
            self.ate_cmds.append(list(args))
            self.ate_inputs.append(input)
            for prefix, err in ate_errors.items():
                if args[: len(prefix)] == prefix:
                    return subprocess.CompletedProcess(args, 1, stdout="", stderr=err)
            out = ""
            if args[0] == "get":
                if (args[1], args[2]) not in existing:
                    return subprocess.CompletedProcess(args, 1, stdout="", stderr=NOT_FOUND)
                out = json.dumps({"metadata": {"name": args[2]}})
            elif args[1] == "create":
                name = yaml.safe_load(input)["metadata"]["name"]
                out = json.dumps({"metadata": {"name": name, "uid": f"uid-{name}"}})
            return subprocess.CompletedProcess(args, 0, stdout=out, stderr="")

        with (
            mock.patch("workloads.storage.run", side_effect=fake_run),
            mock.patch("workloads.storage._ate", side_effect=fake_ate),
        ):
            fn(config)
        return self.run_cmds

    def test_invalid(self):
        for config, want in (
            (self.config(externalVolumeClassName=""), "externalVolumeClassName"),
            (self.config(externalVolumeClassName="Filestore_NFS"), "externalVolumeClassName"),
            (self.config(externalVolumeClassName="a" * 64), "externalVolumeClassName"),
            (self.config(externalVolumeClassName="a.b"), "externalVolumeClassName"),
            (self.config(templates=["glutton-storage"]), "unknown config"),
            (self.config(externalVolumeClass="missing.yaml"), "externalVolumeClass missing.yaml not found"),
            (self.config(externalVolumeClass=123), "externalVolumeClass"),
            (self.config(externalVolumeClass=""), "externalVolumeClass"),
            (self.config(csiDriver="missing.yaml"), "csiDriver missing.yaml not found"),
            (self.config(csiDriver=["driver.yaml"]), "csiDriver"),
            (self.config(csiDriver=""), "csiDriver"),
            (self.config(csiInstall=self.install_hook), "csiInstall and csiUninstall must be set together"),
            (self.config(csiUninstall=self.uninstall_hook), "csiInstall and csiUninstall must be set together"),
            (self.config(csiInstall="missing.sh", csiUninstall=self.uninstall_hook), "csiInstall missing.sh not found"),
            (self.config(csiInstall=self.install_hook, csiUninstall="missing.sh"), "csiUninstall missing.sh not found"),
            (self.config(csiInstall=123, csiUninstall=self.uninstall_hook), "csiInstall"),
            (self.config(csiInstall=self.non_exec_hook, csiUninstall=self.uninstall_hook), "must be executable"),
            (self.config(csiInstall=self.install_hook, csiUninstall=self.non_exec_hook), "must be executable"),
            (self.config(csiController="ns/deploy"), "unknown config"),
            (self.config(actorCPU="1 core"), "actorCPU"),
            (self.config(actorCPU=0), "actorCPU"),
            (self.config(actorCPU="0m"), "actorCPU"),
            (self.config(actorCPU="0.0"), "actorCPU"),
            (self.config(actorMemory="1GB"), "actorMemory"),
            (self.config(actorMemory=0), "actorMemory"),
            (self.config(actorMemory="0Mi"), "actorMemory"),
            (self.config(storageClassName="sc"), "unknown config"),
            (self.config(csiDriverConfig=self.driver_manifest), "unknown config"),
        ):
            with self.subTest(want=want), self.assertRaisesRegex(ValueError, f"storage: .*{want}"):
                storage.validate(config)

    def test_validate_reads_no_environment(self):
        # check_workloads runs before the target cluster's env file is sourced.
        os.environ.pop("POOL")
        storage.validate(self.config(**self.hooks()))

    def test_quantities(self):
        for q, want in (("95m", 95), ("1", 1000), (1, 1000), ("1.5", 1500), ("0.25", 250)):
            with self.subTest(q=q):
                self.assertEqual(storage.cpu_millicores(q), want)
        for q, want in (("256Mi", 256 << 20), ("1Gi", 1 << 30), ("1024", 1024), (268435456, 268435456)):
            with self.subTest(q=q):
                self.assertEqual(storage.memory_bytes(q), want)

    def test_install(self):
        cmds = self.cmds(storage.install, self.config(actorCPU="95m"))
        self.assertEqual([c[:4] for c in cmds], [
            ["kubectl", "get", "csidriver", "filestore.csi.storage.gke.io"],
        ])
        self.assertEqual(self.ate_cmds, [
            ["get", "csi-driver", "filestore", "-o", "json"],
            ["get", "external-volume-class", "evc", "-o", "json"],
            ["--preview", "create", "csi-driver", "-f", "-", "-o", "json"],
            ["--preview", "create", "external-volume-class", "-f", "-", "-o", "json"],
        ])
        self.assertEqual(yaml.safe_load(self.ate_inputs[2])["controllerEndpoint"]["host"], "csi.pool.svc")
        self.assertEqual(yaml.safe_load(self.ate_inputs[3]), {
            "metadata": {"name": "evc"},
            "csi": {
                "csiDriver": {"name": "filestore"},
                "parameters": {"volume-pool": "projects/p/locations/r/volumePools/pool"},
            },
        })
        self.assertEqual(storage._created, CREATED)
        self.assertEqual(storage._uninstall_hooks, [])
        self.otlp.assert_called_once()
        (manifests,) = self.apply.call_args.args
        self.assertEqual(self.apply.call_args.kwargs, {"preview": True})
        self.assertEqual(len(manifests), 1)
        self.assertNotIn("${", manifests[0])
        template = yaml.safe_load(manifests[0])
        self.assertEqual(template["metadata"]["name"], "glutton-storage")
        self.assertEqual(template["volumes"][0]["external"]["template"]["externalVolumeClass"], {"name": "evc"})
        self.assertEqual(template["resources"]["limits"], {"cpuMillicores": "95", "memoryBytes": str(256 << 20)})
        self.assertEqual(template["containers"][0]["env"][0]["value"], "http://collector:4317")
        self.assertEqual(template["containers"][0]["image"], "ko://go.ate.dev/substrate/cmd/benchmarking/glutton")

    def test_install_runs_csi_install_before_checking_csidriver(self):
        cmds = self.cmds(storage.install, self.config(**self.hooks()))
        self.assertEqual([c[:4] for c in cmds], [
            [self.install_hook],
            ["kubectl", "get", "csidriver", "filestore.csi.storage.gke.io"],
        ])
        self.assertEqual(self.run_envs[0]["EXTERNAL_VOLUME_CLASS"], "evc")
        self.assertEqual(storage._uninstall_hooks, [(self.uninstall_hook, "evc")])

    def test_install_records_uninstall_hook_before_running_csi_install(self):
        # A partial csiInstall failure still gets cleaned up by sweep/uninstall.
        err = subprocess.CalledProcessError(1, [self.install_hook])
        with self.assertRaises(subprocess.CalledProcessError):
            self.cmds(storage.install, self.config(**self.hooks()), run_errors={(self.install_hook,): err})
        self.assertEqual(storage._uninstall_hooks, [(self.uninstall_hook, "evc")])
        self.apply.assert_not_called()

    def test_install_without_manifests_uses_existing_class(self):
        config = {"externalVolumeClassName": "evc"}
        self.cmds(storage.install, config, existing=[("external-volume-class", "evc")])
        self.assertEqual(self.ate_cmds, [["get", "external-volume-class", "evc", "-o", "json"]])
        self.assertEqual(storage._created, [])
        self.apply.assert_called_once()

    def test_install_without_manifests_needs_the_class(self):
        with self.assertRaisesRegex(RuntimeError, "external-volume-class evc not found"):
            self.cmds(storage.install, {"externalVolumeClassName": "evc"})
        self.assertEqual(self.run_cmds, [])
        self.apply.assert_not_called()

    def test_install_refuses_existing_objects_before_running_csi_install(self):
        # A CsiDriver or ExternalVolumeClass has no labels, so install can't
        # tell whether an existing one is its own.
        for existing in (("csi-driver", "filestore"), ("external-volume-class", "evc")):
            with self.subTest(existing=existing):
                with self.assertRaisesRegex(RuntimeError, f"{existing[0]} {existing[1]} exists"):
                    self.cmds(storage.install, self.config(**self.hooks()), existing=[existing])
                self.assertFalse(any(c[1] == "create" for c in self.ate_cmds))
                self.assertEqual(self.run_cmds, [])
                self.assertEqual(storage._created, [])
                self.assertEqual(storage._uninstall_hooks, [])
                self.apply.assert_not_called()

    def test_install_get_error(self):
        with self.assertRaisesRegex(RuntimeError, "getting csi-driver filestore: code = Unavailable"):
            self.cmds(storage.install, self.config(), ate_errors={("get", "csi-driver"): "code = Unavailable"})
        self.assertFalse(any(c[1] == "create" for c in self.ate_cmds))

    def test_install_needs_csi_driver(self):
        with self.assertRaisesRegex(RuntimeError, "CSI driver filestore.csi.storage.gke.io is not installed"):
            self.cmds(storage.install, self.config(**self.hooks()), csi_driver=False)
        self.assertEqual([c[:3] for c in self.run_cmds], [[self.install_hook], ["kubectl", "get", "csidriver"]])
        self.assertEqual(storage._uninstall_hooks, [(self.uninstall_hook, "evc")])
        self.apply.assert_not_called()

    def test_install_csi_driver_needs_driver_name(self):
        for body in (
            EVC_MANIFEST,
            DRIVER_MANIFEST.replace("filestore.csi.storage.gke.io", '""'),
            DRIVER_MANIFEST.replace("filestore.csi.storage.gke.io", '"   "'),
        ):
            with self.subTest(body=body):
                Path(self.driver_manifest).write_text(body)
                with self.assertRaisesRegex(ValueError, "must be a CsiDriver with a driverName"):
                    self.cmds(storage.install, self.config(**self.hooks()))
                self.assertEqual(self.run_cmds, [])

    def test_install_csi_driver_needs_metadata_name(self):
        for body in (
            "driverName: filestore.csi.storage.gke.io\n",
            'metadata: "filestore"\ndriverName: filestore.csi.storage.gke.io\n',
            DRIVER_MANIFEST.replace("name: filestore", 'name: ""'),
            DRIVER_MANIFEST.replace("name: filestore", 'name: "   "'),
        ):
            with self.subTest(body=body):
                Path(self.driver_manifest).write_text(body)
                with self.assertRaisesRegex(ValueError, "must have metadata.name"):
                    self.cmds(storage.install, self.config(**self.hooks()))
                self.assertEqual(self.run_cmds, [])

    def test_install_class_named_in_config(self):
        for body in (
            EVC_MANIFEST.replace("${EXTERNAL_VOLUME_CLASS}", "other"),
            'metadata: "evc"\n',
            "metadata: [evc]\n",
            "csi: {}\n",
        ):
            with self.subTest(body=body):
                Path(self.evc_manifest).write_text(body)
                with self.assertRaisesRegex(ValueError, "externalVolumeClass .* must be named evc"):
                    self.cmds(storage.install, self.config(**self.hooks()))
                self.assertEqual(self.ate_cmds, [])
                self.assertEqual(self.run_cmds, [])

    def test_install_invalid_placeholder(self):
        Path(self.evc_manifest).write_text(EVC_MANIFEST + "  cost: $5\n")
        with self.assertRaisesRegex(ValueError, "storage: .*evc.yaml: Invalid placeholder.*literal \\$ as \\$\\$"):
            self.cmds(storage.install, self.config())

    def test_install_needs_its_environment(self):
        os.environ.pop("POOL")
        with self.assertRaisesRegex(ValueError, "needs POOL"):
            self.cmds(storage.install, self.config())
        self.apply.assert_not_called()

    def test_failed_create_keeps_the_earlier_record(self):
        with self.assertRaisesRegex(RuntimeError, "creating external-volume-class evc: code = InvalidArgument"):
            self.cmds(
                storage.install, self.config(),
                ate_errors={("--preview", "create", "external-volume-class"): "code = InvalidArgument"},
            )
        self.assertEqual(storage._created, CREATED[:1])
        self.apply.assert_not_called()
        self.cmds(storage.uninstall, self.config())
        self.assertEqual(self.ate_cmds, [["delete", "csi-driver", "filestore", "--uid", "uid-filestore"]])
        self.assertEqual(storage._created, [])

    def test_uninstall(self):
        storage._created.extend(CREATED)
        storage._uninstall_hooks.append((self.uninstall_hook, "evc"))
        cmds = self.cmds(storage.uninstall, self.config(**self.hooks()))
        self.delete.assert_called_once_with(["glutton-storage"])
        # The class goes before the driver it uses.
        self.assertEqual(self.ate_cmds, [
            ["delete", "external-volume-class", "evc", "--uid", "uid-evc"],
            ["delete", "csi-driver", "filestore", "--uid", "uid-filestore"],
        ])
        self.assertEqual(storage._created, [])
        self.assertEqual(cmds, [[self.uninstall_hook]])
        self.assertEqual(self.run_envs[0]["EXTERNAL_VOLUME_CLASS"], "evc")
        self.assertEqual(storage._uninstall_hooks, [])

    def test_uninstall_deletes_only_what_install_created(self):
        # As after an install that refused an existing CsiDriver, or failed
        # before csiInstall ran. It needs no environment and skips csiUninstall.
        os.environ.pop("POOL")
        self.assertEqual(self.cmds(storage.uninstall, self.config(**self.hooks())), [])
        self.delete.assert_called_once_with(["glutton-storage"])
        self.assertEqual(self.ate_cmds, [])

    def test_uninstall_removes_only_matching_hook_entry(self):
        storage._uninstall_hooks.extend([(self.uninstall_hook, "other"), (self.uninstall_hook, "evc")])
        cmds = self.cmds(storage.uninstall, self.config(**self.hooks()))
        self.assertEqual(cmds, [[self.uninstall_hook]])
        self.assertEqual(storage._uninstall_hooks, [(self.uninstall_hook, "other")])

    def test_uninstall_already_deleted(self):
        # Deleted, or replaced by an object with another UID.
        for err in (NOT_FOUND, "rpc error: code = Aborted desc = CsiDriver filestore does not have uid u"):
            with self.subTest(err=err):
                storage._created[:] = CREATED
                self.cmds(storage.uninstall, self.config(), ate_errors={("delete",): err})
                self.assertEqual(len(self.ate_cmds), 2)
                self.assertEqual(storage._created, [])

    def test_uninstall_delete_error_keeps_the_record(self):
        storage._created.extend(CREATED)
        with self.assertRaisesRegex(RuntimeError, "deleting csi-driver filestore: code = FailedPrecondition"):
            self.cmds(
                storage.uninstall, self.config(), ate_errors={("delete", "csi-driver"): "code = FailedPrecondition"}
            )
        self.assertEqual(storage._created, CREATED[:1])

    def test_uninstall_keeps_created_and_driver_when_template_delete_fails(self):
        # Volumes of actors that weren't deleted still need the CSI driver.
        storage._created.extend(CREATED)
        storage._uninstall_hooks.append((self.uninstall_hook, "evc"))
        self.delete.side_effect = RuntimeError("code = Unavailable")
        with self.assertRaisesRegex(RuntimeError, "Unavailable"):
            self.cmds(storage.uninstall, self.config(**self.hooks()))
        self.assertEqual(self.ate_cmds, [])
        self.assertEqual(self.run_cmds, [])
        self.assertEqual(storage._created, CREATED)
        self.assertEqual(storage._uninstall_hooks, [(self.uninstall_hook, "evc")])

    def test_uninstall_runs_hook_and_raises_first_error_when_created_delete_fails(self):
        storage._created.extend(CREATED)
        storage._uninstall_hooks.append((self.uninstall_hook, "evc"))
        hook_err = subprocess.CalledProcessError(1, [self.uninstall_hook])
        out = io.StringIO()
        with contextlib.redirect_stdout(out), self.assertRaisesRegex(RuntimeError, "FailedPrecondition"):
            self.cmds(
                storage.uninstall,
                self.config(**self.hooks()),
                ate_errors={("delete", "csi-driver"): "code = FailedPrecondition"},
                run_errors={(self.uninstall_hook,): hook_err},
            )
        self.assertEqual(self.run_cmds, [[self.uninstall_hook]])
        self.assertEqual(storage._uninstall_hooks, [(self.uninstall_hook, "evc")])
        self.assertIn(f"csiUninstall {self.uninstall_hook} failed", out.getvalue())

    def test_sweep(self):
        storage._created.extend(CREATED)
        storage._uninstall_hooks.append((self.uninstall_hook, "evc"))
        cmds = self.cmds(lambda _: storage.sweep(), None)
        self.delete.assert_called_once_with(["glutton-storage"])
        self.assertEqual([c[1:3] for c in self.ate_cmds], [["external-volume-class", "evc"], ["csi-driver", "filestore"]])
        self.assertEqual(cmds, [[self.uninstall_hook]])
        self.assertEqual(self.run_envs[0]["EXTERNAL_VOLUME_CLASS"], "evc")
        self.assertEqual(storage._uninstall_hooks, [])

    def test_sweep_clean_cluster(self):
        cmds = self.cmds(lambda _: storage.sweep(), None)
        self.delete.assert_called_once_with(["glutton-storage"])
        self.assertEqual(self.ate_cmds, [])
        self.assertEqual(cmds, [])

    def test_sweep_after_substrate_is_deleted(self):
        storage._created.extend(CREATED)
        self.api_server.return_value = False
        self.cmds(lambda _: storage.sweep(), None)
        self.assertEqual(self.ate_cmds, [])
        self.assertEqual(storage._created, [])

    def test_sweep_skips_driver_and_clears_hooks_when_template_delete_fails(self):
        storage._created.extend(CREATED)
        storage._uninstall_hooks.append((self.uninstall_hook, "evc"))
        self.delete.side_effect = RuntimeError("code = Unavailable")
        with self.assertRaisesRegex(RuntimeError, "Unavailable"):
            self.cmds(lambda _: storage.sweep(), None)
        self.assertEqual(self.ate_cmds, [])
        self.assertEqual(self.run_cmds, [])
        self.assertEqual(storage._created, CREATED)
        # Cleared so a failed teardown on one cluster cannot leak to the next.
        self.assertEqual(storage._uninstall_hooks, [])

    def test_sweep_continues_when_an_uninstall_hook_fails(self):
        hook_a = os.path.join(os.path.dirname(self.uninstall_hook), "a.sh")
        hook_b = os.path.join(os.path.dirname(self.uninstall_hook), "b.sh")
        storage._uninstall_hooks.extend([(hook_a, "evc-a"), (hook_b, "evc-b")])
        first_err = subprocess.CalledProcessError(1, [hook_b])
        with self.assertRaises(subprocess.CalledProcessError) as ctx:
            self.cmds(lambda _: storage.sweep(), None, run_errors={(hook_b,): first_err})
        self.assertIs(ctx.exception, first_err)
        self.assertEqual(self.run_cmds, [[hook_b], [hook_a]])
        # Cleared unconditionally in finally so failed hooks don't leak across clusters.
        self.assertEqual(storage._uninstall_hooks, [])


if __name__ == "__main__":
    unittest.main()
