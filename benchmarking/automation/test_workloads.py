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
from workloads import ate_env, glutton, sweperf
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


if __name__ == "__main__":
    unittest.main()
