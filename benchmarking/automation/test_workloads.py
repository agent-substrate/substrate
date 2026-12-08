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
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import yaml

import workloads
from workloads import deploy_sh, storage, sweperf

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
CSI = "gcp-filestore-csi-driver/gcp-filestore-csi-controller"
OTHER_TOLERATION = {"key": "other", "operator": "Exists"}


def deployment(node_selector, tolerations, record=None):
    """A CSI controller Deployment, with record as its PIN_ANNOTATION."""
    annotations = {"x": "y"}
    if record is not None:
        annotations[storage.PIN_ANNOTATION] = json.dumps(record)
    return {
        "metadata": {"annotations": annotations, "resourceVersion": "7"},
        "spec": {"template": {"spec": {"nodeSelector": node_selector, "tolerations": tolerations}}},
    }


PINNED = deployment({storage.INFRA_KEY: storage.INFRA_VALUE}, [storage.INFRA_TOLERATION])
# What install pins from {"a": "b"} and OTHER_TOLERATION.
WE_PINNED = deployment(
    {"a": "b", storage.INFRA_KEY: storage.INFRA_VALUE},
    [OTHER_TOLERATION, storage.INFRA_TOLERATION],
    {"nodeSelector": None, "addedToleration": True},
)
# What a full install records.
CREATED = [("csi-driver", "filestore", "uid-filestore"), ("external-volume-class", "evc", "uid-evc")]


class StorageTest(unittest.TestCase):
    def setUp(self):
        # Templates are read relative to the repo root.
        cwd = os.getcwd()
        os.chdir(REPO_ROOT)
        self.addCleanup(os.chdir, cwd)
        self.evc_manifest = os.path.join(self.enterContext(tempfile.TemporaryDirectory()), "evc.yaml")
        Path(self.evc_manifest).write_text(EVC_MANIFEST)
        self.driver_manifest = os.path.join(os.path.dirname(self.evc_manifest), "driver.yaml")
        Path(self.driver_manifest).write_text(DRIVER_MANIFEST)
        self.enterContext(mock.patch.dict(os.environ, EVC_ENV))
        self.enterContext(mock.patch.object(storage, "_created", []))
        self.apply = self.enterContext(mock.patch("actortemplates.apply"))
        self.delete = self.enterContext(mock.patch("actortemplates.delete"))
        self.api_server = self.enterContext(mock.patch("actortemplates.api_server_installed", return_value=True))

    def config(self, **kw):
        return {
            "externalVolumeClassName": "evc", "externalVolumeClass": self.evc_manifest,
            "csiDriver": self.driver_manifest, **kw,
        }

    def cmds(self, fn, config, deployment=None, deployments=(), existing=(), csi_driver=True, ate_errors=None):
        """Run fn with every command faked, and return the kubectl and ko
        commands. The CSI Deployment is missing if None. deployments are what
        listing every Deployment returns. The Kubernetes CSIDriver is missing
        unless csi_driver. existing names the ate resources, as (resource,
        name), that get finds. ate_errors maps the start of a kubectl-ate
        command to its stderr, which fails it. The kubectl-ate commands go
        in self.ate_cmds and their input in self.ate_inputs."""
        self.run_cmds = []
        self.ate_cmds = []
        self.ate_inputs = []
        ate_errors = ate_errors or {}

        def fake_run(cmd, **kwargs):
            self.run_cmds.append(cmd)
            out = ""
            if cmd[:3] == ["kubectl", "get", "deployment"]:
                out = json.dumps(deployment) if deployment is not None else ""
            elif cmd[:3] == ["kubectl", "get", "csidriver"]:
                out = f"csidriver.storage.k8s.io/{cmd[3]}" if csi_driver else ""
            elif cmd[:3] == ["kubectl", "get", "configmap"]:
                out = "http://collector:4317"
            elif cmd[:3] == ["kubectl", "get", "deployments"]:
                out = json.dumps({"items": list(deployments)})
            elif cmd[0] == "hack/run-tool.sh":
                # Like ko resolve, end the document with ---.
                out = kwargs["input"].replace("ko://go.ate.dev/", "registry/") + "---\n"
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
            mock.patch("workloads.storage.run_no_check", side_effect=fake_run),
            mock.patch("workloads.storage._ate", side_effect=fake_ate),
        ):
            fn(config)
        return self.run_cmds

    def patch(self, cmds):
        """The JSON patch of the one kubectl patch in cmds, after checking
        that it starts with a test of the Deployment's resourceVersion."""
        (patch,) = [c for c in cmds if c[:2] == ["kubectl", "patch"]]
        test, *ops = json.loads(patch[-1])
        self.assertEqual(test, {"op": "test", "path": "/metadata/resourceVersion", "value": "7"})
        return ops

    def test_invalid(self):
        for config, want in (
            (self.config(externalVolumeClassName=""), "externalVolumeClassName"),
            (self.config(externalVolumeClassName="Filestore_NFS"), "externalVolumeClassName"),
            (self.config(externalVolumeClassName="a" * 64), "externalVolumeClassName"),
            (self.config(externalVolumeClassName="a.b"), "externalVolumeClassName"),
            (self.config(templates=["glutton-storage"]), "unknown config"),
            (self.config(externalVolumeClass="missing.yaml"), "externalVolumeClass missing.yaml not found"),
            (self.config(csiDriver="missing.yaml"), "csiDriver missing.yaml not found"),
            (self.config(csiController="no-namespace"), "csiController"),
            (self.config(actorCPU="1 core"), "actorCPU"),
            (self.config(actorMemory="1GB"), "actorMemory"),
            (self.config(storageClassName="sc"), "unknown config"),
            (self.config(csiDriverConfig=self.driver_manifest), "unknown config"),
        ):
            with self.subTest(want=want), self.assertRaisesRegex(ValueError, f"storage: .*{want}"):
                storage.validate(config)

    def test_validate_reads_no_environment(self):
        # check_workloads runs before the target cluster's env file is sourced.
        os.environ.pop("POOL")
        storage.validate(self.config())

    def test_quantities(self):
        for q, want in (("95m", 95), ("1", 1000), (1, 1000), ("1.5", 1500), ("0.25", 250)):
            with self.subTest(q=q):
                self.assertEqual(storage.cpu_millicores(q), want)
        for q, want in (("256Mi", 256 << 20), ("1Gi", 1 << 30), ("1024", 1024)):
            with self.subTest(q=q):
                self.assertEqual(storage.memory_bytes(q), want)

    def test_install(self):
        cmds = self.cmds(storage.install, self.config(actorCPU="95m"))
        self.assertEqual([c[:4] for c in cmds], [
            ["kubectl", "get", "csidriver", "filestore.csi.storage.gke.io"],
            ["kubectl", "get", "configmap", "ate-otel-config"],
            ["hack/run-tool.sh", "ko", "resolve", "-f"],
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
        (manifests,) = self.apply.call_args.args
        self.assertEqual(self.apply.call_args.kwargs, {"preview": True})
        self.assertEqual(len(manifests), 1)
        self.assertNotIn("${", manifests[0])
        template = yaml.safe_load(manifests[0])
        self.assertEqual(template["metadata"]["name"], "glutton-storage")
        self.assertEqual(template["volumes"][0]["external"]["template"]["externalVolumeClass"], {"name": "evc"})
        self.assertEqual(template["resources"]["limits"], {"cpuMillicores": "95", "memoryBytes": str(256 << 20)})
        self.assertEqual(template["containers"][0]["env"][0]["value"], "http://collector:4317")
        self.assertEqual(template["containers"][0]["image"], "registry/substrate/cmd/benchmarking/glutton")

    def test_install_without_manifests_uses_existing_class(self):
        config = {"externalVolumeClassName": "evc"}
        self.cmds(storage.install, config, existing=[("external-volume-class", "evc")])
        self.assertEqual(self.ate_cmds, [["get", "external-volume-class", "evc", "-o", "json"]])
        self.assertEqual(storage._created, [])
        self.apply.assert_called_once()

    def test_install_without_manifests_needs_the_class(self):
        with self.assertRaisesRegex(RuntimeError, "external-volume-class evc not found"):
            self.cmds(storage.install, {"externalVolumeClassName": "evc", "csiController": CSI}, PINNED)
        self.assertEqual(self.run_cmds, [])
        self.apply.assert_not_called()

    def test_install_refuses_existing_objects(self):
        # A CsiDriver or ExternalVolumeClass has no labels, so install can't
        # tell whether an existing one is its own.
        for existing in (("csi-driver", "filestore"), ("external-volume-class", "evc")):
            with self.subTest(existing=existing):
                with self.assertRaisesRegex(RuntimeError, f"{existing[0]} {existing[1]} exists"):
                    self.cmds(storage.install, self.config(csiController=CSI), PINNED, existing=[existing])
                self.assertFalse(any(c[1] == "create" for c in self.ate_cmds))
                self.assertEqual([c[:3] for c in self.run_cmds], [["kubectl", "get", "csidriver"]])
                self.assertEqual(storage._created, [])
                self.apply.assert_not_called()

    def test_install_get_error(self):
        with self.assertRaisesRegex(RuntimeError, "getting csi-driver filestore: code = Unavailable"):
            self.cmds(storage.install, self.config(), ate_errors={("get", "csi-driver"): "code = Unavailable"})
        self.assertFalse(any(c[1] == "create" for c in self.ate_cmds))

    def test_install_needs_csi_driver(self):
        with self.assertRaisesRegex(RuntimeError, "CSI driver filestore.csi.storage.gke.io is not installed"):
            self.cmds(storage.install, self.config(csiController=CSI), PINNED, csi_driver=False)
        self.assertEqual([c[:3] for c in self.run_cmds], [["kubectl", "get", "csidriver"]])
        self.assertEqual(self.ate_cmds, [])
        self.apply.assert_not_called()

    def test_install_csi_driver_needs_driver_name(self):
        with self.assertRaisesRegex(ValueError, "must be a CsiDriver with a driverName"):
            self.cmds(storage.install, self.config(csiDriver=self.evc_manifest))
        self.assertEqual(self.run_cmds, [])

    def test_install_class_named_in_config(self):
        Path(self.evc_manifest).write_text(EVC_MANIFEST.replace("${EXTERNAL_VOLUME_CLASS}", "other"))
        with self.assertRaisesRegex(ValueError, "externalVolumeClass .* must be named evc"):
            self.cmds(storage.install, self.config())
        self.assertEqual(self.ate_cmds, [])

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

    def test_install_pins_csi_controller_before_creating(self):
        cmds = self.cmds(
            storage.install, self.config(csiController=CSI), deployment({"a": "b"}, [OTHER_TOLERATION])
        )
        self.assertEqual([c[:3] for c in cmds[:4]], [
            ["kubectl", "get", "csidriver"],
            ["kubectl", "get", "deployment"],
            ["kubectl", "patch", "deployment"],
            ["kubectl", "rollout", "status"],
        ])
        record = json.dumps({"nodeSelector": None, "addedToleration": True})
        self.assertEqual(
            self.patch(cmds),
            [
                {"op": "add", "path": "/spec/template/spec/nodeSelector",
                 "value": {"a": "b", storage.INFRA_KEY: storage.INFRA_VALUE}},
                {"op": "add", "path": "/spec/template/spec/tolerations",
                 "value": [OTHER_TOLERATION, storage.INFRA_TOLERATION]},
                {"op": "add", "path": "/metadata/annotations", "value": {"x": "y", storage.PIN_ANNOTATION: record}},
            ],
        )

    def test_install_records_replaced_selector(self):
        cmds = self.cmds(
            storage.install, self.config(csiController=CSI),
            deployment({storage.INFRA_KEY: "other"}, [storage.INFRA_TOLERATION]),
        )
        record = json.dumps({"nodeSelector": "other", "addedToleration": False})
        self.assertEqual(
            self.patch(cmds),
            [
                {"op": "add", "path": "/spec/template/spec/nodeSelector",
                 "value": {storage.INFRA_KEY: storage.INFRA_VALUE}},
                {"op": "add", "path": "/metadata/annotations", "value": {"x": "y", storage.PIN_ANNOTATION: record}},
            ],
        )

    def test_install_csi_controller_already_pinned(self):
        # By an operator, or by a run whose uninstall failed. Either way the
        # annotation, or its absence, stays, and the controller still restarts
        # to pick up fresh Substrate CAs.
        for d in (PINNED, WE_PINNED):
            with self.subTest(d=d):
                cmds = self.cmds(storage.install, self.config(csiController=CSI), d)
                self.assertFalse(any(c[:2] == ["kubectl", "patch"] for c in cmds))
                self.assertEqual(cmds[2][:3], ["kubectl", "rollout", "restart"])
                self.assertEqual(cmds[3][:3], ["kubectl", "rollout", "status"])

    def test_uninstall(self):
        storage._created.extend(CREATED)
        cmds = self.cmds(storage.uninstall, self.config(csiController=CSI), WE_PINNED)
        self.delete.assert_called_once_with(["glutton-storage"])
        # The class goes before the driver it uses.
        self.assertEqual(self.ate_cmds, [
            ["delete", "external-volume-class", "evc", "--uid", "uid-evc"],
            ["delete", "csi-driver", "filestore", "--uid", "uid-filestore"],
        ])
        self.assertEqual(storage._created, [])
        self.assertEqual([c[:4] for c in cmds], [
            ["kubectl", "get", "deployment", "gcp-filestore-csi-controller"],
            ["kubectl", "patch", "deployment", "gcp-filestore-csi-controller"],
            ["kubectl", "rollout", "status", "deployment/gcp-filestore-csi-controller"],
        ])
        self.assertEqual(
            self.patch(cmds),
            [
                {"op": "remove", "path": "/metadata/annotations/benchmarking.ate.dev~1csi-pin"},
                {"op": "remove", "path": "/spec/template/spec/nodeSelector/ate.dev~1workloadType"},
                {"op": "remove", "path": "/spec/template/spec/tolerations/1"},
            ],
        )

    def test_uninstall_deletes_only_what_install_created(self):
        # As after an install that refused an existing CsiDriver, or with no
        # manifests. It needs no environment either.
        os.environ.pop("POOL")
        self.assertEqual(self.cmds(storage.uninstall, self.config()), [])
        self.delete.assert_called_once_with(["glutton-storage"])
        self.assertEqual(self.ate_cmds, [])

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

    def test_uninstall_unpins_but_keeps_created_when_substrate_fails(self):
        # Volumes of actors that weren't deleted may still need the driver.
        storage._created.extend(CREATED)
        self.delete.side_effect = RuntimeError("code = Unavailable")
        with self.assertRaisesRegex(RuntimeError, "Unavailable"):
            self.cmds(storage.uninstall, self.config(csiController=CSI), WE_PINNED)
        self.assertEqual(self.ate_cmds, [])
        self.assertEqual(storage._created, CREATED)
        self.assertEqual([c[:3] for c in self.run_cmds], [
            ["kubectl", "get", "deployment"],
            ["kubectl", "patch", "deployment"],
            ["kubectl", "rollout", "status"],
        ])

    def test_uninstall_restores_replaced_selector(self):
        pinned = deployment(
            {storage.INFRA_KEY: storage.INFRA_VALUE}, [storage.INFRA_TOLERATION],
            {"nodeSelector": "other", "addedToleration": False},
        )
        cmds = self.cmds(storage.uninstall, self.config(csiController=CSI), pinned)
        self.assertEqual(
            self.patch(cmds),
            [
                {"op": "remove", "path": "/metadata/annotations/benchmarking.ate.dev~1csi-pin"},
                {"op": "add", "path": "/spec/template/spec/nodeSelector", "value": {storage.INFRA_KEY: "other"}},
            ],
        )

    def test_uninstall_leaves_unrecorded_pin(self):
        cmds = self.cmds(storage.uninstall, self.config(csiController=CSI), PINNED)
        self.assertEqual([c[:3] for c in cmds], [["kubectl", "get", "deployment"]])

    def test_uninstall_without_csi_deployment(self):
        cmds = self.cmds(storage.uninstall, self.config(csiController=CSI))
        self.assertEqual([c[:3] for c in cmds], [["kubectl", "get", "deployment"]])

    def sweep(self, *listed, **kw):
        """Run sweep with listed as every Deployment, (namespace, name,
        object) tuples, and return the commands. Getting one Deployment
        returns the last listed. kw goes to cmds."""
        items = [{**d, "metadata": {**d["metadata"], "namespace": ns, "name": name}} for ns, name, d in listed]
        return self.cmds(lambda _: storage.sweep(), None, items[-1] if items else None, deployments=items, **kw)

    def test_sweep(self):
        storage._created.extend(CREATED)
        cmds = self.sweep(("default", "web", deployment({}, [])), ("kube-system", "csi", WE_PINNED))
        self.delete.assert_called_once_with(["glutton-storage"])
        self.assertEqual([c[1:3] for c in self.ate_cmds], [["external-volume-class", "evc"], ["csi-driver", "filestore"]])
        self.assertEqual([c[:4] for c in cmds], [
            ["kubectl", "get", "deployments", "--all-namespaces"],
            ["kubectl", "get", "deployment", "csi"],
            ["kubectl", "patch", "deployment", "csi"],
            ["kubectl", "rollout", "status", "deployment/csi"],
        ])
        self.assertIn("--namespace=kube-system", cmds[1])

    def test_sweep_clean_cluster(self):
        # actortemplates.delete is always called so orphan actors are removed
        # even if the template is already gone (and it is a no-op without
        # ate-api-server). An operator's pin has no PIN_ANNOTATION, so it stays.
        cmds = self.sweep(("kube-system", "csi", PINNED))
        self.delete.assert_called_once_with(["glutton-storage"])
        self.assertEqual(self.ate_cmds, [])
        self.assertEqual([c[:3] for c in cmds], [["kubectl", "get", "deployments"]])

    def test_sweep_after_substrate_is_deleted(self):
        # As in the sweep before the next test, after an uninstall and its
        # retry failed. The objects went with Substrate's database.
        storage._created.extend(CREATED)
        self.api_server.return_value = False
        self.sweep()
        self.assertEqual(self.ate_cmds, [])
        self.assertEqual(storage._created, [])

    def test_sweep_unpins_but_keeps_created_when_substrate_fails(self):
        storage._created.extend(CREATED)
        self.delete.side_effect = RuntimeError("code = Unavailable")
        with self.assertRaisesRegex(RuntimeError, "Unavailable"):
            self.sweep(("kube-system", "csi", WE_PINNED))
        self.assertEqual(self.ate_cmds, [])
        self.assertEqual(storage._created, CREATED)
        self.assertEqual([c[:3] for c in self.run_cmds], [
            ["kubectl", "get", "deployments"],
            ["kubectl", "get", "deployment"],
            ["kubectl", "patch", "deployment"],
            ["kubectl", "rollout", "status"],
        ])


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
