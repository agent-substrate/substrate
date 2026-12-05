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


SC_MANIFEST = """kind: StorageClass
metadata:
  name: ${STORAGE_CLASS_NAME}
parameters:
  volume-pool: projects/${PROJECT_ID}/locations/${REGION}/volumePools/${POOL}
"""
CDC_MANIFEST = """apiVersion: ate.dev/v1
kind: CSIDriverConfig
metadata:
  name: filestore.csi.storage.gke.io
spec:
  driverName: filestore.csi.storage.gke.io
  controllerEndpoint: tcp://csi.${POOL}.svc:10000
"""
CDC_LABELED = {"metadata": {"name": "filestore.csi.storage.gke.io", "labels": dict(storage.WORKLOAD_LABELS)}}
CDC_UNLABELED = {"metadata": {"name": "filestore.csi.storage.gke.io"}}
NO_CRD = 'error: the server doesn\'t have a resource type "csidriverconfigs"'
SC_ENV = {"PROJECT_ID": "p", "REGION": "r", "POOL": "pool"}
CSI = "gcp-filestore-csi-driver/gcp-filestore-csi-controller"
OTHER_TOLERATION = {"key": "other", "operator": "Exists"}
LABELED = {"metadata": {"name": "sc", "labels": dict(storage.WORKLOAD_LABELS)}}
UNLABELED = {"metadata": {"name": "sc", "labels": {"team": "x"}}}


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


class StorageTest(unittest.TestCase):
    def setUp(self):
        # Templates are read relative to the repo root.
        cwd = os.getcwd()
        os.chdir(REPO_ROOT)
        self.addCleanup(os.chdir, cwd)
        self.sc_manifest = os.path.join(self.enterContext(tempfile.TemporaryDirectory()), "sc.yaml")
        Path(self.sc_manifest).write_text(SC_MANIFEST)
        self.cdc_manifest = os.path.join(os.path.dirname(self.sc_manifest), "cdc.yaml")
        Path(self.cdc_manifest).write_text(CDC_MANIFEST)
        self.enterContext(mock.patch.dict(os.environ, SC_ENV))
        self.apply = self.enterContext(mock.patch("actortemplates.apply"))
        self.delete = self.enterContext(mock.patch("actortemplates.delete"))
        self.names = self.enterContext(mock.patch("actortemplates.names", return_value=[]))
        self.enterContext(
            mock.patch("workload_env.cluster_values", return_value={"OTLP_ENDPOINT": "http://collector:4317"})
        )

    def config(self, **kw):
        return {"storageClass": self.sc_manifest, "storageClassName": "sc", **kw}

    def cmds(
        self, fn, config, deployment=None, storage_class=None, deployments=(), cdc=None, cdc_delete_err=None,
        csi_driver=True,
    ):
        """Run fn with every command faked, and return the commands. The CSI
        Deployment, the StorageClass and the CSIDriverConfig (cdc) are
        missing if None. The CSIDriver is missing unless csi_driver.
        deployments are what listing every Deployment returns. Deleting
        CSIDriverConfigs fails with cdc_delete_err."""
        self.inputs = []
        self.run_cmds = []

        def fake_run(cmd, **kwargs):
            self.inputs.append(kwargs.get("input"))
            self.run_cmds.append(cmd)
            out = ""
            if cmd[:3] == ["kubectl", "get", "deployment"]:
                out = json.dumps(deployment) if deployment is not None else ""
            elif cmd[:3] == ["kubectl", "get", "storageclass"]:
                out = json.dumps(storage_class) if storage_class is not None else ""
            elif cmd[:3] == ["kubectl", "get", "csidriver"]:
                out = json.dumps({"metadata": {"name": cmd[3]}}) if csi_driver else ""
            elif cmd[:3] == ["kubectl", "get", storage.CSI_DRIVER_CONFIGS]:
                out = json.dumps(cdc) if cdc is not None else ""
            elif cmd[:3] == ["kubectl", "delete", storage.CSI_DRIVER_CONFIGS] and cdc_delete_err:
                raise subprocess.CalledProcessError(1, cmd, stderr=cdc_delete_err)
            elif cmd[:3] == ["kubectl", "get", "deployments"]:
                out = json.dumps({"items": list(deployments)})
            return subprocess.CompletedProcess(cmd, 0, stdout=out)

        with mock.patch("workloads.storage.run", side_effect=fake_run) as run:
            fn(config)
        return [c.args[0] for c in run.call_args_list]

    def patch(self, cmds):
        """The JSON patch of the one kubectl patch in cmds, after checking
        that it starts with a test of the Deployment's resourceVersion."""
        (patch,) = [c for c in cmds if c[:2] == ["kubectl", "patch"]]
        test, *ops = json.loads(patch[-1])
        self.assertEqual(test, {"op": "test", "path": "/metadata/resourceVersion", "value": "7"})
        return ops

    def test_invalid(self):
        for config, want in (
            (self.config(storageClassName=""), "storageClassName"),
            (self.config(storageClassName="Filestore_NFS"), "storageClassName"),
            (self.config(storageClassName="a" * 254), "storageClassName"),
            (self.config(templates=["glutton-storage"]), "unknown config"),
            (self.config(storageClass="missing.yaml"), "missing.yaml not found"),
            (self.config(csiDriverConfig="missing.yaml"), "csiDriverConfig missing.yaml not found"),
            (self.config(csiController="no-namespace"), "csiController"),
            (self.config(actorCPU="1 core"), "actorCPU"),
            (self.config(actorMemory="1GB"), "actorMemory"),
            (self.config(timeoutSecs=900), "unknown config"),
            (self.config(storageClassname="sc"), "unknown config"),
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
        self.assertEqual([c[:3] for c in cmds], [
            ["kubectl", "get", "storageclass"],
            ["kubectl", "apply", "-f"],
        ])
        self.assertEqual(yaml.safe_load(self.inputs[1]), {
            "kind": "StorageClass",
            "metadata": {"name": "sc", "labels": {"benchmarking.ate.dev/workload": "storage"}},
            "parameters": {"volume-pool": "projects/p/locations/r/volumePools/pool"},
        })
        (manifests,) = self.apply.call_args.args
        self.assertEqual(self.apply.call_args.kwargs, {"preview": True})
        self.assertEqual(len(manifests), 1)
        self.assertNotIn("${", manifests[0])
        template = yaml.safe_load(manifests[0])
        self.assertEqual(template["metadata"]["name"], "glutton-storage")
        self.assertEqual(template["volumes"][0]["external"]["template"]["storageClassName"], "sc")
        self.assertEqual(template["resources"]["limits"], {"cpuMillicores": "95", "memoryBytes": str(256 << 20)})
        self.assertEqual(template["containers"][0]["env"][0]["value"], "http://collector:4317")

    def test_install_keeps_storage_class_labels(self):
        Path(self.sc_manifest).write_text(SC_MANIFEST.replace("metadata:\n", "metadata:\n  labels:\n    team: x\n"))
        self.cmds(storage.install, self.config())
        self.assertEqual(
            yaml.safe_load(self.inputs[1])["metadata"]["labels"],
            {"team": "x", "benchmarking.ate.dev/workload": "storage"},
        )

    def test_install_reapplies_its_own_class(self):
        cmds = self.cmds(storage.install, self.config(), storage_class=LABELED)
        self.assertEqual(cmds[1][:2], ["kubectl", "apply"])

    def test_install_refuses_unlabeled_class(self):
        with self.assertRaisesRegex(RuntimeError, "StorageClass sc exists without"):
            self.cmds(storage.install, self.config(csiController=CSI), PINNED, UNLABELED)
        self.assertEqual(len(self.inputs), 1)
        self.apply.assert_not_called()

    def test_install_csi_driver_config(self):
        cmds = self.cmds(storage.install, self.config(csiDriverConfig=self.cdc_manifest), cdc=CDC_LABELED)
        self.assertEqual([c[:3] for c in cmds], [
            ["kubectl", "get", "csidriver"],
            ["kubectl", "get", storage.CSI_DRIVER_CONFIGS],
            ["kubectl", "get", "storageclass"],
            ["kubectl", "apply", "-f"],
            ["kubectl", "apply", "-f"],
        ])
        self.assertEqual(cmds[0][3], "filestore.csi.storage.gke.io")
        self.assertEqual(cmds[1][3], "filestore.csi.storage.gke.io")
        cdc = yaml.safe_load(self.inputs[3])
        self.assertEqual(cdc["kind"], "CSIDriverConfig")
        self.assertEqual(cdc["metadata"]["labels"], storage.WORKLOAD_LABELS)
        self.assertEqual(cdc["spec"]["controllerEndpoint"], "tcp://csi.pool.svc:10000")
        self.assertEqual(yaml.safe_load(self.inputs[4])["kind"], "StorageClass")
        self.apply.assert_called_once()

    def test_install_needs_csi_driver(self):
        with self.assertRaisesRegex(RuntimeError, "CSI driver filestore.csi.storage.gke.io is not installed"):
            self.cmds(
                storage.install, self.config(csiDriverConfig=self.cdc_manifest, csiController=CSI), PINNED,
                csi_driver=False,
            )
        self.assertEqual([c[:3] for c in self.run_cmds], [["kubectl", "get", "csidriver"]])
        self.apply.assert_not_called()

    def test_install_refuses_unlabeled_csi_driver_config(self):
        with self.assertRaisesRegex(RuntimeError, "CSIDriverConfig filestore.csi.storage.gke.io exists without"):
            self.cmds(storage.install, self.config(csiDriverConfig=self.cdc_manifest), cdc=CDC_UNLABELED)
        self.assertEqual([c[:3] for c in self.run_cmds], [
            ["kubectl", "get", "csidriver"],
            ["kubectl", "get", storage.CSI_DRIVER_CONFIGS],
        ])
        self.apply.assert_not_called()

    def test_install_csi_driver_config_named_after_driver(self):
        Path(self.cdc_manifest).write_text(CDC_MANIFEST.replace("driverName: ", "driverName: other."))
        with self.assertRaisesRegex(ValueError, "must be named after its spec.driverName"):
            self.cmds(storage.install, self.config(csiDriverConfig=self.cdc_manifest))
        self.assertEqual(self.run_cmds, [])

    def test_install_csi_driver_config_wrong_kind(self):
        with self.assertRaisesRegex(ValueError, "must be a CSIDriverConfig"):
            self.cmds(storage.install, self.config(csiDriverConfig=self.sc_manifest))

    def test_install_invalid_placeholder(self):
        Path(self.sc_manifest).write_text(SC_MANIFEST + "  cost: $5\n")
        with self.assertRaisesRegex(ValueError, "storage: .*sc.yaml: Invalid placeholder.*literal \\$ as \\$\\$"):
            self.cmds(storage.install, self.config())

    def test_install_storage_class_needs_its_environment(self):
        os.environ.pop("POOL")
        with self.assertRaisesRegex(ValueError, "needs POOL"):
            self.cmds(storage.install, self.config())
        self.apply.assert_not_called()

    def test_install_without_manifest_uses_existing_class(self):
        cmds = self.cmds(storage.install, {"storageClassName": "sc"}, storage_class=UNLABELED)
        self.assertFalse(any(c[:3] in (["kubectl", "apply", "-f"], ["kubectl", "get", "storageclass"]) for c in cmds))
        self.apply.assert_called_once()

    def test_install_pins_csi_controller_first(self):
        cmds = self.cmds(
            storage.install, self.config(csiController=CSI), deployment({"a": "b"}, [OTHER_TOLERATION])
        )
        self.assertEqual([c[:3] for c in cmds[:5]], [
            ["kubectl", "get", "storageclass"],
            ["kubectl", "get", "deployment"],
            ["kubectl", "patch", "deployment"],
            ["kubectl", "rollout", "status"],
            ["kubectl", "apply", "-f"],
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
        # annotation, or its absence, stays.
        for d in (PINNED, WE_PINNED):
            with self.subTest(d=d):
                cmds = self.cmds(storage.install, self.config(csiController=CSI), d)
                self.assertFalse(any(c[:2] == ["kubectl", "patch"] for c in cmds))
                self.assertEqual(cmds[2][:3], ["kubectl", "rollout", "status"])

    def test_uninstall(self):
        cmds = self.cmds(storage.uninstall, self.config(csiController=CSI), WE_PINNED, LABELED)
        self.delete.assert_called_once_with(["glutton-storage"])
        self.assertEqual([c[:4] for c in cmds], [
            ["kubectl", "get", "storageclass", "sc"],
            ["kubectl", "delete", "storageclass", "sc"],
            ["kubectl", "get", "deployment", "gcp-filestore-csi-controller"],
            ["kubectl", "patch", "deployment", "gcp-filestore-csi-controller"],
            ["kubectl", "rollout", "status", "deployment/gcp-filestore-csi-controller"],
        ])
        self.assertIn("--ignore-not-found", cmds[1])
        self.assertEqual(
            self.patch(cmds),
            [
                {"op": "remove", "path": "/metadata/annotations/benchmarking.ate.dev~1csi-pin"},
                {"op": "remove", "path": "/spec/template/spec/nodeSelector/ate.dev~1workloadType"},
                {"op": "remove", "path": "/spec/template/spec/tolerations/1"},
            ],
        )

    def test_uninstall_csi_driver_config(self):
        # By label, so it needs no environment to render the name.
        cmds = self.cmds(storage.uninstall, self.config(csiDriverConfig=self.cdc_manifest), storage_class=LABELED)
        self.assertEqual(cmds[-1], [
            "kubectl", "delete", storage.CSI_DRIVER_CONFIGS, "-l", "benchmarking.ate.dev/workload=storage",
            "--ignore-not-found",
        ])

    def test_uninstall_csi_driver_config_without_crd(self):
        for err, raises in ((NO_CRD, False), ("error: Unauthorized", True)):
            with self.subTest(err=err):
                config = self.config(csiDriverConfig=self.cdc_manifest)
                if raises:
                    with self.assertRaisesRegex(RuntimeError, "Unauthorized"):
                        self.cmds(storage.uninstall, config, cdc_delete_err=err)
                else:
                    self.cmds(storage.uninstall, config, cdc_delete_err=err)

    def test_uninstall_keeps_csi_driver_config_when_substrate_fails(self):
        self.delete.side_effect = RuntimeError("code = Unavailable")
        with self.assertRaisesRegex(RuntimeError, "Unavailable"):
            self.cmds(storage.uninstall, self.config(csiDriverConfig=self.cdc_manifest), storage_class=LABELED)
        self.assertEqual(self.run_cmds, [])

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
        self.assertEqual([c[:3] for c in cmds], [["kubectl", "get", "storageclass"], ["kubectl", "get", "deployment"]])

    def test_uninstall_leaves_unlabeled_class(self):
        cmds = self.cmds(storage.uninstall, self.config(), storage_class=UNLABELED)
        self.assertEqual([c[:3] for c in cmds], [["kubectl", "get", "storageclass"]])

    def test_uninstall_without_csi_deployment(self):
        cmds = self.cmds(storage.uninstall, self.config(csiController=CSI))
        self.assertEqual([c[:3] for c in cmds], [
            ["kubectl", "get", "storageclass"],
            ["kubectl", "get", "deployment"],
        ])

    def test_uninstall_unpins_but_keeps_class_when_substrate_fails(self):
        # Volumes of actors that weren't deleted may still need the class.
        self.delete.side_effect = RuntimeError("code = Unavailable")
        with self.assertRaisesRegex(RuntimeError, "Unavailable"):
            self.cmds(storage.uninstall, self.config(csiController=CSI), WE_PINNED, LABELED)
        cmds = [c[:3] for c in self.run_cmds]
        self.assertEqual(cmds, [
            ["kubectl", "get", "deployment"],
            ["kubectl", "patch", "deployment"],
            ["kubectl", "rollout", "status"],
        ])

    def test_uninstall_keeps_class_it_did_not_apply(self):
        # And it needs no environment, so it works when install failed early.
        os.environ.pop("POOL")
        self.assertEqual(self.cmds(storage.uninstall, {"storageClassName": "sc"}, storage_class=LABELED), [])
        self.delete.assert_called_once_with(["glutton-storage"])

    def sweep(self, *listed, **kw):
        """Run sweep with listed as every Deployment, (namespace, name,
        object) tuples, and return the commands. Getting one Deployment
        returns the last listed. kw goes to cmds."""
        items = [{**d, "metadata": {**d["metadata"], "namespace": ns, "name": name}} for ns, name, d in listed]
        return self.cmds(lambda _: storage.sweep(), None, items[-1] if items else None, deployments=items, **kw)

    def test_sweep(self):
        self.names.return_value = ["glutton", "glutton-storage"]
        cmds = self.sweep(("default", "web", deployment({}, [])), ("kube-system", "csi", WE_PINNED))
        self.delete.assert_called_once_with(["glutton-storage"])
        self.assertEqual([c[:4] for c in cmds], [
            ["kubectl", "delete", "storageclass", "-l"],
            ["kubectl", "delete", storage.CSI_DRIVER_CONFIGS, "-l"],
            ["kubectl", "get", "deployments", "--all-namespaces"],
            ["kubectl", "get", "deployment", "csi"],
            ["kubectl", "patch", "deployment", "csi"],
            ["kubectl", "rollout", "status", "deployment/csi"],
        ])
        self.assertEqual(cmds[0][4:], ["benchmarking.ate.dev/workload=storage", "--ignore-not-found"])
        self.assertEqual(cmds[1][4:], ["benchmarking.ate.dev/workload=storage", "--ignore-not-found"])
        self.assertIn("--namespace=kube-system", cmds[3])

    def test_sweep_clean_cluster(self):
        # names() is empty when ate-api-server isn't installed. An operator's
        # pin has no PIN_ANNOTATION, so it stays.
        # Without substrate the CSIDriverConfig CRD is missing too.
        cmds = self.sweep(("kube-system", "csi", PINNED), cdc_delete_err=NO_CRD)
        self.delete.assert_not_called()
        self.assertEqual([c[:3] for c in cmds], [
            ["kubectl", "delete", "storageclass"],
            ["kubectl", "delete", storage.CSI_DRIVER_CONFIGS],
            ["kubectl", "get", "deployments"],
        ])

    def test_sweep_raises_other_csi_driver_config_errors(self):
        with self.assertRaisesRegex(RuntimeError, "deleting CSIDriverConfigs: error: Unauthorized"):
            self.sweep(cdc_delete_err="error: Unauthorized")
        # The pins are still reverted.
        self.assertEqual(self.run_cmds[-1][:3], ["kubectl", "get", "deployments"])

    def test_sweep_unpins_but_keeps_classes_when_substrate_fails(self):
        self.names.return_value = ["glutton-storage"]
        self.delete.side_effect = RuntimeError("code = Unavailable")
        with self.assertRaisesRegex(RuntimeError, "Unavailable"):
            self.sweep(("kube-system", "csi", WE_PINNED))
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
