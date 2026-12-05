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

"""The storage workload: a StorageClass, the CSIDriverConfig of its driver,
and the glutton-storage ActorTemplate that uses them.

Config:

  storageClassName  required. The StorageClass the template mounts from.
  storageClass      optional. A StorageClass manifest, relative to the repo
                    root. install applies it with ${STORAGE_CLASS_NAME} set
                    to storageClassName and every other ${VAR} read from the
                    environment, which holds the target cluster's
                    .ate-dev-env.sh. Without storageClass the StorageClass
                    must exist.
  csiDriverConfig   optional. A CSIDriverConfig manifest, rendered as
                    storageClass is. install applies it after substrate is
                    deployed, because ate-setup delete ate-system deletes
                    every CSIDriverConfig with the CRDs. install fails if
                    the cluster has no CSIDriver of that name.
  csiController     optional. <namespace>/<deployment> of a CSI controller
                    that install pins to the ate-system-infra nodes. The
                    driver must run its controller in the cluster as a
                    Deployment.
  actorCPU          actor CPU limit, like 250m or 1.5 (default 1).
  actorMemory       actor memory limit, like 256Mi (default 256Mi).

install labels the StorageClass and CSIDriverConfig it applies with
WORKLOAD_LABELS, and fails if one of that name exists without them. uninstall
and sweep delete only objects with the labels.

The pin records in the Deployment's PIN_ANNOTATION the nodeSelector value it
replaced (null if absent) and whether it added the toleration. uninstall and
sweep revert exactly that. A controller already pinned without the record is
left alone.

install fills the template's placeholders as benchmarking/workloads/deploy.sh
does, with workload_env.cluster_values(). It doesn't set up workers.
"""

import json
import re
import subprocess
from os import environ
from pathlib import Path
from string import Template
from typing import Any

import yaml

import actortemplates
import workload_env
from util import run

TEMPLATE = "glutton-storage"
MANIFEST = Path(f"benchmarking/workloads/manifests/{TEMPLATE}-template.yaml.tmpl")
# As in benchmarking/workloads/deploy.sh.
DEFAULT_ACTOR_CPU = "1"
DEFAULT_ACTOR_MEMORY = "256Mi"
ROLLOUT_TIMEOUT_SECS = 300
CONFIG_KEYS = {"storageClassName", "storageClass", "csiDriverConfig", "csiController", "actorCPU", "actorMemory"}
CSI_DRIVER_CONFIGS = "csidriverconfigs.ate.dev"
# kubectl's error when the ate.dev CRDs aren't installed.
NO_CRD = "the server doesn't have a resource type"
# The label and taint that ate-setup --cordon-system-infra-components puts
# on the nodes for the substrate control plane.
INFRA_KEY = "ate.dev/workloadType"
INFRA_VALUE = "ate-system-infra"
INFRA_TOLERATION = {"key": INFRA_KEY, "operator": "Equal", "value": INFRA_VALUE, "effect": "NoSchedule"}
# Marks a StorageClass or CSIDriverConfig that install applied.
WORKLOAD_LABELS = {"benchmarking.ate.dev/workload": "storage"}
PIN_ANNOTATION = "benchmarking.ate.dev/csi-pin"
# As Kubernetes validates object names (RFC 1123 subdomain).
DNS_SUBDOMAIN = re.compile(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*")


def validate(config: dict[str, Any]) -> None:
    """Raise ValueError on a bad config. Reads only the checkout, not the
    environment, so it can run before the target cluster's env file is
    sourced."""
    unknown = set(config) - CONFIG_KEYS
    if unknown:
        raise ValueError(f"storage: unknown config {sorted(unknown)}")
    name = config.get("storageClassName")
    if not isinstance(name, str) or len(name) > 253 or not DNS_SUBDOMAIN.fullmatch(name):
        raise ValueError(f"storage: storageClassName must be a DNS subdomain name, got {name!r}")
    for key in ("storageClass", "csiDriverConfig"):
        if (path := config.get(key)) is not None and not Path(path).is_file():
            raise ValueError(f"storage: {key} {path} not found")
    if (csi := config.get("csiController")) is not None:
        _csi_controller(csi)
    cpu_millicores(config.get("actorCPU", DEFAULT_ACTOR_CPU))
    memory_bytes(config.get("actorMemory", DEFAULT_ACTOR_MEMORY))


def install(config: dict[str, Any]) -> None:
    """Install the CSIDriverConfig, StorageClass and template and wait until
    they are ready."""
    validate(config)
    env = {**environ, "STORAGE_CLASS_NAME": config["storageClassName"]}
    manifests = []
    for key, kind, resource in (
        ("csiDriverConfig", "CSIDriverConfig", CSI_DRIVER_CONFIGS),
        ("storageClass", "StorageClass", "storageclass"),
    ):
        if path := config.get(key):
            manifest = yaml.safe_load(_substitute(path, env))
            if manifest.get("kind") != kind:
                raise ValueError(f"storage: {key} {path} must be a {kind}")
            name = manifest["metadata"]["name"]
            # ateapi and atelet look the CSIDriverConfig up by driver name.
            if kind == "CSIDriverConfig" and name != manifest.get("spec", {}).get("driverName"):
                raise ValueError(f"storage: {key} {path} must be named after its spec.driverName")
            # Otherwise the first resume fails with no available volumes.
            if kind == "CSIDriverConfig" and _get("csidriver", name) is None:
                raise RuntimeError(f"storage: CSI driver {name} is not installed in the cluster")
            if (existing := _get(resource, name)) and not _labeled(existing):
                raise RuntimeError(f"storage: {kind} {name} exists without {WORKLOAD_LABELS}")
            manifests.append(manifest)
    if csi := config.get("csiController"):
        _pin_csi_controller(*_csi_controller(csi))
    # kubectl apply fails if the StorageClass exists with other parameters,
    # because they are immutable.
    for manifest in manifests:
        manifest["metadata"].setdefault("labels", {}).update(WORKLOAD_LABELS)
        run(["kubectl", "apply", "-f", "-"], input=yaml.safe_dump(manifest), text=True)
    values = {
        **workload_env.cluster_values(),
        "STORAGE_CLASS_NAME": config["storageClassName"],
        "ACTOR_CPU_MILLICORES": str(cpu_millicores(config.get("actorCPU", DEFAULT_ACTOR_CPU))),
        "ACTOR_MEMORY_BYTES": str(memory_bytes(config.get("actorMemory", DEFAULT_ACTOR_MEMORY))),
    }
    # The template's external volume is a preview feature.
    actortemplates.apply([_substitute(MANIFEST, values)], preview=True)


def uninstall(config: dict[str, Any]) -> None:
    """Remove what install added, and the actors made from the template.
    Safe to run when nothing is installed. The StorageClass and
    CSIDriverConfig are deleted only if install applied them, and not if
    deleting the template fails, because volumes may still need them. The
    CSIDriverConfig is deleted by label, so uninstall needs no environment
    to render its name. The CSI controller is unpinned either way."""
    try:
        actortemplates.delete([TEMPLATE])
        name = config["storageClassName"]
        if config.get("storageClass") and (existing := _get("storageclass", name)) and _labeled(existing):
            run(["kubectl", "delete", "storageclass", name, "--ignore-not-found"])
        if config.get("csiDriverConfig"):
            _delete_labeled_csi_driver_configs()
    finally:
        if csi := config.get("csiController"):
            _unpin_csi_controller(*_csi_controller(csi))


def sweep() -> None:
    """Remove what any install could have left: TEMPLATE and its actors,
    every StorageClass and CSIDriverConfig with WORKLOAD_LABELS, and every
    recorded CSI controller pin. Safe when nothing is installed. As in
    uninstall, a failed template delete keeps the StorageClasses and
    CSIDriverConfigs but not the pins."""
    try:
        if TEMPLATE in actortemplates.names():
            actortemplates.delete([TEMPLATE])
        run(["kubectl", "delete", "storageclass", "-l", _selector(), "--ignore-not-found"])
        _delete_labeled_csi_driver_configs()
    finally:
        # kubectl can't select by annotation.
        out = run(["kubectl", "get", "deployments", "--all-namespaces", "-o", "json"], capture_output=True, text=True)
        for d in json.loads(out.stdout)["items"]:
            if PIN_ANNOTATION in (d["metadata"].get("annotations") or {}):
                _unpin_csi_controller(d["metadata"]["namespace"], d["metadata"]["name"])


def cpu_millicores(q: Any) -> int:
    """A cpu quantity like 250m or 1.5 in millicores, as deploy.sh converts it."""
    # str() because a whole number of cores (actorCPU: 1) parses as an int.
    s = str(q) if not isinstance(q, bool) else ""
    if m := re.fullmatch(r"([0-9]+)m", s):
        return int(m.group(1))
    if m := re.fullmatch(r"([0-9]+)(?:\.([0-9]{1,3}))?", s):
        return int(m.group(1)) * 1000 + int((m.group(2) or "").ljust(3, "0"))
    raise ValueError(f"storage: actorCPU must be a cpu quantity like 250m or 1.5, got {q!r}")


def memory_bytes(q: Any) -> int:
    """A memory quantity like 256Mi in bytes, as deploy.sh converts it."""
    m = re.fullmatch(r"([0-9]+)(Ki|Mi|Gi|Ti)?", q) if isinstance(q, str) else None
    if not m:
        raise ValueError(f"storage: actorMemory must be a memory quantity like 256Mi or 1Gi, got {q!r}")
    shift = {None: 0, "Ki": 10, "Mi": 20, "Gi": 30, "Ti": 40}[m.group(2)]
    return int(m.group(1)) << shift


def _substitute(path: str | Path, values: dict[str, str]) -> str:
    """The file at path with its ${VAR} placeholders filled from values.
    Raises ValueError if a placeholder has no value."""
    try:
        return Template(Path(path).read_text()).substitute(values)
    except KeyError as e:
        raise ValueError(f"storage: {path} needs {e.args[0]} set") from e
    except ValueError as e:
        # Template raises ValueError for a $ not followed by a name or $.
        raise ValueError(f"storage: {path}: {e}; write a literal $ as $$") from e


def _get(resource: str, name: str) -> dict | None:
    """The cluster-scoped object, or None if it doesn't exist."""
    out = run(
        ["kubectl", "get", resource, name, "-o", "json", "--ignore-not-found"], capture_output=True, text=True
    ).stdout
    return json.loads(out) if out.strip() else None


def _selector() -> str:
    return ",".join(f"{k}={v}" for k, v in WORKLOAD_LABELS.items())


def _delete_labeled_csi_driver_configs() -> None:
    """Delete every CSIDriverConfig with WORKLOAD_LABELS. Does nothing if
    the CRD is missing, as it is when substrate isn't installed."""
    try:
        run(
            ["kubectl", "delete", CSI_DRIVER_CONFIGS, "-l", _selector(), "--ignore-not-found"],
            capture_output=True,
            text=True,
        )
    except subprocess.CalledProcessError as e:
        if NO_CRD not in (e.stderr or ""):
            raise RuntimeError(f"storage: deleting CSIDriverConfigs: {e.stderr}") from e


def _labeled(obj: dict) -> bool:
    labels = obj["metadata"].get("labels") or {}
    return all(labels.get(k) == v for k, v in WORKLOAD_LABELS.items())


def _csi_controller(value: Any) -> tuple[str, str]:
    namespace, _, name = value.partition("/") if isinstance(value, str) else ("", "", "")
    if not namespace or not name or "/" in name:
        raise ValueError(f"storage: csiController must be <namespace>/<deployment>, got {value!r}")
    return namespace, name


def _pin_csi_controller(namespace: str, name: str) -> None:
    """Schedule the controller only on the ate-system-infra nodes. An
    existing PIN_ANNOTATION is kept, so a rerun after a failed uninstall
    still reverts to the original. The toleration is appended to the
    existing ones, so it needs a JSON patch."""
    deployment = _deployment(namespace, name)
    if deployment is None:
        raise RuntimeError(f"storage: Deployment {namespace}/{name} not found")
    annotations = deployment["metadata"].get("annotations") or {}
    spec = deployment["spec"]["template"]["spec"]
    node_selector = spec.get("nodeSelector") or {}
    tolerations = spec.get("tolerations") or []
    pinned = node_selector.get(INFRA_KEY) == INFRA_VALUE and INFRA_TOLERATION in tolerations
    if not pinned:
        patch = [
            _unchanged(deployment),
            {
                "op": "add",
                "path": "/spec/template/spec/nodeSelector",
                "value": {**node_selector, INFRA_KEY: INFRA_VALUE},
            },
        ]
        if INFRA_TOLERATION not in tolerations:
            patch.append(
                {"op": "add", "path": "/spec/template/spec/tolerations", "value": [*tolerations, INFRA_TOLERATION]}
            )
        if PIN_ANNOTATION not in annotations:
            record = json.dumps(
                {"nodeSelector": node_selector.get(INFRA_KEY), "addedToleration": INFRA_TOLERATION not in tolerations}
            )
            patch.append(
                {"op": "add", "path": "/metadata/annotations", "value": {**annotations, PIN_ANNOTATION: record}}
            )
        run(
            [
                "kubectl", "patch", "deployment", name, f"--namespace={namespace}",
                "--type=json", "-p", json.dumps(patch),
            ]
        )
    _wait_rollout(namespace, name)


def _unpin_csi_controller(namespace: str, name: str) -> None:
    """Revert what PIN_ANNOTATION records and remove it. Does nothing if the
    Deployment or the annotation is missing."""
    deployment = _deployment(namespace, name)
    if deployment is None:
        return
    record = (deployment["metadata"].get("annotations") or {}).get(PIN_ANNOTATION)
    if record is None:
        return
    record = json.loads(record)
    spec = deployment["spec"]["template"]["spec"]
    node_selector = spec.get("nodeSelector") or {}
    tolerations = spec.get("tolerations") or []
    patch = [
        _unchanged(deployment),
        {"op": "remove", "path": f"/metadata/annotations/{_pointer(PIN_ANNOTATION)}"},
    ]
    selector_path = f"/spec/template/spec/nodeSelector/{_pointer(INFRA_KEY)}"
    if record["nodeSelector"] is not None:
        patch.append({"op": "add", "path": "/spec/template/spec/nodeSelector",
                      "value": {**node_selector, INFRA_KEY: record["nodeSelector"]}})
    elif INFRA_KEY in node_selector:
        patch.append({"op": "remove", "path": selector_path})
    if record["addedToleration"] and INFRA_TOLERATION in tolerations:
        patch.append({"op": "remove", "path": f"/spec/template/spec/tolerations/{tolerations.index(INFRA_TOLERATION)}"})
    run(["kubectl", "patch", "deployment", name, f"--namespace={namespace}", "--type=json", "-p", json.dumps(patch)])
    _wait_rollout(namespace, name)


def _deployment(namespace: str, name: str) -> dict | None:
    out = run(
        ["kubectl", "get", "deployment", name, f"--namespace={namespace}", "-o", "json", "--ignore-not-found"],
        capture_output=True,
        text=True,
    ).stdout
    return json.loads(out) if out.strip() else None


def _unchanged(deployment: dict) -> dict:
    """A JSON patch op that fails if the Deployment changed since it was read,
    because the patch replaces whole fields and uses list indexes."""
    return {"op": "test", "path": "/metadata/resourceVersion", "value": deployment["metadata"]["resourceVersion"]}


def _pointer(key: str) -> str:
    """key escaped for a JSON patch path."""
    return key.replace("~", "~0").replace("/", "~1")


def _wait_rollout(namespace: str, name: str) -> None:
    run(
        [
            "kubectl", "rollout", "status", f"deployment/{name}", f"--namespace={namespace}",
            f"--timeout={ROLLOUT_TIMEOUT_SECS}s",
        ]
    )
