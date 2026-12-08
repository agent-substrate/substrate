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

"""The storage workload: an ExternalVolumeClass, the CsiDriver it uses, and
the glutton-storage ActorTemplate that mounts from them.

Config:

  externalVolumeClassName
                    required. The ExternalVolumeClass the template mounts
                    from.
  externalVolumeClass
                    optional. An ExternalVolumeClass manifest, relative to
                    the repo root. install creates it with
                    ${EXTERNAL_VOLUME_CLASS} set to externalVolumeClassName
                    and every other ${VAR} read from the environment, which
                    holds the target cluster's .ate-dev-env.sh. It must be
                    named externalVolumeClassName. Without it the
                    ExternalVolumeClass must exist.
  csiDriver         optional. A CsiDriver manifest, rendered as
                    externalVolumeClass is. install fails if the cluster has
                    no Kubernetes CSIDriver named after its driverName.
  csiController     optional. <namespace>/<deployment> of a CSI controller
                    that install pins to the ate-system-infra nodes. The
                    driver must run its controller in the cluster as a
                    Deployment.
  actorCPU          actor CPU limit, like 250m or 1.5 (default 1).
  actorMemory       actor memory limit, like 256Mi (default 256Mi).

The CsiDriver and ExternalVolumeClass live in Substrate's database, so they
are created after substrate is deployed. With the bundled Postgres,
ate-setup delete ate-system deletes them with everything else. They have no
labels to mark them as the workload's. install fails if one of that name
already exists, and records the UID of each one it creates. uninstall and
sweep delete only those, by UID, and only after the template's actors are
gone, because deleting their volumes needs the driver. What a crashed run created is left for
ate-setup delete ate-system.

The pin records in the Deployment's PIN_ANNOTATION the nodeSelector value it
replaced (null if absent) and whether it added the toleration. uninstall and
sweep revert exactly that. A controller already pinned without the record is
left alone.

install fills the template's placeholders as benchmarking/workloads/deploy.sh
does, and resolves its ko:// image with ko. It doesn't set up workers.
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
from util import run, run_no_check

TEMPLATE = "glutton-storage"
MANIFEST = Path(f"benchmarking/workloads/manifests/{TEMPLATE}-template.yaml.tmpl")
# As in benchmarking/workloads/deploy.sh.
DEFAULT_ACTOR_CPU = "1"
DEFAULT_ACTOR_MEMORY = "256Mi"
ROLLOUT_TIMEOUT_SECS = 300
CONFIG_KEYS = {
    "externalVolumeClassName", "externalVolumeClass", "csiDriver", "csiController", "actorCPU", "actorMemory",
}
# The label and taint that ate-setup --cordon-system-infra-components puts
# on the nodes for the substrate control plane.
INFRA_KEY = "ate.dev/workloadType"
INFRA_VALUE = "ate-system-infra"
INFRA_TOLERATION = {"key": INFRA_KEY, "operator": "Equal", "value": INFRA_VALUE, "effect": "NoSchedule"}
PIN_ANNOTATION = "benchmarking.ate.dev/csi-pin"
# As the ate API validates resource names.
SHORT_NAME = re.compile(r"[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?")

# (kubectl-ate resource, name, uid) of each object install created in this
# process, in creation order.
_created: list[tuple[str, str, str]] = []


def validate(config: dict[str, Any]) -> None:
    """Raise ValueError on a bad config. Reads only the checkout, not the
    environment, so it can run before the target cluster's env file is
    sourced."""
    unknown = set(config) - CONFIG_KEYS
    if unknown:
        raise ValueError(f"storage: unknown config {sorted(unknown)}")
    name = config.get("externalVolumeClassName")
    if not isinstance(name, str) or not SHORT_NAME.fullmatch(name):
        raise ValueError(f"storage: externalVolumeClassName must be a DNS label, got {name!r}")
    for key in ("externalVolumeClass", "csiDriver"):
        if (path := config.get(key)) is not None and not Path(path).is_file():
            raise ValueError(f"storage: {key} {path} not found")
    if (csi := config.get("csiController")) is not None:
        _csi_controller(csi)
    cpu_millicores(config.get("actorCPU", DEFAULT_ACTOR_CPU))
    memory_bytes(config.get("actorMemory", DEFAULT_ACTOR_MEMORY))


def install(config: dict[str, Any]) -> None:
    """Install the CsiDriver, ExternalVolumeClass and template and wait until
    they are ready."""
    validate(config)
    class_name = config["externalVolumeClassName"]
    env = {**environ, "EXTERNAL_VOLUME_CLASS": class_name}
    manifests = []
    if path := config.get("csiDriver"):
        driver = yaml.safe_load(_substitute(path, env))
        if not isinstance(driver, dict) or not isinstance(driver.get("driverName"), str):
            raise ValueError(f"storage: csiDriver {path} must be a CsiDriver with a driverName")
        driver_meta = driver.get("metadata")
        if not isinstance(driver_meta, dict) or not isinstance(driver_meta.get("name"), str):
            raise ValueError(f"storage: csiDriver {path} must have metadata.name")
        driver_name = driver["driverName"]
        # Without a Kubernetes CSIDriver the driver isn't installed, and the
        # first resume would fail.
        if not run(
            ["kubectl", "get", "csidriver", driver_name, "-o", "name", "--ignore-not-found"],
            capture_output=True,
            text=True,
        ).stdout.strip():
            raise RuntimeError(f"storage: CSI driver {driver_name} is not installed in the cluster")
        manifests.append(("csi-driver", driver))
    if path := config.get("externalVolumeClass"):
        volume_class = yaml.safe_load(_substitute(path, env))
        if not isinstance(volume_class, dict) or (volume_class.get("metadata") or {}).get("name") != class_name:
            raise ValueError(f"storage: externalVolumeClass {path} must be named {class_name}")
        manifests.append(("external-volume-class", volume_class))
    for resource, manifest in manifests:
        name = manifest["metadata"]["name"]
        if _get(resource, name) is not None:
            raise RuntimeError(f"storage: {resource} {name} exists, and install deletes only what it creates")
    if not config.get("externalVolumeClass") and _get("external-volume-class", class_name) is None:
        raise RuntimeError(f"storage: external-volume-class {class_name} not found")
    if csi := config.get("csiController"):
        _pin_csi_controller(*_csi_controller(csi))
    for resource, manifest in manifests:
        got = _ate("--preview", "create", resource, "-f", "-", "-o", "json", input=yaml.safe_dump(manifest))
        if got.returncode:
            raise RuntimeError(f"storage: creating {resource} {manifest['metadata']['name']}: {got.stderr.strip()}")
        metadata = json.loads(got.stdout)["metadata"]
        _created.append((resource, metadata["name"], metadata["uid"]))
    values = {
        "OTLP_ENDPOINT": _otlp_endpoint(),
        "EXTERNAL_VOLUME_CLASS": class_name,
        "ACTOR_CPU_MILLICORES": str(cpu_millicores(config.get("actorCPU", DEFAULT_ACTOR_CPU))),
        "ACTOR_MEMORY_BYTES": str(memory_bytes(config.get("actorMemory", DEFAULT_ACTOR_MEMORY))),
    }
    resolved = run(
        ["hack/run-tool.sh", "ko", "resolve", "-f", "-"],
        input=_substitute(MANIFEST, values),
        stdout=subprocess.PIPE,
        text=True,
    ).stdout
    # ko resolve ends every document with ---, and apply takes one document.
    docs = [d for d in yaml.safe_load_all(resolved) if d is not None]
    if len(docs) != 1:
        raise RuntimeError(f"storage: ko resolve returned {len(docs)} documents, want 1")
    # The template's external volume is a preview feature.
    actortemplates.apply([yaml.safe_dump(docs[0])], preview=True)


def uninstall(config: dict[str, Any]) -> None:
    """Remove what install added, and the actors made from the template.
    Safe to run when nothing is installed. The CsiDriver and
    ExternalVolumeClass are kept if deleting the template fails, because
    volumes may still need them. The CSI controller is unpinned either
    way."""
    try:
        actortemplates.delete([TEMPLATE])
        _delete_created()
    finally:
        if csi := config.get("csiController"):
            _unpin_csi_controller(*_csi_controller(csi))


def sweep() -> None:
    """Remove TEMPLATE and its actors, what install created in this process,
    and every recorded CSI controller pin. Safe when nothing is installed.
    As in uninstall, a failed template delete keeps the CsiDriver and
    ExternalVolumeClass but not the pins."""
    try:
        actortemplates.delete([TEMPLATE])
        _delete_created()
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


def _otlp_endpoint() -> str:
    """The address the control plane sends telemetry to, read as deploy.sh
    reads it. A default would send actor telemetry to the wrong collector."""
    got = run_no_check(
        [
            "kubectl", "get", "configmap", "ate-otel-config", "--namespace=ate-system",
            "-o", "jsonpath={.data.OTEL_EXPORTER_OTLP_ENDPOINT}",
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    endpoint = got.stdout.strip() if got.returncode == 0 else ""
    if not endpoint:
        raise RuntimeError("storage: cannot read OTEL_EXPORTER_OTLP_ENDPOINT from the ate-otel-config ConfigMap")
    return endpoint


def _ate(*args: str, input: str | None = None) -> subprocess.CompletedProcess:
    return subprocess.run([actortemplates.build_kubectl_ate(), *args], input=input, capture_output=True, text=True)


def _get(resource: str, name: str) -> dict | None:
    """The global ate resource, or None if it doesn't exist."""
    got = _ate("get", resource, name, "-o", "json")
    if got.returncode:
        if "code = NotFound" in got.stderr:
            return None
        raise RuntimeError(f"storage: getting {resource} {name}: {got.stderr.strip()}")
    return json.loads(got.stdout)


def _delete_created() -> None:
    """Delete what install created, newest first, so the
    ExternalVolumeClass goes before its CsiDriver. --uid keeps a later
    object of the same name, and a UID mismatch means ours is gone. Without
    ate-api-server they went with the bundled Postgres."""
    if _created and not actortemplates.api_server_installed():
        _created.clear()
    while _created:
        resource, name, uid = _created[-1]
        got = _ate("delete", resource, name, "--uid", uid)
        gone = "code = NotFound" in got.stderr or "does not have uid" in got.stderr
        if got.returncode and not gone:
            raise RuntimeError(f"storage: deleting {resource} {name}: {got.stderr.strip()}")
        _created.pop()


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
    else:
        # Already pinned (by an operator or after a failed unpin); restart
        # anyway so the controller picks up fresh Substrate CAs.
        run(["kubectl", "rollout", "restart", f"deployment/{name}", f"--namespace={namespace}"])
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
