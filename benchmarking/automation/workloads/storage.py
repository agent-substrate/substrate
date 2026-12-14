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

"""The storage workload: optional CSI driver hooks, an ExternalVolumeClass,
the CsiDriver it uses, and the glutton-storage ActorTemplate that mounts from
them.

Config:

  externalVolumeClassName
                    required. The ExternalVolumeClass the template mounts
                    from.
  externalVolumeClass
                    optional. An ExternalVolumeClass manifest, relative to
                    the repo root. install creates it with
                    ${EXTERNAL_VOLUME_CLASS} set to externalVolumeClassName
                    and other ${VAR} placeholders read from the environment.
                    Without it, the ExternalVolumeClass must already exist in
                    Substrate.
  csiDriver         optional. A CsiDriver manifest, rendered like
                    externalVolumeClass. install fails if the cluster has no
                    matching Kubernetes CSIDriver.
  csiInstall        optional. Executable script, relative to the repo root,
                    that installs the in-cluster CSI driver after Substrate
                    is deployed. Must be paired with csiUninstall.
  csiUninstall      optional. Executable script, relative to the repo root,
                    that removes what csiInstall deployed. Runs after
                    actortemplates.delete succeeds. Must be paired with
                    csiInstall.
  actorCPU          actor CPU limit, like 250m or 1.5 (default 1).
  actorMemory       actor memory limit, like 256Mi (default 256Mi).

Assumes the bundled Postgres: ate-setup delete ate-system removes objects
left behind by a crashed run. External databases are out of scope (leftover
CsiDriver or ExternalVolumeClass records must be deleted manually).

install creates the glutton-storage ActorTemplate and delegates ko:// image
resolution to actortemplates.apply. It does not set up workers.
"""

import json
import os
import re
import subprocess
from os import environ
from pathlib import Path
from string import Template
from typing import Any

import yaml

import actortemplates
from util import run
from workloads.util import cpu_millicores as _cpu_millicores
from workloads.util import memory_bytes as _memory_bytes

TEMPLATE = "glutton-storage"
MANIFEST = Path(f"benchmarking/workloads/manifests/{TEMPLATE}-template.yaml.tmpl")
# As in benchmarking/workloads/deploy.sh.
DEFAULT_ACTOR_CPU = "1"
DEFAULT_ACTOR_MEMORY = "256Mi"
CONFIG_KEYS = {
    "externalVolumeClassName", "externalVolumeClass", "csiDriver",
    "csiInstall", "csiUninstall", "actorCPU", "actorMemory",
}
# As the ate API validates resource names.
SHORT_NAME = re.compile(r"[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?")

# (kubectl-ate resource, name, uid) of each object install created in this
# process, in creation order.
_created: list[tuple[str, str, str]] = []
# (csiUninstall path, externalVolumeClassName) for each csiInstall started in
# this process, in invocation order.
_uninstall_hooks: list[tuple[str, str]] = []


def validate(config: dict[str, Any]) -> None:
    """Raise ValueError on a bad config. Reads only files in the checkout so
    it can run before the target cluster's env file is sourced."""
    unknown = set(config) - CONFIG_KEYS
    if unknown:
        raise ValueError(f"storage: unknown config {sorted(unknown)}")
    name = config.get("externalVolumeClassName")
    if not isinstance(name, str) or not SHORT_NAME.fullmatch(name):
        raise ValueError(f"storage: externalVolumeClassName must be a DNS label, got {name!r}")
    for key in ("externalVolumeClass", "csiDriver", "csiInstall", "csiUninstall"):
        if (path := config.get(key)) is not None:
            if not isinstance(path, str) or not path:
                raise ValueError(f"storage: {key} must be a file path, got {path!r}")
            if not Path(path).is_file():
                raise ValueError(f"storage: {key} {path} not found")
    if bool(config.get("csiInstall")) != bool(config.get("csiUninstall")):
        raise ValueError("storage: csiInstall and csiUninstall must be set together")
    for key in ("csiInstall", "csiUninstall"):
        if (path := config.get(key)) is not None and not os.access(path, os.X_OK):
            raise ValueError(f"storage: {key} {path} must be executable")
    cpu_millicores(config.get("actorCPU", DEFAULT_ACTOR_CPU))
    memory_bytes(config.get("actorMemory", DEFAULT_ACTOR_MEMORY))


def install(config: dict[str, Any]) -> None:
    """Run csiInstall if configured, create the CsiDriver,
    ExternalVolumeClass and template, and wait until they are ready."""
    validate(config)
    class_name = config["externalVolumeClassName"]
    env = {**environ, "EXTERNAL_VOLUME_CLASS": class_name}
    manifests = []
    csi_driver_name = ""
    if path := config.get("csiDriver"):
        driver = yaml.safe_load(_substitute(path, env))
        driver_name = driver.get("driverName") if isinstance(driver, dict) else None
        if not isinstance(driver_name, str) or not driver_name.strip():
            raise ValueError(f"storage: csiDriver {path} must be a CsiDriver with a driverName")
        driver_meta = driver.get("metadata")
        driver_meta_name = driver_meta.get("name") if isinstance(driver_meta, dict) else None
        if not isinstance(driver_meta_name, str) or not driver_meta_name.strip():
            raise ValueError(f"storage: csiDriver {path} must have metadata.name")
        csi_driver_name = driver_name
        manifests.append(("csi-driver", driver))
    if path := config.get("externalVolumeClass"):
        volume_class = yaml.safe_load(_substitute(path, env))
        vc_meta = volume_class.get("metadata") if isinstance(volume_class, dict) else None
        if not isinstance(vc_meta, dict) or vc_meta.get("name") != class_name:
            raise ValueError(f"storage: externalVolumeClass {path} must be named {class_name}")
        manifests.append(("external-volume-class", volume_class))
    for resource, manifest in manifests:
        name = manifest["metadata"]["name"]
        if _get(resource, name) is not None:
            raise RuntimeError(f"storage: {resource} {name} exists, and install deletes only what it creates")
    if install_hook := config.get("csiInstall"):
        # Record before running so uninstall/sweep cleans up a partial install.
        entry = (config["csiUninstall"], class_name)
        if entry not in _uninstall_hooks:
            _uninstall_hooks.append(entry)
        run([install_hook], env=env)
    if csi_driver_name:
        # Without a Kubernetes CSIDriver the driver isn't installed, and the
        # first resume would fail.
        if not run(
            ["kubectl", "get", "csidriver", csi_driver_name, "-o", "name", "--ignore-not-found"],
            stdout=subprocess.PIPE,
            text=True,
        ).stdout.strip():
            raise RuntimeError(f"storage: CSI driver {csi_driver_name} is not installed in the cluster")
    if not config.get("externalVolumeClass") and _get("external-volume-class", class_name) is None:
        raise RuntimeError(f"storage: external-volume-class {class_name} not found")
    for resource, manifest in manifests:
        got = _ate("--preview", "create", resource, "-f", "-", "-o", "json", input=yaml.safe_dump(manifest))
        if got.returncode:
            raise RuntimeError(f"storage: creating {resource} {manifest['metadata']['name']}: {got.stderr.strip()}")
        metadata = json.loads(got.stdout)["metadata"]
        _created.append((resource, metadata["name"], metadata["uid"]))
    values = {
        "OTLP_ENDPOINT": actortemplates.otlp_endpoint(),
        "EXTERNAL_VOLUME_CLASS": class_name,
        "ACTOR_CPU_MILLICORES": str(cpu_millicores(config.get("actorCPU", DEFAULT_ACTOR_CPU))),
        "ACTOR_MEMORY_BYTES": str(memory_bytes(config.get("actorMemory", DEFAULT_ACTOR_MEMORY))),
    }
    # The template's external volume is a preview feature.
    actortemplates.apply([_substitute(MANIFEST, values)], preview=True)


def uninstall(config: dict[str, Any]) -> None:
    """Remove what install added, and the actors made from the template.
    Safe to run when nothing is installed. The CsiDriver, ExternalVolumeClass
    and CSI driver are kept if deleting the template fails, because volumes
    may still need them. csiUninstall runs only if its matching install hook
    was recorded in this process. Secondary failures are printed and the
    first is raised."""
    actortemplates.delete([TEMPLATE])
    errors: list[Exception] = []
    try:
        _delete_created()
    except Exception as e:
        errors.append(e)
    hook = config.get("csiUninstall")
    class_name = config.get("externalVolumeClassName")
    entry = (hook, class_name) if isinstance(hook, str) and isinstance(class_name, str) else None
    if entry is not None and entry in _uninstall_hooks:
        try:
            run([hook], env={**environ, "EXTERNAL_VOLUME_CLASS": class_name})
            _uninstall_hooks.remove(entry)
        except Exception as e:
            if errors:
                print(f"storage: csiUninstall {hook} failed: {e}", flush=True)
            errors.append(e)
    if errors:
        raise errors[0]


def sweep() -> None:
    """Remove TEMPLATE and its actors, what install created in this process,
    and any csiUninstall hooks recorded in this process. Safe when nothing is
    installed. As in uninstall, a failed template delete skips deleting the
    CsiDriver, ExternalVolumeClass and CSI driver. Recorded uninstall hooks
    are always cleared afterwards so a failed teardown on one cluster cannot
    run against a different cluster in the next test. Secondary failures are
    printed and the first is raised."""
    errors: list[Exception] = []
    try:
        actortemplates.delete([TEMPLATE])
        try:
            _delete_created()
        except Exception as e:
            errors.append(e)
        for hook, class_name in reversed(_uninstall_hooks):
            try:
                run([hook], env={**environ, "EXTERNAL_VOLUME_CLASS": class_name})
            except Exception as e:
                if errors:
                    print(f"storage: csiUninstall {hook} failed: {e}", flush=True)
                errors.append(e)
    finally:
        _uninstall_hooks.clear()
    if errors:
        raise errors[0]


def cpu_millicores(q: Any) -> int:
    """A positive cpu quantity like 250m or 1.5 in millicores."""
    try:
        value = _cpu_millicores(q)
    except ValueError as e:
        raise ValueError(f"storage: actorCPU {e}") from None
    if value <= 0:
        raise ValueError(f"storage: actorCPU must be a positive cpu quantity like 250m or 1.5, got {q!r}")
    return value


def memory_bytes(q: Any) -> int:
    """A positive memory quantity like 256Mi or 268435456 in bytes."""
    try:
        value = _memory_bytes(q)
    except ValueError as e:
        raise ValueError(f"storage: actorMemory {e}") from None
    if value <= 0:
        raise ValueError(f"storage: actorMemory must be a positive memory quantity like 256Mi or 1Gi, got {q!r}")
    return value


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
