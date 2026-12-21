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

"""The glutton workload: benchmark ActorTemplates under manifests/.

Shared by locust stubs (glutton, durdir, spawn, agentsession, resumepaused)
and nighthawk-ingress. Installs only the template(s) the caller asks for.

glutton-node, the Node.js counterpart of glutton, runs an image built from
benchmarking/workloads/glutton-node. install builds it for the architecture
of a worker pod's node and pushes it to KO_DOCKER_REPO, tagged by a hash of
its sources and that architecture. The template gets the pushed digest,
because ActorTemplate images must be pinned by digest.

Config:

  templates          optional: non-empty list of template names from TEMPLATES
                     (default ["glutton"]).
  actorMemory        optional: ActorTemplate memory limit (default "256Mi").
                     glutton-node sets V8's old space limit to the same size.
  actorCPU           optional: ActorTemplate CPU limit (default "1").
  workerWaitTimeout  optional: whole seconds to wait for each golden snapshot
                     (default 300).
  otlpEndpoint       optional: OTLP endpoint override (defaults to the
                     ate-otel-config ConfigMap in ate-system).
  externalVolumeClass
                     optional: ExternalVolumeClass for glutton-storage
                     (defaults to EXTERNAL_VOLUME_CLASS in the environment).
"""

import hashlib
import os
import subprocess
from pathlib import Path
from string import Template
from typing import Any

import actortemplates
from util import build_and_push, run
from workloads.util import DEFAULT_TIMEOUT_SECS, cpu_millicores, memory_bytes, wait_timeout

MANIFEST_DIR = Path("benchmarking/workloads/manifests")
TEMPLATES = (
    "glutton",
    "glutton-durdir-data",
    "glutton-durdir-full",
    "glutton-node",
    "glutton-storage",
    "sleep",
)
PREVIEW_TEMPLATES = frozenset({"glutton-storage"})
DEFAULT_TEMPLATES = ("glutton",)
DEFAULT_ACTOR_MEMORY = "256Mi"
DEFAULT_ACTOR_CPU = "1"
GLUTTON_NODE_SOURCE_DIR = Path("benchmarking/workloads/glutton-node")
_ALLOWED_KEYS = frozenset({
    "templates",
    "actorMemory",
    "actorCPU",
    "workerWaitTimeout",
    "otlpEndpoint",
    "externalVolumeClass",
})


def _manifest(name: str) -> Path:
    return MANIFEST_DIR / f"{name}-template.yaml.tmpl"


def _parse(config: dict[str, Any]) -> tuple[list[str], int, int, int]:
    """Validate config and return (templates, cpu_m, mem_bytes, timeout_secs)."""
    unknown = set(config) - _ALLOWED_KEYS
    if unknown:
        raise ValueError(f"glutton: unknown config {sorted(unknown)}")
    raw_templates = config.get("templates", list(DEFAULT_TEMPLATES))
    if not (
        isinstance(raw_templates, list)
        and raw_templates
        and all(isinstance(t, str) for t in raw_templates)
    ):
        raise ValueError(f"glutton: templates must be a non-empty list of names, got {raw_templates!r}")
    templates = list(dict.fromkeys(raw_templates))
    for name in templates:
        if name not in TEMPLATES:
            raise ValueError(
                f"glutton: unknown template {name!r} (want one of {list(TEMPLATES)})"
            )
        if not _manifest(name).is_file():
            raise ValueError(f"glutton: {_manifest(name)} not found")
    for key in ("otlpEndpoint", "externalVolumeClass"):
        if key in config and not isinstance(config[key], str):
            raise ValueError(f"glutton: {key} must be a string, got {config[key]!r}")
    try:
        cpu = cpu_millicores(config.get("actorCPU", DEFAULT_ACTOR_CPU))
        memory = memory_bytes(config.get("actorMemory", DEFAULT_ACTOR_MEMORY))
        timeout = wait_timeout(config.get("workerWaitTimeout"), DEFAULT_TIMEOUT_SECS)
    except ValueError as e:
        raise ValueError(f"glutton: {e}") from None
    return templates, cpu, memory, timeout


def validate(config: dict[str, Any]) -> None:
    _parse(config)


def render(
    config: dict[str, Any],
    *,
    otlp_endpoint: str = "",
    external_volume_class: str = "",
    glutton_node_image: str = "",
) -> list[str]:
    """Render the selected ActorTemplate manifests for config."""
    templates, cpu, memory, _ = _parse(config)
    values = {
        "ACTOR_MEMORY": str(config.get("actorMemory", DEFAULT_ACTOR_MEMORY)),
        "ACTOR_CPU_MILLICORES": str(cpu),
        "ACTOR_MEMORY_BYTES": str(memory),
        "ACTOR_MEMORY_MIB": str(memory >> 20),
    }
    if otlp_endpoint:
        values["OTLP_ENDPOINT"] = otlp_endpoint
    if external_volume_class:
        values["EXTERNAL_VOLUME_CLASS"] = external_volume_class
    if glutton_node_image:
        values["GLUTTON_NODE_IMAGE"] = glutton_node_image
    return [Template(_manifest(name).read_text()).substitute(values) for name in templates]


def install(config: dict[str, Any]) -> None:
    templates, _, _, timeout = _parse(config)
    raw_texts = [_manifest(name).read_text() for name in templates]
    otlp = config.get("otlpEndpoint", "")
    if not otlp and any("${OTLP_ENDPOINT}" in t for t in raw_texts):
        otlp = actortemplates.otlp_endpoint()
    evc = ""
    if "glutton-storage" in templates:
        evc = config.get("externalVolumeClass") or os.environ.get("EXTERNAL_VOLUME_CLASS", "")
        if not evc:
            raise RuntimeError("glutton: glutton-storage requires EXTERNAL_VOLUME_CLASS")
    image = push_glutton_node() if "glutton-node" in templates else ""
    manifests = render(config, otlp_endpoint=otlp, external_volume_class=evc, glutton_node_image=image)
    actortemplates.apply(
        manifests,
        timeout,
        preview=any(name in PREVIEW_TEMPLATES for name in templates),
    )


def uninstall(config: dict[str, Any]) -> None:
    templates, *_ = _parse(config)
    actortemplates.delete(templates)


def sweep() -> None:
    actortemplates.delete([n for n in actortemplates.names() if n in TEMPLATES])


def push_glutton_node() -> str:
    """Build and push the glutton-node image; return its repo@sha256 reference."""
    repo = os.environ.get("KO_DOCKER_REPO")
    if not repo:
        raise RuntimeError("glutton: glutton-node requires KO_DOCKER_REPO")
    repo = f"{repo}/glutton-node"
    arch = worker_arch()
    tag = build_and_push(
        f"{repo}:{glutton_node_source_hash()}-{arch}",
        str(GLUTTON_NODE_SOURCE_DIR / "Dockerfile"),
        platform=f"linux/{arch}",
    )
    return pushed_digest(repo, tag)


def worker_arch() -> str:
    """The architecture of the node running the first worker pod."""
    node = run(
        ["kubectl", "get", "pods", "--namespace=benchmark-workloads", "-l", "ate.dev/worker-pool",
         "-o", "jsonpath={.items[0].spec.nodeName}"],
        stdout=subprocess.PIPE, text=True,
    ).stdout.strip()
    return run(
        ["kubectl", "get", "node", node, "-o", "jsonpath={.status.nodeInfo.architecture}"],
        stdout=subprocess.PIPE, text=True,
    ).stdout.strip()


def pushed_digest(repo: str, tag: str) -> str:
    """tag's repo@sha256 reference in repo. Raises RuntimeError if docker
    has none, as when the push didn't happen."""
    out = run(
        ["docker", "inspect", "--format", "{{range .RepoDigests}}{{println .}}{{end}}", tag],
        stdout=subprocess.PIPE,
        text=True,
    ).stdout
    # RepoDigests holds one entry per registry the image was pushed to.
    for ref in out.split():
        if ref.startswith(f"{repo}@sha256:"):
            return ref
    raise RuntimeError(f"glutton: docker has no {repo} digest for {tag}")


def glutton_node_source_hash() -> str:
    """The first 12 hex digits of a sha256 over glutton-node's image sources."""
    h = hashlib.sha256()
    for name in ("Dockerfile", "server.js"):
        h.update((GLUTTON_NODE_SOURCE_DIR / name).read_bytes())
    return h.hexdigest()[:12]
