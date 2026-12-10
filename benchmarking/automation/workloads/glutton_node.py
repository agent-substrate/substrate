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

"""The glutton_node workload: the glutton-node ActorTemplate, the Node.js
counterpart of glutton.

install builds benchmarking/workloads/glutton-node for the architecture of a
worker pod's node, pushes it to KO_DOCKER_REPO tagged by a hash of its
sources and that architecture, and creates the template
from manifests/glutton-node-template.yaml.tmpl with the pushed digest,
because ActorTemplate images must be pinned by digest. Config:

  actorCPU     actor CPU limit, like 250m or 1.5 (default 1).
  actorMemory  actor memory limit, like 256Mi (default 256Mi). V8's old
               space limit is set to the same size.
  workerWaitTimeout
               whole seconds to wait for the golden snapshot (default 300).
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

TEMPLATE = "glutton-node"
SOURCE_DIR = Path("benchmarking/workloads/glutton-node")
MANIFEST = Path("benchmarking/workloads/manifests/glutton-node-template.yaml.tmpl")
# As in the glutton workload.
DEFAULT_ACTOR_CPU = "1"
DEFAULT_ACTOR_MEMORY = "256Mi"
CONFIG_KEYS = {"actorCPU", "actorMemory", "workerWaitTimeout"}


def _parse(config: dict[str, Any]) -> tuple[int, int, int]:
    """Validate config and return (cpu_m, mem_bytes, timeout_secs)."""
    unknown = set(config) - CONFIG_KEYS
    if unknown:
        raise ValueError(f"glutton_node: unknown config {sorted(unknown)}")
    try:
        cpu = cpu_millicores(config.get("actorCPU", DEFAULT_ACTOR_CPU))
        memory = memory_bytes(config.get("actorMemory", DEFAULT_ACTOR_MEMORY))
        timeout = wait_timeout(config.get("workerWaitTimeout"), DEFAULT_TIMEOUT_SECS)
    except ValueError as e:
        raise ValueError(f"glutton_node: {e}") from None
    return cpu, memory, timeout


def validate(config: dict[str, Any]) -> None:
    _parse(config)


def install(config: dict[str, Any]) -> None:
    cpu, memory, timeout = _parse(config)
    repo = f"{os.environ['KO_DOCKER_REPO']}/{TEMPLATE}"
    arch = worker_arch()
    tag = build_and_push(
        f"{repo}:{source_hash()}-{arch}", str(SOURCE_DIR / "Dockerfile"), platform=f"linux/{arch}"
    )
    image = pushed_digest(repo, tag)
    manifest = Template(MANIFEST.read_text()).substitute(
        GLUTTON_NODE_IMAGE=image,
        ACTOR_CPU_MILLICORES=cpu,
        ACTOR_MEMORY_BYTES=memory,
        ACTOR_MEMORY_MIB=memory >> 20,
    )
    actortemplates.apply([manifest], timeout)


def uninstall(config: dict[str, Any]) -> None:
    actortemplates.delete([TEMPLATE])


def sweep() -> None:
    actortemplates.delete([TEMPLATE])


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
    raise RuntimeError(f"glutton_node: docker has no {repo} digest for {tag}")


def source_hash() -> str:
    """The first 12 hex digits of a sha256 over the image's sources."""
    h = hashlib.sha256()
    for name in ("Dockerfile", "server.js"):
        h.update((SOURCE_DIR / name).read_bytes())
    return h.hexdigest()[:12]
