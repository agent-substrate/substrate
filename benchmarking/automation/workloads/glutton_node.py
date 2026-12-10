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
import re
import subprocess
from pathlib import Path
from string import Template
from typing import Any

import actortemplates
from util import build_and_push, run

TEMPLATE = "glutton-node"
SOURCE_DIR = Path("benchmarking/workloads/glutton-node")
MANIFEST = Path("benchmarking/workloads/manifests/glutton-node-template.yaml.tmpl")
# As in benchmarking/workloads/deploy.sh.
DEFAULT_ACTOR_CPU = "1"
DEFAULT_ACTOR_MEMORY = "256Mi"
DEFAULT_TIMEOUT_SECS = 300
CONFIG_KEYS = {"actorCPU", "actorMemory", "workerWaitTimeout"}


def validate(config: dict[str, Any]) -> None:
    unknown = set(config) - CONFIG_KEYS
    if unknown:
        raise ValueError(f"glutton_node: unknown config {sorted(unknown)}")
    cpu_millicores(config.get("actorCPU", DEFAULT_ACTOR_CPU))
    memory_bytes(config.get("actorMemory", DEFAULT_ACTOR_MEMORY))
    timeout = config.get("workerWaitTimeout", DEFAULT_TIMEOUT_SECS)
    if isinstance(timeout, bool) or not isinstance(timeout, int) or timeout <= 0:
        raise ValueError(f"glutton_node: workerWaitTimeout must be a positive whole number, got {timeout!r}")


def install(config: dict[str, Any]) -> None:
    validate(config)
    repo = f"{os.environ['KO_DOCKER_REPO']}/{TEMPLATE}"
    arch = worker_arch()
    tag = build_and_push(
        f"{repo}:{source_hash()}-{arch}", str(SOURCE_DIR / "Dockerfile"), platform=f"linux/{arch}"
    )
    image = pushed_digest(repo, tag)
    mem = memory_bytes(config.get("actorMemory", DEFAULT_ACTOR_MEMORY))
    manifest = Template(MANIFEST.read_text()).substitute(
        GLUTTON_NODE_IMAGE=image,
        ACTOR_CPU_MILLICORES=cpu_millicores(config.get("actorCPU", DEFAULT_ACTOR_CPU)),
        ACTOR_MEMORY_BYTES=mem,
        ACTOR_MEMORY_MIB=mem >> 20,
    )
    actortemplates.apply([manifest], config.get("workerWaitTimeout", DEFAULT_TIMEOUT_SECS))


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


def cpu_millicores(q: Any) -> int:
    """A cpu quantity like 250m or 1.5 in millicores, as deploy.sh converts it."""
    # str() because a whole number of cores (actorCPU: 1) parses as an int.
    s = str(q) if not isinstance(q, bool) else ""
    if m := re.fullmatch(r"([0-9]+)m", s):
        return int(m.group(1))
    if m := re.fullmatch(r"([0-9]+)(?:\.([0-9]{1,3}))?", s):
        return int(m.group(1)) * 1000 + int((m.group(2) or "").ljust(3, "0"))
    raise ValueError(f"glutton_node: actorCPU must be a cpu quantity like 250m or 1.5, got {q!r}")


def memory_bytes(q: Any) -> int:
    """A memory quantity like 256Mi in bytes, as deploy.sh converts it."""
    m = re.fullmatch(r"([0-9]+)(Ki|Mi|Gi|Ti)?", q) if isinstance(q, str) else None
    if not m:
        raise ValueError(f"glutton_node: actorMemory must be a memory quantity like 256Mi or 1Gi, got {q!r}")
    shift = {None: 0, "Ki": 10, "Mi": 20, "Gi": 30, "Ti": 40}[m.group(2)]
    return int(m.group(1)) << shift
