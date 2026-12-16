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

"""The ate-env workload: the ate-env ActorTemplate from manifests/.

The guest image comes from ATE_ENV_IMAGE in the environment (typically sourced
from the target cluster's .ate-dev-env.sh). Config:

  actorMemory        optional: ActorTemplate memory limit (default "256Mi").
  actorCPU           optional: ActorTemplate CPU limit (default "1").
  workerWaitTimeout  optional: whole seconds to wait for the golden snapshot
                     (default 300).
  image              optional: guest image override (defaults to ATE_ENV_IMAGE
                     in the environment).
"""

import os
from pathlib import Path
from string import Template
from typing import Any

import actortemplates
from workloads.util import DEFAULT_TIMEOUT_SECS, cpu_millicores, memory_bytes, wait_timeout

MANIFEST_PATH = Path("benchmarking/workloads/manifests/ate-env-template.yaml.tmpl")
TEMPLATE_NAME = "ate-env"
DEFAULT_ACTOR_MEMORY = "256Mi"
DEFAULT_ACTOR_CPU = "1"
_ALLOWED_KEYS = frozenset({"actorMemory", "actorCPU", "workerWaitTimeout", "image"})


def _parse(config: dict[str, Any]) -> tuple[int, int, int]:
    """Validate config and return (cpu_m, mem_bytes, timeout_secs)."""
    unknown = set(config) - _ALLOWED_KEYS
    if unknown:
        raise ValueError(f"ate_env: unknown config {sorted(unknown)}")
    if "image" in config and not isinstance(config["image"], str):
        raise ValueError(f"ate_env: image must be a string, got {config['image']!r}")
    if not MANIFEST_PATH.is_file():
        raise ValueError(f"ate_env: {MANIFEST_PATH} not found")
    try:
        cpu = cpu_millicores(config.get("actorCPU", DEFAULT_ACTOR_CPU))
        memory = memory_bytes(config.get("actorMemory", DEFAULT_ACTOR_MEMORY))
        timeout = wait_timeout(config.get("workerWaitTimeout"), DEFAULT_TIMEOUT_SECS)
    except ValueError as e:
        raise ValueError(f"ate_env: {e}") from None
    return cpu, memory, timeout


def validate(config: dict[str, Any]) -> None:
    _parse(config)


def render(config: dict[str, Any], *, image: str) -> str:
    """Render the ate-env ActorTemplate manifest for config."""
    cpu, memory, _ = _parse(config)
    return Template(MANIFEST_PATH.read_text()).substitute(
        ATE_ENV_IMAGE=image,
        ACTOR_CPU_MILLICORES=str(cpu),
        ACTOR_MEMORY_BYTES=str(memory),
    )


def install(config: dict[str, Any]) -> None:
    _, _, timeout = _parse(config)
    image = config.get("image") or os.environ.get("ATE_ENV_IMAGE", "")
    if not image:
        raise RuntimeError("ate_env: ATE_ENV_IMAGE is not set")
    actortemplates.apply([render(config, image=image)], timeout)


def uninstall(config: dict[str, Any]) -> None:
    _parse(config)
    actortemplates.delete([TEMPLATE_NAME])


def sweep() -> None:
    actortemplates.delete([n for n in actortemplates.names() if n == TEMPLATE_NAME])
