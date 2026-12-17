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

"""The sweperf workload: one ActorTemplate per selected SWE-perf task.

The tasks come from manifests/sweperf/sweperf-images.json, and each task's
template is the checked-in generated/sweperf-<task>-template.yaml.tmpl.
The templates fix their own CPU (so actorCPU doesn't apply) and default to
4Gi memory unless actorMemory overrides resources.limits.memoryBytes. Config:

  tasks        required: task names or fnmatch globs; "*" selects every
               task. Each selector must match at least one task.
  template     required: the test's --sweperf-template, such as
               sweperf-astropy-7336. The boomer sweperf client runs only
               that template, so its task must be among the selected tasks.
  actorMemory  optional: memory limit override (e.g. "256Mi", "1Gi") applied
               to resources.limits.memoryBytes in each selected template.
               Omitted keeps each template's checked-in default (4Gi).
  workerWaitTimeout
               the test's workerWaitTimeout: whole seconds to wait for each
               golden snapshot (default 300).
"""

import json
from fnmatch import fnmatch
from pathlib import Path
from typing import Any

import yaml

import actortemplates
from workloads.util import DEFAULT_TIMEOUT_SECS, memory_bytes, wait_timeout

SWEPERF_DIR = Path("benchmarking/workloads/manifests/sweperf")


def tasks(config: dict[str, Any]) -> list[dict[str, Any]]:
    """The catalog entries config selects, in catalog order. Raises
    ValueError on a malformed config or a selector that matches nothing."""
    unknown = set(config) - {"tasks", "template", "actorMemory", "workerWaitTimeout"}
    if unknown:
        raise ValueError(f"sweperf: unknown config {sorted(unknown)}")
    try:
        wait_timeout(config.get("workerWaitTimeout"), DEFAULT_TIMEOUT_SECS)
        if config.get("actorMemory") is not None:
            memory_bytes(config["actorMemory"])
    except ValueError as e:
        raise ValueError(f"sweperf: {e}") from None
    template = config.get("template")
    if not isinstance(template, str):
        raise ValueError(f"sweperf: template must be the --sweperf-template value, got {template!r}")
    selectors = config.get("tasks")
    if not (isinstance(selectors, list) and selectors and all(isinstance(s, str) for s in selectors)):
        raise ValueError(f"sweperf: tasks must be a non-empty list of names or globs, got {selectors!r}")
    catalog = json.loads((SWEPERF_DIR / "sweperf-images.json").read_text())
    for s in selectors:
        if not any(fnmatch(t["name"], s) for t in catalog):
            raise ValueError(f"sweperf: no task matches {s!r}")
    selected = [t for t in catalog if any(fnmatch(t["name"], s) for s in selectors)]
    for t in selected:
        if not _manifest(t).is_file():
            raise ValueError(f"sweperf: {_manifest(t)} not found; run generate_sweperf_templates.py")
    if template not in {f"sweperf-{t['name']}" for t in selected}:
        task = template.removeprefix("sweperf-")
        raise ValueError(f"sweperf: the --sweperf-template task {task!r} is not among the selected tasks {selectors!r}")
    return selected


def validate(config: dict[str, Any]) -> None:
    tasks(config)


def render(config: dict[str, Any]) -> list[str]:
    """Render the selected sweperf ActorTemplate manifests for config."""
    selected = tasks(config)
    actor_memory = config.get("actorMemory")
    if actor_memory is None:
        return [_manifest(t).read_text() for t in selected]
    mem_bytes = memory_bytes(actor_memory)
    rendered = []
    for t in selected:
        doc = yaml.safe_load(_manifest(t).read_text())
        doc.setdefault("resources", {}).setdefault("limits", {})["memoryBytes"] = mem_bytes
        rendered.append(yaml.safe_dump(doc, sort_keys=False))
    return rendered


def install(config: dict[str, Any]) -> None:
    actortemplates.apply(
        render(config),
        wait_timeout(config.get("workerWaitTimeout"), DEFAULT_TIMEOUT_SECS),
    )


def uninstall(config: dict[str, Any]) -> None:
    actortemplates.delete([f"sweperf-{t['name']}" for t in tasks(config)])


def sweep() -> None:
    actortemplates.delete([n for n in actortemplates.names() if n.startswith("sweperf-")])


def _manifest(task: dict[str, Any]) -> Path:
    return SWEPERF_DIR / "generated" / f"sweperf-{task['name']}-template.yaml.tmpl"
