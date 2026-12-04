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
The templates fix their own CPU and memory, so actorMemory and actorCPU
don't apply. Config:

  tasks        required: task names or fnmatch globs; "*" selects every
               task. Each selector must match at least one task.
  template     required: the test's --sweperf-template, such as
               sweperf-astropy-7336. The boomer sweperf client runs only
               that template, so its task must be among the selected tasks.
  workerWaitTimeout
               the test's workerWaitTimeout: whole seconds to wait for each
               golden snapshot (default 300).
"""

import json
from fnmatch import fnmatch
from pathlib import Path
from typing import Any

import actortemplates

SWEPERF_DIR = Path("benchmarking/workloads/manifests/sweperf")
DEFAULT_TIMEOUT_SECS = 300


def tasks(config: dict[str, Any]) -> list[dict[str, Any]]:
    """The catalog entries config selects, in catalog order. Raises
    ValueError on a malformed config or a selector that matches nothing."""
    unknown = set(config) - {"tasks", "template", "workerWaitTimeout"}
    if unknown:
        raise ValueError(f"sweperf: unknown config {sorted(unknown)}")
    timeout = config.get("workerWaitTimeout", DEFAULT_TIMEOUT_SECS)
    if isinstance(timeout, bool) or not isinstance(timeout, int) or timeout <= 0:
        raise ValueError(f"sweperf: workerWaitTimeout must be a positive whole number, got {timeout!r}")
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


def install(config: dict[str, Any]) -> None:
    actortemplates.apply(
        [_manifest(t).read_text() for t in tasks(config)],
        config.get("workerWaitTimeout", DEFAULT_TIMEOUT_SECS),
    )


def uninstall(config: dict[str, Any]) -> None:
    actortemplates.delete([f"sweperf-{t['name']}" for t in tasks(config)])


def sweep() -> None:
    actortemplates.delete([n for n in actortemplates.names() if n.startswith("sweperf-")])


def _manifest(task: dict[str, Any]) -> Path:
    return SWEPERF_DIR / "generated" / f"sweperf-{task['name']}-template.yaml.tmpl"
