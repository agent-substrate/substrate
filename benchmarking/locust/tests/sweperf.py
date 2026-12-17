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

"""Stub SweperfUser declaration.

The real load implementation lives in the boomer-Go worker at
internal/benchmarking/boomer/sweperf/ (registered by the boomer-worker
binary in cmd/benchmarking/boomer-worker/); this Python class is declared
only so the master recognizes the name and attributes boomer's stats rows
to it. The master loads this stub file, selected by ${BENCHMARK_USER_CLASS}
in locust/manifests/locust.yaml. The Python worker container sets
LOCUST_NO_SWEPERF_USER=1 to skip loading this file, leaving boomer as the
sole owner of SweperfUser load.
"""

import os

# Flags superseded by workloads.tasks in automated tests (the runner receives
# sweperf_tasks from WORKLOAD_CONFIG instead).
_DISALLOWED_FLAGS = ("--sweperf-template", "--sweperf-total-steps")


def _reject_task_flags(test):
    for raw in test.get("flags", []):
        flag = str(raw)
        for name in _DISALLOWED_FLAGS:
            if flag == name or flag.startswith(name + "="):
                raise ValueError(
                    f"sweperf: {name} cannot be set in flags; select tasks in workloads.tasks instead"
                )


def workloads(test):
    """The sweperf tasks in the test's `workloads:` block, such as
    `workloads: {tasks: [astropy-7336]}` or `workloads: {tasks: ["*"]}`.
    Optional actorMemory overrides the checked-in template memory limit,
    and golden snapshots wait up to the test's workerWaitTimeout."""
    _reject_task_flags(test)
    block = test.get("workloads")
    if block is None:
        raise ValueError(
            "sweperf: workloads.tasks is required (e.g. workloads: {tasks: [astropy-7336]} or {tasks: ['*']})"
        )
    if not isinstance(block, dict):
        raise ValueError(f"sweperf: workloads must be a mapping such as {{tasks: [astropy-7336]}}, got {block!r}")
    unknown = set(block) - {"tasks"}
    if unknown:
        raise ValueError(f"sweperf: the workloads block takes only tasks, got {sorted(unknown)}")
    if "tasks" not in block:
        raise ValueError(
            "sweperf: workloads.tasks is required (e.g. workloads: {tasks: [astropy-7336]} or {tasks: ['*']})"
        )
    config = {"tasks": block["tasks"]}
    if test.get("actorMemory") not in (None, ""):
        config["actorMemory"] = test["actorMemory"]
    if "workerWaitTimeout" in test:
        # locust.validate checked it with workers.config.
        config["workerWaitTimeout"] = int(test["workerWaitTimeout"])
    return [("sweperf", config)]


# The orchestrator sets LOCUST_NO_USERS=1 to call workloads() without locust.
if os.environ.get("LOCUST_NO_SWEPERF_USER") != "1" and os.environ.get("LOCUST_NO_USERS") != "1":
    from locust import User, task
    from common.boomer_config import init_boomer_config

    # Master serves /boomer-config so the boomer-worker workers can fetch
    # runtime flag values (trace probability, wait times) the operator set
    # in the web UI form. No-op on workers without a web UI.
    init_boomer_config()

    class SweperfUser(User):
        host = "api.ate-system.svc.cluster.local:443"

        @task
        def noop(self) -> None:
            # Unreached under normal operation: the Python worker container
            # does not load this file (LOCUST_NO_SWEPERF_USER=1). Body is
            # required because locust validates that every User has at least
            # one @task method.
            pass
