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
from fnmatch import fnmatch

# --sweperf-template's default in common/sweperf_config.py.
DEFAULT_TEMPLATE = "sweperf-astropy-7336"


def _template(test):
    """The test's --sweperf-template, the one template boomer runs. Like
    locust, the last one wins."""
    flags = [str(f) for f in test.get("flags", [])]
    template = DEFAULT_TEMPLATE
    for i, flag in enumerate(flags):
        if flag == "--sweperf-template":
            if i + 1 == len(flags):
                raise ValueError("sweperf: --sweperf-template needs a value")
            template = flags[i + 1]
        elif flag.startswith("--sweperf-template="):
            template = flag.split("=", 1)[1]
    if not template.startswith("sweperf-"):
        raise ValueError(f"sweperf: --sweperf-template must name a sweperf-<task> template, got {template!r}")
    return template


def workloads(test):
    """The sweperf tasks in the test's `workloads:` block, such as
    `workloads: {tasks: [astropy-7336]}`. Without one, the task of the test's
    --sweperf-template, which must be among the selected tasks. Golden
    snapshots wait up to the test's workerWaitTimeout."""
    block = test.get("workloads")
    if block is None:
        block = {}
    if not isinstance(block, dict):
        raise ValueError(f"sweperf: workloads must be a mapping such as {{tasks: [astropy-7336]}}, got {block!r}")
    unknown = set(block) - {"tasks"}
    if unknown:
        raise ValueError(f"sweperf: the workloads block takes only tasks, got {sorted(unknown)}")
    task = _template(test).removeprefix("sweperf-")
    tasks = block.get("tasks", [task])
    # A malformed tasks list is left to the sweperf workload's own check.
    if (
        isinstance(tasks, list)
        and tasks
        and all(isinstance(s, str) for s in tasks)
        and not any(fnmatch(task, s) for s in tasks)
    ):
        raise ValueError(f"sweperf: the --sweperf-template task {task!r} is not among the selected tasks {tasks!r}")
    config = {"tasks": tasks}
    if "workerWaitTimeout" in test:
        timeout = test["workerWaitTimeout"]
        # The same check as workers.config: an int, or a string of digits.
        if isinstance(timeout, bool) or not str(timeout).isdecimal():
            raise ValueError(f"sweperf: workerWaitTimeout must be a whole number of seconds, got {timeout!r}")
        config["workerWaitTimeout"] = int(timeout)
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
