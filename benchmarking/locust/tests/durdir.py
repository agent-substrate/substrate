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

"""Stub DurdirUser declaration.

The real load implementation lives in the boomer-Go worker at
cmd/benchmarking/boomer-worker/; this Python class is declared only so the
master recognizes the name and attributes boomer's stats rows to it. The
master loads this stub file (or glutton.py), selected by
${BENCHMARK_USER_CLASS} in locust/manifests/locust.yaml. The Python worker
container sets LOCUST_NO_DURDIR_USER=1 to skip loading this file, leaving
boomer as the sole owner of DurdirUser load.
"""

import os


# --durdir-template's default in common/durdir_config.py.
DEFAULT_TEMPLATE = "glutton-durdir-data"


def _template(test):
    """The test's --durdir-template, the one template boomer runs. Like
    locust, the last one wins."""
    flags = [str(f) for f in test.get("flags", [])]
    template = DEFAULT_TEMPLATE
    for i, flag in enumerate(flags):
        if flag == "--durdir-template":
            if i + 1 == len(flags):
                raise ValueError("durdir: --durdir-template needs a value")
            template = flags[i + 1]
        elif flag.startswith("--durdir-template="):
            template = flag.split("=", 1)[1]
    return template


def workloads(test):
    """The durdir ActorTemplate named by --durdir-template, sized from the
    test's tests.yaml entry."""
    config = {"templates": [_template(test)]}
    if test.get("actorMemory") not in (None, ""):
        config["actorMemory"] = test["actorMemory"]
    if test.get("actorCPU") not in (None, ""):
        config["actorCPU"] = test["actorCPU"]
    if "workerWaitTimeout" in test and test["workerWaitTimeout"] is not None:
        config["workerWaitTimeout"] = int(test["workerWaitTimeout"])
    return [("glutton", config)]


# The orchestrator sets LOCUST_NO_USERS=1 to call workloads() without locust.
if os.environ.get("LOCUST_NO_DURDIR_USER") != "1" and os.environ.get("LOCUST_NO_USERS") != "1":
    from locust import User, task
    from common.boomer_config import init_boomer_config

    # Master serves /boomer-config so the boomer-worker workers can fetch
    # runtime flag values (trace probability, wait times, durdir config) the
    # operator set in the web UI form. No-op on workers without a web UI.
    init_boomer_config()

    class DurdirUser(User):
        host = "api.ate-system.svc.cluster.local:443"

        @task
        def noop(self) -> None:
            # Unreached under normal operation: the Python worker container
            # does not load this file (LOCUST_NO_DURDIR_USER=1). Body is
            # required because locust validates that every User has at least
            # one @task method.
            pass
