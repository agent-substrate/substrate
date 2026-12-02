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

"""Stub GluttonUser declaration.

The real load implementation lives in the boomer-Go worker at
cmd/benchmarking/boomer-worker/; this Python class is declared only so the master's
--class-picker enumerates the name. The Python worker container sets
LOCUST_NO_GLUTTON_USER=1 to skip loading this file, leaving boomer as the
sole owner of GluttonUser load.
"""

import os


def _template(test):
    """The test's --glutton-template. Like locust, the last one wins."""
    flags = [str(f) for f in test.get("flags", [])]
    template = "glutton"
    for i, flag in enumerate(flags):
        if flag == "--glutton-template":
            if i + 1 == len(flags):
                raise ValueError("glutton: --glutton-template needs a value")
            template = flags[i + 1]
        elif flag.startswith("--glutton-template="):
            template = flag.split("=", 1)[1]
    return template


def workloads(test):
    """The glutton ActorTemplate, or glutton-node for --glutton-template
    glutton-node, sized from the test's tests.yaml entry."""
    config = {}
    if test.get("actorMemory") not in (None, ""):
        config["actorMemory"] = test["actorMemory"]
    if test.get("actorCPU") not in (None, ""):
        config["actorCPU"] = test["actorCPU"]
    if "workerWaitTimeout" in test and test["workerWaitTimeout"] is not None:
        timeout = test["workerWaitTimeout"]
        # The same check as workers.config: an int, or a string of digits.
        if isinstance(timeout, bool) or not str(timeout).isdecimal():
            raise ValueError(f"glutton: workerWaitTimeout must be a whole number of seconds, got {timeout!r}")
        config["workerWaitTimeout"] = int(timeout)
    if _template(test) == "glutton-node":
        return [("glutton_node", config)]
    return [("glutton", config)]


# The orchestrator sets LOCUST_NO_USERS=1 to call workloads() without locust.
if os.environ.get("LOCUST_NO_GLUTTON_USER") != "1" and os.environ.get("LOCUST_NO_USERS") != "1":
    from locust import User, task
    from common.boomer_config import init_boomer_config

    # Master serves /boomer-config so the boomer-worker workers can fetch
    # runtime flag values (trace probability, wait times) the operator set
    # in the web UI form. No-op on workers without a web UI.
    init_boomer_config()

    class GluttonUser(User):
        host = "api.ate-system.svc.cluster.local:443"

        @task
        def noop(self) -> None:
            # Unreached under normal operation: the Python worker container
            # does not load this file (LOCUST_NO_GLUTTON_USER=1). Body is
            # required because locust validates that every User has at least
            # one @task method.
            pass
