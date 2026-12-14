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

"""Stub ResumePausedUser declaration.

The real load implementation lives in the boomer-Go worker at
internal/benchmarking/boomer/resumepaused/ (registered by the boomer-worker
binary in cmd/benchmarking/boomer-worker/); this Python class is declared
only so the master recognizes the name and attributes boomer's stats rows
to it. A Python worker container sets LOCUST_NO_RESUMEPAUSED_USER=1 to skip
loading this file, leaving boomer as the sole owner of ResumePausedUser load.

Each user creates one actor and makes it cold on its first iteration, then
resumes and pauses it again on every later one, with no wait. Pace the cold
resumes with --target-rps, or with @target_rps steps of a --ladder.
"""

import os


def workloads(test):
    """The glutton ActorTemplate, sized from the test's tests.yaml entry."""
    config = {}
    if test.get("actorMemory") not in (None, ""):
        config["actorMemory"] = test["actorMemory"]
    if test.get("actorCPU") not in (None, ""):
        config["actorCPU"] = test["actorCPU"]
    if "workerWaitTimeout" in test and test["workerWaitTimeout"] is not None:
        config["workerWaitTimeout"] = int(test["workerWaitTimeout"])
    return [("glutton", config)]


# The orchestrator sets LOCUST_NO_USERS=1 to call workloads() without locust.
if os.environ.get("LOCUST_NO_RESUMEPAUSED_USER") != "1" and os.environ.get("LOCUST_NO_USERS") != "1":
    from locust import User, task
    from common.boomer_config import init_boomer_config

    # Master serves /boomer-config so the boomer-worker workers can fetch
    # runtime flag values (target rate, trace probability). No-op on
    # workers without a web UI.
    init_boomer_config()

    class ResumePausedUser(User):
        host = "api.ate-system.svc.cluster.local:443"

        @task
        def noop(self) -> None:
            # Unreached under normal operation: the Python worker container
            # does not load this file (LOCUST_NO_RESUMEPAUSED_USER=1). Body is
            # required because locust validates that every User has at least
            # one @task method.
            pass
