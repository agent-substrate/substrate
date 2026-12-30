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

"""Stub StorageUser declaration.

The real load implementation lives in the boomer-Go worker at
internal/benchmarking/boomer/storage/; this Python class is declared only so
the master recognizes the name and attributes boomer's stats rows to it.
"""

import os


def workloads(test):
    """The storage workload config from the test's `workloads:` block."""
    block = test.get("workloads")
    if block is None:
        return []
    if not isinstance(block, dict):
        raise ValueError(f"storage: workloads must be a mapping, got {block!r}")
    return [("storage", dict(block))]


# The orchestrator sets LOCUST_NO_USERS=1 to call workloads() without locust.
if os.environ.get("LOCUST_NO_STORAGE_USER") != "1" and os.environ.get("LOCUST_NO_USERS") != "1":
    from locust import User, task
    from common.boomer_config import init_boomer_config

    init_boomer_config()

    class StorageUser(User):
        host = "api.ate-system.svc.cluster.local:443"

        @task
        def noop(self) -> None:
            pass
