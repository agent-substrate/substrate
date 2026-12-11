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

"""One module per tests.yaml `type`; orchestrator.py dispatches via TYPES.

Each module implements the TestType hooks, called in lifecycle order:

  validate(test)        preflight, before any cluster work. Raises
                        ValueError on a malformed entry; may normalize it
                        (nighthawk-ingress requires workerCount).
  check_workloads(test) after the checkout, before any cluster work, for
                        every test: raises ValueError if the test's
                        workloads can't be resolved from the checkout.
  build_image(commit)   builds + pushes the runner image; called lazily,
                        once per (target cluster, type).
  pre_test(test)        after deploy_substrate, before workloads: the
                        type's chance to shape the cluster.
  workloads(test)       installs the workloads the test needs (see
                        workloads/), waits until they are ready, and returns
                        any runner_config dict to pass to job_subs. locust
                        sets up the test's workers first.
  uninstall_workloads(test)
                        after the test, even a failed one: uninstalls
                        what workloads(test) installed.
  job_tmpl(manifests_dir)
                        path of the type's own Job template.
  job_subs(test, runner_config=None)
                        the type's ${...} substitutions for it. The test
                        itself is always the same shared machinery:
                        orchestrator renders the template, submits the
                        Job, waits, tails logs, deletes it.

  teardown_workloads()  cleans up what the type itself sets up: locust
                        removes its workers, and nighthawk-egress deletes
                        its own workloads. Runs after each test, after
                        uninstall_workloads and any retry sweep, and for
                        every type in the sweep before each test.

  USES_SHARED_WORKLOADS
                        True when the type's tests can get their workloads
                        from benchmarking/workloads/deploy.sh, so the
                        shared delete runs at teardown, before
                        teardown_workloads().

Adding a test type = one new module here + one entry in TYPES.
"""

from typing import Any, Protocol

from testtypes import locust
from testtypes import nighthawk_egress
from testtypes import nighthawk_ingress


class TestType(Protocol):
    TEST_TYPE: str
    USES_SHARED_WORKLOADS: bool

    def validate(self, test: dict[str, Any]) -> None: ...
    def check_workloads(self, test: dict[str, Any]) -> None: ...
    def build_image(self, commit: str) -> str: ...
    def pre_test(self, test: dict[str, Any]) -> None: ...
    def workloads(self, test: dict[str, Any]) -> dict[str, Any] | None: ...
    def uninstall_workloads(self, test: dict[str, Any]) -> None: ...
    def job_tmpl(self, manifests_dir: str) -> str: ...
    def job_subs(
        self, test: dict[str, Any], runner_config: dict[str, Any] | None = None
    ) -> dict[str, Any]: ...
    def teardown_workloads(self) -> None: ...


TYPES: dict[str, TestType] = {
    locust.TEST_TYPE: locust,
    nighthawk_egress.TEST_TYPE: nighthawk_egress,
    nighthawk_ingress.TEST_TYPE: nighthawk_ingress,
}

# The Protocol above only binds when a type checker runs, and CI runs none
# for Python — so enforce the contract here, where every entry point
# (orchestrator, run-dev.sh, the unit tests) fails at import instead of
# mid-benchmark.
for _name, _mod in TYPES.items():
    for _hook in (
        "validate",
        "check_workloads",
        "build_image",
        "pre_test",
        "workloads",
        "uninstall_workloads",
        "job_tmpl",
        "job_subs",
        "teardown_workloads",
        "USES_SHARED_WORKLOADS",
    ):
        assert hasattr(_mod, _hook), f"test type {_name!r} missing hook {_hook!r}"
