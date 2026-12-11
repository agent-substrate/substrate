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

"""One module per workload type. Workloads are shared across test types.

Each module implements:

  validate(config)   raises ValueError on a config it can't install.
  install(config)    installs the workload, waits until it is ready, and
                     returns any runner config dict (or empty dict) to pass
                     to the test runner.
  uninstall(config)  removes what install created. Safe when nothing is
                     installed.
  sweep()            removes anything the workload could have created,
                     without its config. The orchestrator runs it before
                     each test, while the control plane is still up, so a
                     crashed run's templates are deleted with their
                     snapshots, and to retry a failed uninstall. Safe when
                     nothing is installed.

A test type's workloads(test) hook decides which workloads a test needs,
as (name, config) pairs, and installs them; locust sets up the test's workers
first. Its
uninstall_workloads(test) hook uninstalls them after the test. Tests name a
workload by its WORKLOADS key, so the locust stubs, which live outside
benchmarking/automation, never import these modules.

Adding a workload = one new module here + one entry in WORKLOADS.
"""

from typing import Any, Iterable, Protocol

from workloads import deploy_sh, sweperf


class Workload(Protocol):
    def validate(self, config: dict[str, Any]) -> None: ...
    def install(self, config: dict[str, Any]) -> dict[str, Any] | None: ...
    def uninstall(self, config: dict[str, Any]) -> None: ...
    def sweep(self) -> None: ...


WORKLOADS: dict[str, Workload] = {
    "deploy_sh": deploy_sh,
    "sweperf": sweperf,
}


def resolve(entries: Iterable[tuple[str, dict[str, Any]]]) -> list[tuple[Workload, dict[str, Any]]]:
    """Look up and validate each (name, config) pair. Raises ValueError on
    an unknown name or an invalid config."""
    resolved = []
    for name, config in entries:
        if name not in WORKLOADS:
            raise ValueError(f"unknown workload {name!r} (want one of {list(WORKLOADS)})")
        WORKLOADS[name].validate(config)
        resolved.append((WORKLOADS[name], config))
    return resolved


def merge_runner_config(target: dict[str, Any], cfg: dict[str, Any] | None) -> None:
    """Merge cfg into target, raising ValueError on conflicting keys."""
    if not cfg:
        return
    overlap = set(target) & set(cfg)
    if overlap:
        raise ValueError(f"conflicting runner config keys {sorted(overlap)}")
    target.update(cfg)


def install_all(entries: Iterable[tuple[str, dict[str, Any]]]) -> dict[str, Any]:
    """Install each (name, config) pair in order and merge their runner configs.
    Raises ValueError on an unknown name or an invalid config before anything
    is installed, or on conflicting runner config keys."""
    runner_config: dict[str, Any] = {}
    for module, config in resolve(entries):
        merge_runner_config(runner_config, module.install(config))
    return runner_config


def sweep_all() -> list[str]:
    """Sweep every workload. A failure is logged and the sweep goes on, so
    the other workloads are still swept. Returns the failures."""
    failures = []
    for name, module in WORKLOADS.items():
        try:
            module.sweep()
        except Exception as e:
            print(f"Sweeping workload {name!r} failed: {e}", flush=True)
            failures.append(f"sweeping workload {name!r} failed: {e}")
    return failures
