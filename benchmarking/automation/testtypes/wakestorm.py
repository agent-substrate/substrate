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

"""The `type: wakestorm` hooks (see the package docstring for the lifecycle).

The runner Job wraps benchmarking/storage/runner/runner.py, which runs
wakestorm against actors with external volumes and uploads the results.

The test's workers come from its tests.yaml entry, as for every type (see
workers.py), and its one workload is the storage workload, which creates the
glutton-storage template the runner uses.
"""

import os
from typing import Any

import workers
from util import build_and_push
from workloads import install_all, resolve, storage

TEST_TYPE = "wakestorm"
# The storage workload and the workers are this type's own.
# uninstall_workloads removes the workload, and teardown_workloads the
# workers.
USES_SHARED_WORKLOADS = False

SCENARIOS = ("latency", "density")
# The tests.yaml fields that go to the storage workload's config.
STORAGE_FIELDS = storage.CONFIG_KEYS
# runner.py sets these on every call. Overriding them would point wakestorm at
# another template or atespace, which teardown doesn't clean up, or break the
# run.
RESERVED_FLAGS = ("atespace", "template", "template-atespace", "phase", "out", "endpoint", "token-file")
# runner.py sets these on each density step to add that step's actors, and
# reads them back by -prefix to delete them.
DENSITY_FLAGS = ("n", "start", "prefix")
PREVIEW_GATE = "ExternalVolumes"


def validate(test: dict[str, Any]) -> None:
    name = test.get("name")
    for field in ("duration", "externalVolumeClassName"):
        if field not in test:
            raise ValueError(f"wakestorm test {name!r} missing {field!r}")
    scenario = test.get("scenario")
    if scenario not in SCENARIOS:
        raise ValueError(f"wakestorm test {name!r} has scenario {scenario!r} (want one of {list(SCENARIOS)})")
    max_actors = test.get("maxActors")
    bad_max = isinstance(max_actors, bool) or not isinstance(max_actors, int) or max_actors < 1
    if scenario == "density" and bad_max:
        raise ValueError(f"wakestorm test {name!r} needs maxActors (int >= 1) for scenario 'density'")
    if scenario == "latency" and max_actors is not None:
        raise ValueError(f"wakestorm test {name!r}: maxActors is for scenario 'density' only")
    reserved = RESERVED_FLAGS + (DENSITY_FLAGS if scenario == "density" else ())
    for flag in map(str, test.get("flags") or []):
        if flag.startswith("-") and flag.lstrip("-").partition("=")[0] in reserved:
            raise ValueError(f"wakestorm test {name!r}: flag {flag!r} is set by runner.py")
    # Without --preview in ateArgs, ATE_PREVIEW in the env file may set it.
    gates = _preview_gates(test.get("ateArgs") or [])
    if gates is not None and PREVIEW_GATE not in gates:
        raise ValueError(f"wakestorm test {name!r}: --preview in ateArgs must include {PREVIEW_GATE}")
    workers.config(test)


def _preview_gates(ate_args: list[Any]) -> list[str] | None:
    """The gates the last --preview in ate_args enables, as ate-setup splits
    them, or None without --preview. ALL counts as every gate."""
    value = None
    args = [str(a) for a in ate_args]
    for i, a in enumerate(args):
        if a.startswith("--preview="):
            value = a.partition("=")[2]
        elif a == "--preview":
            value = args[i + 1] if i + 1 < len(args) else ""
    if value is None:
        return None
    gates = [g.strip() for g in value.split(",")]
    return [PREVIEW_GATE] if "ALL" in gates else gates


def _workloads(test: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    return [("storage", {f: test[f] for f in STORAGE_FIELDS if f in test})]


def check_workloads(test: dict[str, Any]) -> None:
    """Validate the storage workload against the checkout."""
    try:
        resolve(_workloads(test))
    except ValueError as e:
        raise ValueError(f"wakestorm test {test.get('name')!r}: {e}") from None


def build_image(commit: str) -> str:
    return build_and_push(
        f"{os.environ['KO_DOCKER_REPO']}/wakestorm-test:{commit}",
        "benchmarking/storage/runner/Dockerfile",
    )


def pre_test(test: dict[str, Any]) -> None:
    """Nothing to shape."""


def workloads(test: dict[str, Any]) -> None:
    """Set up workers, then the storage workload: the ExternalVolumeClass,
    its CsiDriver and the glutton-storage template."""
    workers.install(test)
    install_all(_workloads(test))


def uninstall_workloads(test: dict[str, Any]) -> None:
    """Uninstall the storage workload, which first deletes the actors the
    runner left. The workers stay up for the orchestrator's retry;
    teardown_workloads removes them."""
    for workload, config in reversed(resolve(_workloads(test))):
        workload.uninstall(config)


def teardown_workloads() -> None:
    """Remove the workers (see testtypes/__init__.py for when it runs).
    storage.sweep() removes the rest of what a crashed run left."""
    workers.teardown()


def job_tmpl(manifests_dir: str) -> str:
    return os.path.join(manifests_dir, "wakestorm-runner-job.yaml.tmpl")


def job_subs(test: dict[str, Any]) -> dict[str, Any]:
    return {
        "SCENARIO": test["scenario"],
        "MAX_ACTORS": test.get("maxActors", 0),
    }
