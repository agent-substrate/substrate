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

"""The `type: locust` hooks (see the package docstring for the lifecycle).

The runner Job wraps benchmarking/locust/runner.py, which drives locust
(and boomer for glutton tests) and uploads its own results.

An optional `controlPlane:` block shapes ate-api-server and Postgres for a
capacity run (see controlplane.py); without it pre_test leaves the cluster
as installed.

The runner gets the whole entry (--test-entry), judges the run against its
optional `evaluations:` (benchmarking/evaluate/README.md), and starts any
optional `observers:` (benchmarking/locust/common/observers/). This image
doesn't ship evaluate or common/observers, so validate checks their shape only;
the runner checks the rest before its run, and `python -m evaluate
--check-config` checks evaluations in a tests file offline.

The test's stub (the /app/tests/ entry in `file`) says which workloads the
test needs, through a workloads(test) function that returns (name, config)
pairs naming entries in workloads.WORKLOADS.
"""

import importlib.util
import json
import os
import re
from typing import Any

import controlplane
import workers
from util import build_and_push
from workloads import Workload, deploy_sh, merge_runner_config, resolve

TEST_TYPE = "locust"
USES_SHARED_WORKLOADS = True


def teardown_workloads() -> None:
    """Remove the workers (see testtypes/__init__.py for when it runs)."""
    workers.teardown()

# The runner image's stub directory, and where the stubs are in the repo.
IMAGE_STUB_DIR = "/app/tests/"
REPO_STUB_DIR = "benchmarking/locust/tests"
# Set while the orchestrator loads a stub, so the stub skips its locust
# imports and User class. The orchestrator image has no locust.
NO_USERS_ENV = "LOCUST_NO_USERS"


def control_plane_config(test: dict[str, Any]) -> dict[str, Any] | None:
    """The test's `controlPlane:` block merged over its defaults, or None."""
    if "controlPlane" not in test:
        return None
    return controlplane.config(test["controlPlane"])


def validate_evaluations_shape(test: dict[str, Any]) -> None:
    """Raises ValueError unless evaluations is a list of mappings with a name."""
    name = test.get("name")
    evaluations = test.get("evaluations", [])
    if not isinstance(evaluations, list) or not all(
        isinstance(e, dict) and isinstance(e.get("name"), str) and e["name"] for e in evaluations
    ):
        raise ValueError(f"locust test {name!r}: evaluations must be a list of mappings, each with a name")


def stub_path(test: dict[str, Any]) -> str:
    """The repo path of the test's stub. Raises ValueError unless `file`
    has exactly one /app/tests/ entry."""
    stubs = [f for f in str(test["file"]).split(",") if f.startswith(IMAGE_STUB_DIR)]
    if len(stubs) != 1:
        raise ValueError(
            f"locust test {test.get('name')!r}: file needs one {IMAGE_STUB_DIR} entry, got {test['file']!r}"
        )
    return os.path.join(REPO_STUB_DIR, stubs[0].removeprefix(IMAGE_STUB_DIR))


_OBSERVER_NAME_RE = re.compile(r"^[a-z0-9_]+$")
_OBSERVER_ENTRY_KEYS = ("name", "type", "config")


def validate_observers_shape(test: dict[str, Any]) -> None:
    """Raises ValueError unless observers is a list of valid observer entries."""
    name = test.get("name")
    observers = test.get("observers")
    if observers is None:
        return
    if not isinstance(observers, list):
        raise ValueError(f"locust test {name!r}: 'observers' must be a list")

    seen_names: set[str] = set()
    allowed_keys = set(_OBSERVER_ENTRY_KEYS)
    allowed_label = ", ".join(_OBSERVER_ENTRY_KEYS)
    for idx, entry in enumerate(observers):
        if not isinstance(entry, dict):
            raise ValueError(
                f"locust test {name!r}: observers[{idx}] must be a mapping"
            )
        unknown = sorted(set(entry) - allowed_keys, key=str)
        if unknown:
            raise ValueError(
                f"locust test {name!r}: observers[{idx}] has unknown key {unknown[0]!r}; "
                f"allowed keys are {allowed_label}"
            )
        obs_name = entry.get("name")
        if not isinstance(obs_name, str) or not _OBSERVER_NAME_RE.fullmatch(obs_name):
            raise ValueError(
                f"locust test {name!r}: observers[{idx}].name must match "
                f"{_OBSERVER_NAME_RE.pattern}; got {obs_name!r}"
            )
        if obs_name in seen_names:
            raise ValueError(
                f"locust test {name!r}: observers[{idx}].name {obs_name!r} is duplicated; "
                "observer names must be unique"
            )
        seen_names.add(obs_name)
        obs_type = entry.get("type")
        if not isinstance(obs_type, str) or not obs_type:
            raise ValueError(
                f"locust test {name!r}: observers[{idx}].type must be a non-empty string"
            )
        if (
            "config" in entry
            and entry["config"] is not None
            and not isinstance(entry["config"], dict)
        ):
            raise ValueError(
                f"locust test {name!r}: observers[{idx}].config must be a mapping"
            )


def validate(test: dict[str, Any]) -> None:
    name = test.get("name")
    for field in ("file", "duration", "users"):
        if field not in test:
            raise ValueError(f"locust test {name!r} missing {field!r}")
    validate_evaluations_shape(test)
    validate_observers_shape(test)
    stub_path(test)
    workers.config(test)
    if "controlPlane" not in test:
        return
    try:
        controlplane.validate(test["controlPlane"])
    except ValueError as e:
        raise ValueError(f"locust test {name!r}: {e}") from None


def build_image(commit: str) -> str:
    """Build & push the locust runner image. It must live in the same
    project as the test cluster so the runner Job can pull it."""
    return build_and_push(
        f"{os.environ['KO_DOCKER_REPO']}/locust-test:{commit}",
        "benchmarking/locust/Dockerfile",
    )


def pre_test(test: dict[str, Any]) -> None:
    """With a `controlPlane:` block, shape the control plane for the run."""
    cfg = control_plane_config(test)
    if cfg is None:
        return
    controlplane.shape(cfg)


def _stub_workloads(test: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    """The (name, config) pairs the test's stub returns. Runs from the repo
    root of the branch under test, so the stub comes from that branch."""
    path = stub_path(test)
    spec = importlib.util.spec_from_file_location("locust_stub", path)
    stub = importlib.util.module_from_spec(spec)
    prev = os.environ.get(NO_USERS_ENV)
    os.environ[NO_USERS_ENV] = "1"
    try:
        spec.loader.exec_module(stub)
    except ImportError as e:
        raise ValueError(f"{path} must load without locust when {NO_USERS_ENV}=1: {e}") from e
    finally:
        if prev is None:
            del os.environ[NO_USERS_ENV]
        else:
            os.environ[NO_USERS_ENV] = prev
    if not hasattr(stub, "workloads"):
        raise ValueError(f"{path} does not define workloads(test)")
    return list(stub.workloads(test))


def check_workloads(test: dict[str, Any]) -> None:
    """Load the test's stub and validate the workloads it asks for."""
    try:
        resolve(_stub_workloads(test))
    except ValueError as e:
        raise ValueError(f"locust test {test.get('name')!r}: {e}") from None


def _uses_deploy_sh(resolved: list[tuple[Workload, dict[str, Any]]]) -> bool:
    # deploy.sh sets up the WorkerPool itself.
    return any(workload is deploy_sh for workload, _ in resolved)


def workloads(test: dict[str, Any]) -> dict[str, Any]:
    """Set up workers, install the workloads the test's stub asks for, and
    return the merged runner config."""
    resolved = resolve(_stub_workloads(test))
    if not _uses_deploy_sh(resolved):
        workers.install(test)
    runner_config: dict[str, Any] = {}
    for workload, config in resolved:
        merge_runner_config(runner_config, workload.install(config))
    return runner_config


def uninstall_workloads(test: dict[str, Any]) -> None:
    """Uninstall the test's workloads. Every uninstall runs even if an
    earlier one fails. Each failure is printed, and the first is raised. The
    workers stay up for the orchestrator's retry; teardown_workloads removes
    them."""
    errors = []
    for workload, config in reversed(resolve(_stub_workloads(test))):
        try:
            workload.uninstall(config)
        except Exception as e:
            print(f"Uninstalling workload {workload.__name__} failed: {e}", flush=True)
            errors.append(e)
    if errors:
        raise errors[0]


def job_tmpl(manifests_dir: str) -> str:
    return os.path.join(manifests_dir, "runner-job.yaml.tmpl")


# Runner pod requests when a test sets none. Enough for the glutton and
# sweperf suites at their usual user counts; a boomer-driven class at
# thousands of users (agentsession marshals a 32Mi ingest payload per
# in-flight op) needs runnerCpu / runnerMemory raised in tests.yaml.
DEFAULT_RUNNER_CPU = "500m"
DEFAULT_RUNNER_MEMORY = "512Mi"


def job_subs(
    test: dict[str, Any], runner_config: dict[str, Any] | None = None
) -> dict[str, Any]:
    return {
        "TEST_FILE": test["file"],
        "DURATION": test["duration"],
        "USERS": test["users"],
        "RUNNER_CPU": test.get("runnerCpu", DEFAULT_RUNNER_CPU),
        "RUNNER_MEMORY": test.get("runnerMemory", DEFAULT_RUNNER_MEMORY),
        # runner-job.yaml.tmpl places ${WORKLOAD_CONFIG} inside single quotes.
        "WORKLOAD_CONFIG": json.dumps(runner_config or {}).replace("'", "''"),
    }
