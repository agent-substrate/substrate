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

"""Creates and deletes benchmark ActorTemplates.

Callers fill in placeholders first (see workload_env). ko:// image
references are built and resolved with ko resolve. Like
benchmarking/workloads/deploy.sh, every template goes in
the benchmark-workloads atespace through kubectl-ate, and an existing
template of the same name is deleted first, because templates are
immutable. Deleting a template also deletes its golden actor and snapshot.
Commands run from the substrate repo root. A command run with util.run,
such as the kubectl-ate build, raises subprocess.CalledProcessError when it
fails, and its output is already in the log.
"""

import contextlib
import json
import subprocess
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path

import yaml

from util import run

ATESPACE = "benchmark-workloads"
POLL_INTERVAL_SECS = 5


def apply(manifests: list[str], timeout_secs: int = 300) -> None:
    """Create each manifest's ActorTemplate and wait until every golden
    snapshot exists. Raises ValueError for a
    manifest outside the atespace, subprocess.CalledProcessError when
    building kubectl-ate, ko resolve or a create fails, and RuntimeError when
    another kubectl-ate call or a snapshot fails, or a snapshot times out."""
    names = []
    for m in manifests:
        metadata = yaml.safe_load(m)["metadata"]
        if metadata.get("atespace") != ATESPACE:
            raise ValueError(f"actor template {metadata['name']!r} must be in atespace {ATESPACE!r}")
        names.append(metadata["name"])
    with _kubectl_ate() as kubectl_ate:
        # The store enforces that a template's atespace exists at create time.
        _run_unless(kubectl_ate, ["create", "atespace", ATESPACE], "AlreadyExists")
        for name, manifest in zip(names, manifests):
            if "ko://" in manifest:
                manifest = run(
                    ["hack/run-tool.sh", "ko", "resolve", "-f", "-"], input=manifest, stdout=subprocess.PIPE, text=True
                ).stdout
            _run_unless(kubectl_ate, ["delete", "actor-template", name, "-a", ATESPACE], "NotFound")
            run([kubectl_ate, "create", "actor-template", "-f", "-"], input=manifest, text=True)
        for name in names:
            print(f"Waiting for the {ATESPACE}/{name} golden snapshot...", flush=True)
            _wait_ready(kubectl_ate, name, timeout_secs)


def names() -> list[str]:
    """The templates in the atespace. Empty when ate-system has no
    ate-api-server or the atespace doesn't exist."""
    if not _api_server_installed():
        return []
    with _kubectl_ate() as kubectl_ate:
        got = subprocess.run(
            [kubectl_ate, "get", "actor-templates", "-a", ATESPACE, "-o", "json"], capture_output=True, text=True
        )
    if got.returncode:
        if "code = NotFound" in got.stderr:
            return []
        raise RuntimeError(f"kubectl-ate get actor-templates failed: {got.stderr.strip()}")
    return [t["metadata"]["name"] for t in json.loads(got.stdout).get("actorTemplates", [])]


def delete(names: list[str]) -> None:
    """Delete the named templates. A template that doesn't exist is fine, and
    so is a cluster without ate-api-server, which has no templates."""
    if not names or not _api_server_installed():
        return
    with _kubectl_ate() as kubectl_ate:
        for name in names:
            _run_unless(kubectl_ate, ["delete", "actor-template", name, "-a", ATESPACE], "NotFound")


def _api_server_installed() -> bool:
    got = run(
        ["kubectl", "get", "deployment", "ate-api-server", "-n", "ate-system", "-o", "name", "--ignore-not-found"],
        stdout=subprocess.PIPE,
        text=True,
    )
    return bool(got.stdout.strip())


@contextlib.contextmanager
def _kubectl_ate() -> Iterator[str]:
    """A kubectl-ate binary, built once because waiting polls it."""
    with tempfile.TemporaryDirectory() as d:
        path = str(Path(d, "kubectl-ate"))
        run(["go", "build", "-o", path, "./cmd/kubectl-ate"])
        yield path


def _run_unless(kubectl_ate: str, args: list[str], code: str) -> None:
    """Run kubectl-ate, treating a failure with gRPC status code as success."""
    got = subprocess.run([kubectl_ate, *args], capture_output=True, text=True)
    if got.returncode and f"code = {code}" not in got.stderr:
        raise RuntimeError(f"kubectl-ate {' '.join(args)} failed: {got.stderr.strip()}")


def _wait_ready(kubectl_ate: str, name: str, timeout_secs: int) -> None:
    deadline = time.monotonic() + timeout_secs
    last_error = ""
    while time.monotonic() < deadline:
        got = subprocess.run(
            [kubectl_ate, "get", "actor-template", name, "-a", ATESPACE, "-o", "json"],
            capture_output=True,
            text=True,
        )
        if got.returncode:
            last_error = got.stderr.strip()
        else:
            status = json.loads(got.stdout).get("status", {}).get("goldenSnapshotStatus", {})
            if status.get("goldenTag", {}).get("name"):
                return
            if status.get("errorMessage"):
                raise RuntimeError(f"actor template {ATESPACE}/{name} failed: {status['errorMessage']}")
        time.sleep(POLL_INTERVAL_SECS)
    detail = f"; last kubectl-ate error: {last_error}" if last_error else ""
    raise RuntimeError(f"timed out waiting for actor template {ATESPACE}/{name} golden snapshot{detail}")
