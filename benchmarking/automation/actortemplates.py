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

"""Creates and deletes benchmark ActorTemplates, and the actors made from
them.

Every template goes in the benchmark-workloads atespace through kubectl-ate,
and an existing template of the same name is deleted first, because templates
are immutable. The actors made from that template are deleted before it.
Deleting a template also deletes its golden actor and snapshot. Manifests
with ko:// container images are resolved through `ko resolve` before they
reach kubectl-ate.
Commands run from the substrate repo root. A command run with util.run,
such as the kubectl-ate build, raises subprocess.CalledProcessError when it
fails, and its output is already in the log.
"""

import atexit
import concurrent.futures
import functools
import json
import shutil
import subprocess
import tempfile
import threading
import time
from pathlib import Path

import yaml

from util import run

ATESPACE = "benchmark-workloads"
POLL_INTERVAL_SECS = 5
DELETE_TIMEOUT_SECS = 600
DELETE_BATCH_SIZE = 2000
DELETE_CONCURRENCY = 4
MAX_CONSECUTIVE_DELETE_FAILURES = 3


def otlp_endpoint() -> str:
    """Read OTEL_EXPORTER_OTLP_ENDPOINT from the ate-otel-config ConfigMap
    in ate-system, the same collector endpoint the control plane uses."""
    got = subprocess.run(
        [
            "kubectl",
            "get",
            "configmap",
            "ate-otel-config",
            "--namespace=ate-system",
            "-o",
            "jsonpath={.data.OTEL_EXPORTER_OTLP_ENDPOINT}",
        ],
        capture_output=True,
        text=True,
    )
    endpoint = got.stdout.strip()
    if got.returncode or not endpoint:
        detail = f": {got.stderr.strip()}" if got.stderr.strip() else ""
        raise RuntimeError(
            "cannot read OTEL_EXPORTER_OTLP_ENDPOINT from the ate-otel-config "
            f"ConfigMap in ate-system{detail}"
        )
    return endpoint


def apply(manifests: list[str], timeout_secs: int = 300, *, preview: bool = False) -> None:
    """Create each manifest's ActorTemplate and wait until every golden
    snapshot exists. Resolves ko:// container images through ko resolve before
    mutating cluster state. Raises ValueError for a manifest outside the
    atespace, subprocess.CalledProcessError when building kubectl-ate,
    resolving images, or a create fails, and RuntimeError when another
    kubectl-ate call or a snapshot fails, a snapshot times out, or actors of
    an existing template remain DELETE_TIMEOUT_SECS after deletion."""
    template_names = []
    for m in manifests:
        metadata = yaml.safe_load(m)["metadata"]
        if metadata.get("atespace") != ATESPACE:
            raise ValueError(f"actor template {metadata['name']!r} must be in atespace {ATESPACE!r}")
        template_names.append(metadata["name"])
    resolved = [_resolve_images(m) if "ko://" in m else m for m in manifests]
    kubectl_ate = _kubectl_ate()
    # The store enforces that a template's atespace exists at create time.
    _run_unless(kubectl_ate, ["create", "atespace", ATESPACE], "AlreadyExists")
    if template_names:
        _delete_actors(kubectl_ate, template_names)
    create_args = (["--preview"] if preview else []) + ["create", "actor-template", "-f", "-"]
    for name, manifest in zip(template_names, resolved):
        _run_unless(kubectl_ate, ["delete", "actor-template", name, "-a", ATESPACE], "NotFound")
        run([kubectl_ate, *create_args], input=manifest, text=True)
    for name in template_names:
        print(f"Waiting for the {ATESPACE}/{name} golden snapshot...", flush=True)
        _wait_ready(kubectl_ate, name, timeout_secs)


def _resolve_images(manifest: str) -> str:
    """Resolve ko:// image references to pushed digests via ko resolve."""
    return run(
        ["hack/run-tool.sh", "ko", "resolve", "-f", "-"],
        input=manifest,
        stdout=subprocess.PIPE,
        text=True,
    ).stdout


def names() -> list[str]:
    """The templates in the atespace. Empty when ate-system has no
    ate-api-server or the atespace doesn't exist."""
    if not _api_server_installed():
        return []
    got = subprocess.run(
        [_kubectl_ate(), "get", "actor-templates", "-a", ATESPACE, "-o", "json"], capture_output=True, text=True
    )
    if got.returncode:
        if "code = NotFound" in got.stderr:
            return []
        raise RuntimeError(f"kubectl-ate get actor-templates failed: {got.stderr.strip()}")
    return [t["metadata"]["name"] for t in json.loads(got.stdout).get("actorTemplates", [])]


def delete(template_names: list[str]) -> None:
    """Delete all actors across every atespace made from the named templates,
    re-checking ListActors until none remain (in case a runner is still
    creating actors), then delete the templates. Deleting a template leaves
    its actors and their external volumes, so actors go first. A template
    that doesn't exist is fine, and so is a cluster without ate-api-server,
    which has no templates. Raises RuntimeError when a command fails or
    actors remain after DELETE_TIMEOUT_SECS."""
    if not template_names or not _api_server_installed():
        return
    kubectl_ate = _kubectl_ate()
    _delete_actors(kubectl_ate, template_names)
    for name in template_names:
        _run_unless(kubectl_ate, ["delete", "actor-template", name, "-a", ATESPACE], "NotFound")


def delete_atespace() -> None:
    """Delete the benchmark-workloads atespace if it exists and is empty.
    Safe when ate-api-server is absent or other templates remain."""
    if not _api_server_installed():
        return
    got = subprocess.run(
        [_kubectl_ate(), "delete", "atespace", ATESPACE],
        capture_output=True,
        text=True,
    )
    if got.returncode and "code = NotFound" not in got.stderr:
        print(f"atespace {ATESPACE} not deleted: {got.stderr.strip()}", flush=True)


def _api_server_installed() -> bool:
    got = run(
        ["kubectl", "get", "deployment", "ate-api-server", "-n", "ate-system", "-o", "name", "--ignore-not-found"],
        stdout=subprocess.PIPE,
        text=True,
    )
    return bool(got.stdout.strip())


def _delete_actors(kubectl_ate: str, templates: list[str]) -> None:
    # Deleting a template removes its golden actor, which lives in ATESPACE
    # and is named after the template's UID.
    golden = {_template_uid(kubectl_ate, t) for t in templates}
    # By UID, so an actor recreated under a deleted one's name while a runner
    # is still shutting down is deleted too.
    deleted: set[str] = set()
    legacy_delete = False
    prev_left_count: int | None = None
    consecutive_failures = 0
    last_error = ""
    deadline = time.monotonic() + DELETE_TIMEOUT_SECS
    while True:
        left = [
            a["metadata"]
            for a in _list_actors(kubectl_ate)
            if a.get("actorTemplate", {}).get("atespace") == ATESPACE
            and a.get("actorTemplate", {}).get("name") in templates
            and not (a["metadata"].get("atespace", ATESPACE) == ATESPACE and a["metadata"]["name"] in golden)
        ]
        if not left:
            return
        if prev_left_count is not None and len(left) < prev_left_count:
            consecutive_failures = 0
        # Delete each actor once, including any created concurrently after the
        # first listing. Group by atespace and chunk so kubectl-ate reuses one
        # gRPC connection per batch instead of spawning a subprocess per actor.
        deleted_before_pass = len(deleted)
        pending = [meta for meta in left if meta["uid"] not in deleted]
        if pending:
            try:
                if legacy_delete:
                    _delete_actors_serial(kubectl_ate, pending, deleted, deadline)
                else:
                    try:
                        batch_errors = _delete_actor_batches(kubectl_ate, pending, deleted, deadline)
                    except _BatchDeleteUnsupported:
                        print(
                            "Warning: kubectl-ate does not support batched delete actor "
                            "--ignore-not-found; falling back to serial actor deletion",
                            flush=True,
                        )
                        legacy_delete = True
                        remaining_pending = [meta for meta in pending if meta["uid"] not in deleted]
                        _delete_actors_serial(kubectl_ate, remaining_pending, deleted, deadline)
                        batch_errors = []
                    if batch_errors:
                        last_error = batch_errors[-1]
                        consecutive_failures += 1
                        print(
                            f"Warning: {len(batch_errors)} actor delete batch(es) failed "
                            f"({consecutive_failures}/{MAX_CONSECUTIVE_DELETE_FAILURES} "
                            f"consecutive passes with delete errors): {last_error}",
                            flush=True,
                        )
                        if consecutive_failures >= MAX_CONSECUTIVE_DELETE_FAILURES:
                            raise RuntimeError(last_error)
            except _DeleteTimeout as exc:
                err_detail = exc.last_error or last_error
                raise _timeout_error(len(left), len(deleted) - deleted_before_pass, err_detail) from None
        prev_left_count = len(left)
        if time.monotonic() >= deadline:
            raise _timeout_error(len(left), len(deleted) - deleted_before_pass, last_error)
        time.sleep(POLL_INTERVAL_SECS)


class _BatchDeleteUnsupported(Exception):
    """Raised when an older kubectl-ate binary rejects multi-actor delete flags/args."""


class _Aborted(Exception):
    """Raised internally when a worker is stopped because another worker aborted the round."""


class _DeleteTimeout(Exception):
    """Raised internally when actor deletion hits the overall deadline."""

    def __init__(self, last_error: str = "") -> None:
        super().__init__(last_error)
        self.last_error = last_error


def _timeout_error(total_left: int, deleted_in_pass: int, last_error: str = "") -> RuntimeError:
    detail = f"; last delete error: {last_error}" if last_error else ""
    if deleted_in_pass > 0:
        remaining = max(0, total_left - deleted_in_pass)
        return RuntimeError(
            f"{remaining} actors still pending after {DELETE_TIMEOUT_SECS}s "
            f"(started pass with {total_left}, {deleted_in_pass} confirmed deleted){detail}"
        )
    return RuntimeError(f"{total_left} actors still listed after {DELETE_TIMEOUT_SECS}s{detail}")


def _unsupported_batch_delete(stderr: str) -> bool:
    return (
        ("unknown flag" in stderr and "--ignore-not-found" in stderr)
        or "expected 1 <actor-name> argument" in stderr
        or "accepts 1 arg(s)" in stderr
    )


def _terminate_active(active_procs: set[subprocess.Popen], procs_lock: threading.Lock) -> None:
    with procs_lock:
        procs = list(active_procs)
    for proc in procs:
        try:
            proc.terminate()
        except OSError:
            pass


def _run_interruptible(
    cmd: list[str],
    *,
    timeout: float,
    active_procs: set[subprocess.Popen],
    procs_lock: threading.Lock,
    stop: threading.Event,
) -> subprocess.CompletedProcess:
    with procs_lock:
        if stop.is_set():
            raise _Aborted()
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        active_procs.add(proc)
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
        return subprocess.CompletedProcess(cmd, proc.returncode, stdout, stderr)
    except subprocess.TimeoutExpired:
        proc.terminate()
        try:
            proc.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.communicate()
        raise
    except BaseException:
        try:
            proc.kill()
        except OSError:
            pass
        proc.wait()
        raise
    finally:
        with procs_lock:
            active_procs.discard(proc)


def _delete_actors_serial(
    kubectl_ate: str,
    pending: list[dict],
    deleted: set[str],
    deadline: float,
) -> None:
    for meta in pending:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise _DeleteTimeout()
        actor_atespace = meta.get("atespace", ATESPACE)
        args = ["delete", "actor", meta["name"], "-a", actor_atespace]
        try:
            got = subprocess.run([kubectl_ate, *args], capture_output=True, text=True, timeout=remaining)
        except subprocess.TimeoutExpired:
            raise _DeleteTimeout() from None
        if got.returncode and "code = NotFound" not in got.stderr:
            raise RuntimeError(f"kubectl-ate {' '.join(args)} failed: {got.stderr.strip()}")
        deleted.add(meta["uid"])


def _delete_actor_batches(
    kubectl_ate: str,
    pending: list[dict],
    deleted: set[str],
    deadline: float,
) -> list[str]:
    by_atespace: dict[str, list[dict]] = {}
    for meta in pending:
        by_atespace.setdefault(meta.get("atespace", ATESPACE), []).append(meta)
    batches = [
        (atespace, metas[i : i + DELETE_BATCH_SIZE])
        for atespace, metas in by_atespace.items()
        for i in range(0, len(metas), DELETE_BATCH_SIZE)
    ]

    stop = threading.Event()
    active_procs: set[subprocess.Popen] = set()
    procs_lock = threading.Lock()
    errors: list[str] = []

    if len(batches) == 1 or DELETE_CONCURRENCY <= 1:
        for atespace, metas in batches:
            try:
                uids, err = _delete_actor_batch(
                    kubectl_ate, atespace, metas, deadline, active_procs, procs_lock, stop
                )
            except _DeleteTimeout:
                raise _DeleteTimeout(errors[-1] if errors else "") from None
            deleted.update(uids)
            if err:
                errors.append(err)
        return errors

    def run_batch(atespace: str, metas: list[dict]) -> tuple[list[str], str | None]:
        try:
            return _delete_actor_batch(kubectl_ate, atespace, metas, deadline, active_procs, procs_lock, stop)
        except _Aborted:
            return [], None

    pool = concurrent.futures.ThreadPoolExecutor(max_workers=min(DELETE_CONCURRENCY, len(batches)))
    futures = [pool.submit(run_batch, atespace, metas) for atespace, metas in batches]
    try:
        for fut in concurrent.futures.as_completed(futures):
            uids, err = fut.result()
            deleted.update(uids)
            if err:
                errors.append(err)
    except _DeleteTimeout:
        stop.set()
        _terminate_active(active_procs, procs_lock)
        pool.shutdown(wait=True, cancel_futures=True)
        raise _DeleteTimeout(errors[-1] if errors else "") from None
    except BaseException:
        stop.set()
        # Terminate running subprocesses so shutdown returns promptly instead of
        # waiting for their remaining deadline timeout.
        _terminate_active(active_procs, procs_lock)
        pool.shutdown(wait=True, cancel_futures=True)
        raise
    else:
        pool.shutdown(wait=True)
    return errors


def _delete_actor_batch(
    kubectl_ate: str,
    atespace: str,
    metas: list[dict],
    deadline: float,
    active_procs: set[subprocess.Popen],
    procs_lock: threading.Lock,
    stop: threading.Event,
) -> tuple[list[str], str | None]:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise _DeleteTimeout()
    names = [meta["name"] for meta in metas]
    args = ["delete", "actor", *names, "-a", atespace, "--ignore-not-found"]
    try:
        got = _run_interruptible(
            [kubectl_ate, *args],
            timeout=remaining,
            active_procs=active_procs,
            procs_lock=procs_lock,
            stop=stop,
        )
    except subprocess.TimeoutExpired:
        raise _DeleteTimeout() from None
    if got.returncode:
        if _unsupported_batch_delete(got.stderr):
            raise _BatchDeleteUnsupported(got.stderr.strip())
        if len(names) == 1:
            detail = " ".join(args)
        else:
            confirmed = sum(
                1 for line in got.stdout.splitlines() if line.startswith("actor ") and line.endswith(" deleted")
            )
            detail = (
                f"delete actor ({len(names)} actors in {atespace}, "
                f"{confirmed} confirmed deleted, excluding already-gone actors)"
            )
        return [], f"kubectl-ate {detail} failed: {got.stderr.strip()}"
    return [meta["uid"] for meta in metas], None


def _template_uid(kubectl_ate: str, name: str) -> str:
    """The template's UID, or "" if it doesn't exist."""
    got = subprocess.run(
        [kubectl_ate, "get", "actor-template", name, "-a", ATESPACE, "-o", "json"], capture_output=True, text=True
    )
    if got.returncode:
        if "code = NotFound" in got.stderr:
            return ""
        raise RuntimeError(f"kubectl-ate get actor-template {name} failed: {got.stderr.strip()}")
    return json.loads(got.stdout)["metadata"]["uid"]


def _list_actors(kubectl_ate: str) -> list[dict]:
    got = subprocess.run([kubectl_ate, "get", "actors", "-A", "-o", "json"], capture_output=True, text=True)
    if got.returncode:
        raise RuntimeError(f"kubectl-ate get actors failed: {got.stderr.strip()}")
    # protojson leaves out an empty list.
    return json.loads(got.stdout).get("actors", [])


@functools.cache
def _kubectl_ate() -> str:
    """Build kubectl-ate from the checkout on first use and return its path.
    The orchestrator uses one checkout for the whole run, so later calls
    reuse the binary."""
    d = tempfile.mkdtemp(prefix="kubectl-ate-")
    atexit.register(shutil.rmtree, d, ignore_errors=True)
    path = str(Path(d, "kubectl-ate"))
    run(["go", "build", "-o", path, "./cmd/kubectl-ate"])
    return path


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
