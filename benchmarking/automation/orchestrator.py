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

"""Substrate benchmark orchestrator.

Owns the generic benchmark lifecycle; everything specific to a test type
lives in a testtypes/ module (see that package's docstring for the hook
contract). The flow, with the type hooks marked:

  1. Pick the tests.yaml entries named by --test-name (default: all) and
     validate them before any other work [hook: validate].
  2. Wait for docker; clone the substrate branch once, or build
     --substrate-dir as it is. Check every test's workloads against the
     checkout before any cluster work [hook: check_workloads].
  3. Per test entry:
     a. Source the target cluster's env file, or --env-file; cluster
        setup and the runner image build [hook:
        build_image] are cached per env file.
     b. Sweep leftovers, deploy substrate, let the type shape the
        cluster [hook: pre_test], install the test's workloads
        [hook: workloads].
     c. Sweep leftover runner ConfigMaps, render the type's Job template
        [hooks: job_tmpl, job_subs], submit it, wait, tail logs, read
        status.json and optional stats.jsonl from the Job's ConfigMap,
        delete the Job and ConfigMap, and save status.json and
        stats.jsonl under --out when set.
     d. Uninstall the test's workloads [hook: uninstall_workloads], then
        tear substrate + workloads down again [hook:
        teardown_workloads] so tests don't pollute each other, dispatch
        matching alerts from status.json, and drop the copied env file so
        the next test can't inherit this one's cluster.
  4. Print a one-line status per test, then per-test details (out/uri
     paths, plus stats.jsonl rows when --dest is unset or --stats-query
     is set), optional JUnit XML, and exit non-zero if any test didn't
     complete.
"""

import argparse
import atexit
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
import xml.etree.ElementTree as ET
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from alerts import context_matches, dispatch_alerts, load_alarm_bells
import summary
from testtypes import TYPES
from workloads import sweep_all as sweep_all_workloads
from util import (
    isolate_block,
    isolate_install_args,
    parse_duration_seconds,
    run,
    run_no_check,
)
import workers
from workers import SANDBOX_CLASSES


SUBSTRATE_DIR = "/workspace/substrate"
TARGET_CLUSTER_DIR = "/etc/orchestrator/target-clusters"
ENV_FILE_NAME = ".ate-dev-env.sh"
GKE_COORDINATES = ("PROJECT_ID", "CLUSTER_NAME", "CLUSTER_LOCATION")
CLUSTER_SELECTORS = (
    *GKE_COORDINATES, "KUBECONFIG", "KUBECTL_CONTEXT",
    "ATE_INSTALL_KIND", "KIND_CLUSTER_NAME", "ATE_CONFIG",
)
# The runner Job templates ship next to this script, both in the image and
# in the checkout.
MANIFESTS_DIR = str(Path(__file__).resolve().parent / "manifests")
NAMESPACE = "benchmarking"

TEST_TYPES = tuple(TYPES)

# Snapshot the process's initial env so apply_env_file can return to a known
# baseline before sourcing the next env file (avoids stale vars carrying over
# from a prior test if that test's env file defined keys the next one doesn't).
_ORIG_ENV = dict(os.environ)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--repo", help="Git URL of substrate repo to clone")
    p.add_argument("--branch", help="Branch to benchmark (default: main)")
    p.add_argument(
        "--substrate-dir",
        help="Build this checkout as it is, uncommitted changes included, "
        "instead of cloning --repo",
    )
    p.add_argument(
        "--dest",
        default=None,
        help="Root destination for results (passed through to runner.py --dest); omit to skip uploads and print each test's stats.jsonl rows (use --stats-query to also print filtered rows with --dest)",
    )
    p.add_argument(
        "--out",
        default=None,
        help="Directory to write each test's status.json and stats.jsonl",
    )
    p.add_argument(
        "--stats-query",
        default=None,
        help="jq filter applied per line to each test's stats.jsonl in the summary details (pretty-printed; also prints filtered rows when --dest is set)",
    )
    p.add_argument(
        "--tests",
        default="/etc/orchestrator/tests.yaml",
        help="Path to the tests YAML file (mounted from a ConfigMap)",
    )
    p.add_argument(
        "--test-name",
        action="append",
        default=[],
        metavar="NAME",
        help="Run only the named test entry; repeatable. Default: all entries",
    )
    p.add_argument(
        "--target-cluster-dir",
        help="Directory containing target cluster configuration scripts "
        f"(<cluster>.sh); default {TARGET_CLUSTER_DIR}",
    )
    p.add_argument(
        "--env-file",
        help="Source this file for every test, whatever its targetCluster, "
        "instead of --target-cluster-dir/<targetCluster>.sh; for example a "
        f"checkout's own {ENV_FILE_NAME}",
    )
    p.add_argument(
        "--manifests-dir",
        default=MANIFESTS_DIR,
        help="Directory holding the per-type runner Job templates",
    )
    p.add_argument(
        "--junit-output",
        help="Path to write a JUnit XML report summarizing test results and durations",
    )
    p.add_argument(
        "--context",
        default=None,
        help="Execution context for alert matching (e.g. BuildPrep, Nightly). "
        "Alerts with context '*' always match.",
    )
    p.add_argument(
        "--alarm-bells",
        action="append",
        default=[],
        metavar="PATH_OR_MODULE",
        help="Python file path or dotted module import path defining ALARM_BELLS "
        "with AlarmBell plugin classes; repeatable.",
    )
    args = p.parse_args(argv)
    # Reject flags the chosen mode would ignore.
    if args.substrate_dir:
        if args.repo or args.branch:
            p.error("--substrate-dir cannot be combined with --repo or --branch")
        # .git is a file in a worktree, so test for either.
        if not os.path.exists(os.path.join(args.substrate_dir, ".git")):
            p.error(f"--substrate-dir {args.substrate_dir} is not a git checkout")
    elif not args.repo:
        p.error("one of --repo or --substrate-dir is required")
    else:
        args.branch = args.branch or "main"
    if args.env_file:
        if args.target_cluster_dir:
            p.error("--env-file cannot be combined with --target-cluster-dir")
    else:
        args.target_cluster_dir = args.target_cluster_dir or TARGET_CLUSTER_DIR
    if args.stats_query is not None and not args.stats_query.strip():
        p.error("--stats-query must not be empty")
    # main chdirs into the substrate checkout, so keep paths relative to the
    # caller's cwd meaning what the caller meant.
    for name in (
        "substrate_dir",
        "tests",
        "target_cluster_dir",
        "env_file",
        "manifests_dir",
        "junit_output",
        "out",
    ):
        if getattr(args, name):
            setattr(args, name, os.path.abspath(getattr(args, name)))
    args.alarm_bells = [
        os.path.abspath(spec)
        if (spec.endswith(".py") or os.sep in spec or Path(spec).is_file())
        else spec
        for spec in args.alarm_bells
    ]
    return args


def env_file_for(test: dict[str, Any], args: argparse.Namespace) -> Path:
    """The env file a test runs with: --env-file, or the test's
    targetCluster under --target-cluster-dir."""
    if args.env_file:
        return Path(args.env_file)
    return Path(args.target_cluster_dir) / f"{test['targetCluster']}.sh"


def check_env_files(
    tests: list[dict[str, Any]], args: argparse.Namespace, substrate_dir: str
) -> None:
    """Fail fast (ValueError) before any docker or cluster work on a missing
    --env-file, and on a checkout whose own .ate-dev-env.sh a copied env
    file would overwrite. A missing target cluster file fails only the tests
    that name it, in main's loop."""
    if args.env_file and not Path(args.env_file).exists():
        raise ValueError(f"env file not found: {args.env_file}")
    files = {env_file_for(t, args) for t in tests}
    own = Path(substrate_dir) / ENV_FILE_NAME
    if own.exists() and any(not is_own_env_file(f, substrate_dir) for f in files):
        raise ValueError(
            f"{own} exists and a test would overwrite it; pass it as "
            "--env-file or move it away"
        )


def select_tests(tests: list[dict], names: list[str]) -> list[dict]:
    """Return the entries of tests named in names, in file order, or all of
    them when names is empty. Raise ValueError on a name not in tests."""
    if not names:
        return tests
    unknown = sorted(set(names) - {t.get("name") for t in tests})
    if unknown:
        raise ValueError(
            f"--test-name values not in the tests file: {', '.join(unknown)}"
        )
    return [t for t in tests if t.get("name") in names]


def source_env(path: Path) -> None:
    # env -0 preserves multi-line values, including exported Bash functions.
    try:
        result = subprocess.run(
            ["bash", str(Path(__file__).with_name("source-target-env.sh")), str(path)],
            check=True,
            capture_output=True,
            text=True,
        )
    except subprocess.CalledProcessError as e:
        print(e.stderr, end="", file=sys.stderr, flush=True)
        raise
    sourced = dict(entry.split("=", 1) for entry in result.stdout.split("\0") if "=" in entry)
    os.environ.clear()
    os.environ.update(sourced)


def is_own_env_file(src: Path, substrate_dir: str) -> bool:
    """Whether src is substrate_dir's own .ate-dev-env.sh. That file is
    sourced where it is and left alone; any other env file is copied in for
    the test and removed after it."""
    return src.resolve() == (Path(substrate_dir) / ENV_FILE_NAME).resolve()


def apply_env_file(src: Path, substrate_dir: str = SUBSTRATE_DIR) -> None:
    """Source the target env file from the checkout, starting from the caller's
    environment with cluster selectors cleared."""
    os.environ.clear()
    os.environ.update({k: v for k, v in _ORIG_ENV.items() if k not in CLUSTER_SELECTORS})
    dst = Path(substrate_dir) / ENV_FILE_NAME
    if not is_own_env_file(src, substrate_dir):
        shutil.copy(src, dst)
    source_env(dst)
    if not os.environ.get("KO_DOCKER_REPO"):
        raise RuntimeError(f"KO_DOCKER_REPO not set after sourcing {src}")


def clear_env_file(src: Path, substrate_dir: str = SUBSTRATE_DIR) -> None:
    dst = Path(substrate_dir) / ENV_FILE_NAME
    if not is_own_env_file(src, substrate_dir) and dst.exists():
        dst.unlink()


def gcloud_setup_for_target_cluster(configure_docker: bool) -> None:
    """Per-target-cluster gcloud setup: switch kubectl to the new cluster
    and, when configure_docker is set, configure docker creds for the new
    registry."""
    if configure_docker:
        run(
            [
                "gcloud",
                "auth",
                "configure-docker",
                registry_host(os.environ["KO_DOCKER_REPO"]),
                "--quiet",
            ]
        )
    run(
        [
            "gcloud",
            "container",
            "clusters",
            "get-credentials",
            os.environ["CLUSTER_NAME"],
            "--location",
            os.environ["CLUSTER_LOCATION"],
            "--project",
            os.environ["PROJECT_ID"],
        ]
    )


def prepare_kubeconfig_users(config: dict[str, Any]) -> None:
    # kubectl --flatten embeds certificates and keys but leaves these paths
    # relative to the original kubeconfig. The first file defining a user wins.
    files = os.environ.get("KUBECONFIG") or str(Path.home() / ".kube" / "config")
    for user in config.get("users") or ():
        auth = user["user"]
        provider = auth.get("auth-provider") or {}
        if provider.get("name") == "oidc" and (provider.get("config") or {}).get("refresh-token"):
            raise ValueError(
                "OIDC refresh tokens cannot be written back from the temporary kubeconfig. "
                "Use an exec credential plugin for this target."
            )
        token_file = auth.get("tokenFile")
        command = (auth.get("exec") or {}).get("command", "")
        relative_token = token_file and not os.path.isabs(token_file)
        relative_exec = os.sep in command and not os.path.isabs(command)
        if not relative_token and not relative_exec:
            continue
        for filename in filter(None, files.split(os.pathsep)):
            names = run(
                ["kubectl", "--kubeconfig", filename, "config", "view",
                 "-o", "jsonpath-as-json={.users[*].name}"],
                stdout=subprocess.PIPE, text=True,
            ).stdout
            if user["name"] in json.loads(names):
                # client-go cleans relative auth paths with filepath.Join.
                directory = Path(filename).parent
                if relative_token:
                    auth["tokenFile"] = os.path.abspath(directory / token_file)
                if relative_exec:
                    auth["exec"]["command"] = os.path.abspath(directory / command)
                break
        else:
            raise ValueError("Could not resolve authentication paths in the target kubeconfig.")


def parse_target_cluster_env() -> tuple[str | None, bool]:
    """Validate target cluster env vars and return (context, use_existing)."""
    if os.environ.get("ATE_CONFIG"):
        raise ValueError(
            "ATE_CONFIG is not supported by the benchmark orchestrator. "
            "Set target cluster variables in the env file instead."
        )
    kind_raw = os.environ.get("ATE_INSTALL_KIND", "")
    if kind_raw in ("1", "true"):
        kind = True
    elif kind_raw in ("", "0", "false"):
        kind = False
    else:
        raise ValueError(f"ATE_INSTALL_KIND must be true or false, got {kind_raw!r}")
    context = os.environ.get("KUBECTL_CONTEXT")
    if not context and kind:
        context = "kind-" + (os.environ.get("KIND_CLUSTER_NAME") or "kind")
    existing_vars = [
        var for var, present in (
            ("KUBECTL_CONTEXT", bool(os.environ.get("KUBECTL_CONTEXT"))),
            ("KUBECONFIG", bool(os.environ.get("KUBECONFIG"))),
            ("ATE_INSTALL_KIND", kind),
        )
        if present
    ]
    use_existing = bool(existing_vars)
    missing = [var for var in GKE_COORDINATES if not os.environ.get(var)]
    if use_existing and not missing:
        raise ValueError(
            "GKE coordinates and existing credentials both select a target. "
            f"For GKE discovery, remove {', '.join(existing_vars)} from the env file. "
            "For existing credentials, remove the GKE coordinates."
        )
    if not use_existing and missing:
        raise ValueError(
            f"Set KUBECONFIG or KUBECTL_CONTEXT in the env file, "
            f"or complete the GKE coordinates ({', '.join(missing)} missing)."
        )
    return context, use_existing


def prepare_target_cluster(kubeconfig: Path, *, configure_docker: bool) -> dict[str, str]:
    """Select a target and pin it in the run's private kubeconfig."""
    context, use_existing = parse_target_cluster_env()
    if not use_existing:
        if not shutil.which("gcloud"):
            raise RuntimeError("Install gcloud for GKE discovery or supply existing credentials.")
        # A previous target may have populated the file. Start discovery with an
        # empty kubeconfig so it cannot leave a context from another target.
        kubeconfig.unlink(missing_ok=True)
        os.environ["KUBECONFIG"] = str(kubeconfig)
        gcloud_setup_for_target_cluster(configure_docker)

    cmd = ["kubectl", "config", "view", "--minify", "-o", "json"]
    if context:
        cmd.extend(["--context", context])
    if use_existing:
        cmd.extend(["--flatten", "--raw"])
    config = json.loads(run(cmd, stdout=subprocess.PIPE, text=True).stdout)
    # Minify also accepts a context whose cluster name is empty.
    clusters = config["clusters"] or []
    if not clusters or not clusters[0]["cluster"].get("server"):
        raise ValueError("The target kubeconfig has no cluster server.")
    if use_existing:
        prepare_kubeconfig_users(config)
        kubeconfig.unlink(missing_ok=True)
        fd = os.open(kubeconfig, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as f:
            json.dump(config, f)

    target_env = {"KUBECONFIG": str(kubeconfig), "KUBECTL_CONTEXT": config["current-context"]}
    run(
        [
            "kubectl", "--request-timeout=10s", "get", "namespace", "ate-system",
            "--ignore-not-found", "-o", "name",
        ],
        env={**os.environ, **target_env},
    )
    return target_env


def test_type(test: dict[str, Any]) -> str:
    return test["type"]


def _json_object(raw: str, what: str) -> dict[str, Any]:
    """Parses raw as a JSON object, naming `what` in the error otherwise."""
    try:
        value = json.loads(raw)
    except json.JSONDecodeError as e:
        raise ValueError(f"{what} is not valid JSON: {e}") from e
    if not isinstance(value, dict):
        raise ValueError(f"{what} must be a JSON object")
    return value


def run_metadata() -> dict[str, Any]:
    """Free-form run facts handed to the runner as --metadata.

    Read per test, after apply_env_file has reset os.environ;
    BENCHMARK_METADATA survives that reset because it is part of the startup
    env (_ORIG_ENV).
    """
    md: dict[str, Any] = {
        k.lower(): os.environ[k]
        for k in ("CLUSTER_NAME", "CLUSTER_LOCATION", "PROJECT_ID")
        if os.environ.get(k)
    }
    raw = os.environ.get("BENCHMARK_METADATA")
    if raw:
        md.update(_json_object(raw, "BENCHMARK_METADATA"))
    return md


# ate-setup's pinned microVM releases, relative to the substrate checkout.
MICROVM_STEPS_GO = "cmd/ate-setup/internal/steps/microvm.go"


def microvm_versions(substrate_dir: str = ".") -> dict[str, str]:
    """The Kata and Cloud Hypervisor releases ate-setup installs, read from
    the checkout the orchestrator deployed."""
    src = (Path(substrate_dir) / MICROVM_STEPS_GO).read_text()
    out = {}
    for key, const in (
        ("kata_version", "defaultKataVersion"),
        ("cloud_hypervisor_version", "defaultCloudHypervisorVersion"),
    ):
        m = re.search(rf'\b{const}\s*=\s*"([^"]+)"', src)
        if not m:
            raise ValueError(f"{const} not found in {MICROVM_STEPS_GO}")
        out[key] = m.group(1)
    return out


def dataplane_metadata(test: dict[str, Any]) -> dict[str, Any]:
    """The sandbox releases a test runs, for the runner's --metadata."""
    if test.get("sandboxClass") == "microvm":
        return microvm_versions()
    return {}


def split_metadata_flag(test: dict[str, Any]) -> tuple[list[Any], dict[str, Any]]:
    """Separates a test's own --metadata from the rest of its flags.

    Accepts `--metadata <json>` and `--metadata=<json>`. With more than one,
    later keys win. Raises ValueError when the value is missing or is not a
    JSON object, rather than dropping it.
    """
    name = test.get("name")
    rest: list[Any] = []
    md: dict[str, Any] = {}
    flags = list(test.get("flags", []))
    i = 0
    while i < len(flags):
        flag = str(flags[i])
        if flag == "--metadata":
            if i + 1 >= len(flags):
                raise ValueError(f"test {name!r}: --metadata needs a JSON value")
            raw, i = str(flags[i + 1]), i + 2
        elif flag.startswith("--metadata="):
            raw, i = flag.split("=", 1)[1], i + 1
        else:
            rest.append(flags[i])
            i += 1
            continue
        md.update(_json_object(raw, f"test {name!r}: --metadata"))
    return rest, md


def wait_for_docker(timeout: int = 120) -> None:
    """Poll docker info: the CronJob's DIND sidecar starts alongside the
    orchestrator, and a workstation's Docker may still be starting too."""
    print("Waiting for docker...", flush=True)
    start = time.time()
    while time.time() - start < timeout:
        r = subprocess.run(["docker", "info"], capture_output=True)
        if r.returncode == 0:
            print("docker ready.", flush=True)
            return
        time.sleep(2)
    raise RuntimeError(f"docker did not become ready within {timeout}s")


def build_tag(substrate_dir: str) -> str:
    """HEAD's commit, labeling the runner image and the results. Uncommitted
    changes get a unique -dirty suffix: the Job templates pull IfNotPresent,
    so a tag reused for different content would run a stale image."""
    git = ["git", "-C", substrate_dir]
    commit = subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()
    if subprocess.check_output([*git, "status", "--porcelain"], text=True).strip():
        commit += f"-dirty-{uuid.uuid4().hex[:6]}"
    return commit


def registry_host(ko_docker_repo: str) -> str:
    return ko_docker_repo.split("/", 1)[0]


def sanitize(name: str) -> str:
    return re.sub(r"[^a-z0-9-]+", "-", name.lower()).strip("-")


# Kubernetes copies a Job's name into the job-name label on the Job and its
# pods, and a label value holds at most 63 bytes.
MAX_JOB_NAME_LEN = 63


def job_name(name: str, commit: str) -> str:
    """Return a unique Job name for a test run that fits a Kubernetes label.

    The commit and random suffix always survive; a long test name is cut to
    make room, so two runs of the same test never collide.
    """
    suffix = f"-{commit[:7]}-{uuid.uuid4().hex[:6]}"
    prefix = f"runner-{sanitize(name)}"
    return prefix[: MAX_JOB_NAME_LEN - len(suffix)].rstrip("-") + suffix


def render_template(path: str, subs: dict[str, Any], extra_args: Iterable[str] = ()) -> str:
    text = Path(path).read_text()
    text = re.sub(
        r"\$\{([A-Za-z0-9_]+)\}",
        lambda m: str(subs[m.group(1)]) if m.group(1) in subs else m.group(0),
        text,
    )
    if not extra_args:
        return text
    docs = list(yaml.safe_load_all(text))
    for doc in docs:
        if doc and doc.get("kind") == "Job":
            doc["spec"]["template"]["spec"]["containers"][0]["args"].extend(
                str(a) for a in extra_args
            )
    return yaml.safe_dump_all(docs)


def wait_for_no_active_runners(timeout: int = 300) -> None:
    start = time.time()
    while time.time() - start < timeout:
        r = subprocess.run(
            [
                "kubectl",
                "get",
                "jobs",
                "-n",
                NAMESPACE,
                "-l",
                "app=substrate-benchmark-runner",
                "-o",
                "json",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if r.returncode != 0:
            print(f"kubectl get jobs failed: {r.stderr}", flush=True)
            time.sleep(5)
            continue
        items = json.loads(r.stdout).get("items", [])
        active = [
            j["metadata"]["name"]
            for j in items
            if j.get("status", {}).get("succeeded", 0) == 0
            and j.get("status", {}).get("failed", 0) == 0
        ]
        if not active:
            return
        print(f"Waiting for in-progress runner jobs: {active}", flush=True)
        time.sleep(10)
    raise RuntimeError(
        f"Existing runner jobs still active after {timeout}s; aborting"
    )


def wait_for_job(name: str, timeout_seconds: int) -> str:
    start = time.time()
    while time.time() - start < timeout_seconds:
        r = subprocess.run(
            ["kubectl", "get", "job", name, "-n", NAMESPACE, "-o", "json"],
            capture_output=True,
            text=True,
            check=False,
        )
        if r.returncode != 0:
            print(f"kubectl get job failed: {r.stderr}", flush=True)
            time.sleep(5)
            continue
        status = json.loads(r.stdout).get("status", {})
        if status.get("succeeded", 0) >= 1:
            return "complete"
        if status.get("failed", 0) >= 1:
            return "failed"
        time.sleep(10)
    return "timeout"


def validate_and_normalize_tests(tests: list[dict[str, Any]]) -> None:
    """Fail fast (ValueError) on malformed entries, before any cluster
    work: the type-independent fields here, everything else via the
    type's validate hook."""
    names = [t.get("name") for t in tests]
    duplicates = sorted({n for n in names if names.count(n) > 1}, key=str)
    if duplicates:
        # A run is stored under its test's name and the invocation's run_ts.
        raise ValueError(f"test names must be unique: {', '.join(map(str, duplicates))}")
    for t in tests:
        name = t.get("name")
        if not t.get("targetCluster"):
            raise ValueError(f"test {name!r} missing required 'targetCluster' field")
        ate_args = t.get("ateArgs")
        if ate_args is not None and (
            not isinstance(ate_args, list) or not all(isinstance(arg, str) for arg in ate_args)
        ):
            raise ValueError(f"test {name!r}: 'ateArgs' must be a list of strings")
        for arg in ate_args or ():
            flag = arg.partition("=")[0]
            if flag == "--config":
                raise ValueError(f"test {name!r}: --config in ateArgs is not supported")
            if flag in ("--kubeconfig", "--context", "--kind", "--kind-cluster-name"):
                raise ValueError(f"test {name!r}: {flag} in ateArgs belongs in the target env file")
        sandbox_class = t.get("sandboxClass", "gvisor")
        if sandbox_class not in SANDBOX_CLASSES:
            raise ValueError(
                f"test {name!r} has invalid sandboxClass {sandbox_class!r} "
                f"(want one of {list(SANDBOX_CLASSES)})"
            )
        if "type" not in t:
            raise ValueError(
                f"test {name!r} missing required 'type' field "
                f"(one of {list(TEST_TYPES)})"
            )
        ttype = test_type(t)
        if ttype not in TEST_TYPES:
            raise ValueError(
                f"test {name!r} has invalid type {ttype!r} "
                f"(want one of {list(TEST_TYPES)})"
            )
        TYPES[ttype].validate(t)
        if ttype == "locust":
            # A malformed --metadata fails here rather than mid-sweep.
            split_metadata_flag(t)
        elif "evaluations" in t:
            # Only the locust runner judges evaluations (runner.py --test-entry).
            raise ValueError(f"test {name!r}: 'evaluations' is supported only for type locust")
        elif "observers" in t:
            # Only the locust runner starts observers (runner.py --test-entry).
            raise ValueError(f"test {name!r}: 'observers' is supported only for type locust")
        isolate_block(t)
        workers.config(t)


def _iter_alerts(test: dict[str, Any]) -> Iterable[Any]:
    for ev in test.get("evaluations") or []:
        conditions = ev.get("conditions")
        if conditions is None:
            continue
        if not isinstance(conditions, list):
            yield conditions
            continue
        for cond in conditions:
            if not isinstance(cond, dict):
                yield cond
                continue
            if "alerts" not in cond:
                continue
            alerts = cond["alerts"]
            if isinstance(alerts, list):
                yield from alerts
            else:
                yield alerts


def has_matching_alert(test: dict[str, Any], run_context: str | None) -> bool:
    """Return whether any alert in test's evaluations matches run_context; malformed entries count as matching."""
    for alert in _iter_alerts(test):
        if not isinstance(alert, dict):
            return True
        contexts = alert.get("contexts", ["*"])
        if (
            not isinstance(contexts, list)
            or not contexts
            or not all(isinstance(c, str) and c and c == c.strip() for c in contexts)
        ):
            return True
        if context_matches(contexts, run_context):
            return True
    return False


def log_alert_validation_warnings(
    tests: list[dict[str, Any]], registry: dict[str, Any]
) -> None:
    """Log warnings for test alerts referencing unregistered actions."""
    for t in tests:
        name = t.get("name")
        for alert in _iter_alerts(t):
            if not isinstance(alert, dict):
                print(
                    f"Warning: test {name!r} has malformed alert entry {alert!r}",
                    flush=True,
                )
                continue
            action = alert.get("action")
            if not isinstance(action, str) or not action:
                print(
                    f"Warning: test {name!r} alert missing valid 'action'",
                    flush=True,
                )
            elif action not in registry:
                print(
                    f"Warning: test {name!r} alert references unregistered action {action!r}",
                    flush=True,
                )


def substrate_args(test: dict[str, Any]) -> list[str]:
    """Return the ate-setup deploy ate-system arguments for a
    tests.yaml entry: its ateArgs, the fake data plane flag its isolate block
    asks for, and --sandbox-classes=<sandboxClass> so gVisor runs do not need
    write access to <BUCKET_NAME>-assets. The teardown needs no matching flag:
    delete ate-system removes the fake data plane and any SandboxConfigs
    whether or not they were installed."""
    args = [*(test.get("ateArgs") or ()), *isolate_install_args(test)]
    if not any(a == "--sandbox-classes" or a.startswith("--sandbox-classes=") for a in args):
        args.append(f"--sandbox-classes={test.get('sandboxClass', 'gvisor')}")
    return args


# ate-api-server enforces authorization, and the runner Job calls it with its
# pod certificate as BENCHMARK_RUNNER_PRINCIPAL. Each test reinstalls
# Substrate, so making the runner a bootstrap owner on every install grants it
# global owner for exactly the life of that install. kubectl-ate's principal
# stays an owner for the workload and teardown steps. The Envoy ingress router
# also requires an allowlist of client SPIFFE IDs on every install.
BENCHMARK_RUNNER_PRINCIPAL = "spiffe://cluster.local/ns/benchmarking/sa/benchmark-runner"
CLIENT_PRINCIPAL = "system:serviceaccount:ate-system:ate-client"


def deploy_substrate(ate_args: Iterable[str] = ()) -> None:
    env = {
        **os.environ,
        "ATE_API_AUTHZ_BOOTSTRAP_OWNERS": f"{CLIENT_PRINCIPAL},{BENCHMARK_RUNNER_PRINCIPAL}",
        "ATE_INGRESS_ALLOWED_SPIFFE_IDS": BENCHMARK_RUNNER_PRINCIPAL,
    }
    run(["go", "run", "./cmd/ate-setup", "deploy", "ate-system", *(str(a) for a in ate_args)], env=env)


def teardown_substrate(cluster_args: Iterable[str]) -> None:
    run_no_check(["go", "run", "./cmd/ate-setup", "delete", "ate-system", *cluster_args])


def uninstall_test_workloads(test: dict[str, Any]) -> str | None:
    """Run the type's uninstall_workloads hook. Returns the failure, if any,
    instead of raising it, so the teardown that follows and the remaining
    tests still run."""
    try:
        TYPES[test_type(test)].uninstall_workloads(test)
    except Exception as e:
        print(f"Uninstalling workloads for {test['name']} failed: {e}", flush=True)
        return f"uninstalling workloads failed: {e}"
    return None


def teardown_test_workloads(test_types: Iterable[str]) -> list[str]:
    """Run each type's teardown_workloads hook. Returns the failures instead
    of raising them, so the other types' teardowns and the remaining tests
    still run."""
    failures = []
    for t in test_types:
        try:
            TYPES[t].teardown_workloads()
        except Exception as e:
            print(f"Tearing down {t} workloads failed: {e}", flush=True)
            failures.append(f"tearing down {t} workloads failed: {e}")
    return failures


@dataclass(frozen=True)
class ConfigMapData:
    """Contents read from a runner's status ConfigMap."""

    status: dict[str, Any]
    raw_status: str
    stats_jsonl: str | None = None


def run_relpath(name: str, run_ts: int, tag: str) -> str:
    """Return the Hive-partitioned relative path for a test run.

    Keep this layout in sync with all three runners and
    benchmarking/evaluate/rundir.py's RUN_PATH.
    """
    run_date = datetime.fromtimestamp(run_ts, timezone.utc).strftime("%Y-%m-%d")
    return f"runs/{name}/run_date={run_date}/run_ts={run_ts}/run_tag={tag}"


def run_uri(dest: str | None, name: str, run_ts: int, tag: str) -> str | None:
    """Return the run's URI under dest, or None when dest is unset or empty."""
    if not dest:
        return None
    return f"{dest.rstrip('/')}/{run_relpath(name, run_ts, tag)}"


def write_run_output(run_dir: Path, cm_data: ConfigMapData) -> None:
    """Write status.json and stats.jsonl (when present) into run_dir."""
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "status.json").write_bytes(cm_data.raw_status.encode("utf-8"))
    if cm_data.stats_jsonl is not None:
        (run_dir / "stats.jsonl").write_bytes(cm_data.stats_jsonl.encode("utf-8"))


def read_status_configmap(name: str) -> ConfigMapData | None:
    """Read status.json and optional stats.jsonl from ConfigMap name in NAMESPACE, or None if absent or invalid shape; raises json.JSONDecodeError on invalid JSON."""
    r = subprocess.run(
        ["kubectl", "get", "configmap", name, "-n", NAMESPACE, "-o", "json"],
        capture_output=True,
        text=True,
        check=False,
    )
    if r.returncode != 0:
        print(
            f"Notice: could not read results ConfigMap {name}: {r.stderr.strip()}",
            flush=True,
        )
        return None
    cm = json.loads(r.stdout)
    data = cm.get("data") or {}
    raw = data.get("status.json")
    if raw is None:
        print(f"Warning: ConfigMap {name} missing status.json key", flush=True)
        return None
    parsed = json.loads(raw)
    if not isinstance(parsed, dict):
        print(f"Warning: ConfigMap {name} status.json is not a JSON object", flush=True)
        return None
    return ConfigMapData(status=parsed, raw_status=raw, stats_jsonl=data.get("stats.jsonl"))


def run_test(
    test: dict[str, Any],
    image: str,
    dest: str | None,
    commit: str,
    run_ts: int,
    manifests_dir: str = MANIFESTS_DIR,
    workload_config: dict[str, Any] | None = None,
) -> tuple[str, ConfigMapData | None]:
    name = test["name"]
    job = job_name(name, commit)
    subs = {
        "JOB_NAME": job,
        "IMAGE": image,
        "TAG": commit,
        "NAME": name,
        "RUN_TS": run_ts,
    }
    mod = TYPES[test_type(test)]
    tmpl = mod.job_tmpl(manifests_dir)
    subs.update(mod.job_subs(test, workload_config))
    flags = list(test.get("flags", []))
    # Only the locust runner knows --metadata. It keeps only the last one it
    # is given, so a test's own --metadata is folded into a single merged
    # flag; the test's keys win over the run's.
    if test_type(test) == "locust":
        flags, own = split_metadata_flag(test)
        flags += ["--metadata", json.dumps({**run_metadata(), **dataplane_metadata(test), **own})]
        # The whole entry, so runner features (such as observers or evaluations)
        # read what they need without adding a new flag per field.
        flags += ["--test-entry", json.dumps(test)]
    if dest:
        flags += ["--dest", dest]
    manifest = render_template(tmpl, subs, flags)
    wait_for_no_active_runners()
    run_no_check(
        [
            "kubectl",
            "delete",
            "configmap",
            "-n",
            NAMESPACE,
            "-l",
            "app=substrate-benchmark-runner",
            "--ignore-not-found",
        ]
    )
    print(f"Submitting Job {job}", flush=True)
    subprocess.run(
        ["kubectl", "apply", "-f", "-"], input=manifest, text=True, check=True
    )
    timeout = parse_duration_seconds(test["duration"]) + 1800
    cm_data = None
    try:
        result = wait_for_job(job, timeout)
        print(f"Job {job} result: {result}", flush=True)
        run_no_check(
            ["kubectl", "logs", f"job/{job}", "-n", NAMESPACE, "--tail=500"]
        )
        try:
            cm_data = read_status_configmap(job)
        except Exception as e:
            print(
                f"Warning: failed to parse results ConfigMap {job}: {e}",
                flush=True,
            )
    finally:
        run_no_check(
            ["kubectl", "delete", "job", job, "-n", NAMESPACE, "--ignore-not-found"]
        )
        run_no_check(
            ["kubectl", "delete", "configmap", job, "-n", NAMESPACE, "--ignore-not-found"]
        )
    return result, cm_data


def write_junit_xml(
    path: str,
    results: list[summary.TestSummary],
    classname: str = "substrate.benchmarks",
) -> None:
    total_tests = len(results)
    failures = sum(1 for item in results if item.status != "complete")
    total_time = sum(item.duration for item in results)

    testsuite = ET.Element(
        "testsuite",
        name="substrate-benchmarks",
        tests=str(total_tests),
        failures=str(failures),
        errors="0",
        time=f"{total_time:.2f}",
    )

    for item in results:
        testcase = ET.SubElement(
            testsuite,
            "testcase",
            name=item.name,
            classname=classname,
            time=f"{item.duration:.2f}",
        )
        if item.status != "complete":
            msg = item.failure_msg or f"Test failed with status: {item.status}"
            failure = ET.SubElement(
                testcase,
                "failure",
                message=msg,
            )
            failure.text = msg

    tree = ET.ElementTree(testsuite)
    ET.indent(tree, space="  ", level=0)
    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tree.write(str(out_path), encoding="utf-8", xml_declaration=True)


def main() -> None:
    args = parse_args()
    substrate_dir = args.substrate_dir or SUBSTRATE_DIR
    tests = yaml.safe_load(Path(args.tests).read_text())["tests"]
    try:
        alarm_bells = load_alarm_bells(args.alarm_bells)
        tests = select_tests(tests, args.test_name)
        print(f"Running {len(tests)} test(s)", flush=True)
        validate_and_normalize_tests(tests)
        log_alert_validation_warnings(tests, alarm_bells)
        # Checks BENCHMARK_METADATA only; cluster vars may not be set yet.
        run_metadata()
        check_env_files(tests, args, substrate_dir)
        if args.stats_query is not None:
            summary.validate_stats_query(args.stats_query)
    except (ValueError, ImportError) as e:
        sys.exit(str(e))
    if args.out:
        try:
            Path(args.out).mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryFile(dir=args.out):
                pass
        except OSError as e:
            sys.exit(f"--out {args.out}: {e}")

    # Keep a private kubeconfig for both credential discovery and existing targets.
    kubeconfig_dir = tempfile.TemporaryDirectory(prefix="orchestrator-")
    atexit.register(kubeconfig_dir.cleanup)
    kubeconfig = Path(kubeconfig_dir.name) / "kubeconfig"

    # Every run of this invocation is stored under this timestamp (runner.py
    # --run-ts), so a run finds another test's run of the invocation by it.
    run_ts = int(time.time())
    print(f"Storing runs under run_ts={run_ts}", flush=True)

    # Config-independent setup: docker, then the substrate checkout.
    wait_for_docker()
    if not args.substrate_dir:
        run(
            [
                "git",
                "clone",
                "--depth",
                "1",
                "--branch",
                args.branch,
                args.repo,
                substrate_dir,
            ]
        )
    os.chdir(substrate_dir)
    # Stubs come from the checkout, so they can only be checked now. A
    # problem fails every test that uses the stub, so stop before the loop.
    try:
        for t in tests:
            TYPES[test_type(t)].check_workloads(t)
    except ValueError as e:
        sys.exit(str(e))
    tag = build_tag(substrate_dir)
    print(f"Building {tag} from {substrate_dir}", flush=True)

    results = run_tests(tests, args, tag, run_ts, kubeconfig, alarm_bells)

    print("\n=== summary ===", flush=True)
    failed = 0
    for item in results:
        print(summary.render_status_line(item), flush=True)
        if item.status != "complete":
            failed += 1
    detail_blocks = [
        lines
        for item in results
        if (
            lines := summary.render_test_details(
                item,
                stats=not args.dest or args.stats_query is not None,
                stats_query=args.stats_query,
            )
        )
    ]
    if detail_blocks:
        print("\n=== details ===", flush=True)
        for lines in detail_blocks:
            for line in lines:
                print(line, flush=True)

    if args.junit_output:
        print(f"Writing JUnit XML report to {args.junit_output}", flush=True)
        write_junit_xml(args.junit_output, results)

    sys.exit(1 if failed else 0)


def run_tests(
    tests: list[dict[str, Any]],
    args: argparse.Namespace,
    tag: str,
    run_ts: int,
    kubeconfig: Path,
    alarm_bells: dict[str, Any],
) -> list[summary.TestSummary]:
    substrate_dir = args.substrate_dir or SUBSTRATE_DIR
    # Per-env-file caches: re-running setup for the same env file is
    # wasted work, so we track what was last set up and only redo it when
    # the env file changes (substrate images get rebuilt by ate-setup each
    # test anyway via ko). Runner images are built lazily per test type, so
    # a locust-only tests.yaml never builds the nighthawk image and vice
    # versa.
    last_env_file = None
    target_env: dict[str, str] = {}
    images: dict[str, str] = {}
    results: list[summary.TestSummary] = []

    for i, test in enumerate(tests):
        env_file = env_file_for(test, args)
        print(
            f"\n=== test {i + 1}/{len(tests)}: {test['name']} (env file {env_file}) ===",
            flush=True,
        )

        try:
            try:
                apply_env_file(env_file, substrate_dir)
                parse_target_cluster_env()
                if env_file != last_env_file:
                    # Invalidate the previous selection before prepare can
                    # replace the private kubeconfig, even if prepare fails.
                    last_env_file = None
                    target_env = prepare_target_cluster(
                        kubeconfig, configure_docker=not args.substrate_dir
                    )
                    images = {}
                    last_env_file = env_file
            except (OSError, RuntimeError, ValueError, subprocess.CalledProcessError) as e:
                print(f"Failed to prepare env file {env_file}: {e}", flush=True)
                results.append(
                    summary.TestSummary(
                        name=test["name"],
                        status="config-error",
                        duration=0.0,
                        tag=tag,
                        failure_msg=str(e),
                        ran=False,
                    )
                )
                continue

            os.environ.update(target_env)
            # Subprocesses inherit the sourced settings and pinned kubeconfig.
            # A second source could replace the target for workload cleanup.
            os.environ["NO_DEV_ENV"] = "1"
            cluster_args = [
                "--kubeconfig", target_env["KUBECONFIG"],
                "--context", target_env["KUBECTL_CONTEXT"],
            ]
            ttype = test_type(test)
            if ttype not in images:
                images[ttype] = TYPES[ttype].build_image(tag)

            # Idempotent sweep before anything else: a previous CronJob
            # fire that crashed mid-test (or any other process that left
            # state behind) would otherwise leak its substrate + workloads
            # into this run. The sweperf sweep deletes its templates through
            # the API, which also removes their golden snapshots; deleting
            # Substrate would leave them behind. All teardowns use
            # --ignore-not-found, so this is cheap on a clean cluster. A
            # test run on a cluster the sweep couldn't clean can't be
            # trusted, so it is skipped.
            sweep_failures = sweep_all_workloads() + teardown_test_workloads(TYPES)
            teardown_substrate(cluster_args)
            if sweep_failures:
                results.append(
                    summary.TestSummary(
                        name=test["name"],
                        status="sweep-error",
                        duration=0.0,
                        tag=tag,
                        failure_msg="; ".join(["not run", *sweep_failures]),
                        ran=False,
                    )
                )
                continue

            status = "error"
            failure_msg = None
            cm_data: ConfigMapData | None = None
            ran = False
            out_failure = None
            written_out_dir = None
            start_time = time.time()
            try:
                deploy_substrate([*substrate_args(test), *cluster_args])
                TYPES[ttype].pre_test(test)
                workload_config = TYPES[ttype].workloads(test) or {}
                try:
                    ran = True
                    status, cm_data = run_test(
                        test,
                        images[ttype],
                        args.dest,
                        tag,
                        run_ts,
                        args.manifests_dir,
                        workload_config=workload_config,
                    )
                    if status != "complete":
                        failure_msg = f"Test finished with status: {status}"
                    elif cm_data is None:
                        status = "missing-status"
                        failure_msg = "Runner completed without writing results ConfigMap"
                    if args.out and cm_data is not None:
                        run_out_dir = Path(args.out) / run_relpath(test["name"], run_ts, tag)
                        try:
                            write_run_output(run_out_dir, cm_data)
                            written_out_dir = str(run_out_dir)
                        except Exception as e:
                            print(f"Failed to write output for {test['name']}: {e}", flush=True)
                            out_failure = f"writing output failed: {e}"
                except Exception as e:
                    print(f"Test {test['name']} crashed: {e}", flush=True)
                    failure_msg = str(e)
            except Exception as e:
                print(f"Test {test['name']} setup failed: {e}", flush=True)
                failure_msg = str(e)
            finally:
                # Always tear down, even if deploy or run failed, so the
                # next test (and the next CronJob fire) starts clean.
                uninstall_failure = uninstall_test_workloads(test)
                if uninstall_failure:
                    # Retry through every workload's sweep while the control
                    # plane is still up; teardown_substrate removes it.
                    sweep_all_workloads()
                teardown_failures = teardown_test_workloads([ttype])
                teardown_substrate(cluster_args)

            # A failed uninstall or teardown can leave state behind, such as
            # templates and their snapshots. A failed --out write leaves local
            # results missing, so any of these failures marks the test failed
            # alongside any earlier error.
            failures = [m for m in [uninstall_failure, *teardown_failures, out_failure] if m]
            if failures:
                status = "error" if status == "complete" else status
                failure_msg = "; ".join(m for m in [failure_msg, *failures] if m)

            if cm_data is not None:
                status_data = cm_data.status
                eval_error = status_data.get("evaluation_error")
                if eval_error:
                    print(
                        f"Warning: evaluations failed to run for {test['name']}: {eval_error}",
                        flush=True,
                    )
                    if has_matching_alert(test, args.context):
                        err_msg = f"Evaluation error: {eval_error}"
                        if status == "complete":
                            status = "evaluation-error"
                            failure_msg = err_msg
                        else:
                            failure_msg = f"{failure_msg}; {err_msg}"
                alert_errors = dispatch_alerts(
                    status_data.get("alerts") or [], args.context, alarm_bells
                )
                if alert_errors:
                    joined = "; ".join(alert_errors)
                    if status == "complete":
                        status = "alert-failed"
                        failure_msg = f"Alerts failed: {joined}"
                    else:
                        failure_msg = f"{failure_msg}; Alerts failed: {joined}"
            duration = time.time() - start_time
            results.append(
                summary.TestSummary(
                    name=test["name"],
                    status=status,
                    duration=duration,
                    tag=tag,
                    failure_msg=failure_msg,
                    stats_jsonl=cm_data.stats_jsonl if cm_data is not None else None,
                    out_dir=written_out_dir,
                    uri=run_uri(args.dest, test["name"], run_ts, tag) if ran else None,
                    ran=ran,
                )
            )
        finally:
            # Drop the copied .ate-dev-env.sh so the next test cannot
            # accidentally inherit this one's cluster/project if the next
            # apply_env_file fails partway through.
            clear_env_file(env_file, substrate_dir)

    return results


if __name__ == "__main__":
    main()
