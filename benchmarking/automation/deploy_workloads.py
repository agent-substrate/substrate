#!/usr/bin/env python3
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

"""Manual dev CLI for deploying and tearing down benchmark workers and ActorTemplates.

Reuses workers.py and workloads/ so manual dev runs share the orchestrator's
sizing, template rendering, ko image resolution, and golden-snapshot wait logic.
Run via benchmarking/deploy_workloads.sh so .ate-dev-env.sh and the Python venv
are loaded automatically.
"""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import actortemplates
import util
import workers
import workloads
from workloads import ate_env, glutton

REPO_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_DEV_TEMPLATES = (
    "sleep",
    "glutton",
    "glutton-durdir-data",
    "glutton-durdir-full",
)

_ENV_TO_ISOLATE_KEY = {env: key for key, env in util.ISOLATE_TUNING.items()}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="deploy_workloads.sh",
        description="Deploy or delete benchmark WorkerPool and ActorTemplates.",
    )
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument(
        "--deploy",
        action="store_true",
        help="Deploy the benchmark WorkerPool and selected ActorTemplates.",
    )
    action.add_argument(
        "--delete",
        action="store_true",
        help="Delete benchmark ActorTemplates and tear down the WorkerPool.",
    )
    parser.add_argument(
        "--worker-count",
        type=int,
        default=1,
        help="Number of WorkerPool replicas (default: 1).",
    )
    parser.add_argument(
        "--sandbox-class",
        choices=workers.SANDBOX_CLASSES,
        default="gvisor",
        help="Sandbox runtime for the WorkerPool: gvisor | microvm (default: gvisor).",
    )
    parser.add_argument(
        "--actor-memory",
        default=None,
        help=(
            f"Memory limit for benchmark ActorTemplates (default: {glutton.DEFAULT_ACTOR_MEMORY} "
            "for glutton/ate-env, template default 4Gi for sweperf)."
        ),
    )
    parser.add_argument(
        "--actor-cpu",
        default=glutton.DEFAULT_ACTOR_CPU,
        help=f"CPU limit for benchmark ActorTemplates (default: {glutton.DEFAULT_ACTOR_CPU}).",
    )
    parser.add_argument(
        "--worker-memory",
        default="",
        help="Memory request and limit for each WorkerPool pod (default: unset).",
    )
    parser.add_argument(
        "--worker-resources",
        default="",
        help="Requests and limits for each WorkerPool pod as JSON. Excludes --worker-memory.",
    )
    parser.add_argument(
        "--worker-node-affinity",
        default="",
        help="Node affinity for WorkerPool pods as JSON.",
    )
    parser.add_argument(
        "--external-volume-class",
        default=None,
        help="ExternalVolumeClass for glutton-storage; setting it includes glutton-storage in defaults. Env: EXTERNAL_VOLUME_CLASS.",
    )
    parser.add_argument(
        "--ate-env-image",
        default=None,
        help="Guest image for ate-env; setting it includes ate-env in defaults. Env: ATE_ENV_IMAGE.",
    )
    parser.add_argument(
        "--otlp-endpoint",
        default="",
        help="OTLP endpoint for instrumented actor containers (default: ate-otel-config ConfigMap).",
    )
    parser.add_argument(
        "--wait-timeout",
        type=int,
        default=workers.DEFAULT_WAIT_TIMEOUT_SECS,
        help=f"Timeout in whole seconds for worker and snapshot readiness (default: {workers.DEFAULT_WAIT_TIMEOUT_SECS}).",
    )
    parser.add_argument(
        "--fake-atelet-env",
        action="append",
        default=[],
        metavar="NAME=VALUE",
        help="Tune fake-atelet on a --fake-data-plane install, e.g. FAKE_ATELET_DELAY=500ms. Repeatable.",
    )
    parser.add_argument(
        "--template",
        action="append",
        dest="templates",
        default=None,
        metavar="NAME",
        help=(
            "ActorTemplate to deploy or delete (repeatable). "
            "Overrides WORKLOAD_TEMPLATES and the default set."
        ),
    )
    return parser


def _parse_json_object(raw: str, flag: str) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as e:
        raise ValueError(f"{flag} must be valid JSON: {e}") from None
    if not isinstance(parsed, dict):
        raise ValueError(f"{flag} must be a JSON object, got {type(parsed).__name__}")
    return parsed


def _parse_fake_atelet_env(entries: list[str]) -> dict[str, Any]:
    """Convert repeatable FAKE_ATELET_<FLAG>=VALUE flags into a workers isolate block."""
    isolate: dict[str, Any] = {}
    for entry in entries:
        if "=" not in entry:
            raise ValueError(
                f"--fake-atelet-env must be FAKE_ATELET_<FLAG>=VALUE, such as FAKE_ATELET_DELAY=500ms, got {entry!r}"
            )
        name, value = entry.split("=", 1)
        if name not in _ENV_TO_ISOLATE_KEY or not value:
            known = ", ".join(sorted(_ENV_TO_ISOLATE_KEY))
            raise ValueError(
                f"--fake-atelet-env unknown or empty entry {entry!r} (supported keys: {known})"
            )
        key = _ENV_TO_ISOLATE_KEY[name]
        if key == "mintActorCertificate":
            if value == "true":
                isolate[key] = True
            elif value == "false":
                isolate[key] = False
            else:
                raise ValueError(f"--fake-atelet-env {name} must be true or false, got {value!r}")
        else:
            isolate[key] = value
    return isolate


def _worker_test(args: argparse.Namespace) -> dict[str, Any]:
    test: dict[str, Any] = {
        "name": "deploy_workloads",
        "workerCount": args.worker_count,
        "sandboxClass": args.sandbox_class,
        "workerWaitTimeout": args.wait_timeout,
    }
    if args.worker_memory:
        test["workerMemory"] = args.worker_memory
    if args.worker_resources:
        test["workerResources"] = _parse_json_object(args.worker_resources, "--worker-resources")
    if args.worker_node_affinity:
        test["workerNodeAffinity"] = _parse_json_object(
            args.worker_node_affinity, "--worker-node-affinity"
        )
    if args.fake_atelet_env:
        test["isolate"] = _parse_fake_atelet_env(args.fake_atelet_env)
    return test


def _selected_templates(
    args: argparse.Namespace,
    env: dict[str, str],
    external_volume_class: str,
    ate_env_image: str,
) -> tuple[list[str], bool]:
    """Return (template_names, explicit). explicit is True when the caller
    selected specific templates via --template or WORKLOAD_TEMPLATES."""
    if args.templates:
        names: list[str] = []
        for item in args.templates:
            names.extend(item.split())
        if not names:
            raise ValueError("--template must name at least one ActorTemplate")
        return list(dict.fromkeys(names)), True
    raw_env = env.get("WORKLOAD_TEMPLATES", "").strip()
    if raw_env:
        return list(dict.fromkeys(raw_env.split())), True
    defaults = list(DEFAULT_DEV_TEMPLATES)
    if external_volume_class:
        defaults.append("glutton-storage")
    if ate_env_image:
        defaults.append(ate_env.TEMPLATE_NAME)
    return defaults, False


def _workload_entries(
    template_names: list[str],
    args: argparse.Namespace,
    *,
    external_volume_class: str,
    ate_env_image: str,
    deploy: bool,
) -> list[tuple[str, dict[str, Any]]]:
    """Map ActorTemplate names to (workload_name, config) pairs for workloads.resolve."""
    glutton_templates: list[str] = []
    include_ate_env = False
    sweperf_tasks: list[str] = []
    for name in template_names:
        if name in glutton.TEMPLATES:
            glutton_templates.append(name)
        elif name == ate_env.TEMPLATE_NAME:
            include_ate_env = True
        elif name.startswith("sweperf-"):
            task = name.removeprefix("sweperf-")
            if not task:
                raise ValueError(f"unknown template {name!r}")
            if any(c in task for c in "*?["):
                raise ValueError(f"--template takes exact sweperf-<task> names, not globs: {name!r}")
            sweperf_tasks.append(task)
        else:
            known = list(glutton.TEMPLATES) + [ate_env.TEMPLATE_NAME, "sweperf-<task>"]
            raise ValueError(f"unknown template {name!r} (want one of {known})")

    entries: list[tuple[str, dict[str, Any]]] = []
    actor_memory = args.actor_memory if args.actor_memory is not None else glutton.DEFAULT_ACTOR_MEMORY
    if glutton_templates:
        if deploy and "glutton-storage" in glutton_templates and not external_volume_class:
            raise ValueError("the glutton-storage template needs --external-volume-class or EXTERNAL_VOLUME_CLASS")
        cfg: dict[str, Any] = {
            "templates": glutton_templates,
            "actorMemory": actor_memory,
            "actorCPU": args.actor_cpu,
            "workerWaitTimeout": args.wait_timeout,
        }
        if args.otlp_endpoint:
            cfg["otlpEndpoint"] = args.otlp_endpoint
        if external_volume_class:
            cfg["externalVolumeClass"] = external_volume_class
        entries.append(("glutton", cfg))
    if include_ate_env:
        if deploy and not ate_env_image:
            raise ValueError("the ate-env template needs --ate-env-image or ATE_ENV_IMAGE")
        cfg = {
            "actorMemory": actor_memory,
            "actorCPU": args.actor_cpu,
            "workerWaitTimeout": args.wait_timeout,
        }
        if ate_env_image:
            cfg["image"] = ate_env_image
        entries.append(("ate_env", cfg))
    if sweperf_tasks:
        cfg = {
            "tasks": sweperf_tasks,
            # Stand-in for sweperf.tasks() validation; the dev CLI does not run the boomer client.
            "template": f"sweperf-{sweperf_tasks[0]}",
            "workerWaitTimeout": args.wait_timeout,
        }
        if args.actor_memory is not None:
            cfg["actorMemory"] = args.actor_memory
        entries.append(("sweperf", cfg))
    return entries


def run_cli(argv: list[str] | None = None, *, env: dict[str, str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    environ = os.environ if env is None else env

    external_volume_class = (
        args.external_volume_class
        if args.external_volume_class is not None
        else environ.get("EXTERNAL_VOLUME_CLASS", "")
    )
    ate_env_image = (
        args.ate_env_image
        if args.ate_env_image is not None
        else environ.get("ATE_ENV_IMAGE", "")
    )

    if args.deploy:
        if environ.get("STORAGE_CLASS_NAME"):
            raise ValueError(
                "STORAGE_CLASS_NAME was renamed to EXTERNAL_VOLUME_CLASS; "
                "unset STORAGE_CLASS_NAME and set EXTERNAL_VOLUME_CLASS instead."
            )
        worker_test = _worker_test(args)
        workers.config(worker_test)
        template_names, _ = _selected_templates(args, environ, external_volume_class, ate_env_image)
        entries = _workload_entries(
            template_names,
            args,
            external_volume_class=external_volume_class,
            ate_env_image=ate_env_image,
            deploy=True,
        )
        resolved = workloads.resolve(entries)
        try:
            workers.install(worker_test)
        except workers.FakeDataPlaneRequiredError:
            raise RuntimeError("--fake-atelet-env needs substrate installed with --fake-data-plane") from None
        for module, cfg in resolved:
            module.install(cfg)
        return 0

    # --delete
    template_names, explicit = _selected_templates(args, environ, external_volume_class, ate_env_image)
    failures: list[str] = []
    if explicit:
        entries = _workload_entries(
            template_names,
            args,
            external_volume_class=external_volume_class,
            ate_env_image=ate_env_image,
            deploy=False,
        )
        resolved = workloads.resolve(entries)
        for (name, _), (module, cfg) in zip(entries, resolved):
            try:
                module.uninstall(cfg)
            except Exception as e:
                print(f"Uninstalling workload {name!r} failed: {e}", flush=True)
                failures.append(f"uninstalling workload {name!r} failed: {e}")
    else:
        failures = workloads.sweep_all()
    actortemplates.delete_atespace()
    workers.teardown()
    if failures:
        raise RuntimeError("; ".join(failures))
    return 0


def main(argv: list[str] | None = None) -> int:
    os.chdir(REPO_ROOT)
    try:
        return run_cli(argv)
    except (ValueError, RuntimeError, subprocess.CalledProcessError) as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
