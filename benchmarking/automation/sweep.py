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

"""Orchestrator-driven adaptive user-count sweep.

Runs a tests.yaml entry with a `sweep:` block as a sequence of ordinary
orchestrator runner Jobs: doubling `-u` from `sweep.start` up to `users`,
then binary-searching the bracket until `high - low <= sweep.resolution` or
the entry's `duration` budget runs out. Step pass/fail is controlled by
evaluations firing sweep-control AlarmBell plugins (built-in `fail_step`),
which raise exceptions (`StepFailure`, `SweepAbort`) to direct the search.
On completion, the highest passing step's artifacts are promoted to the
canonical run path with `density_step_*` and `density_limit` rows appended
to `stats.jsonl`.
"""

import argparse
import copy
import json
import math
import os
import shutil
import subprocess
import tempfile
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from alerts import (
    AlarmBell,
    StepFailure,
    SweepAbort,
    context_matches,
    iter_test_alerts,
    load_alarm_bells,
)
from util import parse_duration_seconds

DEFAULT_START = 8
DEFAULT_RESOLUTION = 8
DEFAULT_CLEANUP = "full"
DEFAULT_SPAWN_RATE = 1.0
ALLOWED_CLEANUP_MODES = ("full", "on_fail", "none")
ALLOWED_SWEEP_KEYS = frozenset({"start", "resolution", "stepDuration", "cleanup"})


class _FlagParser(argparse.ArgumentParser):
    """Non-exiting parser for reading sweep-relevant entries from test['flags']."""

    def error(self, message: str) -> None:
        raise ValueError(message)


_SWEEP_FLAG_PARSER = _FlagParser(add_help=False, allow_abbrev=False)
for _opts, _dest in (
    (("-u", "--users"), "conflict_users"),
    (("-t", "--run-time"), "conflict_time"),
    (("--staging-subdir",), "conflict_subdir"),
    (("-r", "--spawn-rate"), "spawn_rate"),
):
    _SWEEP_FLAG_PARSER.add_argument(*_opts, dest=_dest, default=None)


@dataclass(frozen=True)
class StepRecord:
    index: int
    users: int
    subdir: str
    passed: bool
    failure_reason: str | None
    duration_s: float
    est_duration_s: float


def _require_pos_int(value: Any, label: str) -> int:
    if not (isinstance(value, int) and not isinstance(value, bool) and value >= 1):
        raise ValueError(f"{label} must be a positive integer")
    return value


def _is_sweep_control_bell(bell: Any) -> bool:
    return bool(bell is not None and getattr(bell, "sweep_control", False))


def _sweep_control_actions(
    alarm_bells: Mapping[str, type[AlarmBell]] | None = None,
) -> set[str]:
    registry = alarm_bells if alarm_bells is not None else load_alarm_bells()
    return {action for action, bell in registry.items() if _is_sweep_control_bell(bell)}


def _parse_sweep_flags(flags: Iterable[Any], test_name: Any) -> float:
    """Validate sweep-relevant flags and return `spawn_rate`."""
    try:
        ns, _ = _SWEEP_FLAG_PARSER.parse_known_args([str(f) for f in flags])
    except ValueError as e:
        raise ValueError(f"test {test_name!r}: invalid flags: {e}") from None

    for attr, label in (
        ("conflict_users", "-u/--users"),
        ("conflict_time", "-t/--run-time"),
        ("conflict_subdir", "--staging-subdir"),
    ):
        if getattr(ns, attr) is not None:
            raise ValueError(
                f"test {test_name!r}: flag {label!r} cannot be set in flags for a sweep test"
            )

    if ns.spawn_rate is None:
        return DEFAULT_SPAWN_RATE
    try:
        spawn_rate = float(ns.spawn_rate)
    except ValueError:
        raise ValueError(
            f"test {test_name!r}: invalid --spawn-rate / -r value {ns.spawn_rate!r}"
        ) from None
    if not (spawn_rate > 0 and math.isfinite(spawn_rate)):
        raise ValueError(
            f"test {test_name!r}: --spawn-rate / -r must be a finite positive number, got {ns.spawn_rate!r}"
        )
    return spawn_rate


def validate_non_sweep_alerts(
    test: Mapping[str, Any],
    alarm_bells: Mapping[str, type[AlarmBell]] | None = None,
) -> None:
    """Reject sweep-control actions (like fail_step) on tests without a sweep block."""
    sweep_actions = _sweep_control_actions(alarm_bells)
    for alert in iter_test_alerts(test):
        if isinstance(alert, dict) and alert.get("action") in sweep_actions:
            raise ValueError(
                f"test {test.get('name')!r}: sweep-control alert action {alert['action']!r} "
                "is only valid on tests with a 'sweep' block"
            )


def validate(
    test: Mapping[str, Any],
    alarm_bells: Mapping[str, type[AlarmBell]] | None = None,
    run_context: str | None = None,
) -> None:
    """Validate a test entry's `sweep:` block (ValueError on misconfiguration)."""
    name = test.get("name")
    if test.get("type") != "locust":
        raise ValueError(f"test {name!r}: 'sweep' is supported only for type locust")
    cfg = test.get("sweep")
    if not isinstance(cfg, dict):
        raise ValueError(f"test {name!r}: 'sweep' must be a mapping")
    unknown = sorted(set(cfg) - ALLOWED_SWEEP_KEYS, key=str)
    if unknown:
        allowed = ", ".join(sorted(ALLOWED_SWEEP_KEYS))
        raise ValueError(
            f"test {name!r}: sweep has unknown key {unknown[0]!r}; allowed keys are {allowed}"
        )
    if "stepDuration" not in cfg or not isinstance(cfg["stepDuration"], str):
        raise ValueError(f"test {name!r}: sweep requires a string 'stepDuration'")
    try:
        step_s = parse_duration_seconds(cfg["stepDuration"])
        budget_s = parse_duration_seconds(str(test["duration"]))
    except ValueError as e:
        raise ValueError(f"test {name!r}: invalid duration: {e}") from None
    if step_s <= 0:
        raise ValueError(f"test {name!r}: sweep.stepDuration must be positive")

    max_users = _require_pos_int(test["users"], f"test {name!r}: users")
    start = _require_pos_int(cfg.get("start", DEFAULT_START), f"test {name!r}: sweep.start")
    if start > max_users:
        raise ValueError(f"test {name!r}: sweep.start ({start}) must be <= users ({max_users})")
    _require_pos_int(cfg.get("resolution", DEFAULT_RESOLUTION), f"test {name!r}: sweep.resolution")

    cleanup = cfg.get("cleanup", DEFAULT_CLEANUP)
    if not isinstance(cleanup, str) or cleanup not in ALLOWED_CLEANUP_MODES:
        raise ValueError(
            f"test {name!r}: sweep.cleanup must be one of {list(ALLOWED_CLEANUP_MODES)}, got {cleanup!r}"
        )

    files = [p.strip() for p in str(test.get("file", "")).split(",") if p.strip()]
    if any(os.path.basename(os.path.dirname(p)) == "shapes" for p in files):
        raise ValueError(
            f"test {name!r}: sweep cannot be combined with a LoadTestShape in 'file' ({test['file']!r})"
        )

    spawn_rate = _parse_sweep_flags(test.get("flags") or (), name)
    start_step_s = step_s + math.ceil(start / spawn_rate)
    if start_step_s > budget_s:
        raise ValueError(
            f"test {name!r}: first step duration with ramp ({start_step_s}s) exceeds test duration ({test['duration']})"
        )

    sweep_actions = _sweep_control_actions(alarm_bells)
    sweep_alerts = [
        a for a in iter_test_alerts(test) if isinstance(a, dict) and a.get("action") in sweep_actions
    ]
    if not sweep_alerts:
        actions_str = ", ".join(sorted(sweep_actions))
        raise ValueError(
            f"test {name!r}: sweep requires at least one evaluation condition with a sweep-control action ({actions_str})"
        )
    if not any(
        isinstance(a.get("contexts", ["*"]), list)
        and context_matches(a.get("contexts", ["*"]), run_context)
        for a in sweep_alerts
    ):
        raise ValueError(
            f"test {name!r}: no sweep-control alert matches execution context {run_context!r}"
        )


def step_duration_with_ramp_s(test: Mapping[str, Any], step_users: int) -> int:
    """Steady-state stepDuration extended by ceil(step_users / spawn_rate)."""
    step_s = parse_duration_seconds(str(test["sweep"]["stepDuration"]))
    spawn_rate = _parse_sweep_flags(test.get("flags") or (), test.get("name"))
    return step_s + math.ceil(step_users / spawn_rate)


def build_step_test(test: Mapping[str, Any], step_users: int, subdir: str) -> dict[str, Any]:
    """Return a plain locust test entry configured for one sweep step."""
    step_test = copy.deepcopy(dict(test))
    step_test.pop("sweep", None)
    step_test["users"] = step_users
    step_test["duration"] = f"{step_duration_with_ramp_s(test, step_users)}s"
    step_test["flags"] = [*list(step_test.get("flags") or []), "--staging-subdir", subdir]
    return step_test


def classify_step(
    job_status: str,
    status_data: dict[str, Any] | None,
    failure_msg: str | None,
    run_context: str | None,
    alarm_bells: Mapping[str, type[AlarmBell]] | None = None,
) -> tuple[str, str | None, list[dict[str, Any]]]:
    """Classify a step outcome as 'pass', 'fail', or 'abort'.

    Invokes matching sweep-control AlarmBell plugins via Act():
      - StepFailure -> 'fail' (bisect down)
      - SweepAbort or unexpected exception -> 'abort'
      - status == 'invalid' on a sweep-control alert -> 'abort'
    Non-sweep-control alerts are returned to be dispatched only for the promoted step.
    """
    if job_status != "complete":
        return "abort", failure_msg or f"step finished with status: {job_status}", []
    if status_data is None:
        return "abort", failure_msg or "Runner completed without writing results ConfigMap", []
    if failure_msg:
        return "abort", failure_msg, []
    if eval_error := status_data.get("evaluation_error"):
        return "abort", f"evaluation error: {eval_error}", []

    registry = alarm_bells if alarm_bells is not None else load_alarm_bells()
    other_alerts: list[dict[str, Any]] = []
    step_failures: list[str] = []
    abort_reasons: list[str] = []

    for alert in status_data.get("alerts") or []:
        action = alert.get("action")
        bell = registry.get(action) if isinstance(action, str) else None
        if not _is_sweep_control_bell(bell):
            other_alerts.append(alert)
            continue
        if not context_matches(alert.get("contexts") or ["*"], run_context):
            continue
        loc = f"{alert.get('evaluation')}/{alert.get('condition')}"
        msg = str(alert.get("message", ""))
        if alert.get("status") == "invalid":
            abort_reasons.append(f"invalid gating evaluation: {loc}: {msg}")
            continue
        try:
            bell.Act(msg, alert.get("config"))
        except StepFailure as exc:
            step_failures.append(f"{loc}: {exc}")
        except SweepAbort as exc:
            abort_reasons.append(f"{loc}: {exc}")
        except (Exception, SystemExit) as exc:
            abort_reasons.append(f"{loc} ({action}): {exc}")

    if abort_reasons:
        return "abort", "; ".join(abort_reasons), []
    if step_failures:
        return "fail", "; ".join(step_failures), other_alerts
    return "pass", None, other_alerts


def run_prefix_uri(dest: str, test_name: str, run_ts: int, tag: str, *, root: str = "runs") -> str:
    stored_at = datetime.fromtimestamp(run_ts, timezone.utc)
    return (
        f"{dest.rstrip('/')}/{root}/{test_name}"
        f"/run_date={stored_at.strftime('%Y-%m-%d')}/run_ts={int(stored_at.timestamp())}"
        f"/run_tag={tag}"
    )


def build_summary_rows(
    *,
    test_name: str,
    tag: str,
    data_ts: str,
    steps: list[StepRecord],
    max_users: int,
    first_failed_users: int | None,
    ceiling_reached: bool,
    converged: bool,
    stop_reason: str | None,
    abort_reason: str | None,
    failure_reason: str | None,
) -> list[dict[str, Any]]:
    rows = [
        {
            "timestamp": data_ts,
            "tag": tag,
            "test_name": test_name,
            "metric": f"density_step_{s.index:03d}",
            "measurements": {
                "users": str(s.users),
                "passed": "true" if s.passed else "false",
                "failure_reason": s.failure_reason,
                "duration_s": f"{s.duration_s:.1f}",
                "subdir": s.subdir,
            },
        }
        for s in steps
    ]
    rows.append(
        {
            "timestamp": data_ts,
            "tag": tag,
            "test_name": test_name,
            "metric": "density_limit",
            "measurements": {
                "max_users": str(max_users),
                "first_failed_users": (
                    str(first_failed_users) if first_failed_users is not None else None
                ),
                "steps_run": str(len(steps)),
                "ceiling_reached": "true" if ceiling_reached else "false",
                "converged": "true" if converged else "false",
                "stop_reason": stop_reason,
                "abort_reason": abort_reason,
                "failure_reason": failure_reason,
            },
        }
    )
    return rows


def _non_empty_lines(path: Path) -> list[str]:
    return [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def _copy_local_winner(staging_dir: Path, run_dir: Path, winner_subdir: str) -> list[str]:
    src_dir = staging_dir / winner_subdir
    if not src_dir.is_dir():
        return []
    for src in sorted(p for p in src_dir.rglob("*") if p.is_file()):
        rel = src.relative_to(src_dir)
        if rel.as_posix() in ("stats.jsonl", "status.json"):
            continue
        dst = run_dir / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
    winner_stats = src_dir / "stats.jsonl"
    return _non_empty_lines(winner_stats) if winner_stats.is_file() else []


def _copy_gcs_winner(staging_prefix: str, run_prefix: str, winner_subdir: str, tmp: Path) -> list[str]:
    src_prefix = f"{staging_prefix}/{winner_subdir}"
    ls = subprocess.run(
        ["gcloud", "storage", "ls", f"{src_prefix}/**"],
        capture_output=True,
        text=True,
        check=False,
    )
    if ls.returncode != 0:
        raise RuntimeError(f"gcloud storage ls failed for {src_prefix}: {ls.stderr.strip()}")
    objects = list(
        dict.fromkeys(
            line.strip()
            for line in ls.stdout.splitlines()
            if line.strip()
            and not line.strip().endswith((":", "/"))
            and line.strip().startswith(src_prefix + "/")
        )
    )
    if not objects:
        raise RuntimeError(f"no winning step artifacts found under {src_prefix}/")
    stats_lines: list[str] = []
    for obj in objects:
        rel = obj.removeprefix(src_prefix + "/")
        if rel == "status.json":
            continue
        if rel == "stats.jsonl":
            local_stats = tmp / "winner_stats.jsonl"
            subprocess.run(["gcloud", "storage", "cp", obj, str(local_stats)], check=True)
            stats_lines = _non_empty_lines(local_stats)
            continue
        subprocess.run(["gcloud", "storage", "cp", obj, f"{run_prefix}/{rel}"], check=True)
    return stats_lines


def promote_results(
    *,
    dest: str,
    test_name: str,
    run_ts: int,
    tag: str,
    winner_subdir: str | None,
    summary_rows: list[dict[str, Any]],
    status_payload: dict[str, Any],
) -> str:
    """Promote the winning step's artifacts from staging/ to runs/ and append summary rows."""
    prefix = run_prefix_uri(dest, test_name, run_ts, tag)
    staging_prefix = run_prefix_uri(dest, test_name, run_ts, tag, root="staging")
    if prefix.startswith("gs://"):
        with tempfile.TemporaryDirectory(prefix="sweep-promote-") as td:
            tmp = Path(td)
            stats_lines = (
                _copy_gcs_winner(staging_prefix, prefix, winner_subdir, tmp)
                if winner_subdir
                else []
            )
            stats_lines.extend(json.dumps(r) for r in summary_rows)
            for name, content in (
                ("stats.jsonl", "\n".join(stats_lines) + "\n"),
                # Upload status.json last so readers see the complete promoted stats.jsonl.
                ("status.json", json.dumps(status_payload, indent=2) + "\n"),
            ):
                p = tmp / name
                p.write_text(content, encoding="utf-8")
                subprocess.run(["gcloud", "storage", "cp", str(p), f"{prefix}/{name}"], check=True)
    else:
        run_dir = Path(prefix)
        run_dir.mkdir(parents=True, exist_ok=True)
        stats_lines = (
            _copy_local_winner(Path(staging_prefix), run_dir, winner_subdir)
            if winner_subdir
            else []
        )
        stats_lines.extend(json.dumps(r) for r in summary_rows)
        (run_dir / "stats.jsonl").write_text("\n".join(stats_lines) + "\n", encoding="utf-8")
        (run_dir / "status.json").write_text(
            json.dumps(status_payload, indent=2) + "\n", encoding="utf-8"
        )
    return prefix


def _safe_teardown(
    teardown: Callable[[dict[str, Any]], str | None],
    step_test: dict[str, Any],
) -> str | None:
    try:
        return teardown(step_test)
    except Exception as exc:
        print(f"[sweep] Teardown raised unexpected error: {exc}", flush=True)
        return f"teardown crashed: {exc}"


def _next_users(
    low: int | None, high: int | None, resolution: int, max_cap: int
) -> tuple[int | None, bool]:
    """Return `(next_users, ceiling_reached)`; `next_users=None` means converged."""
    if low is None:
        return None, False
    if high is None:
        return (None, True) if low >= max_cap else (min(low * 2, max_cap), False)
    if high - low <= resolution:
        return None, False
    nxt = (low + high) // 2
    return (nxt, False) if low < nxt < high else (None, False)


def run_sweep(
    test: Mapping[str, Any],
    *,
    deploy: Callable[[dict[str, Any]], None],
    run_job: Callable[[dict[str, Any]], tuple[str, dict[str, Any] | None, str | None]],
    teardown: Callable[[dict[str, Any]], str | None],
    dest: str,
    tag: str,
    run_ts: int,
    run_context: str | None,
    alarm_bells: Mapping[str, type[AlarmBell]] | None = None,
    clock: Callable[[], float] = time.time,
    promoter: Callable[..., str] = promote_results,
) -> tuple[str, dict[str, Any] | None, str | None]:
    """Run an adaptive doubling + binary search sweep over `users`.

    Returns (status, promoted_status_data, failure_msg).
    """
    cfg = test["sweep"]
    start_users = cfg.get("start", DEFAULT_START)
    resolution = cfg.get("resolution", DEFAULT_RESOLUTION)
    cleanup_mode = cfg.get("cleanup", DEFAULT_CLEANUP)
    max_cap = int(test["users"])
    budget_s = parse_duration_seconds(str(test["duration"]))

    sweep_start = clock()
    steps: list[StepRecord] = []
    low: int | None = None
    high: int | None = None
    winner: StepRecord | None = None
    winner_status: dict[str, Any] | None = None
    winner_alerts: list[dict[str, Any]] = []
    step1_alerts: list[dict[str, Any]] = []
    first_failed_users: int | None = None
    failure_reason: str | None = None
    ceiling_reached = False
    converged = False
    stop_reason: str | None = None
    abort_reason: str | None = None

    deployed = False
    deployed_test: dict[str, Any] | None = None
    final_teardown_err: str | None = None

    u = start_users
    try:
        while True:
            est_step_s = step_duration_with_ramp_s(test, u)
            if steps:
                max_overhead = max(max(0.0, s.duration_s - s.est_duration_s) for s in steps)
                projected_s = est_step_s + max_overhead
                if (clock() - sweep_start) + projected_s > budget_s:
                    stop_reason = "budget exhausted"
                    print(
                        f"[sweep] Stopping before u={u}: wall-clock budget {budget_s}s exhausted "
                        f"(projected step {projected_s:.0f}s)",
                        flush=True,
                    )
                    break

            step_idx = len(steps) + 1
            subdir = f"u{u:04d}"
            step_test = build_step_test(test, u, subdir)
            print(
                f"\n--- [sweep step {step_idx}] {test['name']}: u={u} duration={step_test['duration']} ({subdir}) ---",
                flush=True,
            )
            t0 = clock()
            job_status = "error"
            status_data: dict[str, Any] | None = None
            step_err: str | None = None

            if not deployed:
                # Mark deployed before calling deploy() so finally tears down any partial install.
                deployed = True
                deployed_test = step_test
                try:
                    deploy(step_test)
                except Exception as exc:
                    print(f"[sweep] Step {step_idx} setup failed: {exc}", flush=True)
                    step_err = str(exc)

            if step_err is None:
                try:
                    job_status, status_data, step_err = run_job(step_test)
                except Exception as exc:
                    print(f"[sweep] Step {step_idx} crashed: {exc}", flush=True)
                    step_err = str(exc)

            outcome, reason, other_alerts = classify_step(
                job_status, status_data, step_err, run_context, alarm_bells
            )

            need_step_teardown = (
                cleanup_mode == "full"
                or (cleanup_mode == "on_fail" and outcome != "pass")
                or outcome == "abort"
            )
            if need_step_teardown:
                try:
                    td_err = _safe_teardown(teardown, step_test)
                finally:
                    deployed = False
                    deployed_test = None
                if td_err:
                    outcome = "abort"
                    reason = f"{reason}; {td_err}" if reason else td_err

            step_elapsed = max(0.0, clock() - t0)
            rec = StepRecord(
                index=step_idx,
                users=u,
                subdir=subdir,
                passed=(outcome == "pass"),
                failure_reason=reason,
                duration_s=step_elapsed,
                est_duration_s=float(est_step_s),
            )
            steps.append(rec)
            if step_idx == 1:
                step1_alerts = other_alerts

            if outcome == "abort":
                abort_reason = f"u={u}: {reason}"
                print(f"[sweep] Aborting at u={u}: {reason}", flush=True)
                break

            if outcome == "pass":
                print(f"[sweep] Step {step_idx} u={u} PASSED ({step_elapsed:.1f}s)", flush=True)
                low = u
                if winner is None or u > winner.users:
                    winner = rec
                    winner_status = status_data
                    winner_alerts = other_alerts
            else:
                print(f"[sweep] Step {step_idx} u={u} FAILED ({step_elapsed:.1f}s): {reason}", flush=True)
                first_failed_users = u
                failure_reason = reason
                if low is not None:
                    high = u

            nxt, ceiling_reached = _next_users(low, high, resolution, max_cap)
            if nxt is None:
                converged = True
                break
            u = nxt
    finally:
        if deployed and deployed_test is not None:
            final_teardown_err = _safe_teardown(teardown, deployed_test)

    max_users = winner.users if winner is not None else 0
    summary_rows = build_summary_rows(
        test_name=str(test["name"]),
        tag=tag,
        data_ts=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        steps=steps,
        max_users=max_users,
        first_failed_users=first_failed_users,
        ceiling_reached=ceiling_reached,
        converged=converged,
        stop_reason=stop_reason,
        abort_reason=abort_reason,
        failure_reason=failure_reason,
    )

    promoted_alerts = (
        list(winner_alerts if winner is not None else step1_alerts)
        if abort_reason is None
        else []
    )
    promote_winner_subdir = winner.subdir if (abort_reason is None and winner is not None) else None
    base_status = dict(winner_status) if (promote_winner_subdir and winner_status) else {}
    status_payload: dict[str, Any] = {
        "locust_exit_code": 1 if abort_reason is not None else base_status.get("locust_exit_code", 0),
        "stats_generated": bool(base_status.get("stats_generated", False)) if promote_winner_subdir else False,
        "alerts": promoted_alerts,
    }
    if base_status.get("observers"):
        status_payload["observers"] = base_status["observers"]

    promote_err: str | None = None
    try:
        promoted_prefix = promoter(
            dest=dest,
            test_name=str(test["name"]),
            run_ts=run_ts,
            tag=tag,
            winner_subdir=promote_winner_subdir,
            summary_rows=summary_rows,
            status_payload=status_payload,
        )
        print(
            f"[sweep] Published results to {promoted_prefix} "
            f"(max_users={max_users}, first_failed_users={first_failed_users}, converged={converged})",
            flush=True,
        )
    except Exception as e:
        promote_err = f"failed to promote sweep results: {e}"

    errors = [
        m
        for m in (
            f"sweep aborted ({abort_reason})" if abort_reason else None,
            final_teardown_err,
            promote_err,
        )
        if m
    ]
    if errors:
        # Preserve status_payload when the sweep itself converged so promoted alerts still dispatch.
        return "error", (None if abort_reason is not None else status_payload), "; ".join(errors)
    return "complete", status_payload, None
