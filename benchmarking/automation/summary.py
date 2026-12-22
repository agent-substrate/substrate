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

"""Render per-test orchestrator summaries from ConfigMap data."""

from dataclasses import dataclass
import json
import subprocess
from typing import Any

# --monochrome-output keeps ANSI escapes out of logs. --indent 2 pretty-prints
# each matched result.
_JQ_CMD = ("jq", "--monochrome-output", "--indent", "2")
_JQ_TIMEOUT_SECONDS = 10


def _jq_filter_arg(query: str) -> str:
    # Prepend a space when query starts with '-' so jq 1.6+ never parses it as
    # a CLI flag (jq added '--' before an inline filter only in 1.7.1).
    return f" {query}" if query.startswith("-") else query


def validate_stats_query(query: str) -> None:
    """Check that jq is on PATH and query compiles before any cluster work."""
    if not query.strip():
        raise ValueError("invalid --stats-query: query must not be empty")
    try:
        res = subprocess.run(
            [*_JQ_CMD, _jq_filter_arg(query)],
            input="",
            capture_output=True,
            text=True,
            timeout=_JQ_TIMEOUT_SECONDS,
            check=False,
        )
    except FileNotFoundError as e:
        raise ValueError("--stats-query requires jq on PATH") from e
    except subprocess.TimeoutExpired as e:
        raise ValueError(
            f"--stats-query timed out after {_JQ_TIMEOUT_SECONDS}s while validating query"
        ) from e
    except OSError as e:
        raise ValueError(f"--stats-query failed to run jq: {e}") from e
    if res.returncode != 0:
        detail = (res.stderr or "").strip() or f"jq exited with status {res.returncode}"
        raise ValueError(f"invalid --stats-query: {detail}")


@dataclass(frozen=True)
class TestSummary:
    """One test's result, as run_tests returns it."""

    name: str
    status: str
    duration: float
    tag: str
    failure_msg: str | None = None
    stats_jsonl: str | None = None
    out_dir: str | None = None
    uri: str | None = None
    ran: bool = True


def _format_value(value: Any) -> str:
    if isinstance(value, list):
        return "[" + ", ".join(_format_value(item) for item in value) + "]"
    return str(value)


def _render_queried_stats_lines(stats_jsonl: str, stats_query: str) -> list[str]:
    if not stats_query.strip():
        return ["    warning: invalid stats_query: query must not be empty"]
    jq_arg = _jq_filter_arg(stats_query)
    lines: list[str] = []
    for lineno, raw_line in enumerate(stats_jsonl.splitlines(), start=1):
        if not raw_line.strip():
            continue
        try:
            json.loads(raw_line)
        except json.JSONDecodeError:
            lines.append(f"    warning: stats.jsonl line {lineno} is not valid JSON")
            continue
        try:
            res = subprocess.run(
                [*_JQ_CMD, jq_arg],
                input=raw_line,
                capture_output=True,
                text=True,
                timeout=_JQ_TIMEOUT_SECONDS,
                check=False,
            )
        except FileNotFoundError:
            return [*lines, "    warning: jq not found on PATH"]
        except subprocess.TimeoutExpired:
            lines.append(
                f"    warning: stats.jsonl line {lineno}: jq timed out after {_JQ_TIMEOUT_SECONDS}s"
            )
            continue
        except OSError as e:
            return [*lines, f"    warning: failed to run jq: {e}"]
        if res.stdout:
            for out_line in res.stdout.replace("\r\n", "\n").rstrip("\n").split("\n"):
                lines.append(f"    {out_line}")
        if res.returncode != 0:
            err_lines = [line.strip() for line in (res.stderr or "").splitlines() if line.strip()]
            detail = err_lines[0] if err_lines else f"jq exited with status {res.returncode}"
            lines.append(f"    warning: stats.jsonl line {lineno}: {detail}")
    if not lines:
        return ["    stats.jsonl query matched no rows"]
    return lines


def _render_stats_lines(
    stats_jsonl: str | None, *, stats_query: str | None = None
) -> list[str]:
    if stats_jsonl is None:
        return ["    stats.jsonl not returned"]
    if not stats_jsonl.strip():
        return ["    stats.jsonl is empty"]
    if stats_query is not None:
        return _render_queried_stats_lines(stats_jsonl, stats_query)

    lines: list[str] = []
    for lineno, raw_line in enumerate(stats_jsonl.splitlines(), start=1):
        if not raw_line.strip():
            continue
        try:
            row = json.loads(raw_line)
        except json.JSONDecodeError:
            lines.append(f"    warning: stats.jsonl line {lineno} is not valid JSON")
            continue
        if not isinstance(row, dict):
            lines.append(f"    warning: stats.jsonl line {lineno} is not a JSON object")
            continue
        measurements = row.get("measurements")
        if not isinstance(measurements, dict):
            lines.append(
                f"    warning: stats.jsonl line {lineno} measurements is not a JSON object"
            )
            continue
        metric = row.get("metric") or "(unknown)"
        lines.append(f"    {metric}")
        for key, value in measurements.items():
            if value is None:
                continue
            lines.append(f"      {key}: {_format_value(value)}")
    return lines


def render_status_line(item: TestSummary) -> str:
    """Render one test's single-line status, duration, tag, and failure summary."""
    detail = f": {item.failure_msg}" if item.failure_msg else ""
    return f"  {item.name}: {item.status} ({item.duration:.2f}s) tag={item.tag}{detail}"


def render_test_details(
    item: TestSummary,
    *,
    stats: bool,
    stats_query: str | None = None,
) -> list[str]:
    """Render one test's paths and (when stats is true) stats.jsonl rows into lines."""
    if not item.ran:
        return []
    body: list[str] = []
    if item.out_dir:
        body.append(f"    out: {item.out_dir}")
    if item.uri:
        suffix = "" if item.status == "complete" else " (files may be incomplete)"
        body.append(f"    uri: {item.uri}{suffix}")
    if stats:
        body.extend(_render_stats_lines(item.stats_jsonl, stats_query=stats_query))
    if not body:
        return []
    return [f"  {item.name}:", *body]
