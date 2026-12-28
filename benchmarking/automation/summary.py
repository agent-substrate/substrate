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


def _render_stats_lines(stats_jsonl: str | None) -> list[str]:
    if stats_jsonl is None:
        return ["    stats.jsonl not returned"]
    if not stats_jsonl.strip():
        return ["    stats.jsonl is empty"]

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


def _run_jq(query: str, text: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["jq", "--monochrome-output", "--indent", "2", "--", query],
        input=text,
        text=True,
        encoding="utf-8",
        capture_output=True,
        check=False,
    )


def validate_stats_query(query: str) -> None:
    """Check that jq is on PATH and compiles query without executing it."""
    if not query.strip():
        raise ValueError("--stats-query must not be empty")
    try:
        result = _run_jq(query, "")
    except FileNotFoundError as e:
        raise ValueError("--stats-query requires jq on PATH") from e
    if result.returncode != 0:
        detail = result.stderr.strip() or f"exit status {result.returncode}"
        raise ValueError(f"invalid --stats-query: {detail}")


def _render_queried_stats_lines(stats_jsonl: str | None, query: str) -> list[str]:
    if stats_jsonl is None:
        return ["    stats.jsonl not returned"]
    if not stats_jsonl.strip():
        return ["    stats.jsonl is empty"]

    lines: list[str] = []
    has_valid_rows = False
    matched_or_errored = False
    for lineno, raw_line in enumerate(stats_jsonl.splitlines(), start=1):
        if not raw_line.strip():
            continue
        try:
            json.loads(raw_line)
        except json.JSONDecodeError:
            lines.append(f"    warning: stats.jsonl line {lineno} is not valid JSON")
            continue
        has_valid_rows = True
        try:
            result = _run_jq(query, raw_line + "\n")
        except FileNotFoundError:
            lines.append("    warning: stats.jsonl query failed: jq not found on PATH")
            return lines

        out_lines = result.stdout.splitlines()
        err_lines = result.stderr.strip().splitlines()
        if out_lines:
            matched_or_errored = True
            lines.extend(f"    {out_line}" for out_line in out_lines)
        if err_lines:
            matched_or_errored = True
            lines.extend(
                f"    warning: stats.jsonl line {lineno} query error: {err_line}"
                for err_line in err_lines
            )
        elif result.returncode != 0:
            matched_or_errored = True
            lines.append(
                f"    warning: stats.jsonl line {lineno} query failed (exit {result.returncode})"
            )

    if has_valid_rows and not matched_or_errored:
        lines.append("    stats.jsonl query matched no rows")
    return lines


def render_status_line(item: TestSummary) -> str:
    """Render one test's single-line status, duration, tag, and failure summary."""
    detail = f": {item.failure_msg}" if item.failure_msg else ""
    return f"  {item.name}: {item.status} ({item.duration:.2f}s) tag={item.tag}{detail}"


def render_test_details(
    item: TestSummary, *, stats: bool, stats_query: str | None = None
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
        if stats_query is not None:
            body.extend(_render_queried_stats_lines(item.stats_jsonl, stats_query))
        else:
            body.extend(_render_stats_lines(item.stats_jsonl))
    if not body:
        return []
    return [f"  {item.name}:", *body]
