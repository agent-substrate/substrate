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

"""Hive-partitioned run path builder shared by runners, orchestrator, and evaluate."""

from datetime import datetime, timezone


def format_run_relpath(name: str, run_date: str, run_ts: int | str, tag: str) -> str:
    """Format the Hive-partitioned relative path from partition values."""
    return f"runs/{name}/run_date={run_date}/run_ts={run_ts}/run_tag={tag}"


def run_relpath(name: str, run_ts: int, tag: str) -> str:
    """Return the Hive-partitioned relative path for a test run.

    Matches benchmarking/evaluate/rundir.py's RUN_PATH.
    """
    run_date = datetime.fromtimestamp(run_ts, timezone.utc).strftime("%Y-%m-%d")
    return format_run_relpath(name, run_date, run_ts, tag)


def run_uri(dest: str | None, name: str, run_ts: int, tag: str) -> str | None:
    """Return the run's URI under dest, or None when dest is unset or empty."""
    if not dest:
        return None
    return f"{dest.rstrip('/')}/{run_relpath(name, run_ts, tag)}"
