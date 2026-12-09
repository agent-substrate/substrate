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

"""Headless locust runner that publishes results as JSONL + CSVs.

Runs locust with the given flags, converts the resulting stats CSV
to JSONL, and uploads everything to either GCS or local disk under
<dest>/runs/<tag>/<timestamp>/.

When the test target is glutton.py, also spawns the boomer-worker Go
worker as a subprocess (locust runs in --master + --expect-workers=1
mode) so the GluttonUser load comes from boomer instead of Python+gevent.

-f accepts a comma-separated list of files, which locust reads as one test.
Give the test file first, then a load shape, as in
`/app/tests/glutton.py,/app/shapes/ladder_shape.py`. A shape holds no user
class, thus this module finds the test in the list; see test_file().
"""

import argparse
from collections.abc import Iterator
import contextlib
import csv
import dataclasses
import functools
import json
import logging
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any, Callable, TextIO

from kubernetes import client

from cluster_facts import (
    EMPTY_FACTS,
    load_kube_config,
    append_trial_summary,
    diff_worker_pods,
    get_cluster_hardware_facts,
    read_evicted_pods,
    snapshot_worker_pods,
)
from common.boomer_config import build_config_json, parse_workload_config
from common.observers import (
    append_observer_stats_rows,
    finish_observers,
    start_observers,
)
from golden_snapshot import append_golden_snapshots
from server_telemetry import extract_and_record_server_telemetry
from phase_breakdown import append_phase_breakdown
from ladder_steps import append_ladder_steps
from turnover_window import append_turnover_window, fill_done_ts

if TYPE_CHECKING:
    import evaluate

# Path inside the locust image to the boomer-worker binary baked in by
# benchmarking/locust/Dockerfile.
BOOMER_BINARY = "/app/boomer-worker"

# Port for the headless /boomer-config server (common/boomer_config.py), which
# gives boomer the values that change while a run continues. Locust already
# holds 5557 (master) and 8089 (web UI) in this container.
BOOMER_CONFIG_PORT = 5560

# In-cluster Prometheus that benchmarking/monitoring.yaml deploys. Override
# with --prometheus-url, for example when port-forwarding to a local run.
DEFAULT_PROMETHEUS_URL = "http://prometheus.benchmarking.svc.cluster.local:9090"

# Tab-separated columns written to traces.txt. Order matters — readers split
# on \t and index positionally.
TRACE_COLUMNS = ("time", "name", "duration_ms", "latency_source", "trace_id", "err")


def json_object(value: str) -> dict[str, Any]:
    """argparse type for --metadata: a JSON object, checked before the run."""
    try:
        obj = json.loads(value)
    except json.JSONDecodeError as e:
        raise argparse.ArgumentTypeError(f"not valid JSON: {e}") from e
    if not isinstance(obj, dict):
        raise argparse.ArgumentTypeError("must be a JSON object")
    return obj


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("-f", required=True, dest="file", help="Locust test file (-f)")
    p.add_argument("-t", required=True, dest="duration", help="Run duration (-t)")
    p.add_argument(
        "-u", required=True, type=int, dest="users", help="Number of users (-u)"
    )
    p.add_argument("--tag", required=True, help="Tag for this run")
    p.add_argument(
        "--name", required=True, help="Name for this run (the test's name in tests.yaml)"
    )
    p.add_argument(
        "--dest",
        default=None,
        help="Root destination (gs://bucket/path or local path); omit to skip uploads",
    )
    p.add_argument(
        "--run-ts",
        type=int,
        default=None,
        help=(
            "Unix seconds that name where the run is stored "
            "(<dest>/runs/<name>/run_date=.../run_ts=.../run_tag=<tag>). The "
            "orchestrator passes every run of one invocation the same value, so "
            "a run finds another test's run of the invocation by it. Default: "
            "now. Used for nothing else: time windows, such as the Prometheus "
            "queries, use the runner's clock"
        ),
    )
    p.add_argument(
        "--allow-empty-stats",
        action="store_true",
        help=(
            "Exit 0 when locust produced no measurement rows. For a run whose "
            "result is not in the locust statistics, such as a run that sends "
            "no request on purpose"
        ),
    )
    # Boomer startup flag; not a locust or dynconfig flag, so runner.py
    # parses it here (keeping it out of locust_extra, which locust would
    # reject) and appends it to the boomer command line in run_test().
    p.add_argument(
        "--actors-per-user",
        type=int,
        default=None,
        help=(
            "Number of actors each GluttonUser creates and cycles through in "
            "round-robin (iteration i targets actor i%%N). Forwarded to "
            "boomer-glutton as --actors-per-user. Omit to keep boomer's "
            "default of 1."
        ),
    )
    p.add_argument(
        "--total-actors",
        type=int,
        default=None,
        help="Total actors to create in the batch (forwarded to boomer-worker).",
    )
    p.add_argument(
        "--spawn-concurrency",
        type=int,
        default=None,
        help="Actors created concurrently (forwarded to boomer-worker).",
    )
    p.add_argument(
        "--actor-deadline",
        type=float,
        default=None,
        help="Per-actor timeout in seconds (forwarded to boomer-worker).",
    )
    p.add_argument(
        "--cluster-facts",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Read node capacity and worker pod count from the Kubernetes API "
            "after the run to derive density frontiers, and worker pod restarts "
            "and evictions around it for oom_events. Pass "
            "--no-cluster-facts to skip Kubernetes API discovery"
        ),
    )
    p.add_argument(
        "--metadata",
        type=json_object,
        default={},
        help=(
            "Free-form JSON object describing the run, such as where it ran. "
            "Each key is recorded in trial_summary as metadata_<key>"
        ),
    )
    p.add_argument(
        "--prometheus-url",
        default=DEFAULT_PROMETHEUS_URL,
        help=(
            "Prometheus to harvest server-side telemetry from after the run. "
            "An unreachable Prometheus is not an error: the affected fields "
            "are recorded as null"
        ),
    )
    p.add_argument(
        "--atelet-lag-s",
        type=int,
        default=70,
        help=(
            "Seconds to wait after the run, so the atelet's last export is "
            "scraped; its snapshot and active actor windows are read half this "
            "late. Must cover the atelet's OTEL_METRIC_EXPORT_INTERVAL plus one "
            "Prometheus scrape; the default fits the OTel SDK's 60s default export "
            "and a 10s scrape"
        ),
    )
    p.add_argument(
        "--test-entry",
        type=json_object,
        default={},
        help=(
            "The run's test entry from tests.yaml, as a JSON object. The runner "
            "reads its `evaluations` (see benchmarking/evaluate/README.md): "
            "their sources are set up before the run; after it they judge the "
            "run, and the verdicts are written to evaluation.json, plus rows "
            "in stats.jsonl (they never change the exit code). Fired alerts "
            "and evaluation errors are recorded in status.json. "
            "It also reads `observers`: started before load and finalized after "
            "teardown into <run>/<type>/, status.json[\"observers\"], and "
            "stats.jsonl without failing the run"
        ),
    )
    p.add_argument(
        "--phase-breakdown",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Read the atelet and worker pod logs after the run and append the "
            "suspend/resume phase percentiles to stats.jsonl (see "
            "benchmarking/analysis/README.md). Pass --no-phase-breakdown to "
            "skip reading pod logs"
        ),
    )
    p.add_argument(
        "--status-configmap",
        default=None,
        help="If set, write status.json and (when within 1 MiB) stats.jsonl to this ConfigMap in the benchmarking namespace.",
    )
    args, extra = p.parse_known_args()
    args.locust_extra = extra
    return args


def json_object(value: str) -> dict[str, Any]:
    """An argparse type: a JSON object."""
    try:
        obj = json.loads(value)
    except ValueError as e:
        raise argparse.ArgumentTypeError(f"not JSON: {e}") from None
    if not isinstance(obj, dict):
        raise argparse.ArgumentTypeError("not a JSON object")
    return obj


def test_file(files: str) -> str:
    """Return the one file of `files` that holds the user class.

    `files` is the value of -f, which is one path or a comma-separated list
    of paths. A load shape is a file in that list with no user class, thus
    the name of the run does not come from it. boomer's --user-class would
    be wrong if this function took the last path.

    Each shape is a file in the shapes directory, thus remove those paths
    first. What stays is the test, and the result does not change with the
    order of the paths.
    """
    paths = [p for p in files.split(",") if p]
    tests = [p for p in paths if os.path.basename(os.path.dirname(p)) != "shapes"]
    if tests:
        return tests[0]
    return paths[0] if paths else files


def pair_flags(locust_extra: list[str]) -> list[str]:
    """Join each flag of `locust_extra` with its value, for the log.

    tests.yaml gives a flag and its value as two entries of a list, thus one
    flag becomes two items here. A reader compares the log with tests.yaml,
    and a value on a line of its own makes that comparison difficult.
    """
    pairs: list[str] = []
    i = 0
    while i < len(locust_extra):
        item = locust_extra[i]
        nxt = locust_extra[i + 1] if i + 1 < len(locust_extra) else None
        if item.startswith("--") and nxt is not None and not nxt.startswith("--"):
            pairs.append(f"{item} {nxt}")
            i += 2
            continue
        pairs.append(item)
        i += 1
    return pairs


def tee(logs: TextIO, msg: str) -> None:
    print(msg, flush=True)
    logs.write(msg + "\n")
    logs.flush()


def log_run_config(args: argparse.Namespace, dest_prefix: str, work_dir: Path, logs: TextIO) -> None:
    """Emit a structured summary of the test config at the top of every run
    so anyone reading logs.txt later can see exactly what was executed
    without cross-referencing tests.yaml + the orchestrator's invocation."""
    lines = [
        "==== Run config ====",
        f"  name:           {args.name}",
        f"  tag:            {args.tag}",
        f"  files:          {args.file}",
        f"  test_file:      {test_file(args.file)}",
        f"  duration:       {args.duration}",
        f"  users:          {args.users}",
        f"  empty stats ok: {args.allow_empty_stats}",
        f"  dest_prefix:    {dest_prefix}",
        f"  work_dir:       {work_dir}",
        # One flag for each line, with its value. A run gives many flags to
        # locust, and one line holds them in a form that no reader can
        # compare with the entry in tests.yaml.
        "  extra flags:",
    ]
    lines += [f"    {flag}" for flag in pair_flags(args.locust_extra)] or ["    (none)"]
    lines.append("  test entry:")
    entry = json.dumps(args.test_entry, indent=2) if args.test_entry else "(none)"
    lines += [f"    {line}" for line in entry.splitlines()]
    lines.append("====================")
    for line in lines:
        tee(logs, line)


def prepare_evaluations(
    args: argparse.Namespace, artifacts_dir: Path, uri: str, tmp: Path, logs: TextIO
) -> Callable[[], "evaluate.Report"] | None:
    """What judges the run once it has finished; None when the test entry
    has no evaluations.

    Evaluations judge whether the run's results meet the test entry's
    conditions (benchmarking/evaluate/README.md).

    They are loaded here, before the run, so a config error is at the top of
    logs.txt. An error is only logged: the run goes ahead, and a config or
    source error returns a callable yielding an error Report. On ImportError,
    the returned callable raises instead so status.json records
    evaluation_error.

    Their sources read the run's artifacts in artifacts_dir, under the names
    they are stored under at uri, and the runs of other tests from the same
    invocation, stored next to uri (evaluate/rundir.py). tmp holds what is
    downloaded.
    """
    evaluations = args.test_entry.get("evaluations")
    if evaluations is None:
        return None
    # Imported here, not at the top: the runner works without the package.
    try:
        import evaluate  # benchmarking/evaluate, at /app/evaluate in the image
        from evaluate import rundir
    except ImportError as e:
        error = f"can't import evaluate: {e}"
        tee(logs, f"Warning: evaluations will not be judged: {error}")

        def _missing_evaluate() -> "evaluate.Report":
            raise ImportError(error)

        return _missing_evaluate
    identity = rundir.identity_from_uri(uri)
    if args.dest:
        run_of = rundir.same_invocation(uri, tmp)
    else:
        identity = dataclasses.replace(identity, uri="")
        def run_of(test: str) -> "evaluate.BenchmarkRunContext":
            raise LookupError(f"no run of {test}: from_test needs --dest")

    run = evaluate.BenchmarkRunContext(
        identity,
        evaluate.LocalArtifacts(artifacts_dir),
        run_of=run_of,
    )
    try:
        return evaluate.prepare(evaluations, run).evaluate
    except evaluate.ConfigError as e:
        error = f"config: {e}"
    except Exception as e:  # never cost the run its load test
        error = f"evaluate failed to load or prepare the evaluations: {type(e).__name__}: {e}"
    tee(logs, f"Warning: evaluations will not be judged: {error}")
    return functools.partial(evaluate.error_report, run.identity, error)


def run_evaluations(
    judge: Callable[[], "evaluate.Report"],
    artifacts_dir: Path,
    stats_generated: bool,
    data_ts: str,
    logs: TextIO,
) -> "evaluate.Report":
    """Judges the finished run with judge from prepare_evaluations, and
    writes the report: evaluation.json, and rows in stats.jsonl when the run
    has stats."""
    report = judge()
    report.write_json(artifacts_dir / "evaluation.json")
    if stats_generated:
        report.append_stats_rows(artifacts_dir / "stats.jsonl", data_ts)
    for line in report.summary_lines():
        tee(logs, line)
    return report


def extract_trace_record(prefix: str, line: str) -> dict[str, str] | None:
    """Parse `line` into a trace record dict (TRACE_COLUMNS keys) if it
    describes a sampled span, else return None. Handles boomer slog JSON
    lines (msg starts with 'traced span'). Failed-span fields land in `err`."""
    if prefix == "boomer":
        if "trace_id" not in line:
            return None
        try:
            obj = json.loads(line)
        except ValueError:
            return None
        if not isinstance(obj, dict) or not str(obj.get("msg", "")).startswith("traced span"):
            return None
        if "trace_id" not in obj:
            return None
        duration = obj.get("duration_ms")
        return {
            "time": str(obj.get("time", "")),
            "name": str(obj.get("name", "")),
            "duration_ms": "" if duration is None else f"{float(duration):.3f}",
            "latency_source": str(obj.get("source", "")),
            "trace_id": str(obj["trace_id"]),
            "err": str(obj.get("err", "")),
        }
    return None


def pump_stream(prefix: str, stream: IO[str], logs: TextIO, traces: TextIO) -> None:
    """Forward each line of `stream` to stdout + logs (with a per-source
    prefix) and append any extracted trace records to `traces` as TSV rows."""
    for line in stream:
        line = line.rstrip("\n")
        tagged = f"[{prefix}] {line}"
        sys.stdout.write(tagged + "\n")
        sys.stdout.flush()
        logs.write(tagged + "\n")
        logs.flush()
        record = extract_trace_record(prefix, line)
        if record is not None:
            traces.write("\t".join(record[c] for c in TRACE_COLUMNS) + "\n")
            traces.flush()


def run_test(args: argparse.Namespace, csv_prefix: Path, logs: TextIO, traces: TextIO) -> int:
    """Run locust and boomer. Returns locust's exit code.

    Stdout from each subprocess is forwarded to logs.txt with a `[locust]` /
    `[boomer]` prefix so they're distinguishable; trace_id matches are
    siphoned into traces.txt as a deduped one-per-line list.
    """
    workload_config = parse_workload_config(os.environ.get("WORKLOAD_CONFIG"))
    cfg_json = build_config_json(args.locust_extra, workload_config=workload_config)

    locust_cmd = [
        sys.executable, "-m", "locust",
        "--headless",
        "-f", args.file,
        "-t", args.duration,
        "-u", str(args.users),
        "--csv", str(csv_prefix),
        # Every operation's row in stats_history.csv, not just Aggregated, so
        # each one's latency can be charted over the run. Readers of the file
        # here keep to the Aggregated rows.
        "--csv-full-history",
    ]
    # Master mode so boomer can connect as a worker on localhost:5557.
    # --expect-workers=1 makes locust wait for boomer before starting.
    locust_cmd += ["--master", "--expect-workers", "1"]
    # Serve /boomer-config for the worker. --config-json gives boomer the
    # values one time, at its start, thus a run that changes a value while
    # it runs needs the endpoint. A load shape is one such run.
    locust_cmd += ["--boomer-config-port", str(BOOMER_CONFIG_PORT)]
    locust_cmd += list(args.locust_extra)

    tee(logs, f"Running: {' '.join(locust_cmd)}")
    locust_proc = subprocess.Popen(
        locust_cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        bufsize=1,
        text=True,
    )

    pumps = []
    pumps.append(threading.Thread(
        target=pump_stream,
        args=("locust", locust_proc.stdout, logs, traces),
        daemon=True,
    ))

    boomer_cmd = [BOOMER_BINARY, "--user-class", Path(test_file(args.file)).stem]
    if cfg_json:
        boomer_cmd += ["--config-json", cfg_json]
    if args.actors_per_user is not None:
        boomer_cmd += ["--actors-per-user", str(args.actors_per_user)]
    if args.total_actors is not None:
        boomer_cmd += ["--total-actors", str(args.total_actors)]
    if args.spawn_concurrency is not None:
        boomer_cmd += ["--spawn-concurrency", str(args.spawn_concurrency)]
    if args.actor_deadline is not None:
        boomer_cmd += ["--actor-deadline", str(args.actor_deadline)]
    # Read the endpoint again at each spawn message. Thus a value that
    # changes while the run continues, such as the sample rate of a load
    # shape, reaches boomer at the change. boomer's --master-host default
    # is the loopback address, where the server above listens.
    boomer_cmd += ["--master-web-port", str(BOOMER_CONFIG_PORT)]
    tee(logs, f"Running: {' '.join(boomer_cmd)}")
    boomer_proc = subprocess.Popen(
        boomer_cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        bufsize=1,
        text=True,
    )
    pumps.append(threading.Thread(
        target=pump_stream,
        args=("boomer", boomer_proc.stdout, logs, traces),
        daemon=True,
    ))

    for t in pumps:
        t.start()

    locust_exit = locust_proc.wait()
    tee(logs, f"Locust exited with code {locust_exit}")

    # Locust finishing means the test window is over; let boomer drain
    # its actor cleanup before tearing it down hard. The boomer process
    # suspends+deletes every actor it created on SIGTERM.
    tee(logs, "Stopping boomer...")
    boomer_proc.send_signal(signal.SIGTERM)
    try:
        boomer_proc.wait(timeout=90)
    except subprocess.TimeoutExpired:
        tee(logs, "Boomer did not exit within 90s; killing")
        boomer_proc.kill()
        boomer_proc.wait()
    tee(logs, f"Boomer exited with code {boomer_proc.returncode}")

    for t in pumps:
        t.join(timeout=5)

    return locust_exit


def stats_to_jsonl(stats_csv: Path, jsonl_path: Path, timestamp: str, tag: str, test_name: str) -> int:
    rows_written = 0
    with open(stats_csv) as f, open(jsonl_path, "w") as out:
        reader = csv.DictReader(f)
        for row in reader:
            type_val = row.pop("Type", "") or ""
            name_val = row.pop("Name", "") or ""
            if name_val == "Aggregated":
                continue
            measurements = {}
            for k, v in row.items():
                if k is None:
                    continue
                if k.endswith("%"):
                    # Percentile columns: "50%" -> "p50", "99.99%" -> "p99_99"
                    key = "p" + k[:-1].replace(".", "_")
                else:
                    # avoid non-alphanumeric characters
                    key = k.lower().replace("/", "_per_")
                    key = re.sub(r"[^a-z0-9]+", "_", key).strip("_")
                measurements[key] = v
            entry = {
                "timestamp": timestamp,
                "tag": tag,
                "test_name": test_name,
                "metric": f"{type_val}_{name_val}",
                "measurements": measurements,
            }
            out.write(json.dumps(entry) + "\n")
            rows_written += 1
    return rows_written


@functools.lru_cache(maxsize=1)
def _gcs_client() -> Any:
    # Imported here so non-GCS use doesn't require google-cloud-storage.
    from google.cloud import storage

    return storage.Client()


def upload_to_gcs(local_path: Path, gcs_uri: str) -> None:
    bucket_name, _, blob_path = gcs_uri[len("gs://"):].partition("/")
    _gcs_client().bucket(bucket_name).blob(blob_path).upload_from_filename(
        str(local_path)
    )


def upload(src: Path, dest: str) -> None:
    if dest.startswith("gs://"):
        upload_to_gcs(src, dest)
    else:
        dest_path = Path(dest)
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(src, dest_path)


def collect_cluster_facts(
    args: argparse.Namespace, logs: TextIO
) -> dict[str, Any]:
    """Returns cluster facts, or empty facts when discovery is off."""
    if not args.cluster_facts:
        tee(logs, "Skipping cluster hardware discovery (--no-cluster-facts)")
        return dict(EMPTY_FACTS)
    return get_cluster_hardware_facts(logs)


def read_worker_pods(
    args: argparse.Namespace, logs: TextIO
) -> dict[str, dict[str, Any]] | None:
    """Worker pod state, or None when discovery is off or the read fails."""
    if not args.cluster_facts:
        return None
    try:
        return snapshot_worker_pods(logs)
    except Exception as e:
        tee(logs, f"Warning: Failed to read worker pods: {e}")
        return None


def read_evictions(
    args: argparse.Namespace, since_ts: int, logs: TextIO
) -> set[str] | None:
    """Pods evicted since since_ts, or None when discovery is off or it fails."""
    if not args.cluster_facts:
        return None
    try:
        return read_evicted_pods(since_ts, logs)
    except Exception as e:
        tee(logs, f"Warning: Failed to read evictions: {e}")
        return None


STATUS_CONFIGMAP_NAMESPACE = "benchmarking"
STATUS_CONFIGMAP_TIMEOUT_SECONDS = 15
CONFIGMAP_MAX_BYTES = 1_048_576


def write_status_configmap(
    cm_name: str, status_json: str, stats_jsonl: str | None = None
) -> None:
    """Write status.json (and stats.jsonl when within 1 MiB) to a ConfigMap."""
    if not load_kube_config():
        raise RuntimeError("no Kubernetes credentials available")

    data = {"status.json": status_json}
    if stats_jsonl is not None:
        stats_bytes = len(stats_jsonl.encode("utf-8"))
        total_bytes = len(status_json.encode("utf-8")) + stats_bytes
        if total_bytes <= CONFIGMAP_MAX_BYTES:
            data["stats.jsonl"] = stats_jsonl
        else:
            print(
                f"Warning: omitting stats.jsonl from status ConfigMap {cm_name} "
                f"({stats_bytes} bytes; total {total_bytes} > {CONFIGMAP_MAX_BYTES})",
                flush=True,
            )

    v1 = client.CoreV1Api()
    body = client.V1ConfigMap(
        metadata=client.V1ObjectMeta(
            name=cm_name,
            namespace=STATUS_CONFIGMAP_NAMESPACE,
            labels={"app": "substrate-benchmark-runner"},
        ),
        data=data,
    )
    v1.create_namespaced_config_map(
        STATUS_CONFIGMAP_NAMESPACE,
        body,
        _request_timeout=STATUS_CONFIGMAP_TIMEOUT_SECONDS,
    )


@contextlib.contextmanager
def _attach_observer_logging(logs: TextIO) -> Iterator[None]:
    """Attach INFO+ logging handlers for common.observers to logs.txt and stdout."""
    obs_logger = logging.getLogger("common.observers")
    prev_level = obs_logger.level
    prev_propagate = obs_logger.propagate
    formatter = logging.Formatter(
        "[%(asctime)s] [%(name)s] %(levelname)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )
    formatter.converter = time.gmtime
    handlers = [logging.StreamHandler(logs), logging.StreamHandler(sys.stdout)]
    for handler in handlers:
        handler.setLevel(logging.INFO)
        handler.setFormatter(formatter)
        obs_logger.addHandler(handler)
    obs_logger.setLevel(logging.INFO)
    obs_logger.propagate = False
    try:
        yield
    finally:
        obs_logger.setLevel(prev_level)
        obs_logger.propagate = prev_propagate
        for handler in handlers:
            obs_logger.removeHandler(handler)
            try:
                handler.flush()
            finally:
                handler.close()


def main(work_root: Path = Path("/tmp")) -> None:
    args = parse_args()
    now = datetime.now(timezone.utc)
    # Path-safe timestamp for the local work dir (no Hive semantics here).
    path_ts = now.strftime("%Y%m%dT%H%M%SZ")
    # RFC 3339 / ISO 8601 extended for the JSONL data column
    data_ts = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    start_ts = int(now.timestamp())
    # Hive partition values for the GCS layout, from the orchestrator's
    # --run-ts, which every run of one invocation shares.
    stored_at = now if args.run_ts is None else datetime.fromtimestamp(args.run_ts, timezone.utc)
    # Without --dest nothing is uploaded, but evaluations still parse the
    # test name and tag from this Hive run layout (rundir.identity_from_uri)
    # so their stats.jsonl rows carry them (evaluator.py).
    dest_root = args.dest.rstrip("/") if args.dest else "no-dest"
    prefix = (
        f"{dest_root}/runs/{args.name}"
        f"/run_date={stored_at.strftime('%Y-%m-%d')}/run_ts={int(stored_at.timestamp())}"
        f"/run_tag={args.tag}"
    )

    work_dir = work_root / f"{path_ts}-locust-runner"
    # Everything in artifacts/ is uploaded under prefix, by the same name.
    artifacts = work_dir / "artifacts"
    artifacts.mkdir(parents=True, exist_ok=True)
    # locust names its CSVs <prefix>_stats.csv etc.; they are moved into
    # artifacts/ under the stored names once it exits.
    csv_prefix = work_dir / "locust"
    stats_csv = artifacts / "stats.csv"
    stats_history_csv = artifacts / "stats_history.csv"
    jsonl_path = artifacts / "stats.jsonl"
    logs_path = artifacts / "logs.txt"
    traces_path = artifacts / "traces.txt"
    status_path = artifacts / "status.json"
    server_summary_json = artifacts / "server_summary.json"

    with open(logs_path, "w") as logs, open(traces_path, "w") as traces, _attach_observer_logging(logs):
        traces.write("\t".join(TRACE_COLUMNS) + "\n")
        traces.flush()
        log_run_config(args, prefix if args.dest else "(none, uploads skipped)", work_dir, logs)
        judge = prepare_evaluations(args, artifacts, prefix, work_dir / "evaluate", logs)
        # Worker pods around the run, for OOMKilled restarts and evictions.
        pods_before = read_worker_pods(args, logs)
        started_observers = start_observers(
            args.test_entry.get("observers"), artifacts, lambda m: tee(logs, m)
        )
        try:
            exit_code = run_test(args, csv_prefix, logs, traces)
        except BaseException:
            finish_observers(
                started_observers, data_ts, args.tag, args.name, lambda m: tee(logs, m)
            )
            raise
        for csv_path in work_dir.glob(f"{csv_prefix.name}_*.csv"):
            csv_path.replace(artifacts / csv_path.name.removeprefix(f"{csv_prefix.name}_"))
        run_end_ts = int(datetime.now(timezone.utc).timestamp())
        pods_after = read_worker_pods(args, logs)
        # Right after the run, as Evicted events expire after about 1h.
        evicted_uids = read_evictions(args, start_ts, logs)

        stats_generated = False
        if stats_csv.exists():
            try:
                rows = stats_to_jsonl(
                    stats_csv, jsonl_path, data_ts, args.tag, args.name
                )
                if rows == 0:
                    tee(
                        logs,
                        f"Stats CSV {stats_csv} had no measurement rows; "
                        f"treating as not produced",
                    )
                    if jsonl_path.exists():
                        jsonl_path.unlink()
                else:
                    stats_generated = jsonl_path.exists()
            except Exception as e:
                tee(logs, f"Failed to generate JSONL from {stats_csv}: {e}")
                if jsonl_path.exists():
                    jsonl_path.unlink()
        else:
            tee(logs, f"Stats CSV {stats_csv} not produced; skipping JSONL")

        # Density frontiers and server-side telemetry are additive. They are
        # kept out of the block above so that a failure here cannot discard
        # the measurements the trial actually came for.
        # Seeded up front so that a discovery failure still leaves a usable
        # value for the frontier summary below.
        facts = dict(EMPTY_FACTS)
        try:
            facts = collect_cluster_facts(args, logs)
        except Exception as e:
            tee(logs, f"Warning: Failed to read cluster facts: {e}")

        # The frontiers divide by user counts, so they need the CSV.
        if stats_generated:
            try:
                append_trial_summary(
                    jsonl_path,
                    stats_csv,
                    stats_history_csv,
                    args,
                    data_ts,
                    facts,
                    logs,
                    run_start=start_ts,
                    run_end=run_end_ts,
                )
            except Exception as e:
                tee(logs, f"Warning: Failed to record cluster facts: {e}")

        try:
            n = append_golden_snapshots(jsonl_path, data_ts, args.tag, args.name)
            tee(logs, f"Appended {n} golden_snapshot rows to {jsonl_path}")
        except Exception as e:
            tee(logs, f"Warning: Failed to record golden snapshot times: {e}")

        # A turnover run is measured from the end of its fill, past the
        # registration of its fleet: the server telemetry's steady window and
        # the turnover_<name> rows start there. Other runs have no such line.
        turnover_start = None
        try:
            with open(logs_path, errors="replace") as f:
                turnover_start = fill_done_ts(f)
            if turnover_start is not None:
                tee(logs, f"Turnover fill done at {turnover_start}; measuring the turnover from there")
        except Exception as e:
            tee(logs, f"Warning: Failed to read the turnover start: {e}")

        # Server telemetry is a Prometheus time-window query, so it runs
        # either way. A run too loaded to write a CSV is the one its
        # bin-packing, PSI and snapshot numbers matter most for.
        try:
            extract_and_record_server_telemetry(
                prom_url=args.prometheus_url,
                start_ts=start_ts,
                end_ts=run_end_ts,
                stats_history_csv=stats_history_csv,
                output_json_path=server_summary_json,
                jsonl_path=jsonl_path,
                data_ts=data_ts,
                tag=args.tag,
                test_name=args.name,
                logs=logs,
                lag_s=args.atelet_lag_s,
                worker_pods=diff_worker_pods(pods_before, pods_after, evicted_uids),
                steady_not_before=turnover_start,
            )
        except Exception as e:
            tee(logs, f"Warning: Failed to harvest server telemetry: {e}")

        # Per-step rows for a ladder run, from the same Prometheus. Placed
        # after the server telemetry, whose wait lets the last step's samples
        # be scraped.
        try:
            n = append_ladder_steps(
                jsonl_path, logs_path, args.prometheus_url, data_ts,
                args.tag, args.name, logs,
            )
            if n:
                tee(logs, f"Appended {n} ladder step rows to {jsonl_path}")
        except Exception as e:
            tee(logs, f"Warning: Failed to summarize ladder steps: {e}")

        if turnover_start is not None:
            try:
                if append_turnover_window(
                    jsonl_path, turnover_start, stats_history_csv, data_ts,
                    args.tag, args.name, logs,
                ):
                    tee(logs, f"Appended the turnover rows to {jsonl_path}")
            except Exception as e:
                tee(logs, f"Warning: Failed to summarize the turnover window: {e}")

        # The phase breakdown is additive too. It reads the node logs now,
        # while the pods still exist: the orchestrator deletes them as soon
        # as this process exits. The window reaches back to this run's start
        # with a margin for the clocks involved.
        if stats_generated and args.phase_breakdown:
            try:
                append_phase_breakdown(
                    jsonl_path,
                    stats_csv,
                    int(time.time() - now.timestamp()) + 60,
                    data_ts,
                    args.tag,
                    args.name,
                    logs,
                )
            except Exception as e:
                tee(logs, f"Warning: Failed to record phase breakdown: {e}")
        elif stats_generated:
            tee(logs, "Skipping phase breakdown (--no-phase-breakdown)")

        obs_status, obs_rows = finish_observers(
            started_observers, data_ts, args.tag, args.name, lambda m: tee(logs, m)
        )
        try:
            append_observer_stats_rows(jsonl_path, obs_rows)
        except Exception as e:
            tee(logs, f"Warning: Failed to append observer stats rows: {e}")

    # Evaluations come last: their sources read the finished logs.txt and
    # stats.jsonl, so they run once logs.txt is closed, and append their own
    # lines to it. Additive like the steps above: a failure here costs no
    # measurement, and the rows are appended only to a run's stats.
    eval_report = None
    eval_error = None
    if judge is not None:
        with open(logs_path, "a") as logs:
            try:
                eval_report = run_evaluations(judge, artifacts, stats_generated, data_ts, logs)
                eval_error = eval_report.error
            except Exception as e:
                eval_error = f"{type(e).__name__}: {e}"
                tee(logs, f"Warning: Failed to run the evaluations: {e}")

    status_payload: dict[str, Any] = {
        "locust_exit_code": exit_code,
        "stats_generated": stats_generated,
        "alerts": eval_report.fired_alerts() if eval_report is not None else [],
    }
    if obs_status:
        status_payload["observers"] = obs_status
    if eval_error is not None:
        status_payload["evaluation_error"] = eval_error
    status_json = json.dumps(status_payload, indent=2) + "\n"
    status_path.write_text(status_json, encoding="utf-8")

    if args.dest:
        # Subdirectory files (observer output) upload after the run's own files, best-effort.
        for src in sorted(
            (p for p in artifacts.rglob("*") if p.is_file()),
            key=lambda p: (p.parent != artifacts, p),
        ):
            dest = f"{prefix}/{src.relative_to(artifacts).as_posix()}"
            try:
                upload(src, dest)
            except Exception as exc:
                if src.parent == artifacts:
                    raise
                print(f"Warning: failed to upload {src}: {exc}", flush=True)
                continue
            if src.parent == artifacts:
                print(f"Uploaded {src} -> {dest}", flush=True)

    configmap_failed = False
    if args.status_configmap:
        try:
            stats_jsonl = (
                jsonl_path.read_text(encoding="utf-8") if jsonl_path.exists() else None
            )
            write_status_configmap(args.status_configmap, status_json, stats_jsonl)
            print(
                f"Wrote status ConfigMap {STATUS_CONFIGMAP_NAMESPACE}/{args.status_configmap}",
                flush=True,
            )
        except Exception as e:
            print(
                f"Error: failed to write status ConfigMap "
                f"{STATUS_CONFIGMAP_NAMESPACE}/{args.status_configmap}: {e}",
                file=sys.stderr,
                flush=True,
            )
            configmap_failed = True

    if (not stats_generated and not args.allow_empty_stats) or configmap_failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
