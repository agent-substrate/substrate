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

"""Storage benchmark runner: runs wakestorm and uploads its results.

One Kubernetes Job per `type: wakestorm` tests.yaml entry, submitted by
benchmarking/automation/orchestrator.py. Arguments after `--` go to every
wakestorm call after the runner's own flags, so they override them.

  latency  One lifecycle run: one actor through -repeat cycles of create,
           first resume, suspend, resume and delete.
  density  Create steps that add actors and keep them running, until a
           first resume fails, an actor of the step is not RUNNING, or
           --max-actors are running. Then deletes them all.

Uploads to <dest>/runs/<name>/run_date=.../run_ts=.../run_tag=<tag>/, the
locust runner's layout: status.json, stats.jsonl, logs.txt, and the
calls.csv and summary.json of each wakestorm call. The stats.jsonl metrics
are lifecycle_<op> for latency. For density they are density_<NNNN>_<op>
for the step that reaches NNNN actors, and density_delete_<op>.

Exits 0 iff every wakestorm call finished, the latency run had no failed
calls, and every upload succeeded. A failed first resume in a density step
is the limit being measured, so it does not fail the run.
"""

import argparse
import csv
import json
import math
import re
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

WAKESTORM = "/app/wakestorm"

# Every call reaches ateapi in-cluster with the Job's projected token, and
# uses the template and atespace that the storage workload in
# benchmarking/automation/workloads/storage.py creates.
COMMON_FLAGS = [
    "-endpoint", "api.ate-system.svc.cluster.local:443",
    "-token-file", "/run/ateapi-token/token",
    "-template", "glutton-storage",
    "-atespace", "benchmark-workloads",
]

LATENCY_FLAGS = [
    "-phase", "lifecycle", "-n", "1", "-repeat", "30", "-prefix", "lat",
    "-settle", "15s", "-retry-contention",
]

# The orchestrator reads status.json from a ConfigMap here, and deletes
# leftover ones by this label.
STATUS_CONFIGMAP_NAMESPACE = "benchmarking"
STATUS_CONFIGMAP_LABELS = {"app": "substrate-benchmark-runner"}

DENSITY_PREFIX = "density"
DENSITY_START = 40
DENSITY_STEP = 20


def parse_args(argv: list[str]) -> argparse.Namespace:
    i = argv.index("--") if "--" in argv else len(argv)
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument("--name", required=True, help="Test name (GCS path component)")
    p.add_argument("--tag", required=True, help="Tag for this run (commit sha)")
    p.add_argument("--dest", required=True, help="Root destination (gs://bucket/path or local path)")
    p.add_argument(
        "--run-ts",
        type=int,
        default=None,
        help="Unix seconds that name where the run is stored, shared by every run of one orchestrator "
        "invocation. Default: now",
    )
    p.add_argument("--status-configmap", help="If set, write status.json to this ConfigMap in benchmarking")
    p.add_argument("--scenario", required=True, choices=["latency", "density"])
    p.add_argument("--max-actors", type=int, default=0, help="density: the most actors to run")
    args = p.parse_args(argv[:i])
    if args.scenario == "density" and args.max_actors <= 0:
        p.error("--max-actors must be positive with --scenario density")
    args.extra = argv[i + 1 :]
    return args


def store_prefix(args: argparse.Namespace, now: datetime) -> str:
    """Where the run's files go: under --run-ts if set, else now."""
    stored_at = now if args.run_ts is None else datetime.fromtimestamp(args.run_ts, timezone.utc)
    return (
        f"{args.dest.rstrip('/')}/runs/{args.name}"
        f"/run_date={stored_at.strftime('%Y-%m-%d')}/run_ts={int(stored_at.timestamp())}"
        f"/run_tag={args.tag}"
    )


def density_steps(max_actors: int) -> list[int]:
    """The actor total after each density step."""
    steps, total = [], DENSITY_START
    while total < max_actors:
        steps.append(total)
        total += DENSITY_STEP
    return steps + [max_actors]


def step_result(summary: dict, added: int) -> str:
    """"ok" if the density step's actors all run, "limit" if a first resume
    failed or an actor is not RUNNING, and "error" if actor creation failed
    or wakestorm stopped before it counted the actor states."""
    create = next((p for p in summary["phases"] if p["phase"] == "create"), None)
    if create is None or create["failed"] > 0:
        return "error"
    fr = next((p for p in summary["phases"] if p["phase"] == "first-resume"), None)
    if fr is None:
        return "error"
    if fr["failed"] > 0:
        return "limit"
    # wakestorm omits an empty states_after, which only happens here when
    # it did not list the actors.
    if "states_after" not in fr:
        return "error"
    if fr["states_after"].get("ACTOR_STATE_RUNNING", 0) < added:
        return "limit"
    return "ok"


def pct(sorted_vals: list[float], p: float) -> float:
    """Nearest-rank percentile, as wakestorm computes it."""
    if not sorted_vals:
        return 0.0
    idx = math.ceil(p / 100 * len(sorted_vals)) - 1
    return sorted_vals[min(max(idx, 0), len(sorted_vals) - 1)]


def snake(op: str) -> str:
    """ResumeActorFirstResume -> resume_actor_first_resume."""
    return re.sub(r"(?<!^)(?=[A-Z])", "_", op).lower()


def op_records(
    calls_csv: Path, metric_prefix: str, timestamp: str, tag: str, test_name: str, extra: dict | None = None
) -> list[dict]:
    """One stats.jsonl record per op in calls_csv, in the order each op first
    appears, named <metric_prefix>_<op in snake case>. Latencies are in ms,
    as in the locust runner's records, and cover successful calls only, as
    in wakestorm's summary. extra is added to every record's measurements."""
    lats: dict[str, list[float]] = {}
    failed: dict[str, int] = {}
    with open(calls_csv) as f:
        for row in csv.DictReader(f):
            op = row["op"]
            lats.setdefault(op, [])
            failed.setdefault(op, 0)
            if row["ok"] == "true":
                lats[op].append(float(row["latency_s"]) * 1000)
            else:
                failed[op] += 1
    records = []
    for op, vals in lats.items():
        vals.sort()
        records.append(
            {
                "timestamp": timestamp,
                "tag": tag,
                "test_name": test_name,
                "metric": f"{metric_prefix}_{snake(op)}",
                "measurements": {
                    **(extra or {}),
                    "num_requests": len(vals) + failed[op],
                    "failure_count": failed[op],
                    "p50": pct(vals, 50),
                    "p90": pct(vals, 90),
                    "p99": pct(vals, 99),
                    "max": vals[-1] if vals else 0.0,
                    "mean": sum(vals) / len(vals) if vals else 0.0,
                },
            }
        )
    return records


def tee(logs, msg: str) -> None:
    print(msg, flush=True)
    logs.write(msg + "\n")
    logs.flush()


def wakestorm(flags: list[str], out: Path, extra: list[str], logs) -> int:
    cmd = [WAKESTORM, *flags, *COMMON_FLAGS, "-out", str(out), *extra]
    tee(logs, "$ " + " ".join(cmd))
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for line in proc.stdout:
        tee(logs, line.rstrip())
    rc = proc.wait()
    tee(logs, f"wakestorm exited with code {rc}")
    return rc


# Each run returns whether it passed, and (output dir, metric prefix,
# extra measurements) for each wakestorm call.
def run_latency(args: argparse.Namespace, work: Path, logs) -> tuple[bool, list[tuple[Path, str, dict]]]:
    out = work / "lifecycle"
    return wakestorm(LATENCY_FLAGS, out, args.extra, logs) == 0, [(out, "lifecycle", {})]


def run_density(args: argparse.Namespace, work: Path, logs) -> tuple[bool, list[tuple[Path, str, dict]]]:
    ok, outs, total = True, [], 0
    for target in density_steps(args.max_actors):
        added = target - total
        out = work / f"step-{target}"
        # The step is in the metric name, so steps don't share a metric.
        outs.append((out, f"density_{target:04d}", {"actors": str(target)}))
        tee(logs, f"step {target}: adding {added}")
        flags = [
            "-phase", "create", "-prefix", DENSITY_PREFIX,
            "-start", str(total), "-n", str(added), "-create-concurrency", str(added),
            "-settle", "5s", "-repair-rounds", "0",
        ]
        # A step with failed calls exits 1, so its summary decides. Any other
        # nonzero exit (such as 130 on SIGTERM) is an error even with a
        # partial summary.
        rc = wakestorm(flags, out, args.extra, logs)
        total = target
        summary = out / "summary.json"
        if rc not in (0, 1) or not summary.exists():
            result = "error"
        else:
            result = step_result(json.loads(summary.read_text()), added)
        tee(logs, f"step {target}: {result}")
        if result == "error":
            ok = False
        if result != "ok":
            break
    out = work / "delete"
    outs.append((out, "density_delete", {"actors": str(total)}))
    if wakestorm(["-phase", "delete", "-prefix", DENSITY_PREFIX], out, args.extra, logs) != 0:
        ok = False
    return ok, outs


# upload_to_gcs and upload are the same as in the locust and
# nighthawk-ingress runners.
def upload_to_gcs(local_path: Path, gcs_uri: str) -> None:
    # Imported here so non-GCS use doesn't require google-cloud-storage.
    from google.cloud import storage

    bucket_name, _, blob_path = gcs_uri[len("gs://") :].partition("/")
    storage.Client().bucket(bucket_name).blob(blob_path).upload_from_filename(str(local_path))


def upload(src: Path, dest: str) -> None:
    if dest.startswith("gs://"):
        upload_to_gcs(src, dest)
    else:
        dest_path = Path(dest)
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(src, dest_path)


def write_status_configmap(name: str, status_json: str) -> None:
    # Imported here so the tests don't need the kubernetes client. The runner
    # only writes the ConfigMap from its Job, so it uses the in-cluster
    # config.
    from kubernetes import client, config

    config.load_incluster_config()
    body = client.V1ConfigMap(
        metadata=client.V1ObjectMeta(
            name=name, namespace=STATUS_CONFIGMAP_NAMESPACE, labels=STATUS_CONFIGMAP_LABELS
        ),
        data={"status.json": status_json},
    )
    client.CoreV1Api().create_namespaced_config_map(STATUS_CONFIGMAP_NAMESPACE, body, _request_timeout=15)


def main() -> None:
    args = parse_args(sys.argv[1:])
    now = datetime.now(timezone.utc)
    data_ts = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    prefix = store_prefix(args, now)
    work = Path(f"/tmp/{now.strftime('%Y%m%dT%H%M%SZ')}-wakestorm-runner")
    work.mkdir(parents=True)
    logs_path = work / "logs.txt"

    with open(logs_path, "w") as logs:
        tee(logs, f"scenario={args.scenario} max_actors={args.max_actors} extra={args.extra} dest={prefix}")
        run = run_latency if args.scenario == "latency" else run_density
        ok, outs = run(args, work, logs)

    records = []
    for out, metric_prefix, extra in outs:
        calls = out / "calls.csv"
        if calls.exists():
            records += op_records(calls, metric_prefix, data_ts, args.tag, args.name, extra)
    with open(work / "stats.jsonl", "w") as f:
        for r in records:
            f.write(json.dumps(r) + "\n")
    status_json = json.dumps({"ok": ok, "stats_generated": bool(records)})
    (work / "status.json").write_text(status_json)

    upload_ok = True
    for src in sorted(p for p in work.rglob("*") if p.is_file()):
        dest = f"{prefix}/{src.relative_to(work)}"
        try:
            upload(src, dest)
            print(f"Uploaded {src} -> {dest}", flush=True)
        except Exception as e:
            print(f"Upload of {src} failed: {e}", flush=True)
            upload_ok = False

    status_ok = True
    if args.status_configmap:
        try:
            write_status_configmap(args.status_configmap, status_json)
            print(f"Wrote status ConfigMap {STATUS_CONFIGMAP_NAMESPACE}/{args.status_configmap}", flush=True)
        except Exception as e:
            print(f"Writing status ConfigMap {args.status_configmap} failed: {e}", file=sys.stderr, flush=True)
            status_ok = False

    sys.exit(0 if ok and upload_ok and status_ok else 1)


if __name__ == "__main__":
    main()
