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

"""Transforms Nighthawk's AdaptiveLoadSessionOutput textproto into the run
artifacts with write_artifacts(), and uploads them with upload_files():

  results.json   parse_output_textproto() — the session as JSON, 1:1.
  stats.jsonl    stage_rows() -> stats_records() — one record per stage,
                 shaped {timestamp, tag, test_name, metric, measurements}
                 for compatibility with the locust pipeline.
  capacity.json  capacity_summary() — one-record verdict.

Measurement keys come in three tiers: metric_nighthawk.builtin_* (verbatim
builtin metrics), plain counters / *_ms conversions, and derived verdicts
(slo_max_rps, failed_thresholds, binding_threshold — the last two use
short native metric names, identifying thresholds).
achieved_rps and send_rate are recomputed from the exact stage duration.
"""

import json
import re
import shutil
from pathlib import Path

from kubernetes import client, config

from nighthawk_common import spec as spec_mod

STATUS_CONFIGMAP_NAMESPACE = "benchmarking"
STATUS_CONFIGMAP_TIMEOUT_SECONDS = 15
CONFIGMAP_MAX_BYTES = 1_048_576

# Statistic carrying client-measured end-to-end request latency.
LATENCY_STAT_ID = "benchmark_http_client.request_to_response"

# First line of a textproto field: `name {` or `name: value`.
_FIELD_LINE = re.compile(r"^\s*[A-Za-z_][A-Za-z0-9_]*\s*[:{]")

PERCENTILE_TARGETS = {"p50": 0.5, "p90": 0.9, "p95": 0.95, "p99": 0.99}

COUNTERS_OF_INTEREST = (
    "benchmark.http_2xx",
    "benchmark.http_3xx",
    "benchmark.http_4xx",
    "benchmark.http_5xx",
    "benchmark.pool_overflow",
    "benchmark.pool_connection_failure",
    "benchmark.stream_resets",
    "upstream_rq_total",
)

# Builtin metric formulas (source/adaptive_load/metrics_plugin_impl.cc):
#   attempted-rps = specified / duration
#   achieved-rps  = sent / duration  (errors included — NOT successes)
#   send-rate     = sent / specified
#   success-rate  = http_2xx / sent
BUILTIN_PREFIX = "metric_nighthawk.builtin_"


def _builtin_key(metric_name: str) -> str:
    """'attempted-rps' -> 'metric_nighthawk.builtin_attempted_rps'."""
    return BUILTIN_PREFIX + metric_name.replace("-", "_")


def parse_output_textproto(text: str, desc_path: str) -> dict:
    # Imported here rather than at module level: this is the only function
    # that needs protobuf. Everything below transforms plain dicts, so the
    # unit tests (which feed canned dicts) run without the runner image's
    # dependencies installed.
    from google.protobuf import json_format
    from google.protobuf import text_format

    # Drop the client's leading "goo.gle/debugproto" marker line(s).
    lines = text.splitlines()
    start = 0
    while start < len(lines) and not _FIELD_LINE.match(lines[start]):
        start += 1
    text = "\n".join(lines[start:])

    pool = spec_mod.load_pool(desc_path)
    msg = spec_mod.message_class(pool, spec_mod.OUTPUT_MESSAGE)()
    text_format.Parse(text, msg, descriptor_pool=pool)
    return json_format.MessageToDict(
        msg, preserving_proto_field_name=True, descriptor_pool=pool
    )


def _duration_seconds(value) -> float:
    """json_format renders google.protobuf.Duration as e.g. '30.000001s'."""
    if value is None:
        return 0.0
    if isinstance(value, (int, float)):
        return float(value)
    return float(str(value).rstrip("s") or 0)


def _global_result(nighthawk_output: dict) -> dict:
    results = nighthawk_output.get("results", [])
    for r in results:
        if r.get("name") == "global":
            return r
    return results[0] if results else {}


def _counters(result: dict) -> dict:
    return {
        c.get("name", ""): int(c.get("value", 0))
        for c in result.get("counters", [])
    }


def _latency_ms(result: dict) -> dict:
    """Extract mean + percentile latencies (ms) from the e2e statistic."""
    out: dict = {}
    for stat in result.get("statistics", []):
        if stat.get("id") != LATENCY_STAT_ID:
            continue
        out["latency_mean_ms"] = _duration_seconds(stat.get("mean")) * 1000.0
        out["latency_min_ms"] = _duration_seconds(stat.get("min")) * 1000.0
        out["latency_max_ms"] = _duration_seconds(stat.get("max")) * 1000.0
        percentiles = stat.get("percentiles", [])
        for label, target in PERCENTILE_TARGETS.items():
            # HdrHistogram points are irregular; first point >= target.
            for p in percentiles:
                if float(p.get("percentile", 0)) >= target:
                    out[f"{label}_ms"] = _duration_seconds(p.get("duration")) * 1000.0
                    break
        break
    return out


def _stage_row(stage: str, benchmark_result: dict) -> dict:
    nh_output = benchmark_result.get("nighthawk_service_output", {})
    options = nh_output.get("options", {})
    result = _global_result(nh_output)
    counters = _counters(result)
    duration_s = _duration_seconds(result.get("execution_duration"))

    per_worker_rps = int(options.get("requests_per_second", 0))
    concurrency = int(options.get("concurrency", "1") or "1")

    row = {
        "stage": stage,
        "start_time": benchmark_result.get("start_time", ""),
        "end_time": benchmark_result.get("end_time", ""),
        "duration_s": duration_s,
        "per_worker_rps": per_worker_rps,
        "concurrency": concurrency,
    }
    # threshold_score: +1 pass, -1 violated, absent for informational.
    failed = []
    for ev in benchmark_result.get("metric_evaluations", []):
        name = ev.get("metric_id", "").split("/")[-1]
        if name:
            row[_builtin_key(name)] = ev.get("metric_value", 0.0)
        if float(ev.get("threshold_score", 0)) < 0:
            failed.append(name)
    # Fallbacks per the native formulas when an evaluation is absent.
    sent = counters.get("upstream_rq_total", 0)
    http_2xx = counters.get("benchmark.http_2xx", 0)
    attempted_key = _builtin_key("attempted-rps")
    achieved_key = _builtin_key("achieved-rps")
    row.setdefault(attempted_key, per_worker_rps * concurrency)
    # Nighthawk (metrics_plugin_impl.cc, DurationToSeconds) divides achieved-rps
    # and send-rate by execution_duration truncated to whole seconds. Replace
    # both with the values for the exact duration.
    attempted_rps = row[attempted_key]
    achieved_rps = sent / duration_s if duration_s else 0.0
    send_rate = achieved_rps / attempted_rps if attempted_rps else 0.0
    row[achieved_key] = achieved_rps
    row[_builtin_key("send-rate")] = send_rate
    row.setdefault(
        _builtin_key("success-rate"), (http_2xx / sent) if sent else 0.0
    )
    for name in COUNTERS_OF_INTEREST:
        row[name.replace("benchmark.", "")] = counters.get(name, 0)
    row.update(_latency_ms(result))
    row["failed_thresholds"] = sorted(failed)
    return row


def stage_rows(output_dict: dict) -> list[dict]:
    rows = [
        _stage_row(f"adjusting_{i:03d}", br)
        for i, br in enumerate(output_dict.get("adjusting_stage_results", []))
    ]
    testing = output_dict.get("testing_stage_result")
    if testing:
        rows.append(_stage_row("testing", testing))
    return rows


def stats_records(rows: list[dict], tag: str, test_name: str) -> list[dict]:
    """Locust-runner-compatible stats.jsonl records (one per stage)."""
    records = []
    for row in rows:
        measurements = {
            k: v for k, v in row.items() if k not in ("stage", "start_time")
        }
        records.append(
            {
                "timestamp": row.get("start_time", ""),
                "tag": tag,
                "test_name": test_name,
                "metric": f"nighthawk_{row['stage']}",
                "measurements": measurements,
            }
        )
    return records


def session_succeeded(output_dict: dict) -> bool:
    """google.rpc.Status: absent/zero code means OK."""
    return int(output_dict.get("session_status", {}).get("code", 0)) == 0


def capacity_summary(
    output_dict: dict,
    *,
    envoy_cpu: int,
    actors: int,
    client_concurrency: int | None = None,
    tail_latency_slo_ms: float | None = None,
) -> dict:
    rows = stage_rows(output_dict)
    testing = next((r for r in rows if r["stage"] == "testing"), None)
    binding = sorted(
        {name for r in rows for name in r.get("failed_thresholds", [])}
    )
    # The search converges to the failure boundary, so the testing stage
    # can be marginal; the highest-attempted fully-clean stage is the
    # conservative counterpart.
    clean = [r for r in rows if not r.get("failed_thresholds")]
    best_clean = max(
        clean, key=lambda r: r[_builtin_key("attempted-rps")], default=None
    )
    summary = {
        "envoy_cpu": envoy_cpu,
        "actors": actors,
        "client_concurrency": client_concurrency,
        "tail_latency_slo_ms": tail_latency_slo_ms,
        "binding_threshold": binding,
        # achieved-rps of a clean stage is within successRateThreshold of
        # its successful throughput, so no derived 2xx/s metric is kept.
        "slo_max_rps": (
            best_clean[_builtin_key("achieved-rps")] if best_clean else None
        ),
        "slo_max_stage": best_clean["stage"] if best_clean else None,
        "converged": session_succeeded(output_dict) and testing is not None,
        "adjusting_stages": sum(1 for r in rows if r["stage"] != "testing"),
    }
    if testing:
        for name in ("attempted-rps", "achieved-rps", "send-rate", "success-rate"):
            summary[_builtin_key(name)] = testing.get(_builtin_key(name))
        for name in ("p50_ms", "p95_ms", "p99_ms"):
            summary[name] = testing.get(name)
    return summary


def write_jsonl(records: list[dict], path) -> None:
    with open(path, "w") as f:
        for record in records:
            f.write(json.dumps(record) + "\n")


def write_artifacts(
    output_path: Path,
    desc_path: str,
    *,
    tag: str,
    name: str,
    envoy_cpu: int,
    actors: int,
    client_concurrency: int | None,
    tail_latency_slo_ms: float | None,
    extra: dict | None = None,
) -> tuple[dict, bool]:
    """Writes results.json, stats.jsonl and capacity.json next to the client
    output at output_path, with extra merged into the capacity summary.
    Returns the summary and whether the output has a testing stage."""
    work_dir = output_path.parent
    output_dict = parse_output_textproto(output_path.read_text(), desc_path)
    (work_dir / "results.json").write_text(json.dumps(output_dict, indent=2) + "\n")
    rows = stage_rows(output_dict)
    write_jsonl(stats_records(rows, tag, name), work_dir / "stats.jsonl")
    summary = capacity_summary(
        output_dict,
        envoy_cpu=envoy_cpu,
        actors=actors,
        client_concurrency=client_concurrency,
        tail_latency_slo_ms=tail_latency_slo_ms,
    )
    summary.update(extra or {})
    (work_dir / "capacity.json").write_text(json.dumps(summary, indent=2) + "\n")
    return summary, any(row["stage"] == "testing" for row in rows)


def upload_to_gcs(local_path: Path, gcs_uri: str) -> None:
    # Imported here so non-GCS use doesn't require google-cloud-storage.
    from google.cloud import storage

    bucket_name, _, blob_path = gcs_uri[len("gs://"):].partition("/")
    storage.Client().bucket(bucket_name).blob(blob_path).upload_from_filename(
        str(local_path)
    )


def upload(src: Path, dest: str) -> None:
    if dest.startswith("gs://"):
        upload_to_gcs(src, dest)
    else:
        dest_path = Path(dest)
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(src, dest_path)


def upload_files(paths: list[Path], prefix: str) -> list[str]:
    """Uploads each path that exists to <prefix>/<name> and prints one line
    per path. Returns one line per failed upload."""
    failures = []
    for src in paths:
        if not src.exists():
            print(f"Skipping {src}: not produced", flush=True)
            continue
        dest = f"{prefix}/{src.name}"
        try:
            upload(src, dest)
            print(f"Uploaded {src} -> {dest}", flush=True)
        except Exception as e:
            print(f"Upload of {src} failed: {e}", flush=True)
            failures.append(f"upload of {src.name} failed: {e}")
    return failures


def write_status_configmap(
    cm_name: str, status_json: str, stats_jsonl: str | None = None
) -> None:
    """Write status.json (and stats.jsonl when within 1 MiB) to a ConfigMap."""
    try:
        config.load_incluster_config()
    except config.ConfigException:
        try:
            config.load_kube_config()
        except config.ConfigException:
            raise RuntimeError("no Kubernetes credentials available") from None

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
        STATUS_CONFIGMAP_NAMESPACE, body, _request_timeout=STATUS_CONFIGMAP_TIMEOUT_SECONDS
    )
