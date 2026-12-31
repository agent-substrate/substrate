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

"""Harvests server-side Prometheus ground-truth timeseries during benchmark trials.

Queries Prometheus over [T_start, T_end] and the steady-state window inside it
to capture cluster packing, node and pod PSI stalls, node network and disk
throughput, snapshot sizes, latencies and throughput, running actors, memory
working set, CPU cores used and OOM kills.
"""

import csv
import json
import math
import re
import sys
import time
import urllib.parse
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any, TextIO


def query_prometheus_instant(
    base_url: str,
    query: str,
    time_ts: float | int | None = None,
    timeout_s: float = 5.0,
) -> list[dict[str, Any]]:
    """Executes an instant query against Prometheus /api/v1/query."""
    params = {"query": query}
    if time_ts is not None:
        params["time"] = str(time_ts)
    url = f"{base_url.rstrip('/')}/api/v1/query?{urllib.parse.urlencode(params)}"
    try:
        req = urllib.request.Request(
            url, headers={"User-Agent": "Substrate-Locust-Runner"}
        )
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            if data.get("status") == "success":
                return data.get("data", {}).get("result", [])
    except Exception as e:
        print(f"Warning: Instant query failed '{query}': {e}", file=sys.stderr)
    return []


def query_prometheus_range(
    base_url: str,
    query: str,
    start_ts: int,
    end_ts: int,
    step: str = "5s",
    timeout_s: float = 8.0,
) -> list[dict[str, Any]]:
    """Executes a range query against Prometheus /api/v1/query_range."""
    # Guard against Prometheus 400 Bad Request: end must be greater than start
    if end_ts <= start_ts:
        end_ts = start_ts + 1

    params = {
        "query": query,
        "start": str(start_ts),
        "end": str(end_ts),
        "step": step,
    }
    url = f"{base_url.rstrip('/')}/api/v1/query_range?{urllib.parse.urlencode(params)}"
    try:
        req = urllib.request.Request(
            url, headers={"User-Agent": "Substrate-Locust-Runner"}
        )
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            if data.get("status") == "success":
                return data.get("data", {}).get("result", [])
    except Exception as e:
        print(f"Warning: Range query failed '{query}': {e}", file=sys.stderr)
    return []


def compute_percentiles(values: list[float]) -> dict[str, float | None]:
    """Computes min, p50, p90, p95, p99, max, avg, ignoring NaN and Inf values."""
    clean = sorted([v for v in values if not math.isnan(v) and not math.isinf(v)])
    if not clean:
        return {
            "min": None,
            "p50": None,
            "p90": None,
            "p95": None,
            "p99": None,
            "max": None,
            "avg": None,
        }
    n = len(clean)
    return {
        "min": round(clean[0], 4),
        "p50": round(clean[int(n * 0.50)], 4),
        "p90": round(clean[min(int(n * 0.90), n - 1)], 4),
        "p95": round(clean[min(int(n * 0.95), n - 1)], 4),
        "p99": round(clean[min(int(n * 0.99), n - 1)], 4),
        "max": round(clean[-1], 4),
        "avg": round(sum(clean) / n, 4),
    }


def get_steady_state_window(
    stats_history_csv: Path,
    start_ts: int,
    end_ts: int,
) -> tuple[int, int]:
    """Derives the steady-state window [T_steady, T_end] from Locust's samples.

    T_steady is the first sample reaching 90% of the highest user count the run
    reached and T_end the last, so teardown after the load stops is left out.
    The target is read from the samples rather than the `-u` flag,
    because a custom load shape ignores the flag. Unlike the frontier
    percentiles this has to stay a single threshold: the result is one
    contiguous span, which is what a Prometheus range query takes.
    """
    if not stats_history_csv.exists():
        return start_ts, end_ts

    samples: list[tuple[int, float]] = []
    try:
        with open(stats_history_csv, encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                name = row.get("Name", "")
                if (
                    name in ("", "Aggregated", "Total")
                    and "User Count" in row
                    and "Timestamp" in row
                ):
                    try:
                        samples.append((int(row["Timestamp"]),
                                        float(row["User Count"])))
                    except (ValueError, TypeError):
                        continue
    except Exception:
        # A read that threw partway leaves only the rows before the fault,
        # which drags the peak down and opens the window during ramp-up.
        samples = []

    peak = max((users for _, users in samples), default=0.0)
    if peak <= 0:
        return start_ts, end_ts

    steady = [ts for ts, users in samples if users >= peak * 0.9]
    steady_ts, last_ts = steady[0], steady[-1]

    if start_ts <= steady_ts <= end_ts:
        return steady_ts, min(max(last_ts, steady_ts), end_ts)
    return start_ts, end_ts


def start_steady_window_at(
    window: tuple[int, int],
    not_before: int | None,
    log: Callable[[str], None] | None = None,
) -> tuple[int, int]:
    """The steady-state window, started at not_before when that falls inside
    [start, end). A turnover run is measured from the end of its fill
    (turnover_window.py), which comes after all its users have started."""
    start, end = window
    if not_before is None:
        return start, end
    if start <= not_before < end:
        return not_before, end
    if log is not None:
        log(
            f"Turnover start {not_before} lies outside detected steady-state "
            f"window [{start}, {end}]; keeping [{start}, {end}]"
        )
    return start, end


def _parse_instant_float(res: list[dict[str, Any]]) -> float | None:
    if res and "value" in res[0]:
        try:
            v = float(res[0]["value"][1])
            return None if math.isnan(v) or math.isinf(v) else round(v, 4)
        except (IndexError, TypeError, ValueError):
            # Malformed response yields None for this field without failing harvest.
            pass
    return None


def _window_growth(selector: str, start_ts: int) -> str:
    """Each series' growth since start_ts, for a query read at the window end.

    Subtracts per series, so a series that is gone by the end, such as a
    previous test's atelet that the telemetry-meter still exports at the
    start, adds nothing. A series absent at the start counts from zero.
    """
    return f"{selector} - ({selector} @ {start_ts} or {selector} * 0)"


def _window_delta(
    prom_url: str, selector: str, start_ts: int, end_ts: int
) -> tuple[float | None, float | None]:
    """Returns (growth, total) for the counter sum(selector): the growth of
    its series between start_ts and end_ts, and its value at end_ts.

    Exact where increase() is not: increase() drops everything before the first
    sample of a series born inside the window. Both edges are read in one query
    at `end_ts`, so a failed read leaves the delta unknown. A process that
    restarts under the same labels resets its counter, and its series adds a
    negative term. When that makes the sum negative, the delta is unknown;
    otherwise the delta undercounts. A process that restarts under new labels
    loses the growth of its old series, so the delta undercounts too.
    """
    now = f"sum({selector})"
    delta = _parse_instant_float(query_prometheus_instant(
        prom_url, f"sum({_window_growth(selector, start_ts)})", time_ts=end_ts,
    ))
    end = _parse_instant_float(
        query_prometheus_instant(prom_url, now, time_ts=end_ts)
    )
    if delta is not None and delta < 0:
        delta = None
    return delta, end


def _query_window_quantile(
    prom_url: str,
    quantile: float,
    buckets: str,
    start_ts: int,
    end_ts: int,
    unit_scale: float = 1.0,
) -> float | None:
    """A histogram quantile over the bucket growth between two instants.

    Uses the same two reads as `_window_delta`, so percentiles cover the same
    events as the counts; rate() would skip growth before its first sample.
    """
    query = (
        f"histogram_quantile({quantile}, sum by (le) "
        f"({_window_growth(buckets, start_ts)})) / {unit_scale}"
    )
    return _parse_instant_float(
        query_prometheus_instant(prom_url, query, time_ts=end_ts)
    )


# Each worker pod's whole cgroup, systemd or cgroupfs; drops the pause container.
POD_PSI_SELECTOR = (
    'pod=~"benchmark-worker.*", container="", '
    'id=~".*[/-]pod[^/]+(\\\\.slice)?"'
)


def _psi_query(
    resource: str, selector: str = 'container="node"', by: str = "instance"
) -> str:
    """The stall percentage query for one PSI resource, summed by `by`.

    `_waiting_` is PSI "some" (at least one task stalled); cAdvisor also
    exports `_stalled_`, PSI "full" (all tasks stalled). "some" is the earlier
    warning signal and the CPU full-stall series carries none, so one series
    keeps the three comparable. Both are scraped, so "full" stays available.
    """
    return (
        f'sum by ({by}) (rate(container_pressure_{resource}_waiting_seconds_total'
        f'{{{selector}}}[1m])) * 100'
    )


def _node_psi_query(resource: str) -> str:
    """Node stall percentage, kept to nodes hosting a worker pod at that time.

    System nodes run no actors, and averaging them in would dilute the stall.
    A worker pod counts only while its own PSI series has a rate: cAdvisor
    stamps its samples, so a deleted pod's series lingers for the lookback.
    """
    return (
        f"{_psi_query(resource)} and on (instance) "
        f"{_psi_query(resource, POD_PSI_SELECTOR)}"
    )


def _in_live_worker(expr: str) -> str:
    """expr on a pod-scope leaf, kept to live benchmark worker pods.

    cAdvisor labels nested cgroups by id only, so this joins the leaf's parent
    scope to the worker container's own id.
    """
    return (
        f'label_replace({expr}, "scope", "$1", "id", "(.*)/[^/]+")'
        f' and on (scope) label_replace({WORKER_PODS}, "scope", "$1", "id", "(.*)")'
    )


def _system_psi_query(container: str, kind: str) -> str:
    """CPU stall percentage of an ate-system container on worker nodes.

    max, not sum: a container restart briefly has 2 series.
    """
    return (
        f"max by (pod, instance) (rate(container_pressure_cpu_{kind}_seconds_total"
        f'{{namespace="ate-system", pod=~"atelet-.+", container="{container}"}}[1m]))'
        f" * 100 and on (instance) count by (instance) ({WORKER_PODS})"
    )


def _leaf_psi_query(leaf: str, kind: str) -> str:
    """CPU stall percentage per leaf of a live benchmark worker pod."""
    return _in_live_worker(
        f"rate(container_pressure_cpu_{kind}_seconds_total{{{leaf}}}[1m]) * 100"
    )


def _actor_throttled_query() -> str:
    """Percentage of CFS periods each actor leaf hit its cpu.max quota in.

    An idle leaf has no periods, so 0/0 gives NaN, which compute_percentiles drops.
    """
    return _in_live_worker(
        f"rate(container_cpu_cfs_throttled_periods_total{{{ACTOR_LEAF}}}[1m])"
        f" / rate(container_cpu_cfs_periods_total{{{ACTOR_LEAF}}}[1m]) * 100"
    )


def _node_disk_query(counter: str) -> str:
    """Disk MiB/s per node and device, kept to nodes hosting a live worker pod.

    cAdvisor counts the whole node's I/O on its root cgroup. Workers are found
    by CPU rate, as for the node working set, so this works without PSI.
    """
    return (
        f"sum by (instance, device) (rate(container_fs_{counter}_bytes_total"
        f'{{container="node"}}[1m])) / {2**20}'
        f" and on (instance) count by (instance) ({WORKER_PODS})"
    )


def _steady_values(
    results: list[dict[str, Any]], steady_start_ts: int, steady_end_ts: int
) -> list[float]:
    """Every range series value inside [steady_start_ts, steady_end_ts]."""
    vals = []
    for s in results:
        for pt in s.get("values", []):
            try:
                if steady_start_ts <= int(pt[0]) <= steady_end_ts:
                    # NaN and Inf are filtered downstream by compute_percentiles.
                    vals.append(float(pt[1]))
            except (ValueError, IndexError):
                pass
    return vals


def _snapshot_op(op: str, suffix: str) -> str:
    """atelet's histogram for a whole suspend (checkpoint) or resume (restore).

    Buckets reach 60s. Every snapshot kind counts, like the size metric, which
    has no kind label.
    """
    return f'ate_actor_{op}_duration_seconds_{suffix}{{ate_snapshot_phase="total"}}'


def _series_samples(series: dict[str, Any]) -> dict[int, float]:
    """A range series' finite values by timestamp; malformed points are skipped.

    Inf is dropped as well as NaN: these reach server_summary.json, and
    json.dumps would emit a bare Infinity that strict parsers reject.
    """
    samples: dict[int, float] = {}
    for pt in series.get("values", []):
        try:
            t, val = int(pt[0]), float(pt[1])
        except (ValueError, IndexError, TypeError):
            continue
        if not math.isnan(val) and not math.isinf(val):
            samples[t] = val
    return samples


def _process_key(metric: dict[str, str]) -> str:
    """`exported_instance` when a collector re-exports, else the scraped one."""
    return metric.get("exported_instance") or metric.get("instance", "")


def _harvest_cluster_packing(
    prom_url: str,
    start_ts: int,
    end_ts: int,
    steady_start_ts: int,
    steady_end_ts: int,
) -> dict[str, Any]:
    """Workers with an actor over all workers, per sample and as percentiles."""
    packing_query = (
        'ate_workerpool_workers{ate_workerpool_name="benchmark-worker"}'
    )
    packing_series = query_prometheus_range(
        prom_url, packing_query, start_ts, end_ts, step="10s"
    )

    # State maps per ateapi process, per sample.
    by_instance: dict[str, dict[int, dict[str, float]]] = {}
    for series in packing_series:
        metric = series.get("metric", {})
        state = metric.get("ate_worker_state", "unknown")
        samples = by_instance.setdefault(_process_key(metric), {})
        for t, val in _series_samples(series).items():
            samples.setdefault(t, {})[state] = val

    # The collector re-exports exited ateapis until they expire, so read
    # the process whose series runs latest, which is a live one.
    last_seen = {i: max(s) for i, s in by_instance.items() if s}
    ts_packing_map: dict[int, dict[str, float]] = {}
    for t in sorted({t for s in by_instance.values() for t in s}):
        live = max(
            (i for i in last_seen if t in by_instance[i]),
            key=lambda i: (last_seen[i], i),
        )
        ts_packing_map[t] = by_instance[live][t]

    packing_points = []
    steady_packing_ratios = []
    for t in sorted(ts_packing_map.keys()):
        states = ts_packing_map[t]
        busy = states.get("partial", 0.0) + states.get("at_capacity", 0.0)
        # The states partition the pool, so this is its size at this sample.
        total = sum(states.values())
        # The total is recorded either way, but a ratio over zero workers is
        # not a reading, so it stays null rather than taking a stand-in.
        ratio = round(busy / total, 4) if total > 0 else None
        packing_points.append({
            "timestamp": t,
            "busy_workers": busy,
            "total_workers": total,
            "packing_ratio": ratio,
        })
        if steady_start_ts <= t <= steady_end_ts and ratio is not None:
            steady_packing_ratios.append(ratio)

    return {
        "summary": compute_percentiles(steady_packing_ratios),
        "timeseries": packing_points,
    }


def _harvest_node_psi(
    prom_url: str, start_ts: int, end_ts: int, steady_start_ts: int,
    steady_end_ts: int,
) -> dict[str, Any]:
    """Worker node stall percentages, every node's steady samples pooled."""
    out: dict[str, Any] = {}
    nodes: set[str] = set()
    for key, resource in (("cpu", "cpu"), ("mem", "memory"), ("io", "io")):
        res = query_prometheus_range(
            prom_url, _node_psi_query(resource), start_ts, end_ts, step="10s"
        )
        nodes.update(s.get("metric", {}).get("instance", "") for s in res)
        out[f"{key}_stall_pct"] = compute_percentiles(
            _steady_values(res, steady_start_ts, steady_end_ts)
        )
    out["nodes"] = len(nodes - {""})
    return out


def _harvest_pod_psi(
    prom_url: str, start_ts: int, end_ts: int, steady_start_ts: int,
    steady_end_ts: int,
) -> dict[str, Any]:
    """Worker pod stall percentages, every pod's steady samples pooled."""
    out: dict[str, Any] = {}
    pods: set[str] = set()
    for key, resource in (("cpu", "cpu"), ("mem", "memory"), ("io", "io")):
        res = query_prometheus_range(
            prom_url, _psi_query(resource, POD_PSI_SELECTOR, "pod"),
            start_ts, end_ts, step="10s",
        )
        pods.update(s.get("metric", {}).get("pod", "") for s in res)
        out[f"{key}_stall_pct"] = compute_percentiles(
            _steady_values(res, steady_start_ts, steady_end_ts)
        )
    out["pods"] = len(pods - {""})
    return out


def _harvest_system_psi(
    prom_url: str, start_ts: int, end_ts: int, steady_start_ts: int,
    steady_end_ts: int,
) -> dict[str, Any]:
    """CPU stall of atelet, the node object-store plugin and the worker leaf.

    Each block pools its pods' steady samples. `worker` is the worker's own
    leaf, without the actors that share its pod.
    """
    # Each block's query and its first argument.
    blocks = [(key, _system_psi_query, container)
              for key, container in SYSTEM_CONTAINERS.items()]
    blocks.append(("worker", _leaf_psi_query, WORKER_LEAF))
    out: dict[str, Any] = {}
    for key, query, arg in blocks:
        block: dict[str, Any] = {}
        for name, kind in PSI_KINDS:
            res = query_prometheus_range(
                prom_url, query(arg, kind), start_ts, end_ts, step="10s"
            )
            block[f"cpu_{name}_pct"] = compute_percentiles(
                _steady_values(res, steady_start_ts, steady_end_ts)
            )
        out[key] = block
    return out


def _harvest_actor_psi(
    prom_url: str, start_ts: int, end_ts: int, steady_start_ts: int,
    steady_end_ts: int,
) -> dict[str, Any]:
    """CPU stall and throttling of actor leaves, every leaf's steady samples pooled."""
    out: dict[str, Any] = {}
    queries = {f"cpu_{name}_pct": _leaf_psi_query(ACTOR_LEAF, kind)
               for name, kind in PSI_KINDS}
    queries["cpu_throttled_pct"] = _actor_throttled_query()
    for key, query in queries.items():
        res = query_prometheus_range(prom_url, query, start_ts, end_ts, step="10s")
        out[key] = compute_percentiles(
            _steady_values(res, steady_start_ts, steady_end_ts)
        )
    return out


def _harvest_node_disk(
    prom_url: str, start_ts: int, end_ts: int, steady_start_ts: int,
    steady_end_ts: int,
) -> dict[str, Any]:
    """Worker node disk MiB/s, every node's steady samples pooled per device."""
    out: dict[str, Any] = {}
    nodes: set[str] = set()
    for key, counter in (("read", "reads"), ("write", "writes")):
        res = query_prometheus_range(
            prom_url, _node_disk_query(counter), start_ts, end_ts, step="10s"
        )
        nodes.update(s.get("metric", {}).get("instance", "") for s in res)
        devices: dict[str, list[dict[str, Any]]] = {}
        for s in res:
            devices.setdefault(s.get("metric", {}).get("device", ""), []).append(s)
        out[f"{key}_mb_s"] = {
            device: compute_percentiles(
                _steady_values(series, steady_start_ts, steady_end_ts)
            )
            for device, series in sorted(devices.items())
        }
    out["nodes"] = len(nodes - {""})
    return out


def _harvest_node_system(
    prom_url: str, start_ts: int, end_ts: int, steady_start_ts: int,
    steady_end_ts: int,
) -> dict[str, Any]:
    """Worker node network use, every node's steady samples pooled.
    A resource cAdvisor does not report is null, not 0."""
    out: dict[str, Any] = {}
    for key, query in NODE_SYSTEM_QUERIES.items():
        res = query_prometheus_range(
            prom_url, f"({query}) {_WORKER_NODES}", start_ts, end_ts, step="10s"
        )
        out[key] = compute_percentiles(
            _steady_values(res, steady_start_ts, steady_end_ts)
        )
    return out


def _ratio(
    num: float | None, den: float | None, scale: float = 1.0
) -> float | None:
    """num / den / scale, or None when either is unknown or den is zero."""
    if num is None or not den:
        return None
    return round(num / den / scale, 4)


def _harvest_snapshots(
    prom_url: str, steady_start_ts: int, steady_end_ts: int, lag_s: int = 0
) -> dict[str, Any]:
    """Snapshot sizes, checkpoint volume, latencies and write throughput.

    The atelet exports on an interval, so observations land up to `lag_s` late.
    Both edges are read `lag_s // 2` late, the middle of that delay.
    """
    start_at, end_at = steady_start_ts + lag_s // 2, steady_end_ts + lag_s // 2
    mb = 1024 * 1024

    def delta(query: str) -> float | None:
        return _window_delta(prom_url, query, start_at, end_at)[0]

    def quantiles(buckets: str, scale: float = 1.0) -> list[float | None]:
        return [
            _query_window_quantile(
                prom_url, q, buckets, start_at, end_at, unit_scale=scale
            )
            for q in (0.50, 0.90, 0.95, 0.99)
        ]

    # Sizes and the checkpoint count scope to the memory image, which each
    # checkpoint writes once: pages.img (gVisor) or memory-ranges (microVM).
    # A run mixing both runtimes blends their sizes into one distribution.
    snap_selector = (
        'atelet_snapshot_size_bytes%s{file_name=~"pages.img|memory-ranges"}'
    )
    size_q = quantiles(snap_selector % "_bucket", scale=mb)

    count, count_end = _window_delta(
        prom_url, snap_selector % "_count", start_at, end_at
    )
    window_checkpoints = round(count) if count is not None else None
    c_end = round(count_end) if count_end is not None else None
    snap_avg = _ratio(delta(snap_selector % "_sum"), count, scale=mb)

    def op_mean(op: str) -> float | None:
        return _ratio(
            delta(_snapshot_op(op, "sum")), delta(_snapshot_op(op, "count"))
        )

    restore_q = quantiles(_snapshot_op("restore", "bucket"))
    ckpt_q = quantiles(_snapshot_op("checkpoint", "bucket"))

    # All files' bytes over `total`-phase seconds.
    written = delta("atelet_snapshot_size_bytes_sum")
    spent = delta(
        'ate_actor_checkpoint_duration_seconds_sum{ate_snapshot_phase="total"}'
    )
    checkpoint_mb_s = _ratio(written, spent, scale=mb)

    return {
        "size_p50_mb": size_q[0],
        "size_p90_mb": size_q[1],
        "size_p95_mb": size_q[2],
        "size_p99_mb": size_q[3],
        "size_avg_mb": snap_avg,
        "checkpoints_in_window": window_checkpoints,
        "checkpoints_cumulative": c_end,
        "restore_p50_s": restore_q[0],
        "restore_p90_s": restore_q[1],
        "restore_p95_s": restore_q[2],
        "restore_p99_s": restore_q[3],
        "restore_mean_s": op_mean("restore"),
        "checkpoint_p50_s": ckpt_q[0],
        "checkpoint_p90_s": ckpt_q[1],
        "checkpoint_p95_s": ckpt_q[2],
        "checkpoint_p99_s": ckpt_q[3],
        "checkpoint_mean_s": op_mean("checkpoint"),
        "checkpoint_mb_s": checkpoint_mb_s,
    }


def _count_active_actors(
    prom_url: str,
    start_ts: int,
    end_ts: int,
    steady_start_ts: int,
    steady_end_ts: int,
    lag_s: int = 0,
) -> dict[str, Any]:
    """Running actors over the run, cluster-wide.

    `summary` is percentiles of the cluster-wide total over the steady window.
    `timeseries` covers the whole run, ramp-up included: every 10s, the total
    and `active_atelets` hosting an actor. `atelets` counts the atelet
    processes seen in the run, not nodes.

    The atelet drops a template's series when its last actor on the node
    leaves, so at a step where at least one atelet reported, a missing series
    is zero actors. A step where none reported is skipped, since a failed
    scrape looks the same as no actors anywhere. If the metric was never seen,
    every field stays null.

    The collector re-exports an exited atelet's last value for about 5 minutes,
    so a restarted atelet can briefly count twice. An atelet scraped directly
    and through a collector shows up under 2 keys and is not merged.

    The atelet exports it like the snapshot block, so it is read `lag_s // 2`
    late and each point is stamped back by the same amount.
    """
    shift = lag_s // 2
    first, last = start_ts + shift, max(end_ts, start_ts + 1) + shift
    steady_first, steady_last = steady_start_ts + shift, steady_end_ts + shift
    res = query_prometheus_range(
        prom_url,
        "sum by (instance, exported_instance) (ate_actor_stats_sampled_actors)",
        first, last, step="10s",
    )
    # Same key as packing; 2 series under one key (e.g. 2 collector replicas)
    # describe the same atelet, so they merge by max, not sum.
    by_atelet: dict[str, dict[int, float]] = {}
    for series in res:
        new = _series_samples(series)
        if not new:
            continue
        samples = by_atelet.setdefault(_process_key(series.get("metric", {})), {})
        for t, v in new.items():
            samples[t] = max(samples.get(t, v), v)

    if not by_atelet:
        return {
            "summary": compute_percentiles([]),
            "atelets": None,
            "timeseries": [],
        }

    # Range query samples land on first + k * step.
    points, steady_totals = [], []
    for t in range(first, last + 1, 10):
        if not any(t in s for s in by_atelet.values()):
            continue
        counts = [s.get(t, 0.0) for s in by_atelet.values()]
        total = sum(counts)
        points.append({
            "timestamp": t - shift,
            "active_actors": total,
            "active_atelets": sum(1 for v in counts if v > 0),
        })
        if steady_first <= t <= steady_last:
            steady_totals.append(total)
    return {
        "summary": compute_percentiles(steady_totals),
        "atelets": len(by_atelet),
        "timeseries": points,
    }


# Live worker pods: the rate drops a deleted pod's stale series in ~1 min, not 5.
WORKER_PODS = (
    "rate(container_cpu_usage_seconds_total"
    '{namespace="benchmark-workloads", container="worker"}[1m]) > 0'
)

# atelet's pod holds the node object-store plugin as a sidecar. ate-api-server
# runs one too, so the pod name keeps it to the node's.
SYSTEM_CONTAINERS = {"atelet": "atelet", "objectstore_plugin": "objectstore-plugin"}

# An actor's own leaf under a worker container: <uid> on microVM, <uid>-_sandbox
# on gVisor, and <uid>-_ckpt while a gVisor checkpoint moves the sentry there.
# gVisor's <uid>-<container> leaves stay empty and are left out.
# _in_live_worker checks the parent, so these match the last path element only.
ACTOR_LEAF = (
    'id=~".*/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}'
    '-[0-9a-f]{12}(-_sandbox|-_ckpt)?"'
)

# The worker's own processes, moved into this leaf by the worker at startup.
WORKER_LEAF = 'id=~".*/worker"'

# PSI "some" and "full", as cAdvisor names them.
PSI_KINDS = (("some", "waiting"), ("full", "stalled"))

# Only nodes/pods with a live worker; max, not sum: a restart briefly has 2 series.
WORKING_SET_QUERIES = {
    "node": (
        'max by (instance) (container_memory_working_set_bytes{container="node"})'
        f" and on (instance) count by (instance) ({WORKER_PODS})"
    ),
    "worker": (
        "max by (pod) (container_memory_working_set_bytes"
        '{namespace="benchmark-workloads", container="worker"})'
        f" and on (pod) ({WORKER_PODS})"
    ),
    "atelet": (
        "max by (pod, instance) (container_memory_working_set_bytes"
        '{namespace="ate-system", container="atelet"})'
        f" and on (instance) count by (instance) ({WORKER_PODS})"
    ),
}

# Actors' working set and running count per atelet, all templates summed; keyed
# like packing and active_actors. Not node names, so no worker filter: the
# atelet stops exporting on a node with no running actor.
ACTOR_WORKING_SET = (
    "sum by (instance, exported_instance) (ate_actor_stats_memory_working_set_bytes)"
)
ACTOR_COUNT = "sum by (instance, exported_instance) (ate_actor_stats_sampled_actors)"
WORKING_SET_KEYS = (*WORKING_SET_QUERIES, "actor", "per_actor")

# CPU cores used, by the same owners as the working set. A rate, so the two
# series of a restarted pod add up to that pod's use.
CPU_QUERIES = {
    "node": (
        "sum by (instance) (rate(container_cpu_usage_seconds_total"
        '{container="node"}[1m]))'
        f" and on (instance) count by (instance) ({WORKER_PODS})"
    ),
    "worker": (
        "sum by (pod) (rate(container_cpu_usage_seconds_total"
        '{namespace="benchmark-workloads", container="worker"}[1m]))'
    ),
    "atelet": (
        "sum by (pod, instance) (rate(container_cpu_usage_seconds_total"
        '{namespace="ate-system", container="atelet"}[1m]))'
        f" and on (instance) count by (instance) ({WORKER_PODS})"
    ),
}
# The atelet adds each activation's CPU time about once a minute, so the rate
# window spans a few samples.
ACTOR_CPU = (
    "sum by (instance, exported_instance) "
    "(rate(ate_actor_stats_cpu_time_seconds_total[3m]))"
)
CPU_KEYS = (*CPU_QUERIES, "actor")

BYTES_PER_GIB = 2**30

# Worker node network throughput in MiB/s, from cAdvisor's root cgroup
# (container="node"). Only nodes with a live worker. Only NIC names count:
# pod traffic also crosses a pod's host-side interface, such as gke*, lxc* or
# AWS's eni*. en[opsx] are the predictable NIC names.
_WORKER_NODES = f"and on (instance) count by (instance) ({WORKER_PODS})"
NIC_PATTERN = "eth.*|en[opsx].*"
_NODE_NICS = f'container="node",interface=~"{NIC_PATTERN}"'
NODE_SYSTEM_QUERIES = {
    "net_rx_mb_s": (
        f"sum by (instance) (rate(container_network_receive_bytes_total{{{_NODE_NICS}}}[1m]))"
        " / 2^20"
    ),
    "net_tx_mb_s": (
        f"sum by (instance) (rate(container_network_transmit_bytes_total{{{_NODE_NICS}}}[1m]))"
        " / 2^20"
    ),
}


def _label_key(metric: dict[str, str]) -> tuple:
    """Every label, so each series keeps its own key."""
    return tuple(sorted(metric.items()))


def _read_series(
    prom_url: str, query: str, start_ts: int, end_ts: int, shift: int = 0,
    key: Callable[[dict[str, str]], Any] = _label_key,
) -> dict[Any, dict[int, float]]:
    """Samples per `key` every 10s, read `shift` late and moved back by it.

    Series sharing a key describe the same thing, so they merge by max.
    """
    res = query_prometheus_range(
        prom_url, query, start_ts + shift, end_ts + shift, step="10s"
    )
    out: dict[Any, dict[int, float]] = {}
    for series in res:
        new = _series_samples(series)
        if not new:
            continue
        samples = out.setdefault(key(series.get("metric", {})), {})
        for t, val in new.items():
            samples[t - shift] = max(samples.get(t - shift, val), val)
    return out


def _summarize(
    series: dict[Any, dict[int, float]],
    steady_start_ts: int,
    steady_end_ts: int,
    unit: str,
    divisor: float = 1,
) -> dict[str, Any]:
    """Steady percentiles, series seen in steady, and a 10s sum/max timeseries.

    Samples are divided by `divisor`; `unit` names the timeseries fields.
    """
    by_ts: dict[int, list[float]] = {}
    steady: list[float] = []
    steady_series = 0
    for samples in series.values():
        in_steady = False
        for t, val in samples.items():
            scaled = val / divisor
            by_ts.setdefault(t, []).append(scaled)
            if steady_start_ts <= t <= steady_end_ts:
                steady.append(scaled)
                in_steady = True
        steady_series += in_steady
    return {
        "summary": compute_percentiles(steady),
        "count": steady_series if by_ts else None,
        "timeseries": [
            {
                "timestamp": t,
                f"total_{unit}": round(sum(v), 4),
                f"max_{unit}": round(max(v), 4),
            }
            for t, v in sorted(by_ts.items())
        ],
    }


def _measure_working_set(
    prom_url: str,
    start_ts: int,
    end_ts: int,
    steady_start_ts: int,
    steady_end_ts: int,
    lag_s: int = 0,
) -> dict[str, Any]:
    """Working set GiB per node, worker, atelet and actor; null, not 0, with no series.

    `worker` is the whole worker pod, every actor on it included. `actor` is the
    atelet's sum over the actors it measured, per atelet; `per_actor` divides it
    by their count. The atelet samples about once a minute and exports late, so
    both are read `lag_s // 2` late and moved back onto the run's 10s grid.
    """
    def summarize(series: dict[Any, dict[int, float]]) -> dict[str, Any]:
        return _summarize(
            series, steady_start_ts, steady_end_ts, "gb", BYTES_PER_GIB
        )

    out: dict[str, Any] = {
        key: summarize(_read_series(prom_url, query, start_ts, end_ts))
        for key, query in WORKING_SET_QUERIES.items()
    }
    shift = lag_s // 2
    actor = _read_series(
        prom_url, ACTOR_WORKING_SET, start_ts, end_ts, shift, key=_process_key
    )
    count = _read_series(
        prom_url, ACTOR_COUNT, start_ts, end_ts, shift, key=_process_key
    )
    out["actor"] = summarize(actor)
    # Same atelet and timestamp; a missing or zero count is skipped.
    out["per_actor"] = summarize({
        key: {t: v / count[key][t] for t, v in samples.items()
              if count.get(key, {}).get(t)}
        for key, samples in actor.items()
    })
    return out


def _measure_cpu(
    prom_url: str,
    start_ts: int,
    end_ts: int,
    steady_start_ts: int,
    steady_end_ts: int,
    lag_s: int = 0,
) -> dict[str, Any]:
    """CPU cores used per node, worker, atelet and actor; null, not 0, with no series.

    `worker` is the whole worker pod: the actors on it and the suspend, restore
    and sandbox work done for them. `actor` is the atelet's sum over the actors
    it measured, per atelet, read `lag_s // 2` late like the actor working set.
    """
    def summarize(series: dict[Any, dict[int, float]]) -> dict[str, Any]:
        return _summarize(series, steady_start_ts, steady_end_ts, "cores")

    out: dict[str, Any] = {
        key: summarize(_read_series(prom_url, query, start_ts, end_ts))
        for key, query in CPU_QUERIES.items()
    }
    out["actor"] = summarize(_read_series(
        prom_url, ACTOR_CPU, start_ts, end_ts, lag_s // 2, key=_process_key
    ))
    return out


# A global OOM logs no oom_memcg, so cAdvisor counts it on `/` (container="node").
OOM_NODE = 'container="node"'
# Kills in a worker pod: nested actor sandbox cgroups, then the worker container's.
OOM_POD = (
    r'pod="", id=~".*/cri-containerd-[^/]+\\.scope/.+"',
    'namespace="benchmark-workloads", container="worker"',
)


def _oom_growth_query(selector: str, start_ts: int, window_s: int) -> str:
    """OOMs in the window, clamped per series; `or vector(0)` so [] = failed read."""
    s = f"container_oom_events_total{{{selector}}}"
    peak = f"max_over_time({s}[{window_s}s])"
    return f"sum(clamp_min({peak} - ({s} @ {start_ts} or {peak} * 0), 0)) or vector(0)"


# From the Kubernetes API, read in runner.py.
WORKER_POD_FIELDS = (
    "worker_restarts", "worker_oomkilled_pods", "evicted", "worker_pods_lost",
)


def _count_oom_events(prom_url: str, start_ts: int, end_ts: int) -> dict[str, Any]:
    """OOM kills over the run; a failed read is null, not 0.

    `node` counts global OOMs only. `pod` is best effort: a kill counts only if
    its cgroup lasts until the scrape, so it usually misses a node-allocatable
    OOM and a group kill of the whole worker, but a non-zero value is real.
    """
    window_s = max(end_ts - start_ts, 1)
    out: dict[str, Any] = {
        "node": None,
        "pod": None,
        "window": {"start_ts": start_ts, "end_ts": end_ts},
    }
    if not query_prometheus_instant(
        prom_url, "count(container_oom_events_total)", time_ts=end_ts
    ):
        return out  # Metric not scraped.

    def grown(selector: str) -> int | None:
        v = _parse_instant_float(query_prometheus_instant(
            prom_url, _oom_growth_query(selector, start_ts, window_s),
            time_ts=end_ts,
        ))
        return None if v is None else int(round(v))

    out["node"] = grown(OOM_NODE)
    # Two reads, as `@` takes a selector, not (A or B); half a read is no read.
    pod = [grown(sel) for sel in OOM_POD]
    out["pod"] = None if None in pod else sum(pod)
    return out


def harvest_server_telemetry(
    prom_url: str,
    start_ts: int,
    end_ts: int,
    steady_start_ts: int,
    lag_s: int = 0,
    steady_end_ts: int | None = None,
) -> dict[str, Any]:
    """Harvests the ground truth metric streams from Prometheus.

    Only the atelet-exported snapshot, active actor, actor working set and
    actor CPU blocks are read late, by `lag_s // 2`; packing, PSI, node disk,
    the cAdvisor working set and CPU, and OOM counts aren't shifted and are
    read over the run window as is.
    """
    steady_end = end_ts if steady_end_ts is None else steady_end_ts
    return {
        "cluster_packing": _harvest_cluster_packing(
            prom_url, start_ts, end_ts, steady_start_ts, steady_end
        ),
        "node_psi": _harvest_node_psi(
            prom_url, start_ts, end_ts, steady_start_ts, steady_end
        ),
        "pod_psi": _harvest_pod_psi(
            prom_url, start_ts, end_ts, steady_start_ts, steady_end
        ),
        "system_psi": _harvest_system_psi(
            prom_url, start_ts, end_ts, steady_start_ts, steady_end
        ),
        "actor_psi": _harvest_actor_psi(
            prom_url, start_ts, end_ts, steady_start_ts, steady_end
        ),
        "node_disk": _harvest_node_disk(
            prom_url, start_ts, end_ts, steady_start_ts, steady_end
        ),
        "node_system": _harvest_node_system(
            prom_url, start_ts, end_ts, steady_start_ts, steady_end
        ),
        "snapshots": _harvest_snapshots(
            prom_url, steady_start_ts, steady_end, lag_s
        ),
        "active_actors": _count_active_actors(
            prom_url, start_ts, end_ts, steady_start_ts, steady_end, lag_s
        ),
        "working_set": _measure_working_set(
            prom_url, start_ts, end_ts, steady_start_ts, steady_end, lag_s
        ),
        "cpu": _measure_cpu(
            prom_url, start_ts, end_ts, steady_start_ts, steady_end, lag_s
        ),
        "oom_events": _count_oom_events(prom_url, start_ts, end_ts),
    }


def extract_and_record_server_telemetry(
    prom_url: str,
    start_ts: int,
    end_ts: int,
    stats_history_csv: Path,
    output_json_path: Path,
    jsonl_path: Path,
    data_ts: str,
    tag: str,
    test_name: str,
    logs: TextIO | None = None,
    lag_s: int = 70,
    worker_pods: dict[str, int | None] | None = None,
    steady_not_before: int | None = None,
) -> None:
    """Entry point called by runner.py to query Prometheus and persist artifacts.

    Waits until `end_ts + lag_s` first, so the atelet's last export of the run
    has been scraped; lag_s must cover its export interval plus one scrape.
    `worker_pods` (WORKER_POD_FIELDS) joins `oom_events`; null when not given.
    `steady_not_before`, when inside the steady-state window, starts it.
    """
    def log(msg: str) -> None:
        if logs:
            print(f"[ServerTelemetry] {msg}", file=logs, flush=True)
        print(f"[ServerTelemetry] {msg}", flush=True)

    wait_s = max(0.0, end_ts + lag_s - time.time())
    if wait_s:
        log(f"Waiting {wait_s:.0f}s for the atelet's last export to be scraped...")
        time.sleep(wait_s)

    log(f"Harvesting Prometheus metrics from {prom_url} over [{start_ts}, {end_ts}]...")
    steady_start, steady_end = start_steady_window_at(
        get_steady_state_window(stats_history_csv, start_ts, end_ts),
        steady_not_before,
        log=log,
    )
    log(
        f"Detected steady-state window: [{steady_start}, {steady_end}] "
        f"({steady_end - steady_start}s), atelet-exported reads (snapshots, "
        f"active actors) at [{steady_start + lag_s // 2}, {steady_end + lag_s // 2}]"
    )

    telemetry = harvest_server_telemetry(
        prom_url, start_ts, end_ts, steady_start, lag_s,
        steady_end_ts=steady_end,
    )
    telemetry.setdefault("oom_events", {}).update(
        {k: (worker_pods or {}).get(k) for k in WORKER_POD_FIELDS}
    )

    full_artifact = {
        "metadata": {
            "test_name": test_name,
            "tag": tag,
            "data_timestamp": data_ts,
            "prom_url": prom_url,
            "start_ts": start_ts,
            "end_ts": end_ts,
            "steady_start_ts": steady_start,
            "steady_end_ts": steady_end,
            "atelet_lag_s": lag_s,
        },
        **telemetry,
    }

    output_json_path.write_text(
        json.dumps(full_artifact, indent=2) + "\n", encoding="utf-8"
    )
    log(f"Wrote server summary artifact to {output_json_path}")

    # Append normalized single-row summary into stats.jsonl
    packing_s = telemetry.get("cluster_packing", {}).get("summary", {})
    psi = telemetry.get("node_psi", {})
    pod_psi = telemetry.get("pod_psi", {})
    disk = telemetry.get("node_disk", {})
    snaps = telemetry.get("snapshots", {})
    ps = ("p50", "p90", "p95", "p99")

    measurements: dict[str, Any] = {
        f"cluster_packing_{p}": packing_s.get(p) for p in ps
    }
    for res in ("cpu", "mem", "io"):
        for p in ps:
            measurements[f"psi_{res}_stall_{p}"] = (
                psi.get(f"{res}_stall_pct", {}).get(p)
            )
            measurements[f"pod_psi_{res}_stall_{p}"] = (
                pod_psi.get(f"{res}_stall_pct", {}).get(p)
            )
    system_psi = telemetry.get("system_psi", {})
    for block in (*SYSTEM_CONTAINERS, "worker"):
        for name, _ in PSI_KINDS:
            for p in ps:
                measurements[f"system_psi_{block}_cpu_{name}_{p}"] = (
                    system_psi.get(block, {}).get(f"cpu_{name}_pct", {}).get(p)
                )
    actor_psi = telemetry.get("actor_psi", {})
    for key in ("some", "full", "throttled"):
        for p in ps:
            measurements[f"actor_psi_cpu_{key}_{p}"] = (
                actor_psi.get(f"cpu_{key}_pct", {}).get(p)
            )
    # Keyed by device name, so /dev/nvme0n1 gives node_disk_nvme0n1_*.
    for key in ("read", "write"):
        for device, mb_s in disk.get(f"{key}_mb_s", {}).items():
            name = re.sub(
                r"[^a-z0-9]+", "_", device.removeprefix("/dev/").lower()
            ).strip("_")
            for p in ps:
                measurements[f"node_disk_{name}_{key}_{p}_mb_s"] = mb_s.get(p)
    node_system = telemetry.get("node_system", {})
    for key in NODE_SYSTEM_QUERIES:
        for p in (*ps, "max"):
            measurements[f"node_{key}_{p}"] = node_system.get(key, {}).get(p)
    for p in ps:
        measurements[f"snapshot_size_{p}_mb"] = snaps.get(f"size_{p}_mb")
    measurements["snapshot_size_avg_mb"] = snaps.get("size_avg_mb")
    measurements["checkpoints_in_window"] = snaps.get("checkpoints_in_window")
    for rpc in ("restore", "checkpoint"):
        for p in ps:
            measurements[f"{rpc}_{p}_s"] = snaps.get(f"{rpc}_{p}_s")
        measurements[f"{rpc}_mean_s"] = snaps.get(f"{rpc}_mean_s")
    measurements["checkpoint_mb_s"] = snaps.get("checkpoint_mb_s")
    active = telemetry.get("active_actors", {}).get("summary", {})
    for p in ps:
        measurements[f"active_actors_{p}"] = active.get(p)
    working_set = telemetry.get("working_set", {})
    for block in WORKING_SET_KEYS:
        ws = working_set.get(block, {}).get("summary", {})
        for p in (*ps, "max"):
            measurements[f"working_set_{block}_{p}_gb"] = ws.get(p)
    cpu = telemetry.get("cpu", {})
    for block in CPU_KEYS:
        cores = cpu.get(block, {}).get("summary", {})
        for p in (*ps, "max"):
            measurements[f"cpu_{block}_{p}_cores"] = cores.get(p)
    oom = telemetry.get("oom_events", {})
    for key in ("node", "pod", *WORKER_POD_FIELDS):
        measurements[f"oom_events_{key}"] = oom.get(key)

    jsonl_row = {
        "timestamp": data_ts,
        "tag": tag,
        "test_name": test_name,
        "metric": "server_summary",
        # Flat here, nested in server_summary.json: the jsonl is the graph
        # feed and every row in it carries the same five keys.
        "measurements": {
            k: (str(v) if v is not None else None)
            for k, v in measurements.items()
        },
    }

    with open(jsonl_path, "a", encoding="utf-8") as f:
        f.write(json.dumps(jsonl_row) + "\n")
    log(f"Appended server_summary row to {jsonl_path}")
