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

"""Unit tests for server_telemetry.py.

Run via: python3 benchmarking/locust/unit_tests/test_server_telemetry.py
"""

import contextlib
import csv
import io
import json
import re
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import runner
import server_telemetry

NO_PERCENTILES = {"min": None, "p50": None, "p90": None, "p95": None,
                  "p99": None, "max": None, "avg": None}

WINDOW = {"prom_url": "http://localhost:9090", "start_ts": 100,
          "end_ts": 105, "steady_start_ts": 100}


def ranges(packing, node=(), pod=(), active=(), ws=(), actor_ws=(), disk=((), ()),
           cpu=(), actor_cpu=(), system=(), system_psi=None, worker_leaf=None,
           actor_leaf=None, throttled=()):
    """A query_prometheus_range fake: packing, PSI, active actors, working set,
    disk, CPU and node network.

    Pod PSI only answers the pod-slice selector, so a query that loses the id
    regex (and would also sum the pause container) gets nothing back. Node PSI
    only answers when kept to nodes hosting a worker pod, and node disk, given
    as (reads, writes), only when kept to nodes with a live worker.

    system_psi, worker_leaf and actor_leaf map the cAdvisor PSI kind ("waiting" or
    "stalled") to series. System PSI only answers for atelet pods on nodes
    with a live worker, and leaf PSI and throttled only when joined to a live
    benchmark worker's scope.
    """
    pod_slice = ('{pod=~"benchmark-worker.*", container="", '
                 'id=~".*[/-]pod[^/]+(\\\\.slice)?"}')
    worker_nodes = "and on (instance) sum by (instance) (rate("
    live_workers = "and on (instance) count by (instance) (rate("
    live_scope = ('and on (scope) label_replace(rate(container_cpu_usage_seconds_total'
                  '{namespace="benchmark-workloads", container="worker"}')

    def psi(by_kind, query):
        kind = "stalled" if "_stalled_" in query else "waiting"
        return list((by_kind or {}).get(kind, ()))

    def fake(_url, query, *_args, **_kwargs):
        if "ate_workerpool_workers" in query:
            return packing
        if 'pod=~"atelet-.+"' in query:
            return psi(system_psi, query) if live_workers in query else []
        if "on (scope)" in query:
            if live_scope not in query:
                return []
            if "cfs_throttled" in query:
                return list(throttled)
            if '/worker"' in query:
                return psi(worker_leaf, query)
            return psi(actor_leaf, query)
        if "ate_actor_stats_sampled_actors" in query:
            return list(active)
        if "ate_actor_stats_memory_working_set_bytes" in query:
            return list(actor_ws)
        if "ate_actor_stats_cpu_time_seconds_total" in query:
            return list(actor_cpu)
        # The CPU blocks lead with the rate; elsewhere it only filters live workers.
        if "(rate(container_cpu_usage_seconds_total" in query.split(" and on ")[0]:
            return list(cpu)
        # Before PSI: the node working set and disk queries have container="node".
        if "container_memory_working_set_bytes" in query:
            return list(ws)
        if "container_fs_" in query:
            series = disk[0] if "container_fs_reads_" in query else disk[1]
            return list(series) if live_workers in query else []
        # Node network, kept to nodes hosting a worker pod.
        if "container_pressure" not in query and 'container="node"' in query:
            return list(system) if "and on (instance) count by (instance)" in query else []
        if 'container="node"' in query:
            return list(node) if worker_nodes in query and pod_slice in query else []
        return list(pod) if pod_slice in query else []
    return fake


def psi_by_kind(metrics, some, full):
    """PSI series for ranges(): each metric at `some` when waiting, `full` when stalled."""
    return {kind: [{"metric": m, "values": [[100, v], [105, v]]} for m in metrics]
            for kind, v in (("waiting", some), ("stalled", full))}


ARGV = ["runner.py", "-f", "tests/glutton.py", "-t", "1m", "-u", "10",
        "--tag", "unit", "--name", "unit-run", "--dest", "/tmp"]


def harvest():
    return server_telemetry.harvest_server_telemetry(**WINDOW)


def snapshots(lag_s=0):
    """The snapshot section alone, which issues no range queries."""
    return server_telemetry._harvest_snapshots(
        WINDOW["prom_url"], WINDOW["steady_start_ts"], WINDOW["end_ts"], lag_s
    )


def parse(*extra):
    with mock.patch.object(sys, "argv", ARGV + list(extra)):
        return runner.parse_args()


MB = 1024 * 1024

# The memory image selector: pages.img (gVisor) or memory-ranges (microVM).
MEMORY_IMAGE = '{file_name=~"pages.img|memory-ranges"}'

# A whole suspend or resume, every snapshot kind.
SNAPSHOT_OP = '{ate_snapshot_phase="total"}'

# Each cumulative sum _harvest_snapshots reads, by a substring of its query.
SUMS = {
    "count": "atelet_snapshot_size_bytes_count" + MEMORY_IMAGE,
    "size": "atelet_snapshot_size_bytes_sum" + MEMORY_IMAGE,
    "bytes": "sum(atelet_snapshot_size_bytes_sum",
    # Checkpoint seconds: both checkpoint_mb_s and checkpoint_mean_s read it.
    "seconds": "ate_actor_checkpoint_duration_seconds_sum" + SNAPSHOT_OP,
    "restore_sum": "ate_actor_restore_duration_seconds_sum" + SNAPSHOT_OP,
    "restore_count": "ate_actor_restore_duration_seconds_count" + SNAPSHOT_OP,
    "checkpoint_count":
        "ate_actor_checkpoint_duration_seconds_count" + SNAPSHOT_OP,
}


def snapshot_prom(quantile=None, start=None, end=None, at=(100, 105), oom=None):
    """A query_prometheus_instant fake answering by query and timestamp.

    Every quantile read at the window end returns `quantile`; `start` and `end`
    map a SUMS name to its value at the two instants in `at`. A window delta
    query subtracts its `@` value, or zero when that series is absent. Anything
    else, including a read at the wrong time, returns no series. Every OOM
    query returns `oom`, or with a dict, the value of the selector it holds.
    """
    by_time = {at[0]: start or {}, at[1]: end or {}}

    def fake(_url, query, time_ts=None):
        if "container_oom_events_total" in query:
            val = oom
            if isinstance(oom, dict):
                # The existence check has no selector, so it finds the metric.
                val = next((v for k, v in oom.items() if k in query), "1")
        elif query.startswith("histogram_quantile"):
            val = quantile if time_ts == at[1] else None
        else:
            name = next((n for n, s in SUMS.items() if s in query), None)
            val = by_time.get(time_ts, {}).get(name)
            then = re.search(r" @ (\d+)", query)
            if then and val is not None:
                was = by_time.get(int(then.group(1)), {}).get(name, "0")
                val = str(float(val) - float(was))
        return [{"value": [time_ts, val]}] if val is not None else []
    return fake


def history_csv(rows):
    """A stats_history.csv from (timestamp, users) or (timestamp, users, name)."""
    f = tempfile.NamedTemporaryFile(
        "w", delete=False, suffix=".csv", encoding="utf-8"
    )
    writer = csv.DictWriter(f, fieldnames=["Timestamp", "Name", "User Count"])
    writer.writeheader()
    for ts, users, *name in rows:
        writer.writerow({"Timestamp": ts, "Name": name[0] if name else "Aggregated",
                         "User Count": users})
    f.close()
    return Path(f.name)


class ServerTelemetryTest(unittest.TestCase):
    def test_compute_percentiles(self):
        res = server_telemetry.compute_percentiles([float(i) for i in range(1, 201)])
        self.assertEqual(
            (res["min"], res["p50"], res["p90"], res["p95"], res["p99"],
             res["max"], res["avg"]),
            (1.0, 101.0, 181.0, 191.0, 199.0, 200.0, 100.5))

        res = server_telemetry.compute_percentiles([7.5])
        self.assertEqual((res["p50"], res["p90"], res["p95"], res["p99"]),
                         (7.5, 7.5, 7.5, 7.5))

        res = server_telemetry.compute_percentiles(
            [1.0, float("nan"), 2.0, float("inf"), float("-inf"), 3.0]
        )
        self.assertEqual((res["min"], res["p50"], res["max"], res["avg"]),
                         (1.0, 2.0, 3.0, 2.0))

        self.assertEqual(server_telemetry.compute_percentiles([]), NO_PERCENTILES)
        self.assertEqual(server_telemetry.compute_percentiles([float("nan")]),
                         NO_PERCENTILES)

    def test_steady_state_window(self):
        # 90% of peak (7) is 6.3; the drop at 140 is teardown and left out.
        path = history_csv([("100", "2"), ("110", "4"), ("120", "6.3"),
                            ("130", "7"), ("140", "3")])
        try:
            self.assertEqual(
                server_telemetry.get_steady_state_window(
                    path, start_ts=100, end_ts=150),
                (120, 130),
            )
        finally:
            path.unlink()

        # Uses observed peak (15) rather than requested -u (5).
        path = history_csv([("100", "5"), ("110", "10"), ("120", "15"),
                            ("130", "15")])
        try:
            self.assertEqual(
                server_telemetry.get_steady_state_window(
                    path, start_ts=100, end_ts=150),
                (120, 130),
            )
        finally:
            path.unlink()

        # Zero users falls back to [start_ts, end_ts].
        path = history_csv([("120", "0")])
        try:
            self.assertEqual(
                server_telemetry.get_steady_state_window(
                    path, start_ts=100, end_ts=150),
                (100, 150),
            )
        finally:
            path.unlink()

    @mock.patch("urllib.request.urlopen")
    def test_range_query_window_guard(self, mock_urlopen):
        # Zero-length window [100, 100] is widened to [100, 101].
        resp = mock.MagicMock()
        resp.read.return_value = json.dumps({
            "status": "success",
            "data": {"result": [{"metric": {}, "values": [[100, "1.0"]]}]},
        }).encode("utf-8")
        mock_urlopen.return_value.__enter__.return_value = resp

        res = server_telemetry.query_prometheus_range(
            "http://localhost:9090", "up", 100, 100)
        url = mock_urlopen.call_args[0][0].full_url
        self.assertIn("start=100", url)
        self.assertIn("end=101", url)
        self.assertEqual(len(res), 1)

        server_telemetry.query_prometheus_range(
            "http://localhost:9090", "up", 100, 160)
        url = mock_urlopen.call_args[0][0].full_url
        self.assertIn("start=100", url)
        self.assertIn("end=160", url)

    def test_malformed_instant_response(self):
        for bad in ([{"value": None}], [{"value": []}], [{"value": [100, None]}]):
            self.assertIsNone(server_telemetry._parse_instant_float(bad))

    @mock.patch("server_telemetry.query_prometheus_range")
    @mock.patch("server_telemetry.query_prometheus_instant")
    def test_packing_and_checkpoint_math(self, mock_instant, mock_range):
        # Inf samples are filtered out before JSON serialization.
        partial = {"metric": {"ate_worker_state": "partial"},
                   "values": [[100, "3.0"], [105, "3.0"], [110, "Inf"]]}
        full = {"metric": {"ate_worker_state": "at_capacity"},
                "values": [[100, "1.0"], [105, "1.0"]]}
        idle = {"metric": {"ate_worker_state": "idle"},
                "values": [[100, "1.0"], [105, "1.0"]]}
        quiet = [{"metric": {"instance": f"node-{n}"},
                  "values": [[100, "0.0"], [105, "0.0"]]} for n in "ab"]
        pods = [{"metric": {"pod": f"benchmark-worker-{p}"},
                 "values": [[100, "0.5"], [105, "0.5"]]} for p in "ab"]
        boot = [{"metric": {"instance": "node-a", "device": "/dev/nvme0n1"},
                 "values": [[100, "300.0"], [105, "300.0"]]}]
        mock_range.side_effect = ranges(
            [partial, full, idle], node=quiet, pod=pods,
            active=[{"metric": {"instance": "atelet-a"}, "values": [[135, "3"]]}],
            ws=[{"metric": {"instance": "node-a"},
                 "values": [[100, str(2**30)], [105, str(2**30)]]}],
            actor_ws=[{"metric": {"instance": "atelet-a"},
                       "values": [[135, str(6 * 2**30)]]}],
            disk=(boot, boot),
            cpu=[{"metric": {"pod": "benchmark-worker-a"},
                  "values": [[100, "7.5"], [105, "7.5"]]}],
            actor_cpu=[{"metric": {"instance": "atelet-a"},
                        "values": [[135, "4.5"]]}],
            system=[{"metric": {"instance": "node-a"},
                     "values": [[100, "1.5"], [105, "2.5"]]}],
            system_psi=psi_by_kind([{"pod": "atelet-a"}], "0.2", "0.1"),
            worker_leaf=psi_by_kind([{"id": "/s/worker"}], "0.4", "0.3"),
            actor_leaf=psi_by_kind(
                [{"id": "/s/a-_sandbox"}, {"id": "/s/b"}], "0.6", "0.5"),
            # An idle leaf has no CFS periods, so its 0/0 is dropped.
            throttled=[{"metric": {"id": "/s/b"},
                        "values": [[100, "NaN"], [105, "25.0"]]}])
        # The default 70s lag reads the snapshot window at 135 and 140.
        mock_instant.side_effect = snapshot_prom(
            "11.5",
            start={"count": "100", "size": "0", "restore_sum": "0",
                   "restore_count": "0", "seconds": "0",
                   "checkpoint_count": "0"},
            end={"count": "150", "size": str(100 * MB), "bytes": str(100 * MB),
                 "seconds": "50", "restore_sum": "4", "restore_count": "8",
                 "checkpoint_count": "25"},
            at=(135, 140), oom="0")

        with tempfile.TemporaryDirectory() as td:
            out_json = Path(td) / "server_summary.json"
            out_jsonl = Path(td) / "stats.jsonl"
            with contextlib.redirect_stdout(io.StringIO()), \
                 mock.patch("time.time", return_value=110), \
                 mock.patch("time.sleep") as sleep:
                server_telemetry.extract_and_record_server_telemetry(
                    prom_url="http://localhost:9090",
                    start_ts=100,
                    end_ts=105,
                    stats_history_csv=Path(td) / "missing.csv",
                    output_json_path=out_json,
                    jsonl_path=out_jsonl,
                    data_ts="2026-01-01",
                    tag="unit",
                    test_name="unit-run",
                    worker_pods={"worker_restarts": 1, "worker_oomkilled_pods": 1,
                                 "evicted": 0, "worker_pods_lost": 0},
                )
            summary = json.loads(out_json.read_text())
            row = json.loads(out_jsonl.read_text().splitlines()[0])

        sleep.assert_called_once_with(65)  # until end 105 + 70, from 110
        self.assertEqual(summary["metadata"]["atelet_lag_s"], 70)
        # Packing, PSI and cAdvisor are not shifted; atelet stats are, like snapshots.
        windows = {("ate_actor_stats" in c.args[1], c.args[2:4])
                   for c in mock_range.call_args_list}
        self.assertEqual(windows, {(False, (100, 105)), (True, (135, 140))})
        self.assertEqual(
            set(summary),
            {"metadata", "cluster_packing", "node_psi", "pod_psi", "system_psi",
             "actor_psi", "node_disk", "node_system", "snapshots",
             "active_actors", "working_set", "cpu", "oom_events"},
        )
        packing = summary["cluster_packing"]
        self.assertEqual(packing["summary"]["p50"], 0.8)  # 3 + 1 busy / 5 workers
        self.assertEqual(packing["timeseries"][0]["total_workers"], 5.0)
        self.assertEqual(len(packing["timeseries"]), 2)
        self.assertNotIn("Infinity", json.dumps(summary))

        self.assertEqual(summary["pod_psi"]["pods"], 2)
        self.assertEqual(summary["pod_psi"]["cpu_stall_pct"]["p99"], 0.5)
        self.assertEqual(summary["node_psi"]["nodes"], 2)
        self.assertEqual(summary["node_psi"]["cpu_stall_pct"]["p99"], 0.0)
        self.assertEqual(summary["node_disk"]["nodes"], 1)
        system = summary["system_psi"]
        self.assertEqual(system["objectstore_plugin"]["cpu_full_pct"]["p99"], 0.1)
        self.assertEqual(system["worker"]["cpu_some_pct"]["p99"], 0.4)
        self.assertEqual(summary["actor_psi"]["cpu_throttled_pct"]["min"], 25.0)

        snapshots = summary["snapshots"]
        self.assertEqual(snapshots["checkpoints_in_window"], 50)  # 150 - 100
        self.assertEqual(snapshots["checkpoints_cumulative"], 150)

        self.assertEqual(row["metric"], "server_summary")
        m = row["measurements"]
        # Every source answered, so a key wired to a wrong name would read None.
        self.assertEqual(len(m), 154)
        self.assertEqual([k for k, v in m.items() if v is None], [])
        # Every value a string, so one row's types match every other row's.
        self.assertTrue(all(isinstance(v, str) for v in m.values()))
        self.assertEqual(m["checkpoint_mb_s"], "2.0")
        self.assertEqual(m["pod_psi_cpu_stall_p99"], "0.5")
        self.assertEqual(m["system_psi_atelet_cpu_some_p50"], "0.2")
        self.assertEqual(m["system_psi_worker_cpu_full_p95"], "0.3")
        self.assertEqual(m["actor_psi_cpu_full_p90"], "0.5")
        self.assertEqual(m["actor_psi_cpu_throttled_p99"], "25.0")
        self.assertEqual(m["psi_cpu_stall_p90"], "0.0")
        self.assertEqual(m["node_disk_nvme0n1_write_p99_mb_s"], "300.0")
        self.assertEqual(m["cluster_packing_p95"], "0.8")
        self.assertEqual(m["snapshot_size_p95_mb"], "11.5")
        self.assertEqual(m["restore_mean_s"], "0.5")
        self.assertEqual(m["checkpoint_mean_s"], "2.0")
        self.assertEqual(m["active_actors_p99"], "3.0")
        self.assertEqual(m["node_net_rx_mb_s_p50"], "2.5")
        self.assertEqual(m["node_net_tx_mb_s_max"], "2.5")
        # Read at 135, moved back to 100; 6 GiB over the 3 actors on atelet-a.
        actor = summary["working_set"]["actor"]
        self.assertEqual(actor["timeseries"][0]["timestamp"], 100)
        self.assertEqual(m["working_set_actor_p50_gb"], "6.0")
        self.assertEqual(m["working_set_per_actor_p50_gb"], "2.0")
        # Worker CPU is read on the run window, actor CPU late like its working set.
        self.assertEqual(m["cpu_worker_p50_cores"], "7.5")
        self.assertEqual(m["cpu_actor_p50_cores"], "4.5")
        self.assertEqual(summary["cpu"]["actor"]["timeseries"][0]["timestamp"], 100)

    @mock.patch("server_telemetry.query_prometheus_range")
    @mock.patch("server_telemetry.query_prometheus_instant")
    def test_packing_total_follows_pool_size(self, mock_instant, mock_range):
        # The pool grows from 20 to 40 workers mid-run; each sample uses its own.
        mock_range.side_effect = ranges([
            {"metric": {"ate_worker_state": "partial"},
             "values": [[100, "4.0"], [105, "4.0"]]},
            {"metric": {"ate_worker_state": "idle"},
             "values": [[100, "16.0"], [105, "36.0"]]},
        ])
        mock_instant.return_value = []

        points = harvest()["cluster_packing"]["timeseries"]
        self.assertEqual([p["total_workers"] for p in points], [20.0, 40.0])
        self.assertEqual([p["packing_ratio"] for p in points], [0.2, 0.1])

    @mock.patch("server_telemetry.query_prometheus_range")
    @mock.patch("server_telemetry.query_prometheus_instant")
    def test_packing_ignores_exited_ateapi(self, mock_instant, mock_range):
        # A dead ateapi's idle=2 lingers until 105; the live one runs to 110.
        def series(instance, state, values):
            return {"metric": {"ate_worker_state": state,
                               "exported_instance": instance},
                    "values": values}
        mock_range.side_effect = ranges([
            series("dead", "idle", [[100, "2.0"], [105, "2.0"]]),
            series("dead", "partial", [[100, "0.0"], [105, "0.0"]]),
            series("live", "idle", [[100, "0.0"], [105, "0.0"], [110, "1.0"]]),
            series("live", "partial", [[100, "3.0"], [105, "3.0"], [110, "2.0"]]),
        ])
        mock_instant.return_value = []

        points = harvest()["cluster_packing"]["timeseries"]
        self.assertEqual([p["total_workers"] for p in points], [3.0, 3.0, 3.0])
        self.assertEqual([p["busy_workers"] for p in points], [3.0, 3.0, 2.0])

    @mock.patch("server_telemetry.query_prometheus_range")
    @mock.patch("server_telemetry.query_prometheus_instant")
    def test_missing_denominator_is_null(self, mock_instant, mock_range):
        # Zero total workers yields packing_ratio=None.
        mock_range.side_effect = ranges(
            [{"metric": {"ate_worker_state": "idle"}, "values": [[100, "0.0"]]}])
        mock_instant.return_value = []
        point = harvest()["cluster_packing"]["timeseries"][0]
        self.assertEqual(point["total_workers"], 0.0)
        self.assertIsNone(point["packing_ratio"])

        # Zero-duration window yields checkpoint_mb_s=None.
        mock_range.side_effect = ranges([])
        mock_instant.side_effect = lambda _u, q, time_ts=None: [
            {"value": [100, "0" if " @ " in q else "5"]}]
        snaps = server_telemetry.harvest_server_telemetry(
            prom_url="http://localhost:9090", start_ts=100, end_ts=100,
            steady_start_ts=100)["snapshots"]
        self.assertEqual(snaps["checkpoints_in_window"], 0)
        self.assertIsNone(snaps["checkpoint_mb_s"])

    @mock.patch("server_telemetry.query_prometheus_instant")
    def test_snapshot_fields_are_null_not_zero(self, mock_instant):
        # Empty response -> all fields None.
        mock_instant.return_value = []
        snaps = snapshots()
        self.assertIsNone(snaps["checkpoints_in_window"])
        self.assertIsNone(snaps["checkpoints_cumulative"])
        self.assertIsNone(snaps["checkpoint_mb_s"])
        self.assertIsNone(snaps["size_p95_mb"])
        self.assertIsNone(snaps["size_avg_mb"])
        self.assertIsNone(snaps["restore_mean_s"])

        # 0 bytes written over 4s -> measured 0.0.
        mock_instant.side_effect = snapshot_prom(
            "0.0", start={"count": "100"},
            end={"count": "150", "bytes": "0", "seconds": "4"})
        snaps = snapshots()
        self.assertEqual(snaps["size_p50_mb"], 0.0)
        self.assertEqual(snaps["checkpoints_in_window"], 50)
        self.assertEqual(snaps["checkpoint_mb_s"], 0.0)

        # Counter reset (end < start) -> window delta None.
        mock_instant.side_effect = snapshot_prom(
            "1.0", start={"count": "900"}, end={"count": "150"})
        snaps = snapshots()
        self.assertIsNone(snaps["checkpoints_in_window"])
        self.assertEqual(snaps["checkpoints_cumulative"], 150)

        # Series born inside the window counts from zero.
        mock_instant.side_effect = snapshot_prom("1.0", end={"count": "6"})
        self.assertEqual(snapshots()["checkpoints_in_window"], 6)

        # 100 MiB across 50 checkpoints = 2.0 MB; 4s over 8 restores = 0.5s.
        mock_instant.side_effect = snapshot_prom(
            "1.75",
            start={"count": "100", "size": str(300 * MB),
                   "restore_sum": "10", "restore_count": "20"},
            end={"count": "150", "size": str(400 * MB),
                 "restore_sum": "14", "restore_count": "28"},
        )
        snaps = snapshots()
        self.assertEqual(snaps["size_p99_mb"], 1.75)
        self.assertEqual(snaps["size_avg_mb"], 2.0)
        self.assertEqual(snaps["restore_mean_s"], 0.5)
        # Percentiles diff buckets from the window start, never a fixed 5m.
        queries = [c.args[1] for c in mock_instant.call_args_list]
        self.assertFalse(any("[5m]" in q for q in queries))
        self.assertTrue(any("@ 100 or" in q for q in queries))

        # Both edges read half the lag late: 107 and 112.
        mock_instant.side_effect = snapshot_prom(
            "1.0", start={"count": "100"}, end={"count": "150"}, at=(107, 112))
        mock_instant.reset_mock()
        self.assertEqual(snapshots(lag_s=15)["checkpoints_in_window"], 50)
        queries = [c.args[1] for c in mock_instant.call_args_list]
        self.assertTrue(any("@ 107 or" in q for q in queries))

        # Sum reset or zero count -> size_avg_mb None.
        mock_instant.side_effect = snapshot_prom(
            "1.0", start={"count": "100", "size": str(400 * MB)},
            end={"count": "150", "size": str(300 * MB)})
        self.assertIsNone(snapshots()["size_avg_mb"])

        mock_instant.side_effect = snapshot_prom(
            "1.0", start={"count": "0", "size": "0"},
            end={"count": "0", "size": "0"})
        self.assertIsNone(snapshots()["size_avg_mb"])

    @mock.patch("server_telemetry.query_prometheus_range")
    @mock.patch("server_telemetry.query_prometheus_instant")
    def test_steady_window_bounds_packing_and_psi(self, mock_instant, mock_range):
        # Samples after steady_end (105) are teardown and left out.
        mock_range.side_effect = ranges(
            [{"metric": {"ate_worker_state": "partial"},
              "values": [[100, "4.0"], [105, "4.0"], [110, "0.0"]]},
             {"metric": {"ate_worker_state": "idle"},
              "values": [[100, "1.0"], [105, "1.0"], [110, "5.0"]]}],
            node=[{"metric": {"instance": "node-a"},
                   "values": [[100, "0.5"], [110, "9.0"]]}],
            pod=[{"metric": {"pod": "benchmark-worker-a"},
                  "values": [[100, "0.5"], [110, "9.0"]]}],
        )
        mock_instant.return_value = []
        out = server_telemetry.harvest_server_telemetry(
            prom_url="http://localhost:9090", start_ts=100, end_ts=110,
            steady_start_ts=100, steady_end_ts=105)
        self.assertEqual(out["cluster_packing"]["summary"]["min"], 0.8)
        self.assertEqual(len(out["cluster_packing"]["timeseries"]), 3)
        self.assertEqual(out["node_psi"]["cpu_stall_pct"]["max"], 0.5)
        self.assertEqual(out["pod_psi"]["cpu_stall_pct"]["max"], 0.5)

    @mock.patch("server_telemetry.query_prometheus_range")
    def test_node_disk_pools_nodes_per_device(self, mock_range):
        def disk(node, device, *values):
            return {"metric": {"instance": node, "device": device},
                    "values": [[100 + 10 * i, v] for i, v in enumerate(values)]}
        # The boot disk pools across nodes; the sample at 120 is teardown.
        writes = [disk("node-a", "/dev/nvme0n1", "300", "280", "9"),
                  disk("node-b", "/dev/nvme0n1", "100"),
                  disk("node-a", "/dev/nvme0n3", "40"),
                  disk("node-a", "/dev/root", "0")]
        reads = [disk("node-a", "/dev/nvme0n1", "2")]
        mock_range.side_effect = ranges([], disk=(reads, writes))
        out = server_telemetry._harvest_node_disk("http://p", 100, 120, 100, 110)
        boot = out["write_mb_s"]["/dev/nvme0n1"]
        self.assertEqual((boot["min"], boot["max"]), (100.0, 300.0))
        self.assertEqual(out["write_mb_s"]["/dev/nvme0n3"]["max"], 40.0)
        # Every device is kept: /dev/root reads a measured 0, not null.
        self.assertEqual(out["write_mb_s"]["/dev/root"]["max"], 0.0)
        self.assertEqual(list(out["read_mb_s"]), ["/dev/nvme0n1"])
        self.assertEqual(out["read_mb_s"]["/dev/nvme0n1"]["max"], 2.0)
        self.assertEqual(out["nodes"], 2)
        # cAdvisor's root cgroup, summed per node and device, in MiB/s.
        query = mock_range.call_args.args[1]
        self.assertIn('container_fs_writes_bytes_total{container="node"}', query)
        self.assertIn("sum by (instance, device)", query)
        self.assertIn("/ 1048576", query)

    @mock.patch("server_telemetry.query_prometheus_range")
    def test_node_disk_null_not_zero(self, mock_range):
        # Never seen (not scraped, or the read failed): no device reads 0.
        mock_range.side_effect = ranges([])
        self.assertEqual(
            server_telemetry._harvest_node_disk("http://p", 100, 120, 100, 110),
            {"read_mb_s": {}, "write_mb_s": {}, "nodes": 0})
        # A device seen only outside the steady window is null, not 0.
        late = [{"metric": {"instance": "node-a", "device": "/dev/nvme0n1"},
                 "values": [[120, "50"]]}]
        mock_range.side_effect = ranges([], disk=(late, late))
        out = server_telemetry._harvest_node_disk("http://p", 100, 120, 100, 110)
        self.assertEqual(out["write_mb_s"], {"/dev/nvme0n1": NO_PERCENTILES})

    @mock.patch("server_telemetry.query_prometheus_instant")
    def test_oom_pod_needs_both_reads(self, mock_instant):
        leaf, worker = 'pod=""', 'namespace="benchmark-workloads"'
        mock_instant.side_effect = snapshot_prom(
            oom={'container="node"': "2", leaf: "3", worker: "1"})
        out = server_telemetry._count_oom_events("http://p", 100, 105)
        self.assertEqual(out, {"node": 2, "pod": 4,
                               "window": {"start_ts": 100, "end_ts": 105}})
        # Half a best-effort read is no read.
        mock_instant.side_effect = snapshot_prom(
            oom={'container="node"': "2", leaf: None, worker: "1"})
        out = server_telemetry._count_oom_events("http://p", 100, 105)
        self.assertEqual((out["node"], out["pod"]), (2, None))

    @mock.patch("server_telemetry.query_prometheus_range")
    def test_working_set_gib_and_steady_window(self, mock_range):
        gib = 2**30
        mock_range.side_effect = ranges([], ws=[
            {"metric": {"instance": "node-a"},
             "values": [[90, str(8 * gib)], [100, str(gib)], [110, str(3 * gib)]]},
            {"metric": {"instance": "node-b"}, "values": [[110, str(gib)]]},
        ])
        out = server_telemetry._measure_working_set("http://p", 90, 110, 100, 110)
        node = out["node"]
        # The 8 GiB sample at 90 is ramp-up: in the timeseries, not the summary.
        self.assertEqual((node["summary"]["p50"], node["summary"]["max"]), (1.0, 3.0))
        self.assertEqual(node["count"], 2)
        self.assertEqual(node["timeseries"], [
            {"timestamp": 90, "total_gb": 8.0, "max_gb": 8.0},
            {"timestamp": 100, "total_gb": 1.0, "max_gb": 1.0},
            {"timestamp": 110, "total_gb": 4.0, "max_gb": 3.0},
        ])
        self.assertEqual(set(out), {"node", "worker", "atelet", "actor", "per_actor"})

    @mock.patch("server_telemetry.query_prometheus_range")
    def test_working_set_null_not_zero(self, mock_range):
        mock_range.side_effect = ranges([])
        out = server_telemetry._measure_working_set("http://p", 90, 110, 100, 110)
        for block in out.values():
            self.assertEqual(block, {"summary": NO_PERCENTILES, "count": None,
                                     "timeseries": []})

    @mock.patch("server_telemetry.query_prometheus_range")
    def test_working_set_actor_keys_like_active_actors(self, mock_range):
        # One atelet through 2 meter pods, a stale 4 GiB and a fresh 6 GiB.
        gib = 2**30
        meter = [{"exported_instance": "a", "instance": f"meter-{i}"} for i in "01"]
        mock_range.side_effect = ranges(
            [],
            ws=[{"metric": {"pod": p}, "values": [[100, str(gib)]]} for p in "ab"],
            actor_ws=[{"metric": m, "values": [[100, str(v * gib)]]}
                      for m, v in zip(meter, (4, 6))],
            active=[{"metric": m, "values": [[100, "2"]]} for m in meter])
        out = server_telemetry._measure_working_set("http://p", 90, 110, 100, 110)
        self.assertEqual(out["actor"]["count"], 1)
        self.assertEqual(out["per_actor"]["summary"]["min"], 3.0)  # max 6 / 2
        # cAdvisor keeps the label key: 2 worker pods are still 2.
        self.assertEqual(out["worker"]["count"], 2)

    @mock.patch("server_telemetry.query_prometheus_range")
    def test_cpu_cores_and_steady_window(self, mock_range):
        meter = [{"exported_instance": "a", "instance": f"meter-{i}"} for i in "01"]
        mock_range.side_effect = ranges(
            [],
            cpu=[{"metric": {"pod": "w-0"},
                  "values": [[90, "9"], [100, "2.5"], [110, "4"]]},
                 {"metric": {"pod": "w-1"}, "values": [[110, "1.5"]]}],
            actor_cpu=[{"metric": m, "values": [[100, v]]}
                       for m, v in zip(meter, ("1", "3"))])
        out = server_telemetry._measure_cpu("http://p", 90, 110, 100, 110)
        worker = out["worker"]
        # The 9 cores at 90 are ramp-up: in the timeseries, not the summary.
        self.assertEqual((worker["summary"]["p50"], worker["summary"]["max"]), (2.5, 4.0))
        self.assertEqual(worker["count"], 2)
        self.assertEqual(worker["timeseries"], [
            {"timestamp": 90, "total_cores": 9.0, "max_cores": 9.0},
            {"timestamp": 100, "total_cores": 2.5, "max_cores": 2.5},
            {"timestamp": 110, "total_cores": 5.5, "max_cores": 4.0},
        ])
        # One atelet through 2 meter pods is one series, the larger read.
        self.assertEqual((out["actor"]["count"], out["actor"]["summary"]["max"]), (1, 3.0))
        self.assertEqual(set(out), {"node", "worker", "atelet", "actor"})

    @mock.patch("server_telemetry.query_prometheus_range")
    def test_cpu_null_not_zero(self, mock_range):
        mock_range.side_effect = ranges([])
        out = server_telemetry._measure_cpu("http://p", 90, 110, 100, 110)
        for block in out.values():
            self.assertEqual(block, {"summary": NO_PERCENTILES, "count": None,
                                     "timeseries": []})

    def test_cpu_queries(self):
        q = server_telemetry.CPU_QUERIES
        for block in q.values():
            self.assertTrue(block.startswith("sum by ("))  # a restart's 2 series add up
        self.assertIn('container="node"', q["node"])
        self.assertIn('container="worker"', q["worker"])
        # Every template on the atelet, and a window of a few atelet samples.
        self.assertIn("sum by (instance, exported_instance)", server_telemetry.ACTOR_CPU)
        self.assertIn("[3m]", server_telemetry.ACTOR_CPU)

    def test_network_queries_count_only_nics(self):
        # Prometheus anchors =~ regexes, as fullmatch does.
        for name, want in (
            ("eth0", True), ("ens4", True), ("enp0s3", True), ("eno1", True), ("enx0a1b", True),
            ("eni0a1b2c3", False), ("lxc12ab", False), ("gke12ab", False), ("cilium_host", False),
        ):
            with self.subTest(name=name):
                self.assertEqual(bool(re.fullmatch(server_telemetry.NIC_PATTERN, name)), want)
        for query in server_telemetry.NODE_SYSTEM_QUERIES.values():
            self.assertIn(f'interface=~"{server_telemetry.NIC_PATTERN}"', query)

    def test_working_set_queries_keep_live_workers(self):
        q = server_telemetry.WORKING_SET_QUERIES
        live = "rate(container_cpu_usage_seconds_total"
        for block in q.values():
            self.assertTrue(block.startswith("max by ("))  # a restart has 2 series
            self.assertIn(live, block)
        self.assertIn('container="node"', q["node"])
        self.assertIn("and on (pod)", q["worker"])

    def test_window_growth_subtracts_per_series(self):
        # A series gone by the window end, such as a previous test's atelet
        # that the telemetry-meter still exports at the start, must not be
        # subtracted from the sum.
        s = 'atelet_snapshot_size_bytes_count{file_name="memory-ranges"}'
        self.assertEqual(server_telemetry._window_growth(s, 100),
                         f"{s} - ({s} @ 100 or {s} * 0)")
        with mock.patch("server_telemetry.query_prometheus_instant",
                        return_value=[]) as mock_instant:
            server_telemetry._window_delta("http://p", s, 100, 105)
            server_telemetry._query_window_quantile("http://p", 0.5, s, 100, 105)
        delta, _, quantile = [c.args[1] for c in mock_instant.call_args_list]
        self.assertEqual(delta, f"sum({s} - ({s} @ 100 or {s} * 0))")
        self.assertIn(f"sum by (le) ({s} - ({s} @ 100 or {s} * 0))", quantile)

    def test_oom_query_shape(self):
        q = server_telemetry._oom_growth_query('container="node"', 100, 600)
        s = 'container_oom_events_total{container="node"}'
        # Clamped per series inside the sum, so one reset can't hide a kill.
        self.assertTrue(q.startswith(f"sum(clamp_min(max_over_time({s}[600s]) - "))
        self.assertIn(f"({s} @ 100 or max_over_time({s}[600s]) * 0), 0))", q)
        self.assertTrue(q.endswith(" or vector(0)"))
        # One backslash pair in PromQL, so the regex reads a literal dot.
        self.assertIn(r"\\.scope/", server_telemetry.OOM_POD[0])

    @mock.patch("server_telemetry.query_prometheus_instant")
    def test_oom_metric_missing_is_null(self, mock_instant):
        mock_instant.side_effect = snapshot_prom(oom=None)
        self.assertEqual(server_telemetry._count_oom_events("http://p", 100, 105), {
            "node": None, "pod": None, "window": {"start_ts": 100, "end_ts": 105}})

    @mock.patch("server_telemetry.harvest_server_telemetry",
                return_value={"oom_events": {"node": 0, "pod": 0}})
    def test_worker_pod_fields_null_when_not_read(self, _harvest):
        with tempfile.TemporaryDirectory() as td:
            out_json = Path(td) / "server_summary.json"
            with contextlib.redirect_stdout(io.StringIO()):
                server_telemetry.extract_and_record_server_telemetry(
                    "http://p", 100, 105, Path(td) / "missing.csv", out_json,
                    Path(td) / "stats.jsonl", "2026-01-01", "unit", "unit-run",
                    lag_s=0)
            oom = json.loads(out_json.read_text())["oom_events"]
        self.assertEqual(oom, {"node": 0, "pod": 0, "worker_restarts": None,
                               "worker_oomkilled_pods": None, "evicted": None,
                               "worker_pods_lost": None})

    @mock.patch("server_telemetry.query_prometheus_instant")
    def test_failed_delta_read_is_unknown(self, mock_instant):
        # A failed delta query is not taken as a series born in the window.
        fake = snapshot_prom("1.0", start={"count": "100"}, end={"count": "150"})
        mock_instant.side_effect = (
            lambda url, q, time_ts=None: [] if " @ " in q else fake(url, q, time_ts))
        snaps = snapshots()
        self.assertIsNone(snaps["checkpoints_in_window"])
        self.assertEqual(snaps["checkpoints_cumulative"], 150)

    @mock.patch("server_telemetry.query_prometheus_instant")
    def test_checkpoint_throughput_from_counter_sums(self, mock_instant):
        # 100 MiB / 50s = 2.0 MB/s.
        mock_instant.side_effect = snapshot_prom(
            "9.0", end={"bytes": str(100 * MB), "seconds": "50"})
        self.assertEqual(snapshots()["checkpoint_mb_s"], 2.0)

        # Zero duration -> None.
        mock_instant.side_effect = snapshot_prom(
            "9.0", end={"bytes": str(8 * MB), "seconds": "0"})
        self.assertIsNone(snapshots()["checkpoint_mb_s"])

        # Duration query must filter by ate_snapshot_phase="total".
        spent = [c.args[1] for c in mock_instant.call_args_list
                 if "ate_actor_checkpoint_duration_seconds_sum" in c.args[1]]
        self.assertIn('ate_snapshot_phase="total"', spent[0])
        self.assertNotIn("ate_failure_reason", spent[0])

    @mock.patch("server_telemetry.query_prometheus_instant")
    def test_snapshot_selector_covers_both_runtimes(self, mock_instant):
        # Sizes and the count read the memory image of either runtime; the
        # byte total for checkpoint_mb_s still sums every file.
        mock_instant.side_effect = snapshot_prom(
            "1.0", start={"count": "100", "size": str(300 * MB)},
            end={"count": "150", "size": str(400 * MB)})
        snaps = snapshots()
        self.assertEqual(snaps["checkpoints_in_window"], 50)
        self.assertEqual(snaps["size_avg_mb"], 2.0)

        queries = [c.args[1] for c in mock_instant.call_args_list]
        sizes = [q for q in queries if "atelet_snapshot_size_bytes" in q]
        self.assertTrue(any("_bucket" + MEMORY_IMAGE in q for q in sizes))
        self.assertTrue(any("_count" + MEMORY_IMAGE in q for q in sizes))
        self.assertTrue(any("_sum" + MEMORY_IMAGE in q for q in sizes))
        self.assertFalse(any('file_name="pages.img"' in q for q in sizes))
        self.assertIn("sum(atelet_snapshot_size_bytes_sum)", queries)

    @mock.patch("server_telemetry.query_prometheus_instant")
    def test_restore_and_checkpoint_read_atelet_histograms(self, mock_instant):
        # 42s, above 10s: the buckets reach 60s.
        mock_instant.side_effect = snapshot_prom(
            "42.0",
            start={"restore_sum": "0", "restore_count": "0",
                   "seconds": "0", "checkpoint_count": "0"},
            end={"restore_sum": "300", "restore_count": "10",
                 "seconds": "40", "checkpoint_count": "20"})
        snaps = snapshots()
        self.assertEqual(snaps["restore_p99_s"], 42.0)
        self.assertEqual(snaps["checkpoint_p50_s"], 42.0)
        self.assertEqual(snaps["restore_mean_s"], 30.0)    # 300s / 10
        self.assertEqual(snaps["checkpoint_mean_s"], 2.0)  # 40s / 20

        queries = [c.args[1] for c in mock_instant.call_args_list]
        self.assertFalse(any("rpc_server_call_duration" in q for q in queries))
        for op in ("restore", "checkpoint"):
            self.assertTrue(any(
                q.startswith("histogram_quantile")
                and f"ate_actor_{op}_duration_seconds_bucket{SNAPSHOT_OP}" in q
                for q in queries))
        # Every kind, like the sizes, which have no kind label.
        self.assertFalse(any("ate_snapshot_kind" in q for q in queries))

    @mock.patch("server_telemetry.query_prometheus_range")
    def test_active_actors(self, mock_range):
        def active(lag_s=0, steady=(100, 130)):
            return server_telemetry._count_active_actors(
                "http://localhost:9090", 100, 130, *steady, lag_s=lag_s)

        # At 120 no atelet reported, so the step is skipped; at 130 only a
        # did, so b's missing series counts as 0.
        mock_range.return_value = [
            {"metric": {"instance": "a"},
             "values": [[100, "2"], [110, "3"], [130, "4"]]},
            {"metric": {"instance": "b"}, "values": [[100, "1"], [110, "1"]]},
        ]
        out = active()
        self.assertEqual([p["active_actors"] for p in out["timeseries"]],
                         [3.0, 4.0, 4.0])
        self.assertEqual([p["timestamp"] for p in out["timeseries"]],
                         [100, 110, 130])
        self.assertEqual((out["summary"]["min"], out["summary"]["max"]),
                         (3.0, 4.0))
        self.assertEqual(out["atelets"], 2)
        query = mock_range.call_args.args[1]
        self.assertIn("sum by (instance, exported_instance)", query)
        self.assertIn("ate_actor_stats_sampled_actors", query)

        # Atelets hosting an actor at each point; b drops out at 130.
        self.assertEqual([p["active_atelets"] for p in out["timeseries"]],
                         [2, 2, 1])
        self.assertEqual(set(out["timeseries"][0]),
                         {"timestamp", "active_actors", "active_atelets"})

        # The steady window bounds the summary but not the timeseries.
        out = active(steady=(100, 110))
        self.assertEqual(out["summary"]["min"], 3.0)
        self.assertEqual(len(out["timeseries"]), 3)

        # Read half the lag late, like the snapshot block, but stamped back
        # onto the run's clock; the steady window still picks the late reads.
        mock_range.return_value = [{"metric": {"instance": "a"},
                                    "values": [[135, "3"], [145, "5"]]}]
        out = active(lag_s=70, steady=(100, 100))
        self.assertEqual(mock_range.call_args.args[2:4], (135, 165))
        self.assertEqual([p["timestamp"] for p in out["timeseries"]], [100, 110])
        self.assertEqual(out["summary"]["max"], 3.0)

        # One atelet re-exported by 2 collector replicas merges by max, not sum.
        mock_range.return_value = [
            {"metric": {"instance": f"meter-{i}", "exported_instance": "a"},
             "values": [[100, "3"], [110, v]]} for i, v in ((0, "2"), (1, "3"))
        ]
        out = active()
        self.assertEqual([p["active_actors"] for p in out["timeseries"]],
                         [3.0, 3.0])
        self.assertEqual(out["atelets"], 1)

        # A reported 0 is not hosting.
        mock_range.return_value = [
            {"metric": {"instance": "a"}, "values": [[100, "0"], [110, "2"]]},
            {"metric": {"instance": "b"}, "values": [[100, "3"], [110, "0"]]},
        ]
        out = active()
        self.assertEqual([p["active_atelets"] for p in out["timeseries"]][:2],
                         [1, 1])

        # Never seen (not scraped) is unmeasured, not zero.
        mock_range.return_value = []
        out = active()
        self.assertEqual(out["summary"], NO_PERCENTILES)
        self.assertIsNone(out["atelets"])
        self.assertEqual(out["timeseries"], [])

    def test_series_samples_skips_bad_points(self):
        series = {"values": [[100, "1"], [110, "NaN"], [120, "+Inf"],
                             [130, "-Inf"], [140], [150, None], ["x", "2"],
                             [160, "2.5"]]}
        self.assertEqual(server_telemetry._series_samples(series),
                         {100: 1.0, 160: 2.5})
        self.assertEqual(server_telemetry._series_samples({}), {})

    def test_steady_window_ignores_per_request_rows(self):
        # --csv-full-history adds a row per operation; only Aggregated counts.
        path = history_csv([("100", "5"), ("100", "500", "ResumeActor"),
                            ("110", "10"), ("110", "500", "ResumeActor")])
        try:
            self.assertEqual(
                server_telemetry.get_steady_state_window(path, 100, 150),
                (110, 110))
        finally:
            path.unlink()

    def test_locust_writes_full_history(self):
        class Launched(Exception):
            pass

        with mock.patch.object(runner.subprocess, "Popen",
                               side_effect=Launched) as popen, \
             contextlib.redirect_stdout(io.StringIO()), \
             self.assertRaises(Launched):
            runner.run_test(parse(), Path("/tmp/unit"), io.StringIO(),
                            io.StringIO())
        self.assertIn("--csv-full-history", popen.call_args.args[0])

    def test_prometheus_url_flag(self):
        self.assertEqual(parse().prometheus_url, runner.DEFAULT_PROMETHEUS_URL)
        self.assertEqual(parse("--prometheus-url", "http://x:9090").prometheus_url,
                         "http://x:9090")
        extra = parse("--prometheus-url", "http://x:9090", "--max-wait-time", "1.0")
        self.assertNotIn("--prometheus-url", extra.locust_extra)
        self.assertEqual(extra.locust_extra, ["--max-wait-time", "1.0"])

        self.assertEqual(parse().atelet_lag_s, 70)
        lag = parse("--atelet-lag-s", "20")
        self.assertEqual((lag.atelet_lag_s, lag.locust_extra), (20, []))

    @mock.patch.object(runner, "extract_and_record_server_telemetry")
    @mock.patch.object(runner, "upload")
    @mock.patch.object(runner, "run_test", return_value=1)
    def test_telemetry_survives_a_missing_stats_csv(self, _run, _up, telemetry):
        with mock.patch.object(sys, "argv", ARGV + ["--no-cluster-facts",
                                                    "--allow-empty-stats",
                                                    "--atelet-lag-s", "70"]), \
             contextlib.redirect_stdout(io.StringIO()):
            runner.main()
        self.assertTrue(telemetry.called)
        self.assertEqual(telemetry.call_args.kwargs["lag_s"], 70)
        self.assertNotIn("worker_pod_count", telemetry.call_args.kwargs)

    # Ladder rows follow the telemetry harvest, whose wait covers their
    # last samples, and a failure there still uploads the run.
    @mock.patch.object(runner, "upload")
    @mock.patch.object(runner, "run_test", return_value=1)
    def test_ladder_steps_follow_telemetry_and_may_fail(self, _run, upload):
        calls = []
        telemetry = mock.Mock(side_effect=lambda **_: calls.append("telemetry"))

        def ladder(jsonl_path, log_path, prom_url, *_):
            calls.append(("ladder", log_path.name, prom_url))
            raise RuntimeError("prometheus down")

        out = io.StringIO()
        with mock.patch.object(runner, "extract_and_record_server_telemetry", telemetry), \
             mock.patch.object(runner, "append_ladder_steps", ladder), \
             mock.patch.object(sys, "argv", ARGV + ["--no-cluster-facts", "--allow-empty-stats",
                                                    "--prometheus-url", "http://x:9090"]), \
             contextlib.redirect_stdout(out):
            runner.main()
        self.assertEqual(calls, ["telemetry", ("ladder", "logs.txt", "http://x:9090")])
        self.assertIn("Failed to summarize ladder steps: prometheus down", out.getvalue())
        self.assertTrue(upload.called)

    # The fill-done line of a turnover run starts the telemetry's steady
    # window and the turnover rows; a run without one gets neither.
    @mock.patch.object(runner, "upload")
    def test_turnover_start_reaches_telemetry_and_window(self, _up):
        for line, start in (
            ('[boomer] {"time":"2026-10-30T00:04:10Z","msg":"agentsession: turnover fill done"}\n',
             1793318650),
            ('[boomer] {"time":"2026-10-30T00:04:10Z","msg":"dynconfig applied"}\n', None),
        ):
            with self.subTest(start=start):
                def run_test(_args, _csv_prefix, logs, _traces, line=line):
                    logs.write(line)
                    logs.flush()
                    return 1

                telemetry, window = mock.Mock(), mock.Mock(return_value=True)
                with mock.patch.object(runner, "run_test", run_test), \
                     mock.patch.object(runner, "extract_and_record_server_telemetry", telemetry), \
                     mock.patch.object(runner, "append_turnover_window", window), \
                     mock.patch.object(sys, "argv", ARGV + ["--no-cluster-facts",
                                                            "--allow-empty-stats"]), \
                     contextlib.redirect_stdout(io.StringIO()):
                    runner.main()
                self.assertEqual(telemetry.call_args.kwargs["steady_not_before"], start)
                if start is None:
                    self.assertFalse(window.called)
                else:
                    self.assertEqual(window.call_args.args[1], start)


if __name__ == "__main__":
    unittest.main()
