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

"""Unit tests for the CLI, `python -m evaluate`, on stored runs.

Runs are stand-in directories built by the tests; GCS is mocked.
"""

import contextlib
import io
import json
import shutil
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from evaluate import __main__ as cli  # noqa: E402
from evaluate import rundir  # noqa: E402

T0 = 1791700000  # 2026-10-11T07:06:40Z
TAG = "abc123"


def boomer(sec: float, msg: str, **kw) -> str:
    t = datetime.fromtimestamp(T0 + sec, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f000Z")
    return "[boomer] " + json.dumps({"time": t, "level": "INFO", "msg": msg, **kw})


def record(sec: float, actor: str, wall_ms: float = 8000.0) -> str:
    end = datetime.fromtimestamp(T0 + sec, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f000Z")
    return boomer(sec, "sweperf task record", v=1, user=1, actor=actor, end=end, cel_ms=6000.0, wall_ms=wall_ms,
                  resume_max_ms=200.0, ttfe_max_ms=210.0, retries=0, failed=False, fail_step="", fail_cycle=0)


def write_run(d: Path, records: list[str]) -> Path:
    d.mkdir(parents=True, exist_ok=True)
    (d / "logs.txt").write_text("\n".join([*records, boomer(60, "sweperf shutdown started")]) + "\n")
    trial = {"timestamp": "2026-10-11T07:06:40Z", "tag": TAG, "test_name": d.name, "metric": "trial_summary",
             "measurements": {"node_count": "1", "allocatable_cores": "100", "allocatable_ram_gb": "400",
                              "aggregate_failure_ratio": "0.0005"}}
    (d / "stats.jsonl").write_text(json.dumps(trial) + "\n")
    (d / "server_summary.json").write_text(json.dumps({"metadata": {
        "start_ts": T0, "end_ts": T0 + 60, "steady_start_ts": T0, "steady_end_ts": T0 + 60}}))
    return d


def run_path(root, test: str, run_date: str, run_ts: int) -> Path:
    """Where the runner stores a run of test under root."""
    return Path(root) / "runs" / test / f"run_date={run_date}" / f"run_ts={run_ts}" / f"run_tag={TAG}"


def stored(root: Path, test: str, run_ts: int, records=None) -> Path:
    date = datetime.fromtimestamp(run_ts, tz=timezone.utc).strftime("%Y-%m-%d")
    d = run_path(root, test, date, run_ts)
    return write_run(d, records or [record(10, "a1"), record(20, "a2", wall_ms=9000.0)])


def evaluations(limit: float = 90) -> list[dict]:
    """goodput_strict against the run of t1 (the 1-user run), and an envelope check."""
    rec_sel = "has(line.msg) && line.msg == 'sweperf task record' && has(line.v) && line.v == 1.0"
    goodput_cfg = {
        "inputs": [
            {"name": "run", "reader": "json_lines", "reader_cfg": {"file": "logs.txt", "prefix": "[boomer] ", "select": rec_sel}},
            {"name": "one_user", "from_test": "t1", "reader": "json_lines",
             "reader_cfg": {"file": "logs.txt", "prefix": "[boomer] ", "select": rec_sel}},
        ],
        "locals": [
            {"name": "ref_wall_ms", "cel": "percentile(one_user.lines.filter(t, !t.failed).map(t, t.wall_ms), 50.0)"},
            {"name": "slow_wall", "cel": "run.lines.filter(t, t.wall_ms > 1.5 * ref_wall_ms)"},
            {"name": "good",
             "cel": "run.lines.filter(t, !t.failed && t.resume_max_ms <= 1500.0 && t.wall_ms <= 1.5 * ref_wall_ms)"},
        ],
        "values": [
            {"name": "good_ratio_pct", "cel": "round(100.0 * double(size(good)) / double(size(run.lines)), 2)"},
            {"name": "good", "cel": "double(size(good))"},
            {"name": "slow_wall", "cel": "double(size(slow_wall))"},
            {"name": "one_user_run", "cel": "one_user.uri"},
        ]}
    return [
        {"name": "goodput_strict", "variables": [{"name": "goodput", "source": "cel", "source_cfg": goodput_cfg}],
         "conditions": [{"name": "good_ratio", "cel": f"goodput.good_ratio_pct >= {limit}"}]},
        {"name": "envelope",
         "variables": [{"name": "trial", "source": "run_results",
                        "source_cfg": {"metric": "trial_summary", "measurements": ["aggregate_failure_ratio"]}}],
         "conditions": [{"name": "failure_ratio", "cel": "trial.aggregate_failure_ratio <= 0.001"}]},
    ]


def goodput(out: Path) -> dict:
    """The goodput variable of the evaluation.json in out."""
    return json.loads((out / "evaluation.json").read_text())["evaluations"][0]["variables"][0]


class CliTest(unittest.TestCase):
    def run_cli(self, *argv: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = cli.main(list(argv))
        return rc, out.getvalue(), err.getvalue()

    def test_evaluates_and_reevaluates_from_run(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            t1 = stored(root, "t1", T0)
            run = stored(root, "t150", T0, records=[record(10, "a1"), record(20, "a2", wall_ms=13000.0)])
            evs = root / "evs.json"
            evs.write_text(json.dumps(evaluations(limit=75)))
            out = root / "out"
            rc, printed, _ = self.run_cli(f"{run}/", "--evaluations", f"@{evs}", "--out", str(out))
            self.assertEqual(rc, 0)
            rows = [json.loads(line) for line in (out / "evaluation_rows.jsonl").read_text().splitlines()]
            self.assertEqual({r["timestamp"] for r in rows}, {"2026-10-11T07:06:40Z"})  # from the run's stats.jsonl
            self.assertEqual(len(rows), 3)
            # t1's run is the 1-user run: a2's 13 s is over 1.5 x its 8.5 s median.
            self.assertIn("evaluation goodput_strict: fail (failed: good_ratio)", printed)
            values = goodput(out)["values"]
            self.assertEqual((values["one_user_run"], values["slow_wall"]), (str(t1), 1.0))
            report = json.loads((out / "evaluation.json").read_text())
            self.assertEqual((report["run"]["test_name"], report["run"]["run_ts"]), ("t150", str(T0)))
            self.assertFalse((run / "evaluation.json").exists())  # never writes into the stored run
            # The stored run's evaluation.json (as the runner uploads it) re-evaluates as recorded.
            (run / "evaluation.json").write_text((out / "evaluation.json").read_text())
            rc, printed, _ = self.run_cli(str(run), "--from-run", "--out", str(root / "o2"))
            self.assertEqual(rc, 0)
            self.assertEqual(json.loads((root / "o2" / "evaluation.json").read_text())["summary"], report["summary"])

    def test_runs_of_other_tests_need_the_runners_layout(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            t1 = stored(root, "t1", T0)
            flat = write_run(root / "flat", [record(10, "a1")])
            rc, _, _ = self.run_cli(str(flat), "--evaluations", json.dumps(evaluations()), "--out", str(root / "o1"))
            self.assertEqual(rc, 0)
            self.assertEqual(goodput(root / "o1")["invalid_reason"], "input 'one_user': no run of t1")
            # A symlink into a runs/ tree is stored there: its path gives the identity and the dest.
            link = run_path(tmp, "t150", "2026-10-11", T0)
            link.parent.mkdir(parents=True)
            link.symlink_to(flat)
            rc, _, _ = self.run_cli(str(link), "--evaluations", json.dumps(evaluations()), "--out", str(root / "o2"))
            self.assertEqual(rc, 0)
            report = json.loads((root / "o2" / "evaluation.json").read_text())
            self.assertEqual(report["run"]["run_ts"], str(T0))
            self.assertEqual(goodput(root / "o2")["values"]["one_user_run"], str(t1))

    def test_gcs_run(self):
        """A gs:// RUN is read, and the other test's run from the same invocation too, under the same gs:// dest."""
        with tempfile.TemporaryDirectory() as tmp:
            bucket = Path(tmp) / "bucket"

            def gcs_list(prefix: str) -> list[str]:
                local = bucket / prefix[len("gs://b/"):]
                return [f"gs://b/{p.relative_to(bucket)}" for p in local.rglob("*") if p.is_file()]

            def gcs_download(uri: str, dest: Path) -> Optional[Path]:
                src = bucket / uri[len("gs://b/"):]
                if not src.is_file():
                    return None
                dest.parent.mkdir(parents=True, exist_ok=True)
                return Path(shutil.copyfile(src, dest))

            t1 = stored(bucket / "p", "t1", T0)
            run = stored(bucket / "p", "t150", T0)
            uri = f"gs://b/{run.relative_to(bucket)}"
            with mock.patch.object(rundir, "_gcs_list", side_effect=gcs_list), \
                 mock.patch.object(rundir, "_gcs_download", side_effect=gcs_download):
                rc, _, _ = self.run_cli(uri, "--evaluations", json.dumps(evaluations()), "--out", f"{tmp}/out")
            self.assertEqual(rc, 0)
            values = goodput(Path(tmp) / "out")["values"]
            self.assertEqual((values["one_user_run"], values["good"]), (f"gs://b/{t1.relative_to(bucket)}", 2.0))

    def test_exit_codes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            run = write_run(root / "run", [record(10, "a1")])
            self.assertEqual(self.run_cli(str(run), "--evaluations", '[{"name": 1}]')[0], 2)
            # Missing evaluation.json under --from-run is a config error.
            rc, _, err = self.run_cli(str(run), "--from-run", "--out", str(root / "o1"))
            self.assertEqual(rc, 2)
            self.assertIn("has no evaluation.json", err)
            # Missing run directory is an I/O error.
            self.assertEqual(self.run_cli(str(root / "missing"), "--evaluations",
                                          json.dumps(evaluations()), "--out", str(root / "o2"))[0], 1)
            # Without --out (or with several runs), an undefined run_ts fails up front.
            rc, _, err = self.run_cli(str(run), "--evaluations", json.dumps(evaluations()))
            self.assertEqual(rc, 2)
            self.assertIn("run_ts is undefined", err)
            run2 = write_run(root / "run2", [record(10, "a1")])
            rc, _, err = self.run_cli(str(run), str(run2), "--evaluations", json.dumps(evaluations()),
                                      "--out", str(root / "o3"))
            self.assertEqual(rc, 2)
            self.assertIn("run_ts is undefined", err)
            # Two runs resolving to the same output directory fail up front rather than overwriting.
            d1 = stored(root / "dest1", "t150", T0)
            d2 = stored(root / "dest2", "t150", T0)
            rc, _, err = self.run_cli(str(d1), str(d2), "--evaluations", json.dumps(evaluations()),
                                      "--out", str(root / "o4"))
            self.assertEqual(rc, 2)
            self.assertIn("same output directory", err)
            self.assertEqual(self.run_cli("--check-config", "--evaluations", json.dumps(evaluations()))[0], 0)
            with self.assertRaises(SystemExit):
                self.run_cli(str(run))  # no evaluations given

    def test_several_runs_continue_past_per_run_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            missing = run_path(root, "t150", "2026-10-11", T0)
            good = stored(root, "t150", T0 + 60)
            out = root / "out1"
            rc, _, err = self.run_cli(str(missing), str(good), "--evaluations", json.dumps(evaluations()),
                                      "--out", str(out))
            self.assertEqual(rc, 1)
            self.assertIn("I/O error:", err)
            self.assertTrue((out / "t150" / f"run_ts={T0 + 60}" / "evaluation.json").is_file())

            # Under --from-run, a run without evaluation.json is reported while later runs still evaluate.
            no_eval = stored(root, "t150", T0 + 120)
            with_eval = stored(root, "t150", T0 + 180)
            (with_eval / "evaluation.json").write_text(
                (out / "t150" / f"run_ts={T0 + 60}" / "evaluation.json").read_text()
            )
            out2 = root / "out2"
            rc, _, err = self.run_cli(str(no_eval), str(with_eval), "--from-run", "--out", str(out2))
            self.assertEqual(rc, 2)
            self.assertIn("has no evaluation.json", err)
            self.assertTrue((out2 / "t150" / f"run_ts={T0 + 180}" / "evaluation.json").is_file())

            # Malformed evaluation.json is a per-run config error; mixed I/O + config errors return 1.
            malformed = stored(root, "t150", T0 + 240)
            (malformed / "evaluation.json").write_text(json.dumps({"evaluations": [{}]}))
            out3 = root / "out3"
            rc, _, err = self.run_cli(str(missing), str(malformed), str(with_eval), "--from-run", "--out", str(out3))
            self.assertEqual(rc, 1)
            self.assertIn("I/O error:", err)
            self.assertIn("has invalid evaluations", err)
            self.assertTrue((out3 / "t150" / f"run_ts={T0 + 180}" / "evaluation.json").is_file())

            # Non-OSError read errors registered by rundir.io_errors() (e.g. GCS API/auth errors) also continue.
            class FakeGcsError(Exception):
                pass

            out4 = root / "out4"
            with mock.patch.object(rundir, "io_errors", return_value=(OSError, FakeGcsError)), \
                 mock.patch.object(rundir, "_gcs_list", side_effect=FakeGcsError("forbidden")):
                rc, _, err = self.run_cli(f"gs://b/runs/t150/run_date=2026-10-11/run_ts={T0}/run_tag={TAG}",
                                          str(with_eval), "--from-run", "--out", str(out4))
            self.assertEqual(rc, 1)
            self.assertIn("I/O error:", err)
            self.assertTrue((out4 / "t150" / f"run_ts={T0 + 180}" / "evaluation.json").is_file())

    def test_check_config_on_a_tests_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tests.yaml"
            path.write_text(json.dumps({"tests": [{"name": "ok", "evaluations": evaluations()},
                                                  {"name": "bad", "evaluations": [{"name": "Bad"}]},
                                                  {"name": "none"}]}))
            rc, out, err = self.run_cli("--check-config", "--tests-file", str(path))
            self.assertEqual(rc, 2)
            self.assertIn("ok: ok (2 evaluations)", out)
            self.assertIn("bad: evaluations: 0.name: String should match pattern", err)
            rc, out, _ = self.run_cli("--check-config", "--tests-file", str(path), "--test-name", "ok")
            self.assertEqual((rc, out), (0, "ok: ok (2 evaluations)\n"))
            bad_yaml = Path(tmp) / "bad.yaml"
            bad_yaml.write_text("tests: [\n")
            rc, _, err = self.run_cli("--check-config", "--tests-file", str(bad_yaml))
            self.assertEqual(rc, 2)
            self.assertIn("config error:", err)


if __name__ == "__main__":
    unittest.main()
