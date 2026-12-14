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

"""Unit tests for alert config validation, template rendering, and firing."""

import re
import sys
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from evaluate import config, evaluator  # noqa: E402
from evaluate.evaluator import AlertResult, ResolvedValues, error_report  # noqa: E402
from evaluate.sources import SOURCES, BenchmarkRunContext, Source, SourceInvalid  # noqa: E402
from evaluate.sources.base import LocalArtifacts, RunIdentity  # noqa: E402
from evaluate.template import render_message  # noqa: E402

NOW = datetime(2026, 11, 2, 10, 0, 0, tzinfo=timezone.utc)
IDENTITY = RunIdentity(uri="gs://b/runs/t150", test_name="t150", tag="abc123", run_ts=1791700000)


class StubSource(Source):
    @classmethod
    def validate(cls, cfg):
        pass

    def query(self, cfg):
        if "invalid" in cfg:
            raise SourceInvalid(cfg["invalid"], cfg.get("values"))
        return dict(cfg.get("values", {}))


def eval_with_alerts(alerts: list[dict], cel_expr: str = "v.ratio <= 0.01", values: dict | None = None) -> list[dict]:
    return [{
        "name": "health",
        "variables": [{"name": "v", "source": "stub", "source_cfg": {"values": values or {"ratio": 0.001}}}],
        "conditions": [{"name": "check", "cel": cel_expr, "alerts": alerts}],
    }]


class AlertConfigTest(unittest.TestCase):
    def test_defaults_and_placeholders(self):
        evs = [{
            "name": "nh_health",
            "variables": [
                {"name": "trial", "source": "run_results",
                 "source_cfg": {"metric": "trial_summary", "measurements": ["aggregate_failure_ratio"]}},
                {"name": "nh", "source": "run_results",
                 "source_cfg": {"metric": "nighthawk", "measurements": ["p99.9", "metric.rps"]}},
            ],
            "conditions": [
                {
                    "name": "rate",
                    "cel": "trial.aggregate_failure_ratio <= 0.01",
                    "alerts": [{
                        "action": "exit_err",
                        "message": 'ratio={{trial.aggregate_failure_ratio}} p99={{ nh["p99.9"] }} '
                                   "rps={{ nh['metric.rps'] }} json={\"ok\": {{trial.aggregate_failure_ratio}}}",
                    }],
                },
                {"name": "no_alerts", "cel": "nh[\"p99.9\"] <= 10"},
            ],
        }]
        loaded = config.load(evs)
        alert = loaded[0].conditions[0].alerts[0]
        self.assertEqual(alert.contexts, ["*"])
        self.assertEqual(alert.config, {})
        self.assertEqual(loaded[0].conditions[1].alerts, [])

    def test_rejects_invalid_alert_fields_and_templates(self):
        with mock.patch.dict(SOURCES, {"stub": StubSource}):
            cases = [
                ("contexts: List should have at least 1 item", [{"action": "exit_err", "message": "m", "contexts": []}]),
                (
                    "contexts.0: String should match pattern",
                    [{"action": "exit_err", "message": "m", "contexts": [""]}],
                ),
                (
                    "contexts.0: String should match pattern",
                    [{"action": "exit_err", "message": "m", "contexts": ["   "]}],
                ),
                (
                    "contexts.0: String should match pattern",
                    [{"action": "exit_err", "message": "m", "contexts": [" BuildPrep"]}],
                ),
                ("action: String should match pattern", [{"action": "", "message": "m"}]),
                ("action: String should match pattern", [{"action": "   ", "message": "m"}]),
                ("action: String should match pattern", [{"action": " exit_err", "message": "m"}]),
                (
                    "sequential_failure_threshold: Extra inputs are not permitted",
                    [{"action": "exit_err", "message": "m", "sequential_failure_threshold": 3}],
                ),
                (
                    "config.when: input was not a valid JSON value",
                    [{"action": "exit_err", "message": "m", "config": {"when": date(2026, 11, 11)}}],
                ),
                ("message references unknown variable 'nope'", [{"action": "exit_err", "message": "{{nope.x}}"}]),
                ("invalid alert message template", [{"action": "exit_err", "message": "{{v.}}"}]),
                ("invalid alert message template", [{"action": "exit_err", "message": "{{v..}}"}]),
                ("invalid alert message template", [{"action": "exit_err", "message": "{{v.a.}}"}]),
                ("invalid alert message template", [{"action": "exit_err", "message": "{{v.-}}"}]),
                ("invalid alert message template", [{"action": "exit_err", "message": "{{v.x"}]),
                ("invalid alert message template", [{"action": "exit_err", "message": "{% if v.ratio %}"}]),
                ("invalid alert message template", [{"action": "exit_err", "message": "issue {#123"}]),
                ("invalid alert message template", [{"action": "exit_err", "message": "{{ v.ratio | rond(2) }}"}]),
                ("invalid alert message template", [{"action": "exit_err", "message": "{{ v.ratio is notatest }}"}]),
            ]
            for msg, alerts in cases:
                with self.subTest(msg=msg, alerts=alerts), self.assertRaisesRegex(config.ConfigError, re.escape(msg)):
                    config.load(eval_with_alerts(alerts))


class AlertRuntimeTest(unittest.TestCase):
    def setUp(self):
        patcher = mock.patch.dict(SOURCES, {"stub": StubSource})
        patcher.start()
        self.addCleanup(patcher.stop)

    def run_eval(self, evs: list[dict]) -> evaluator.Report:
        ctx = BenchmarkRunContext(IDENTITY, LocalArtifacts(Path(tempfile.gettempdir())))
        return evaluator.Evaluator(config.load(evs), ctx).evaluate(now=NOW)

    def test_passing_condition_fires_no_alerts(self):
        evs = eval_with_alerts(
            [{"action": "exit_err", "message": "ratio={{v.ratio}}"}],
            values={"ratio": 0.001},
        )
        report = self.run_eval(evs)
        self.assertEqual(report.evaluations[0].conditions[0].alerts, ())
        self.assertEqual(report.fired_alerts(), [])

    def test_failing_condition_renders_values_and_single_pass(self):
        evs = eval_with_alerts(
            [{
                "action": "exit_err",
                "message": "ratio={{v.ratio}} ram={{v.ram}} ok={{v.ok}} note={{v.note}}",
                "contexts": ["Nightly"],
                "config": {"severity": 1},
            }],
            cel_expr="v.ratio <= 0.01",
            values={"ratio": 0.042, "ram": 400.0, "ok": True, "note": "{{v.ratio}}"},
        )
        report = self.run_eval(evs)
        cond = report.evaluations[0].conditions[0]
        self.assertEqual(cond.status, "fail")
        self.assertEqual(cond.alerts, (AlertResult(
            evaluation="health",
            condition="check",
            status="fail",
            action="exit_err",
            message="ratio=0.042 ram=400 ok=true note={{v.ratio}}",
            contexts=("Nightly",),
            config={"severity": 1},
        ),))
        self.assertEqual(len(report.fired_alerts()), 1)
        self.assertEqual(report.fired_alerts()[0]["message"], "ratio=0.042 ram=400 ok=true note={{v.ratio}}")

    def test_invalid_condition_still_fires_alerts(self):
        evs = [{
            "name": "health",
            "variables": [
                {"name": "ok_var", "source": "stub", "source_cfg": {"values": {"present": 1, "none_val": None}}},
                {"name": "bad_var", "source": "stub", "source_cfg": {"invalid": "no data", "values": {"x": 5}}},
            ],
            "conditions": [{
                "name": "check",
                "cel": "ok_var.present == 1 && bad_var.x == 5",
                "alerts": [{
                    "action": "exit_err",
                    "message": "present={{ok_var.present}} missing={{ok_var.absent}} "
                               "null={{ok_var.none_val}} invalid={{bad_var.x}}",
                }],
            }],
        }]
        report = self.run_eval(evs)
        cond = report.evaluations[0].conditions[0]
        self.assertEqual(cond.status, "invalid")
        self.assertEqual(cond.alerts[0].status, "invalid")
        self.assertEqual(cond.alerts[0].message, "present=1 missing=<missing> null=<missing> invalid=<invalid>")

    def test_preserves_order_across_alerts_conditions_and_evaluations(self):
        evs = [
            {
                "name": "ev_one",
                "variables": [{"name": "v", "source": "stub", "source_cfg": {"values": {"x": 10}}}],
                "conditions": [
                    {
                        "name": "c1",
                        "cel": "v.x < 5",
                        "alerts": [
                            {"action": "a1", "message": "1"},
                            {"action": "a2", "message": "2"},
                        ],
                    },
                    {
                        "name": "c2",
                        "cel": "v.x == 10",
                        "alerts": [{"action": "a3", "message": "should not fire"}],
                    },
                    {
                        "name": "c3",
                        "cel": "v.x < 1",
                        "alerts": [{"action": "a4", "message": "3"}],
                    },
                ],
            },
            {
                "name": "ev_two",
                "variables": [{"name": "v", "source": "stub", "source_cfg": {"values": {"x": 10}}}],
                "conditions": [{
                    "name": "c4",
                    "cel": "v.x < 0",
                    "alerts": [{"action": "a5", "message": "4"}],
                }],
            },
        ]
        report = self.run_eval(evs)
        self.assertEqual(
            [(a["evaluation"], a["condition"], a["action"], a["message"]) for a in report.fired_alerts()],
            [
                ("ev_one", "c1", "a1", "1"),
                ("ev_one", "c1", "a2", "2"),
                ("ev_one", "c3", "a4", "3"),
                ("ev_two", "c4", "a5", "4"),
            ],
        )

    def test_error_report_has_no_fired_alerts(self):
        self.assertEqual(error_report(IDENTITY, "bad").fired_alerts(), [])

    def test_render_message_handles_special_floats_without_raising(self):
        resolved = {
            "v": ResolvedValues({"nan": float("nan"), "inf": float("inf"), "big": 1e16, "none": None}, None),
            "bad": ResolvedValues({"x": 1}, "failed"),
        }
        msg = render_message(
            "{{v.nan}} {{v.inf}} {{v.big}} {{v.none}} {{v.missing}} {{bad.x}} {{unknown.y}}",
            resolved,
        )
        self.assertEqual(msg, "nan inf 1e+16 <missing> <missing> <invalid> <missing>")

    def test_render_message_jinja2_expressions_colliding_keys_and_sandbox(self):
        resolved = {
            "v": ResolvedValues({"ratio": 0.042, "items": 7, "values": "ok"}, None),
            "bad": ResolvedValues({"x": 1}, "failed"),
        }
        self.assertEqual(render_message("{{ (v.ratio * 100) | round(1) }}", resolved), "4.2")
        self.assertEqual(render_message("items={{v.items}} values={{v.values}}", resolved), "items=7 values=ok")
        self.assertEqual(render_message("{{v}}", {"v": ResolvedValues({"ratio": 0.5, "ok": True}, None)}), "{ratio=0.5, ok=true}")
        self.assertEqual(render_message('{{ "".__class__ }} {{ v._values }}', resolved), "<missing> <missing>")
        err_msg = render_message("{{ bad.x * 100 }}", resolved)
        self.assertIn("{{ bad.x * 100 }} (render error:", err_msg)


if __name__ == "__main__":
    unittest.main()
