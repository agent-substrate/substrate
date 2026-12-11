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

"""Unit tests for the alerts package."""

import contextlib
import io
import sys
import tempfile
import unittest
from pathlib import Path

from alerts import (
    AlarmBell,
    AlertFailure,
    ExitErr,
    FailStep,
    StepFailure,
    context_matches,
    dispatch_alerts,
    load_alarm_bells,
)


class ExitErrTest(unittest.TestCase):
    def test_act_raises_alert_failure(self):
        with self.assertRaisesRegex(AlertFailure, "^boom$"):
            ExitErr.Act("boom", {})


class FailStepTest(unittest.TestCase):
    def test_act_raises_step_failure(self):
        with self.assertRaisesRegex(StepFailure, "^p90 too high$"):
            FailStep.Act("p90 too high", {})


class LoadAlarmBellsTest(unittest.TestCase):
    def test_builtin_alarm_bells(self):
        registry = load_alarm_bells()
        self.assertIs(registry["exit_err"], ExitErr)
        self.assertIs(registry["fail_step"], FailStep)

    def test_load_from_file_path_without_inheriting_base(self):
        with tempfile.TemporaryDirectory() as tmp:
            plugin = Path(tmp) / "custom_bells.py"
            plugin.write_text(
                "class CustomBell:\n"
                "    action = 'custom_bell'\n"
                "    @staticmethod\n"
                "    def Act(message, config):\n"
                "        pass\n"
                "ALARM_BELLS = [CustomBell]\n"
            )
            registry = load_alarm_bells([str(plugin)])
            self.assertIn("exit_err", registry)
            self.assertEqual(registry["custom_bell"].action, "custom_bell")

    def test_load_from_dotted_module(self):
        with tempfile.TemporaryDirectory() as tmp:
            pkg = Path(tmp) / "fake_bell_pkg"
            pkg.mkdir()
            (pkg / "__init__.py").write_text("")
            (pkg / "bells.py").write_text(
                "class ModBell:\n"
                "    action = 'mod_bell'\n"
                "    @staticmethod\n"
                "    def Act(message, config):\n"
                "        pass\n"
                "ALARM_BELLS = [ModBell]\n"
            )
            sys.path.insert(0, tmp)
            self.addCleanup(sys.path.remove, tmp)
            registry = load_alarm_bells(["fake_bell_pkg.bells"])
            self.assertEqual(registry["mod_bell"].action, "mod_bell")

    def test_load_from_file_with_future_annotations_and_dataclass(self):
        with tempfile.TemporaryDirectory() as tmp:
            plugin = Path(tmp) / "dataclass_bell.py"
            plugin.write_text(
                "from __future__ import annotations\n"
                "from dataclasses import dataclass\n"
                "@dataclass\n"
                "class DcBell:\n"
                "    action = 'dc_bell'\n"
                "    @staticmethod\n"
                "    def Act(message, config):\n"
                "        pass\n"
                "ALARM_BELLS = [DcBell]\n"
            )
            registry = load_alarm_bells([str(plugin)])
            self.assertEqual(registry["dc_bell"].action, "dc_bell")

    def test_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp) / "missing.py"
            with self.assertRaisesRegex(ValueError, "not found"):
                load_alarm_bells([str(missing)])

            no_global = Path(tmp) / "no_global.py"
            no_global.write_text("X = 1\n")
            with self.assertRaisesRegex(ValueError, "ALARM_BELLS"):
                load_alarm_bells([str(no_global)])

            bad_cls = Path(tmp) / "bad_cls.py"
            bad_cls.write_text("class Bad:\n    action = ''\nALARM_BELLS = [Bad]\n")
            with self.assertRaisesRegex(ValueError, "invalid AlarmBell"):
                load_alarm_bells([str(bad_cls)])

            dup = Path(tmp) / "dup.py"
            dup.write_text(
                "class Dup:\n"
                "    action = 'exit_err'\n"
                "    @staticmethod\n"
                "    def Act(message, config):\n"
                "        pass\n"
                "ALARM_BELLS = [Dup]\n"
            )
            with self.assertRaisesRegex(ValueError, "duplicate action 'exit_err'"):
                load_alarm_bells([str(dup)])


class ContextMatchesTest(unittest.TestCase):
    def test_matching_rules(self):
        self.assertTrue(context_matches(["*"], None))
        self.assertTrue(context_matches(["*"], "Nightly"))
        self.assertTrue(context_matches(["BuildPrep"], "BuildPrep"))
        self.assertFalse(context_matches(["BuildPrep"], None))
        self.assertFalse(context_matches(["BuildPrep"], "Nightly"))
        self.assertFalse(context_matches(["BuildPrep"], "Build"))


class DispatchAlertsTest(unittest.TestCase):
    def test_executes_all_matching_alerts_and_skips_non_matching(self):
        seen: list[tuple[str, str, object]] = []

        class FailingBell(AlarmBell):
            action = "fail_first"

            @staticmethod
            def Act(message, config):
                seen.append(("fail_first", message, config))
                raise RuntimeError("first failed")

        class RecordingBell(AlarmBell):
            action = "record"

            @staticmethod
            def Act(message, config):
                seen.append(("record", message, config))

        registry = {
            "exit_err": ExitErr,
            "fail_first": FailingBell,
            "record": RecordingBell,
        }
        alerts = [
            {
                "evaluation": "ev1",
                "condition": "c1",
                "action": "fail_first",
                "message": "m1",
                "contexts": ["Nightly"],
                "config": {"k": 1},
            },
            {
                "evaluation": "ev1",
                "condition": "c2",
                "action": "record",
                "message": "skipped",
                "contexts": ["BuildPrep"],
                "config": {"k": 2},
            },
            {
                "evaluation": "ev1",
                "condition": "c3",
                "action": "typo_action",
                "message": "unknown",
                "contexts": ["*"],
                "config": {},
            },
            {
                "evaluation": "ev2",
                "condition": "c4",
                "action": "record",
                "message": "m2",
                "contexts": ["*"],
                "config": {"k": 3},
            },
            {
                "evaluation": "ev2",
                "condition": "c5",
                "action": "exit_err",
                "message": "m3",
                "contexts": ["Nightly"],
                "config": {},
            },
        ]
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            errors = dispatch_alerts(alerts, "Nightly", registry)

        self.assertEqual(
            seen,
            [
                ("fail_first", "m1", {"k": 1}),
                ("record", "m2", {"k": 3}),
            ],
        )
        self.assertEqual(
            errors,
            [
                "ev1/c1 (fail_first): first failed",
                "ev1/c3 (typo_action): unknown action",
                "ev2/c5 (exit_err): m3",
            ],
        )
        self.assertIn("unknown action 'typo_action'", out.getvalue())

    def test_unknown_action_fails_closed_when_context_matches(self):
        alert = {
            "evaluation": "ev",
            "condition": "c1",
            "action": "typo_action",
            "message": "unknown",
            "contexts": ["Nightly"],
            "config": {},
        }
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(
                dispatch_alerts([alert], "Nightly", {"exit_err": ExitErr}),
                ["ev/c1 (typo_action): unknown action"],
            )
            self.assertEqual(
                dispatch_alerts([alert], "BuildPrep", {"exit_err": ExitErr}),
                [],
            )

    def test_system_exit_from_plugin_is_caught_and_continues(self):
        seen: list[str] = []

        class ExitBell(AlarmBell):
            action = "sys_exit"

            @staticmethod
            def Act(message, config):
                seen.append("sys_exit")
                raise SystemExit(2)

        class AfterBell(AlarmBell):
            action = "after"

            @staticmethod
            def Act(message, config):
                seen.append("after")

        registry = {"sys_exit": ExitBell, "after": AfterBell}
        alerts = [
            {
                "evaluation": "ev",
                "condition": "c1",
                "action": "sys_exit",
                "message": "stop",
                "contexts": ["*"],
                "config": {},
            },
            {
                "evaluation": "ev",
                "condition": "c2",
                "action": "after",
                "message": "ok",
                "contexts": ["*"],
                "config": {},
            },
        ]
        with contextlib.redirect_stdout(io.StringIO()):
            errors = dispatch_alerts(alerts, None, registry)
        self.assertEqual(seen, ["sys_exit", "after"])
        self.assertEqual(errors, ["ev/c1 (sys_exit): 2"])


if __name__ == "__main__":
    unittest.main()
