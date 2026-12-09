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

"""Unit tests for common/boomer_config.py."""

import argparse
import json
import os
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common import boomer_config


class TestBoomerConfig(unittest.TestCase):
    def test_build_config_json_lifecycle_mode_none(self):
        raw = boomer_config.build_config_json([
            "--lifecycle-mode=none",
            "--agentsession-script=personal-assistant-light",
        ])
        parsed = json.loads(raw)
        self.assertEqual(parsed["lifecycle_mode"], "none")
        self.assertEqual(
            parsed["agentsession_script"], "personal-assistant-light"
        )

    def test_build_config_json_snapshot_steps(self):
        raw = boomer_config.build_config_json([
            "--lifecycle-mode",
            "sync",
            "--agentsession-snapshot-steps",
            "3,10,20,30,40,50,61",
        ])
        parsed = json.loads(raw)
        self.assertEqual(parsed["lifecycle_mode"], "sync")
        self.assertEqual(
            parsed["agentsession_snapshot_steps"], "3,10,20,30,40,50,61"
        )

    def test_build_config_json_phase_in_and_retry_budget(self):
        raw = boomer_config.build_config_json([
            "--agentsession-phase-in",
            "300",
            "--agentsession-resume-retry-budget",
            "0",
            "--sweperf-resume-retry-budget",
            "60",
        ])
        parsed = json.loads(raw)
        self.assertEqual(parsed["agentsession_phase_in"], 300.0)
        self.assertEqual(parsed["agentsession_resume_retry_budget"], 0.0)
        self.assertEqual(parsed["sweperf_resume_retry_budget"], 60.0)

    def test_build_config_json_turnover(self):
        raw = boomer_config.build_config_json([
            "--agentsession-awake",
            "650",
            "--target-rps",
            "2.5",
        ])
        parsed = json.loads(raw)
        self.assertEqual(parsed["agentsession_awake"], 650)
        self.assertEqual(parsed["target_rps"], 2.5)

    def test_build_config_json_burst_size(self):
        raw = boomer_config.build_config_json([
            "--target-rps",
            "200",
            "--burst-size",
            "50",
        ])
        parsed = json.loads(raw)
        self.assertEqual(parsed["target_rps"], 200.0)
        self.assertEqual(parsed["burst_size"], 50)

    def test_parse_workload_config_valid(self):
        self.assertEqual(boomer_config.parse_workload_config(None), {})
        self.assertEqual(boomer_config.parse_workload_config(""), {})
        self.assertEqual(boomer_config.parse_workload_config("{}"), {})
        tasks = [
            {"template": "sweperf-astropy-7336", "steps": 21},
            {"template": "sweperf-django-11099", "steps": 15},
        ]
        self.assertEqual(
            boomer_config.parse_workload_config(json.dumps({"sweperf_tasks": tasks})),
            {"sweperf_tasks": tasks},
        )

    def test_parse_workload_config_invalid(self):
        for raw, pattern in (
            ("{bad", "not valid JSON"),
            ("[]", "must be a JSON object"),
            ('{"sweperf_tasks": []}', "non-empty list"),
            ('{"sweperf_tasks": "bad"}', "non-empty list"),
            ('{"sweperf_tasks": ["bad"]}', "must be a JSON object"),
            ('{"sweperf_tasks": [{"template": "", "steps": 5}]}', "non-empty string"),
            ('{"sweperf_tasks": [{"template": "sweperf-a", "steps": 0}]}', "positive integer"),
            ('{"sweperf_tasks": [{"template": "sweperf-a", "steps": -1}]}', "positive integer"),
            ('{"sweperf_tasks": [{"template": "sweperf-a", "steps": true}]}', "positive integer"),
            (
                '{"sweperf_tasks": [{"template": "sweperf-a", "steps": 5}, {"template": "sweperf-a", "steps": 6}]}',
                "duplicate template",
            ),
        ):
            with self.subTest(raw=raw), self.assertRaisesRegex(ValueError, pattern):
                boomer_config.parse_workload_config(raw)

    def test_build_config_json_merges_sweperf_tasks(self):
        tasks = [
            {"template": "sweperf-astropy-7336", "steps": 21},
            {"template": "sweperf-django-11099", "steps": 15},
        ]
        raw = boomer_config.build_config_json(
            ["--sweperf-num-cycles", "4"],
            workload_config={"sweperf_tasks": tasks},
        )
        parsed = json.loads(raw)
        self.assertEqual(parsed["sweperf_num_cycles"], 4)
        self.assertEqual(parsed["sweperf_tasks"], tasks)

        # Works when argv has no boomer flags at all.
        raw_only = boomer_config.build_config_json([], workload_config={"sweperf_tasks": tasks})
        self.assertEqual(json.loads(raw_only), {"sweperf_tasks": tasks})

    def test_payload_includes_sweperf_tasks_from_env(self):
        tasks = [{"template": "sweperf-django-11099", "steps": 15}]
        opts = argparse.Namespace()
        with mock.patch.dict(os.environ, {"WORKLOAD_CONFIG": json.dumps({"sweperf_tasks": tasks})}):
            self.assertEqual(boomer_config._payload(opts)["sweperf_tasks"], tasks)
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("WORKLOAD_CONFIG", None)
            self.assertNotIn("sweperf_tasks", boomer_config._payload(opts))


if __name__ == "__main__":
    unittest.main()
