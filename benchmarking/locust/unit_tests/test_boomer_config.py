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

import json
import sys
import unittest
from pathlib import Path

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

    def test_build_config_json_storage(self):
        raw = boomer_config.build_config_json([
            "--storage-mode",
            "density",
            "--storage-density-start",
            "20",
            "--storage-density-step",
            "10",
            "--storage-density-max",
            "100",
            "--storage-retry-contention",
            "true",
        ])
        parsed = json.loads(raw)
        self.assertEqual(parsed["storage_mode"], "density")
        self.assertEqual(parsed["storage_density_start"], 20)
        self.assertEqual(parsed["storage_density_step"], 10)
        self.assertEqual(parsed["storage_density_max"], 100)
        self.assertEqual(parsed["storage_retry_contention"], "true")


if __name__ == "__main__":
    unittest.main()
