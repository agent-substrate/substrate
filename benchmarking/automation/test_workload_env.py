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

"""Unit tests for workload_env.py: python3 benchmarking/automation/test_workload_env.py"""

import subprocess
import unittest
from unittest import mock

import workload_env


def completed(returncode=0, stdout=""):
    return subprocess.CompletedProcess([], returncode, stdout=stdout)


class ClusterValuesTest(unittest.TestCase):
    def test_reads_the_otlp_endpoint(self):
        with mock.patch("workload_env.run_no_check", return_value=completed(stdout="http://otel:4317\n")) as run:
            self.assertEqual(workload_env.cluster_values(), {"OTLP_ENDPOINT": "http://otel:4317"})
        self.assertIn("configmap", run.call_args.args[0])

    def test_unreadable_configmap(self):
        for got in (completed(1), completed(stdout="")):
            with self.subTest(got=got), mock.patch("workload_env.run_no_check", return_value=got):
                with self.assertRaisesRegex(RuntimeError, "ate-otel-config"):
                    workload_env.cluster_values()


if __name__ == "__main__":
    unittest.main()
