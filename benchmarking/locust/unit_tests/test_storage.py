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

"""Unit tests for tests/storage.py."""

import importlib.util
import os
import unittest
from pathlib import Path

STUB = Path(__file__).resolve().parent.parent / "tests" / "storage.py"


def _load_stub():
    prev = os.environ.get("LOCUST_NO_USERS")
    os.environ["LOCUST_NO_USERS"] = "1"
    try:
        spec = importlib.util.spec_from_file_location("storage_stub", STUB)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    finally:
        if prev is None:
            os.environ.pop("LOCUST_NO_USERS", None)
        else:
            os.environ["LOCUST_NO_USERS"] = prev


class TestStorageStub(unittest.TestCase):
    def test_workloads_absent(self):
        mod = _load_stub()
        self.assertEqual(mod.workloads({"name": "storage_latency"}), [])

    def test_workloads_mapping(self):
        mod = _load_stub()
        cfg = {"externalVolumeClassName": "filestore-pool"}
        self.assertEqual(
            mod.workloads({"name": "storage_latency", "workloads": cfg}),
            [("storage", cfg)],
        )

    def test_workloads_non_mapping_rejected(self):
        mod = _load_stub()
        with self.assertRaises(ValueError):
            mod.workloads({"name": "storage_latency", "workloads": ["bad"]})


if __name__ == "__main__":
    unittest.main()
