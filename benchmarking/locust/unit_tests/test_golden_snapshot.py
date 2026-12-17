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

"""Unit tests for golden_snapshot.py."""

import contextlib
import json
import sys
import tempfile
import types
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import golden_snapshot

CREATE = datetime(2026, 1, 1, 12, 0, 0)


class GoldenSnapshotTest(unittest.TestCase):
    def test_rows(self):
        cases = [
            # label, snapshot_time, tagged, want warmup_s, want golden_snapshot_s
            ("tagged", CREATE + timedelta(seconds=4.5), CREATE + timedelta(seconds=9.25), "4.5", "9.25"),
            ("warming", None, None, None, None),
            ("not tagged yet", CREATE + timedelta(seconds=4.5), None, "4.5", None),
        ]
        for label, snapshot, tagged, want_warmup, want_golden in cases:
            with self.subTest(label=label), tempfile.TemporaryDirectory() as d:
                out = Path(d) / "stats.jsonl"
                with mock.patch.object(golden_snapshot, "fetch_template_times",
                                       return_value=[("glutton", CREATE, snapshot, tagged)]):
                    n = golden_snapshot.append_golden_snapshots(out, "ts", "tag", "test")
                self.assertEqual(n, 1)
                row = json.loads(out.read_text())
                self.assertEqual(row["metric"], "golden_snapshot")
                self.assertEqual(row["measurements"], {
                    "template": "glutton",
                    "warmup_s": want_warmup,
                    "golden_snapshot_s": want_golden,
                })

    def test_fetch_lists_every_page_and_skips_deleting(self):
        pages = [
            Msg(actor_templates=[template("b"), template("old", deleting=True)], next_page_token="p2"),
            Msg(actor_templates=[template("a", tagged=False)], next_page_token=""),
        ]
        stub = mock.Mock()
        stub.ListActorTemplates.side_effect = pages
        # The tag's update_time, not the template's later one.
        stub.GetTag.return_value = Msg(metadata=Msg(
            create_time=timestamp(CREATE + timedelta(seconds=6)),
            update_time=timestamp(CREATE + timedelta(seconds=8)),
        ))
        pb2 = mock.Mock()
        common = types.ModuleType("common")
        common.ateapi_pb2 = pb2
        common.ateapi_pb2_grpc = mock.Mock(ControlStub=mock.Mock(return_value=stub))
        channel = types.ModuleType("common.ateapi_channel")
        channel.ateapi_channel = lambda host: contextlib.nullcontext()
        with mock.patch.dict(sys.modules, {"common": common, "common.ateapi_channel": channel}):
            got = golden_snapshot.fetch_template_times()
        self.assertEqual(got, [
            ("a", CREATE, CREATE + timedelta(seconds=4.5), None),
            ("b", CREATE, CREATE + timedelta(seconds=4.5), CREATE + timedelta(seconds=8)),
        ])
        self.assertEqual([c.kwargs["page_token"] for c in pb2.ListOptions.call_args_list], ["", "p2"])
        pb2.GetTagRequest.assert_called_once_with(tag="tag-b")


class Msg:
    """A stand-in for a generated proto message."""

    def __init__(self, **fields):
        self.__dict__.update(fields)

    def HasField(self, name):
        return getattr(self, name, None) is not None


def timestamp(t):
    return Msg(ToDatetime=lambda: t)


def template(name, deleting=False, tagged=True):
    return Msg(
        metadata=Msg(
            name=name,
            create_time=timestamp(CREATE),
            update_time=timestamp(CREATE + timedelta(seconds=9.25)),
            delete_time=timestamp(CREATE) if deleting else None,
        ),
        status=Msg(golden_snapshot_status=Msg(
            snapshot_time=timestamp(CREATE + timedelta(seconds=4.5)),
            golden_tag=f"tag-{name}" if tagged else None,
        )),
    )


if __name__ == "__main__":
    unittest.main()
