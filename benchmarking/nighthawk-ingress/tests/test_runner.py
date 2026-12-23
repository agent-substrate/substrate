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

"""Unit tests for benchmarking/nighthawk-ingress/runner.py."""

import importlib.util
import json
import sys
from pathlib import Path
from unittest import mock

import pytest

_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_ROOT))
sys.path.insert(0, str(_ROOT.parent))


def _load_runner():
    fake_actors = mock.MagicMock()
    fake_actors.ATESPACE = "ingress-benchmark"
    spec = importlib.util.spec_from_file_location("nighthawk_ingress_runner", _ROOT / "runner.py")
    mod = importlib.util.module_from_spec(spec)
    with mock.patch.dict(sys.modules, {"actors": fake_actors}):
        spec.loader.exec_module(mod)
    return mod


runner = _load_runner()


@pytest.mark.parametrize(
    ("dest", "adaptive_exit", "has_output", "want_exit", "want_upload", "want_stats"),
    [
        pytest.param("gs://b/p", 0, True, 0, True, True, id="with-dest"),
        pytest.param(None, 0, True, 0, False, True, id="no-dest"),
        pytest.param("", 0, True, 0, False, True, id="empty-dest"),
        pytest.param(None, 1, False, 1, False, False, id="failed-without-stats"),
    ],
)
def test_main_dest_and_configmap(capsys, tmp_path, dest, adaptive_exit, has_output, want_exit, want_upload, want_stats):
    argv = [
        "runner.py", "--name", "nh-test", "--tag", "abc", "--envoy-cpu", "2",
        "--run-ts", "1791701190", "--status-configmap", "job-1",
    ]
    if dest is not None:
        argv += ["--dest", dest]

    if has_output:
        (tmp_path / "output.textproto").write_text("fake")

    def fake_write_artifacts(*_args, **_kwargs):
        (tmp_path / "stats.jsonl").write_text('{"metric": "nighthawk_testing"}\n')
        (tmp_path / "results.json").write_text("{}\n")
        (tmp_path / "capacity.json").write_text("{}\n")
        return {"slo_max_rps": 100.0}, True

    with (
        mock.patch.object(runner, "Path", return_value=tmp_path),
        mock.patch.object(runner.actors, "ateapi_stub"),
        mock.patch.object(runner.actors, "create_and_warm"),
        mock.patch.object(runner.actors, "cleanup"),
        mock.patch.object(runner.common_spec, "spec_dict_to_textproto", return_value="spec"),
        mock.patch.object(runner, "start_service"),
        mock.patch.object(runner, "run_adaptive_client", return_value=adaptive_exit),
        mock.patch.object(runner.output_mod, "write_artifacts", side_effect=fake_write_artifacts),
        mock.patch.object(runner.output_mod, "upload_files", return_value=[]) as upload_mock,
        mock.patch.object(runner, "write_status_configmap") as cm_mock,
        mock.patch.object(sys, "argv", argv),
        pytest.raises(SystemExit) as exit_info,
    ):
        runner.main()

    assert exit_info.value.code == want_exit
    if want_upload:
        upload_mock.assert_called_once()
        assert upload_mock.call_args.args[1] == (
            "gs://b/p/runs/nh-test/run_date=2026-10-11/run_ts=1791701190/run_tag=abc"
        )
    else:
        upload_mock.assert_not_called()
        out = capsys.readouterr().out
        assert "dest_prefix:            (none, uploads skipped)" in out
    cm_mock.assert_called_once()
    cm_name, status_json, stats_jsonl = cm_mock.call_args.args
    assert cm_name == "job-1"
    status = json.loads(status_json)
    assert set(status) == {"adaptive_client_exit_code", "converged", "actors_created"}
    if want_stats:
        assert stats_jsonl == '{"metric": "nighthawk_testing"}\n'
    else:
        assert stats_jsonl is None
