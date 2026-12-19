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

"""Unit tests for actortemplates.py: python3 benchmarking/automation/test_actortemplates.py"""

import io
import json
import subprocess
import threading
import unittest
from contextlib import redirect_stdout
from unittest import mock

import actortemplates

MANIFEST_A = "metadata:\n  atespace: benchmark-workloads\n  name: a\n"
MANIFEST_B = "metadata:\n  atespace: benchmark-workloads\n  name: b\n"
MANIFEST_KO = (
    "metadata:\n  atespace: benchmark-workloads\n  name: g\n"
    "containers:\n- name: g\n  image: ko://go.ate.dev/substrate/cmd/benchmarking/glutton\n"
)
MANIFEST_RESOLVED = (
    "metadata:\n  atespace: benchmark-workloads\n  name: g\n"
    "containers:\n- name: g\n  image: gcr.io/p/glutton@sha256:deadbeef\n"
)
NOT_FOUND = "failed to delete actor template: rpc error: code = NotFound desc = not found"
EXISTS = "failed to create atespace: rpc error: code = AlreadyExists desc = exists"


def completed(returncode=0, stdout="", stderr=""):
    return subprocess.CompletedProcess([], returncode, stdout=stdout, stderr=stderr)


def missing():
    return completed(1, stderr=NOT_FOUND)


def snapshot(tag="", error=""):
    status = {"goldenSnapshotStatus": {"goldenTag": {"name": tag}, "errorMessage": error}}
    return completed(stdout=json.dumps({"status": status}))


class KubectlAteTest(unittest.TestCase):
    def fake(self, polls=None, results=None, timeout_secs=300, listings=()):
        """Fake every command. polls maps a template name to the `get
        actor-template` results it returns in turn, and listings are the `get
        actors` results in turn, then an empty list; results maps a command
        prefix (after the binary) to its result. Records the commands, minus
        the kubectl-ate path, in self.cmds."""
        self.cmds = []
        self.inputs = []
        actortemplates._kubectl_ate.cache_clear()
        self.addCleanup(actortemplates._kubectl_ate.cache_clear)
        polls = {name: iter(r) for name, r in (polls or {}).items()}
        listings = iter(listings)
        results = results or {}

        def fake(cmd, **kwargs):
            if cmd[0] == "go":
                self.cmds.append(cmd[:3])
                return completed()
            if cmd[0] == "hack/run-tool.sh":
                self.cmds.append(cmd)
                self.inputs.append(kwargs.get("input"))
                res = results.get(("ko",), completed(stdout=MANIFEST_RESOLVED))
                if isinstance(res, Exception):
                    raise res
                return res
            if cmd[0] == "kubectl":
                self.cmds.append(cmd)
                return results.get(("kubectl",), completed(stdout="deployment.apps/ate-api-server"))
            args = cmd[1:]
            self.cmds.append(args)
            if "input" in kwargs:
                self.inputs.append(kwargs["input"])
            if args[:2] == ["get", "actor-template"]:
                return next(polls[args[2]])
            if args[:2] == ["get", "actors"]:
                return next(listings, completed(stdout="{}"))
            for prefix, result in results.items():
                if tuple(args[: len(prefix)]) == prefix:
                    return result
            return completed()

        clock = iter(range(0, 10_000, actortemplates.POLL_INTERVAL_SECS))
        clock_lock = threading.Lock()
        cmds_lock = threading.Lock()

        def next_tick():
            with clock_lock:
                return next(clock)

        def locked_fake(cmd, **kwargs):
            with cmds_lock:
                return fake(cmd, **kwargs)

        class FakePopen:
            def __init__(self, cmd, **kwargs):
                self._cmd = cmd
                self._kwargs = kwargs
                self.returncode = 0
                self.terminated = False
                self.killed = False

            def communicate(self, timeout=None):
                res = locked_fake(self._cmd, timeout=timeout, **self._kwargs)
                self.returncode = res.returncode
                return res.stdout, res.stderr

            def terminate(self):
                self.terminated = True

            def kill(self):
                self.killed = True

            def wait(self):
                return self.returncode

        for target, kwargs in (
            ("actortemplates.run", {"side_effect": locked_fake}),
            ("actortemplates.subprocess.run", {"side_effect": locked_fake}),
            ("actortemplates.subprocess.Popen", {"side_effect": FakePopen}),
            ("actortemplates.time.monotonic", {"side_effect": next_tick}),
            ("actortemplates.time.sleep", {}),
        ):
            patcher = mock.patch(target, **kwargs)
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_apply_deletes_then_creates_each_template_then_waits(self):
        self.fake(
            polls={"a": [missing(), snapshot(), snapshot("t1")], "b": [missing(), completed(1), snapshot("t2")]},
            results={("create", "atespace"): completed(1, stderr=EXISTS), ("delete",): completed(1, stderr=NOT_FOUND)},
        )
        actortemplates.apply([MANIFEST_A, MANIFEST_B])
        self.assertEqual(
            self.cmds,
            [
                ["go", "build", "-o"],
                ["create", "atespace", "benchmark-workloads"],
                ["get", "actor-template", "a", "-a", "benchmark-workloads", "-o", "json"],
                ["get", "actor-template", "b", "-a", "benchmark-workloads", "-o", "json"],
                ["get", "actors", "-A", "-o", "json"],
                ["delete", "actor-template", "a", "-a", "benchmark-workloads"],
                ["create", "actor-template", "-f", "-"],
                ["delete", "actor-template", "b", "-a", "benchmark-workloads"],
                ["create", "actor-template", "-f", "-"],
                *[["get", "actor-template", "a", "-a", "benchmark-workloads", "-o", "json"]] * 2,
                *[["get", "actor-template", "b", "-a", "benchmark-workloads", "-o", "json"]] * 2,
            ],
        )

    def test_apply_resolves_ko_images_only_when_present(self):
        self.fake(polls={"a": [missing(), snapshot("t1")], "g": [missing(), snapshot("t2")]})
        actortemplates.apply([MANIFEST_A, MANIFEST_KO])
        ko_cmds = [c for c in self.cmds if c[0] == "hack/run-tool.sh"]
        self.assertEqual(ko_cmds, [["hack/run-tool.sh", "ko", "resolve", "-f", "-"]])
        # ko runs before cluster mutation; create receives the resolved manifest.
        self.assertLess(
            self.cmds.index(["hack/run-tool.sh", "ko", "resolve", "-f", "-"]),
            self.cmds.index(["create", "atespace", "benchmark-workloads"]),
        )
        self.assertEqual(self.inputs, [MANIFEST_KO, MANIFEST_A, MANIFEST_RESOLVED])

    def test_apply_ko_resolve_failure_stops_before_cluster_changes(self):
        err = subprocess.CalledProcessError(1, ["hack/run-tool.sh", "ko", "resolve", "-f", "-"])
        self.fake(results={("ko",): err})
        with self.assertRaises(subprocess.CalledProcessError):
            actortemplates.apply([MANIFEST_KO])
        self.assertEqual(self.cmds, [["hack/run-tool.sh", "ko", "resolve", "-f", "-"]])

    def test_apply_preview_flag(self):
        self.fake(polls={"a": [missing(), snapshot("t1")]})
        actortemplates.apply([MANIFEST_A], preview=True)
        self.assertIn(["--preview", "create", "actor-template", "-f", "-"], self.cmds)

    def test_otlp_endpoint(self):
        self.fake(results={("kubectl",): completed(stdout="otel-collector.otel-system:4317\n")})
        self.assertEqual(actortemplates.otlp_endpoint(), "otel-collector.otel-system:4317")
        self.assertEqual(
            self.cmds,
            [[
                "kubectl", "get", "configmap", "ate-otel-config",
                "--namespace=ate-system", "-o", "jsonpath={.data.OTEL_EXPORTER_OTLP_ENDPOINT}",
            ]],
        )

    def test_otlp_endpoint_errors(self):
        for res in (completed(stdout=""), completed(1, stderr="not found")):
            with self.subTest(res=res):
                self.fake(results={("kubectl",): res})
                with self.assertRaisesRegex(RuntimeError, "ate-otel-config"):
                    actortemplates.otlp_endpoint()

    def test_reapply_deletes_actors_then_template_then_creates(self):
        uid = completed(stdout=json.dumps({"metadata": {"uid": "uid-a"}}))
        self.fake(
            polls={"a": [uid, snapshot("t1")]},
            listings=[self.actors(("uid-a", "a"), ("lat-0", "a")), self.actors(("uid-a", "a"))],
        )
        actortemplates.apply([MANIFEST_A])
        self.assertEqual(
            [c for c in self.cmds if c[0] in ("delete", "create") and c[1] != "atespace"],
            [
                ["delete", "actor", "lat-0", "-a", "benchmark-workloads", "--ignore-not-found"],
                ["delete", "actor-template", "a", "-a", "benchmark-workloads"],
                ["create", "actor-template", "-f", "-"],
            ],
        )

    def test_unexpected_kubectl_ate_error(self):
        for prefix in (("create", "atespace"), ("delete",)):
            with self.subTest(prefix=prefix):
                self.fake(polls={"a": [missing()]}, results={prefix: completed(1, stderr="code = Unavailable")})
                with self.assertRaisesRegex(RuntimeError, "code = Unavailable"):
                    actortemplates.apply([MANIFEST_A])

    def test_other_atespace(self):
        self.fake()
        with self.assertRaisesRegex(ValueError, "must be in atespace 'benchmark-workloads'"):
            actortemplates.apply([MANIFEST_A.replace("benchmark-workloads", "other")])

    def test_snapshot_error(self):
        self.fake(polls={"a": [missing(), snapshot(error="image pull")]})
        with self.assertRaisesRegex(RuntimeError, "benchmark-workloads/a failed: image pull"):
            actortemplates.apply([MANIFEST_A])

    def test_timeout(self):
        self.fake(polls={"a": [missing(), *[snapshot()] * 3]})
        with self.assertRaisesRegex(RuntimeError, "timed out waiting for actor template benchmark-workloads/a golden snapshot$"):
            actortemplates.apply([MANIFEST_A], timeout_secs=2 * actortemplates.POLL_INTERVAL_SECS)

    def test_timeout_shows_the_last_error(self):
        self.fake(polls={"a": [missing(), *[completed(1, stderr="code = PermissionDenied")] * 3]})
        with self.assertRaisesRegex(RuntimeError, "golden snapshot; last kubectl-ate error: code = PermissionDenied"):
            actortemplates.apply([MANIFEST_A], timeout_secs=2 * actortemplates.POLL_INTERVAL_SECS)

    def actors(self, *listed):
        """A `get actors -o json` result listing (name, template) pairs,
        (name, template, uid, template atespace) tuples, or
        (name, template, uid, template atespace, actor atespace) tuples."""
        actors = []
        for a in listed:
            if len(a) == 2:
                name, template, uid, tmpl_atespace, actor_atespace = (*a, a[0], "benchmark-workloads", "benchmark-workloads")
            elif len(a) == 4:
                name, template, uid, tmpl_atespace, actor_atespace = (*a, "benchmark-workloads")
            else:
                name, template, uid, tmpl_atespace, actor_atespace = a
            actors.append({"metadata": {"name": name, "uid": uid, "atespace": actor_atespace},
                           "actorTemplate": {"atespace": tmpl_atespace, "name": template}})
        return completed(stdout=json.dumps({"actors": actors} if actors else {}))

    def test_delete_actors_then_templates(self):
        # uid-a is a's golden actor, which deleting a removes. lat-1 lives in
        # another atespace (benchmark) and shows up after the first listing.
        self.fake(
            polls={"a": [completed(stdout=json.dumps({"metadata": {"uid": "uid-a"}}))],
                   "b": [completed(1, stderr=NOT_FOUND)]},
            listings=[
                self.actors(("uid-a", "a"), ("lat-0", "a"), ("other-0", "other")),
                self.actors(("uid-a", "a"), ("lat-0", "a"), ("lat-1", "a", "lat-1", "benchmark-workloads", "benchmark")),
                self.actors(("uid-a", "a")),
            ],
            results={("delete", "actor-template", "b"): completed(1, stderr=NOT_FOUND)},
        )
        actortemplates.delete(["a", "b"])
        self.assertEqual(
            [c for c in self.cmds if c[0] == "delete"],
            [
                ["delete", "actor", "lat-0", "-a", "benchmark-workloads", "--ignore-not-found"],
                ["delete", "actor", "lat-1", "-a", "benchmark", "--ignore-not-found"],
                ["delete", "actor-template", "a", "-a", "benchmark-workloads"],
                ["delete", "actor-template", "b", "-a", "benchmark-workloads"],
            ],
        )

    def test_delete_without_ate_api_server(self):
        self.fake(results={("kubectl",): completed(stdout="")})
        actortemplates.delete(["a"])
        self.assertFalse(any(c[0] in ("go", "delete") for c in self.cmds))

    def test_delete_redeletes_recreated_actor(self):
        # lat-0 is recreated with a new UID after the first delete, and other-a
        # uses a template named a in another atespace.
        self.fake(
            polls={"a": [missing()]},
            listings=[
                self.actors(("lat-0", "a", "u1", "benchmark-workloads"), ("other-a", "a", "u9", "other")),
                self.actors(("lat-0", "a", "u1", "benchmark-workloads")),
                self.actors(("lat-0", "a", "u2", "benchmark-workloads")),
            ],
        )
        actortemplates.delete(["a"])
        self.assertEqual(
            [c for c in self.cmds if c[0] == "delete"],
            [
                ["delete", "actor", "lat-0", "-a", "benchmark-workloads", "--ignore-not-found"],
                ["delete", "actor", "lat-0", "-a", "benchmark-workloads", "--ignore-not-found"],
                ["delete", "actor-template", "a", "-a", "benchmark-workloads"],
            ],
        )

    def test_delete_actors_timeout_keeps_template(self):
        self.fake(polls={"a": [completed(1, stderr=NOT_FOUND)]}, listings=[self.actors(("lat-0", "a"))] * 3)
        with (
            mock.patch("actortemplates.DELETE_TIMEOUT_SECS", 3 * actortemplates.POLL_INTERVAL_SECS),
            self.assertRaisesRegex(RuntimeError, "1 actors still listed after"),
        ):
            actortemplates.delete(["a"])
        self.assertEqual(
            [c for c in self.cmds if c[0] == "delete"], [["delete", "actor", "lat-0", "-a", "benchmark-workloads", "--ignore-not-found"]]
        )

    def test_delete_list_error(self):
        self.fake(polls={"a": [completed(1, stderr=NOT_FOUND)]}, listings=[completed(1, stderr="code = Unavailable")])
        with self.assertRaisesRegex(RuntimeError, "get actors failed: code = Unavailable"):
            actortemplates.delete(["a"])
        self.assertFalse([c for c in self.cmds if c[0] == "delete"])

    def test_delete_actor_error_keeps_template(self):
        self.fake(
            polls={"a": [missing()]},
            listings=[self.actors(("lat-0", "a"))] * actortemplates.MAX_CONSECUTIVE_DELETE_FAILURES,
            results={("delete", "actor", "lat-0"): completed(1, stderr="code = Unavailable")},
        )
        with self.assertRaisesRegex(RuntimeError, "delete actor lat-0 .*code = Unavailable"):
            actortemplates.delete(["a"])
        self.assertEqual(
            [c for c in self.cmds if c[0] == "delete"],
            [["delete", "actor", "lat-0", "-a", "benchmark-workloads", "--ignore-not-found"]]
            * actortemplates.MAX_CONSECUTIVE_DELETE_FAILURES,
        )

    def test_delete_actors_batches_by_atespace_and_chunk_size(self):
        # 5 actors in benchmark-workloads + 2 in benchmark with batch size 2 ->
        # 3 batches in benchmark-workloads (2, 2, 1) and 1 batch in benchmark (2).
        listed = [
            *(("bw-" + str(i), "a", f"u-bw-{i}", "benchmark-workloads", "benchmark-workloads") for i in range(5)),
            *(("bm-" + str(i), "a", f"u-bm-{i}", "benchmark-workloads", "benchmark") for i in range(2)),
            ("other-0", "other", "u-other", "benchmark-workloads", "benchmark-workloads"),
        ]
        self.fake(polls={"a": [missing()]}, listings=[self.actors(*listed)])
        with mock.patch("actortemplates.DELETE_BATCH_SIZE", 2):
            actortemplates.delete(["a"])

        actor_deletes = [c for c in self.cmds if c[:2] == ["delete", "actor"]]
        self.assertEqual(len(actor_deletes), 4)
        by_atespace: dict[str, list[str]] = {}
        for cmd in actor_deletes:
            self.assertEqual(cmd[-1], "--ignore-not-found")
            self.assertEqual(cmd[-3], "-a")
            atespace = cmd[-2]
            names = cmd[2:-3]
            self.assertLessEqual(len(names), 2)
            by_atespace.setdefault(atespace, []).extend(names)
        self.assertEqual(sorted(by_atespace["benchmark-workloads"]), [f"bw-{i}" for i in range(5)])
        self.assertEqual(sorted(by_atespace["benchmark"]), ["bm-0", "bm-1"])
        self.assertIn(["delete", "actor-template", "a", "-a", "benchmark-workloads"], self.cmds)

    def test_delete_actors_runs_batches_concurrently(self):
        listed = [(f"a-{i}", "a") for i in range(6)]
        self.fake(polls={"a": [missing()]}, listings=[self.actors(*listed)])

        barrier = threading.Barrier(2, timeout=5)
        orig_popen = actortemplates.subprocess.Popen

        class ConcurrentPopen:
            def __init__(self, cmd, **kwargs):
                self._inner = orig_popen(cmd, **kwargs)
                self._cmd = cmd
                self.returncode = 0

            def communicate(self, timeout=None):
                if len(self._cmd) > 2 and self._cmd[1:3] == ["delete", "actor"]:
                    barrier.wait()
                out, err = self._inner.communicate(timeout=timeout)
                self.returncode = self._inner.returncode
                return out, err

            def terminate(self):
                self._inner.terminate()

            def kill(self):
                self._inner.kill()

        concurrent_popen = ConcurrentPopen

        with (
            mock.patch("actortemplates.DELETE_BATCH_SIZE", 3),
            mock.patch("actortemplates.DELETE_CONCURRENCY", 2),
            mock.patch("actortemplates.subprocess.Popen", side_effect=concurrent_popen),
        ):
            actortemplates.delete(["a"])

        actor_deletes = [c for c in self.cmds if c[:2] == ["delete", "actor"]]
        self.assertEqual(len(actor_deletes), 2)

    def test_delete_actors_retries_transient_batch_failure(self):
        # Round 1: batch 0 (a-0, a-1) fails transiently while batch 1 (a-2, a-3)
        # succeeds. Round 2 lists only a-1 (progress resets failure count) and succeeds.
        round1 = [(f"a-{i}", "a") for i in range(4)]
        round2 = [("a-1", "a")]
        self.fake(polls={"a": [missing()]}, listings=[self.actors(*round1), self.actors(*round2)])

        orig_popen = actortemplates.subprocess.Popen
        failed_once = False

        class TransientPopen:
            def __init__(self, cmd, **kwargs):
                self._inner = orig_popen(cmd, **kwargs)
                self._cmd = cmd
                self.returncode = 0

            def communicate(self, timeout=None):
                nonlocal failed_once
                if len(self._cmd) > 2 and self._cmd[1:3] == ["delete", "actor"] and "a-0" in self._cmd and not failed_once:
                    failed_once = True
                    self.returncode = 1
                    return 'actor "a-0" deleted\n', "code = Unavailable"
                out, err = self._inner.communicate(timeout=timeout)
                self.returncode = self._inner.returncode
                return out, err

            def terminate(self):
                self._inner.terminate()

            def kill(self):
                self._inner.kill()

        stdout = io.StringIO()
        with (
            mock.patch("actortemplates.DELETE_BATCH_SIZE", 2),
            mock.patch("actortemplates.DELETE_CONCURRENCY", 1),
            mock.patch("actortemplates.subprocess.Popen", side_effect=TransientPopen),
            redirect_stdout(stdout),
        ):
            actortemplates.delete(["a"])

        self.assertIn("actor delete batch(es) failed", stdout.getvalue())
        self.assertIn("consecutive passes with delete errors", stdout.getvalue())
        self.assertNotIn("zero-progress rounds", stdout.getvalue())
        self.assertIn(["delete", "actor", "a-1", "-a", "benchmark-workloads", "--ignore-not-found"], self.cmds)
        self.assertIn(["delete", "actor-template", "a", "-a", "benchmark-workloads"], self.cmds)

    def test_delete_actors_fails_fast_after_consecutive_zero_progress_failures(self):
        listed = [(f"a-{i}", "a") for i in range(4)]
        # Provide more listings than MAX_CONSECUTIVE_DELETE_FAILURES to prove it fails
        # fast after 3 zero-progress rounds instead of spinning until DELETE_TIMEOUT_SECS.
        self.fake(
            polls={"a": [missing()]},
            listings=[self.actors(*listed)] * 10,
            results={
                ("delete", "actor"): completed(
                    1,
                    stdout="",
                    stderr='Error: failed to delete 1 of 2 actors:\nactor "a-1": code = Unavailable',
                )
            },
        )
        with (
            mock.patch("actortemplates.DELETE_BATCH_SIZE", 2),
            self.assertRaisesRegex(
                RuntimeError,
                r"(?s)delete actor \(2 actors in benchmark-workloads, 0 confirmed deleted, "
                r"excluding already-gone actors\) failed: .*failed to delete 1 of 2 actors.*code = Unavailable",
            ),
        ):
            actortemplates.delete(["a"])
        # Stopped after exactly MAX_CONSECUTIVE_DELETE_FAILURES rounds (2 batches/round = 6 calls).
        actor_deletes = [c for c in self.cmds if c[:2] == ["delete", "actor"]]
        self.assertEqual(len(actor_deletes), 2 * actortemplates.MAX_CONSECUTIVE_DELETE_FAILURES)
        self.assertFalse(any(c[:2] == ["delete", "actor-template"] for c in self.cmds))

    def test_delete_actors_batch_mixed_failure_with_not_found_does_not_swallow_error(self):
        # Batch fails with stderr mentioning both NotFound and Unavailable while
        # --ignore-not-found skipped already-gone actors (0 confirmed deleted).
        listed = [(f"a-{i}", "a") for i in range(4)]
        self.fake(
            polls={"a": [missing()]},
            listings=[self.actors(*listed)] * actortemplates.MAX_CONSECUTIVE_DELETE_FAILURES,
            results={
                ("delete", "actor"): completed(
                    1,
                    stdout="",
                    stderr='Error: actor "a-1": rpc error: code = NotFound\nactor "a-2": code = Unavailable',
                )
            },
        )
        with (
            mock.patch("actortemplates.DELETE_BATCH_SIZE", 2),
            mock.patch("actortemplates.DELETE_CONCURRENCY", 2),
            self.assertRaisesRegex(
                RuntimeError,
                r"(?s)delete actor \(2 actors in benchmark-workloads, 0 confirmed deleted, "
                r"excluding already-gone actors\) failed: .*code = Unavailable",
            ),
        ):
            actortemplates.delete(["a"])
        self.assertFalse(any(c[:2] == ["delete", "actor-template"] for c in self.cmds))

    def test_delete_actors_falls_back_to_serial_for_older_kubectl_ate(self):
        for err_msg in (
            'Error: unknown flag "--ignore-not-found"',
            'Error: expected 1 <actor-name> argument, received 2 ("a-0", "a-1")',
            "Error: accepts 1 arg(s), received 2",
        ):
            with self.subTest(err_msg=err_msg):
                self.fake(
                    polls={"a": [missing()]},
                    listings=[
                        self.actors(("a-0", "a"), ("a-1", "a")),
                        self.actors(("a-2", "a")),
                    ],
                )
                orig_run = actortemplates.subprocess.run
                orig_popen = actortemplates.subprocess.Popen

                class OlderPopen:
                    def __init__(self, cmd, **kwargs):
                        self._cmd = cmd
                        self._kwargs = kwargs
                        self.returncode = 0

                    def communicate(self, timeout=None):
                        if len(self._cmd) > 2 and self._cmd[1:3] == ["delete", "actor"] and "--ignore-not-found" in self._cmd:
                            self.returncode = 1
                            return "", err_msg
                        inner = orig_popen(self._cmd, **self._kwargs)
                        out, err = inner.communicate(timeout=timeout)
                        self.returncode = inner.returncode
                        return out, err

                    def terminate(self):
                        pass

                    def kill(self):
                        pass

                def older_serial(cmd, **kwargs):
                    if len(cmd) > 2 and cmd[1:3] == ["delete", "actor"] and "a-1" in cmd:
                        orig_run(cmd, **kwargs)
                        return completed(1, stderr=NOT_FOUND)
                    return orig_run(cmd, **kwargs)

                stdout = io.StringIO()
                with (
                    mock.patch("actortemplates.subprocess.Popen", side_effect=OlderPopen),
                    mock.patch("actortemplates.subprocess.run", side_effect=older_serial),
                    redirect_stdout(stdout),
                ):
                    actortemplates.delete(["a"])

                # Warned once and stayed in serial mode for the second listing (a-2).
                self.assertEqual(stdout.getvalue().count("falling back to serial actor deletion"), 1)
                serial_deletes = [
                    c for c in self.cmds if c[:2] == ["delete", "actor"] and "--ignore-not-found" not in c
                ]
                self.assertEqual(
                    serial_deletes,
                    [
                        ["delete", "actor", "a-0", "-a", "benchmark-workloads"],
                        ["delete", "actor", "a-1", "-a", "benchmark-workloads"],
                        ["delete", "actor", "a-2", "-a", "benchmark-workloads"],
                    ],
                )
                self.assertIn(["delete", "actor-template", "a", "-a", "benchmark-workloads"], self.cmds)

    def test_delete_actors_terminates_active_subprocesses_on_abort(self):
        listed = [(f"a-{i}", "a") for i in range(4)]
        self.fake(polls={"a": [missing()]}, listings=[self.actors(*listed)])

        both_started = threading.Barrier(2, timeout=5)
        peer_terminated = threading.Event()

        class AbortTestPopen:
            def __init__(self, cmd, **kwargs):
                self._cmd = cmd
                self.returncode = 0
                self._called = False

            def communicate(self, timeout=None):
                if self._called:
                    # Drain call after terminate() on the timed-out subprocess.
                    self.returncode = -15
                    return "", ""
                self._called = True
                both_started.wait()
                if "a-0" in self._cmd:
                    raise subprocess.TimeoutExpired(self._cmd, timeout or 1)
                # Second batch blocks until terminated by abort cleanup.
                if not peer_terminated.wait(timeout=5):
                    raise AssertionError("active peer subprocess was not terminated on abort")
                self.returncode = -15
                return "", ""

            def terminate(self):
                if "a-2" in self._cmd:
                    peer_terminated.set()

            def kill(self):
                pass

        with (
            mock.patch("actortemplates.DELETE_BATCH_SIZE", 2),
            mock.patch("actortemplates.DELETE_CONCURRENCY", 2),
            mock.patch("actortemplates.subprocess.Popen", side_effect=AbortTestPopen),
            self.assertRaisesRegex(RuntimeError, "4 actors still listed after"),
        ):
            actortemplates.delete(["a"])
        self.assertTrue(peer_terminated.is_set())
        self.assertFalse(any(c[:2] == ["delete", "actor-template"] for c in self.cmds))

    def test_delete_actors_timeout_reports_progress_made_in_pass(self):
        # 6 actors split into 3 batches of 2 with concurrency 1: first 2 batches
        # succeed (4 confirmed deleted) and the 3rd times out.
        listed = [(f"a-{i}", "a") for i in range(6)]
        self.fake(polls={"a": [missing()]}, listings=[self.actors(*listed)])
        orig_popen = actortemplates.subprocess.Popen

        class PartialTimeoutPopen:
            def __init__(self, cmd, **kwargs):
                self._inner = orig_popen(cmd, **kwargs)
                self._cmd = cmd
                self.returncode = 0
                self._called = False

            def communicate(self, timeout=None):
                if self._called:
                    self.returncode = -15
                    return "", ""
                self._called = True
                if "a-4" in self._cmd:
                    raise subprocess.TimeoutExpired(self._cmd, timeout or 1)
                out, err = self._inner.communicate(timeout=timeout)
                self.returncode = self._inner.returncode
                return out, err

            def terminate(self):
                self._inner.terminate()

            def kill(self):
                self._inner.kill()

            def wait(self):
                return self.returncode

        with (
            mock.patch("actortemplates.DELETE_BATCH_SIZE", 2),
            mock.patch("actortemplates.DELETE_CONCURRENCY", 1),
            mock.patch("actortemplates.subprocess.Popen", side_effect=PartialTimeoutPopen),
            self.assertRaisesRegex(
                RuntimeError,
                r"2 actors still pending after 600s \(started pass with 6, 4 confirmed deleted\)",
            ),
        ):
            actortemplates.delete(["a"])
        self.assertFalse(any(c[:2] == ["delete", "actor-template"] for c in self.cmds))

    def test_run_interruptible_kills_and_waits_child_on_keyboard_interrupt(self):
        killed = False
        waited = False

        class InterruptPopen:
            def __init__(self, cmd, **kwargs):
                self.returncode = None

            def communicate(self, timeout=None):
                raise KeyboardInterrupt()

            def kill(self):
                nonlocal killed
                killed = True

            def wait(self):
                nonlocal waited
                waited = True
                self.returncode = -9
                return -9

        active_procs: set = set()
        procs_lock = threading.Lock()
        stop = threading.Event()
        with (
            mock.patch("actortemplates.subprocess.Popen", side_effect=InterruptPopen),
            self.assertRaises(KeyboardInterrupt),
        ):
            actortemplates._run_interruptible(
                ["kubectl-ate", "delete", "actor", "a-0"],
                timeout=10,
                active_procs=active_procs,
                procs_lock=procs_lock,
                stop=stop,
            )
        self.assertTrue(killed)
        self.assertTrue(waited)
        self.assertEqual(active_procs, set())

    def test_builds_kubectl_ate_once(self):
        self.fake(
            polls={"a": [missing()]},
            results={("get", "actor-templates"): completed(stdout=json.dumps({"actorTemplates": []}))},
        )
        actortemplates.names()
        actortemplates.delete(["a"])
        self.assertEqual(self.cmds.count(["go", "build", "-o"]), 1)

    def test_names(self):
        listing = json.dumps({"actorTemplates": [{"metadata": {"name": "a"}}, {"metadata": {"name": "b"}}]})
        for results, want in (
            ({("get", "actor-templates"): completed(stdout=listing)}, ["a", "b"]),
            ({("get", "actor-templates"): completed(1, stderr="code = NotFound desc = no atespace")}, []),
            ({("kubectl",): completed(stdout="")}, []),
        ):
            with self.subTest(want=want, results=list(results)):
                self.fake(results=results)
                self.assertEqual(actortemplates.names(), want)

    def test_names_error(self):
        self.fake(results={("get", "actor-templates"): completed(1, stderr="code = Unavailable")})
        with self.assertRaisesRegex(RuntimeError, "code = Unavailable"):
            actortemplates.names()

    def test_delete_atespace(self):
        stdout = io.StringIO()
        self.fake(results={("delete", "atespace"): completed(1, stderr=NOT_FOUND)})
        with redirect_stdout(stdout):
            actortemplates.delete_atespace()
        self.assertEqual(stdout.getvalue(), "")

        stdout = io.StringIO()
        self.fake(results={("delete", "atespace"): completed(1, stderr="code = FailedPrecondition desc = not empty")})
        with redirect_stdout(stdout):
            actortemplates.delete_atespace()
        self.assertEqual(
            stdout.getvalue(),
            "atespace benchmark-workloads not deleted: code = FailedPrecondition desc = not empty\n",
        )


if __name__ == "__main__":
    unittest.main()
