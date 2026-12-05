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

import json
import subprocess
import unittest
from unittest import mock

import actortemplates

MANIFEST_A = "metadata:\n  atespace: benchmark-workloads\n  name: a\n"
MANIFEST_B = "metadata:\n  atespace: benchmark-workloads\n  name: b\n"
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
        self.created = []
        polls = {name: iter(r) for name, r in (polls or {}).items()}
        listings = iter(listings)
        results = results or {}

        def fake(cmd, **kwargs):
            if cmd[0] == "go":
                self.cmds.append(cmd[:3])
                return completed()
            if cmd[0] in ("hack/run-tool.sh", "kubectl"):
                self.cmds.append(cmd)
                if cmd[0] == "kubectl":
                    return results.get(("kubectl",), completed(stdout="deployment.apps/ate-api-server"))
                return completed(stdout=kwargs["input"].replace("ko://example/img", "registry/img@sha256:1"))
            if cmd[1:4] == ["create", "actor-template", "-f"]:
                self.created.append(kwargs["input"])
            args = cmd[1:]
            self.cmds.append(args)
            if args[:2] == ["get", "actor-template"]:
                return next(polls[args[2]])
            if args[:2] == ["get", "actors"]:
                return next(listings, completed(stdout="{}"))
            for prefix, result in results.items():
                if tuple(args[: len(prefix)]) == prefix:
                    return result
            return completed()

        clock = iter(range(0, 10_000, actortemplates.POLL_INTERVAL_SECS))
        for target, kwargs in (
            ("actortemplates.run", {"side_effect": fake}),
            ("actortemplates.subprocess.run", {"side_effect": fake}),
            ("actortemplates.time.monotonic", {"side_effect": lambda: next(clock)}),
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
                ["get", "actors", "-a", "benchmark-workloads", "-o", "json"],
                ["delete", "actor-template", "a", "-a", "benchmark-workloads"],
                ["create", "actor-template", "-f", "-"],
                ["delete", "actor-template", "b", "-a", "benchmark-workloads"],
                ["create", "actor-template", "-f", "-"],
                *[["get", "actor-template", "a", "-a", "benchmark-workloads", "-o", "json"]] * 2,
                *[["get", "actor-template", "b", "-a", "benchmark-workloads", "-o", "json"]] * 2,
            ],
        )

    def test_apply_preview_only_on_create(self):
        self.fake(polls={"a": [missing(), snapshot("t1")]})
        actortemplates.apply([MANIFEST_A], preview=True)
        self.assertEqual(
            [c for c in self.cmds if "--preview" in c], [["create", "actor-template", "-f", "-", "--preview"]]
        )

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
                ["delete", "actor", "lat-0", "-a", "benchmark-workloads"],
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
        """A `get actors -o json` result listing (name, template) pairs, or
        (name, template, uid, template atespace) tuples. The uid defaults to
        the name, and the template atespace to benchmark-workloads."""
        actors = []
        for a in listed:
            name, template, uid, atespace = (*a, a[0], "benchmark-workloads") if len(a) == 2 else a
            actors.append({"metadata": {"name": name, "uid": uid},
                           "actorTemplate": {"atespace": atespace, "name": template}})
        return completed(stdout=json.dumps({"actors": actors} if actors else {}))

    def test_delete_actors_then_templates(self):
        # uid-a is a's golden actor, which deleting a removes. lat-1 shows up
        # after the first listing.
        self.fake(
            polls={"a": [completed(stdout=json.dumps({"metadata": {"uid": "uid-a"}}))],
                   "b": [completed(1, stderr=NOT_FOUND)]},
            listings=[
                self.actors(("uid-a", "a"), ("lat-0", "a"), ("other-0", "other")),
                self.actors(("uid-a", "a"), ("lat-0", "a"), ("lat-1", "a")),
                self.actors(("uid-a", "a")),
            ],
            results={("delete", "actor-template", "b"): completed(1, stderr=NOT_FOUND)},
        )
        actortemplates.delete(["a", "b"])
        self.assertEqual(
            [c for c in self.cmds if c[0] == "delete"],
            [
                ["delete", "actor", "lat-0", "-a", "benchmark-workloads"],
                ["delete", "actor", "lat-1", "-a", "benchmark-workloads"],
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
                ["delete", "actor", "lat-0", "-a", "benchmark-workloads"],
                ["delete", "actor", "lat-0", "-a", "benchmark-workloads"],
                ["delete", "actor-template", "a", "-a", "benchmark-workloads"],
            ],
        )

    def test_delete_actors_timeout_keeps_template(self):
        self.fake(polls={"a": [completed(1, stderr=NOT_FOUND)]}, listings=[self.actors(("lat-0", "a"))] * 3)
        with (
            mock.patch("actortemplates.DELETE_TIMEOUT_SECS", actortemplates.POLL_INTERVAL_SECS),
            self.assertRaisesRegex(RuntimeError, "1 actors in benchmark-workloads still listed"),
        ):
            actortemplates.delete(["a"])
        self.assertEqual(
            [c for c in self.cmds if c[0] == "delete"], [["delete", "actor", "lat-0", "-a", "benchmark-workloads"]]
        )

    def test_delete_list_error(self):
        self.fake(polls={"a": [completed(1, stderr=NOT_FOUND)]}, listings=[completed(1, stderr="code = Unavailable")])
        with self.assertRaisesRegex(RuntimeError, "get actors failed: code = Unavailable"):
            actortemplates.delete(["a"])
        self.assertFalse([c for c in self.cmds if c[0] == "delete"])

    def test_delete_actor_error_keeps_template(self):
        self.fake(
            polls={"a": [missing()]},
            listings=[self.actors(("lat-0", "a"))],
            results={("delete", "actor", "lat-0"): completed(1, stderr="code = Unavailable")},
        )
        with self.assertRaisesRegex(RuntimeError, "delete actor lat-0 .*code = Unavailable"):
            actortemplates.delete(["a"])
        self.assertEqual(
            [c for c in self.cmds if c[0] == "delete"], [["delete", "actor", "lat-0", "-a", "benchmark-workloads"]]
        )

    def test_delete_nothing(self):
        self.fake()
        actortemplates.delete([])
        self.assertEqual(self.cmds, [])

    def test_ko_images_are_resolved(self):
        manifest = MANIFEST_A + "containers:\n- image: ko://example/img\n"
        self.fake(polls={"a": [missing(), snapshot("t1")], "b": [missing(), snapshot("t2")]})
        actortemplates.apply([manifest, MANIFEST_B])
        self.assertEqual(self.cmds.count(["hack/run-tool.sh", "ko", "resolve", "-f", "-"]), 1)
        self.assertIn("registry/img@sha256:1", self.created[0])
        self.assertEqual(self.created[1], MANIFEST_B)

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


if __name__ == "__main__":
    unittest.main()
