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

"""Unit tests for orchestrator.py: python3 benchmarking/automation/test_orchestrator.py"""

import argparse
import contextlib
import io
import json
import os
import subprocess
import tempfile
import unittest
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import yaml

import orchestrator
from test_summary import require_jq
from testtypes import locust


def _cm(status=None, stats_jsonl=None, raw_status=None):
    payload = {} if status is None else status
    raw = json.dumps(payload) if raw_status is None else raw_status
    return orchestrator.ConfigMapData(status=payload, raw_status=raw, stats_jsonl=stats_jsonl)


class ParseArgsTest(unittest.TestCase):
    # This checkout, relative to the test's cwd, which pytest and the
    # unittest invocation in the docstring both make this directory.
    CHECKOUT = os.path.relpath(os.path.join(os.path.dirname(__file__), "..", ".."))

    def parse(self, *argv):
        return orchestrator.parse_args(["--dest", "gs://b", *argv])

    def assertRejected(self, *argv):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            self.parse(*argv)

    def test_repo_defaults(self):
        args = self.parse("--repo", "r")
        self.assertEqual(args.branch, "main")
        self.assertEqual(args.target_cluster_dir, orchestrator.TARGET_CLUSTER_DIR)
        self.assertIsNone(args.substrate_dir)
        self.assertIsNone(args.env_file)

    def test_repo_or_substrate_dir_required(self):
        self.assertRejected()

    def test_substrate_dir_rejects_clone_flags(self):
        self.assertIsNone(self.parse("--substrate-dir", self.CHECKOUT).branch)
        self.assertRejected("--substrate-dir", self.CHECKOUT, "--repo", "r")
        self.assertRejected("--substrate-dir", self.CHECKOUT, "--branch", "b")

    def test_substrate_dir_must_be_a_checkout(self):
        with tempfile.TemporaryDirectory() as empty:
            self.assertRejected("--substrate-dir", empty)
        self.assertRejected("--substrate-dir", "/nonexistent")

    def test_env_file_rejects_target_cluster_dir(self):
        self.assertIsNone(self.parse("--repo", "r", "--env-file", "e").target_cluster_dir)
        self.assertRejected("--repo", "r", "--env-file", "e", "--target-cluster-dir", "d")

    def test_paths_are_made_absolute(self):
        # main chdirs into the checkout before reading most of them.
        args = self.parse(
            "--substrate-dir", self.CHECKOUT, "--env-file", "e", "--tests", "t.yaml",
            "--manifests-dir", "m", "--junit-output", "out/j.xml", "--out", "out/runs",
        )
        for name in ("substrate_dir", "env_file", "tests", "manifests_dir", "junit_output", "out"):
            self.assertTrue(os.path.isabs(getattr(args, name)), name)
        self.assertTrue(os.path.isabs(self.parse("--repo", "r").target_cluster_dir))

    def test_dest_is_optional_and_passes_through(self):
        cases = [
            ("omitted", [], None),
            ("empty", ["--dest", ""], ""),
            ("gcs", ["--dest", "gs://b/p"], "gs://b/p"),
            ("local", ["--dest", "/var/results"], "/var/results"),
            ("arbitrary", ["--dest", "s3://bucket/prefix"], "s3://bucket/prefix"),
        ]
        for label, extra, want in cases:
            with self.subTest(label=label):
                args = orchestrator.parse_args(["--repo", "r", *extra])
                self.assertEqual(args.dest, want)

    def test_context_and_alarm_bells_flags(self):
        args = self.parse(
            "--repo", "r",
            "--context", "BuildPrep",
            "--alarm-bells", "./my_bells.py",
            "--alarm-bells", "pkg.bells",
        )
        self.assertEqual(args.context, "BuildPrep")
        self.assertEqual(args.alarm_bells, [os.path.abspath("./my_bells.py"), "pkg.bells"])

    def test_stats_query_flag_passes_through_unchanged(self):
        self.assertIsNone(self.parse("--repo", "r").stats_query)
        cases = [
            ("query with slash", ["--stats-query", 'select(.metric == "a/b") | .measurements'], 'select(.metric == "a/b") | .measurements'),
            ("dash-leading query via =", ["--stats-query=-length"], "-length"),
        ]
        for label, extra, want in cases:
            with self.subTest(label=label):
                args = orchestrator.parse_args(["--repo", "r", *extra])
                self.assertEqual(args.stats_query, want)


ENV = (
    "export PROJECT_ID=p\n"
    "export CLUSTER_NAME=c\n"
    "export CLUSTER_LOCATION=l\n"
    "export KO_DOCKER_REPO=r/x\n"
)


class EnvFileTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.checkout = Path(tmp.name) / "substrate"
        self.checkout.mkdir()
        self.own = self.checkout / orchestrator.ENV_FILE_NAME
        self.clusters = Path(tmp.name) / "clusters"
        self.clusters.mkdir()
        self.dev = self.clusters / "dev.sh"
        self.dev.write_text(ENV)
        patch = mock.patch.dict(os.environ, {}, clear=True)
        patch.start()
        self.addCleanup(patch.stop)

    def args(self, **kw):
        a = {"env_file": None, "target_cluster_dir": str(self.clusters), **kw}
        return mock.Mock(**a)

    def test_env_file_for(self):
        test = {"targetCluster": "dev"}
        self.assertEqual(orchestrator.env_file_for(test, self.args()), self.dev)
        self.assertEqual(
            orchestrator.env_file_for(test, self.args(env_file="/e")), Path("/e")
        )

    def test_target_cluster_file_is_copied_then_removed(self):
        orchestrator.apply_env_file(self.dev, str(self.checkout))
        self.assertEqual(self.own.read_text(), ENV)
        self.assertEqual(os.environ["PROJECT_ID"], "p")
        orchestrator.clear_env_file(self.dev, str(self.checkout))
        self.assertFalse(self.own.exists())

    def test_own_env_file_is_sourced_in_place_and_kept(self):
        self.own.write_text(ENV)
        orchestrator.apply_env_file(self.own, str(self.checkout))
        self.assertEqual(os.environ["CLUSTER_NAME"], "c")
        orchestrator.clear_env_file(self.own, str(self.checkout))
        self.assertEqual(self.own.read_text(), ENV)

    def test_missing_var(self):
        self.dev.write_text("export PROJECT_ID=p\n")
        with self.assertRaisesRegex(RuntimeError, "KO_DOCKER_REPO"):
            orchestrator.apply_env_file(self.dev, str(self.checkout))

    def test_exported_bash_function_does_not_pollute_env(self):
        # env prints a two-statement function body over two lines, so a
        # newline parser would turn the second into the key " Y".
        self.dev.write_text(ENV + "f() {\n  X=1\n  Y=2\n}\nexport -f f\n")
        orchestrator.apply_env_file(self.dev, str(self.checkout))
        self.assertEqual(os.environ["KO_DOCKER_REPO"], "r/x")
        self.assertNotIn(" Y", os.environ)
        self.assertTrue(os.environ["BASH_FUNC_f%%"].endswith("}"))

    def test_selector_and_unset_values_come_from_env_file(self):
        startup = dict.fromkeys(orchestrator.CLUSTER_SELECTORS, "caller")
        startup["BENCHMARK_METADATA"] = '{"build": "caller"}'
        self.dev.write_text("echo sourcing\nKO_DOCKER_REPO=r/x\n"
                            "KUBECTL_CONTEXT=bench\nunset BENCHMARK_METADATA\n")
        with mock.patch.object(orchestrator, "_ORIG_ENV", startup):
            orchestrator.apply_env_file(self.dev, str(self.checkout))
        self.assertEqual(
            {k: os.environ[k] for k in startup if k in os.environ},
            {"KUBECTL_CONTEXT": "bench"},
        )
        self.assertEqual(os.environ["KO_DOCKER_REPO"], "r/x")

    def test_check_env_files(self):
        dev = {"targetCluster": "dev"}
        prod = {"targetCluster": "prod"}
        checkout = str(self.checkout)
        orchestrator.check_env_files([dev], self.args(), checkout)
        # A missing target cluster file fails its own tests, in main.
        orchestrator.check_env_files([dev, prod], self.args(), checkout)
        own = self.args(env_file=str(self.own))
        with self.assertRaisesRegex(ValueError, "not found"):
            orchestrator.check_env_files([dev], own, checkout)
        self.own.write_text(ENV)
        # --env-file overrides targetCluster, so prod.sh need not exist.
        orchestrator.check_env_files([dev, prod], own, checkout)
        # A copied file would overwrite the checkout's own.
        with self.assertRaisesRegex(ValueError, "overwrite"):
            orchestrator.check_env_files([dev], self.args(), checkout)


class BuildTagTest(unittest.TestCase):
    @mock.patch("orchestrator.subprocess.check_output")
    def test_clean_tree_is_the_commit(self, check_output):
        check_output.side_effect = ["abc123\n", ""]
        self.assertEqual(orchestrator.build_tag("/s"), "abc123")

    @mock.patch("orchestrator.subprocess.check_output")
    def test_dirty_tree_gets_a_unique_suffix(self, check_output):
        check_output.side_effect = ["abc123\n", " M x.py\n", "abc123\n", " M x.py\n"]
        a, b = orchestrator.build_tag("/s"), orchestrator.build_tag("/s")
        self.assertRegex(a, r"^abc123-dirty-[0-9a-f]{6}$")
        self.assertNotEqual(a, b)


class SelectTestsTest(unittest.TestCase):
    TESTS = [{"name": "a"}, {"name": "b"}, {"name": "c"}]

    def test_no_names_runs_all(self):
        self.assertEqual(orchestrator.select_tests(self.TESTS, []), self.TESTS)

    def test_keeps_file_order(self):
        got = orchestrator.select_tests(self.TESTS, ["c", "a"])
        self.assertEqual([t["name"] for t in got], ["a", "c"])

    def test_unknown_name(self):
        with self.assertRaisesRegex(ValueError, "x, y"):
            orchestrator.select_tests(self.TESTS, ["a", "y", "x"])


class SubstrateArgsTest(unittest.TestCase):
    def test_cluster_overrides_belong_in_the_env_file(self):
        for arg in ("--context=other", "--kubeconfig", "--kind", "--kind-cluster-name"):
            with self.subTest(arg=arg), self.assertRaisesRegex(ValueError, "target env file"):
                orchestrator.validate_and_normalize_tests([
                    {"name": "bench", "targetCluster": "dev", "ateArgs": [arg]},
                ])
        for arg in ("--config", "--config=install.yaml"):
            with self.subTest(arg=arg), self.assertRaisesRegex(ValueError, "not supported"):
                orchestrator.validate_and_normalize_tests([
                    {"name": "bench", "targetCluster": "dev", "ateArgs": [arg]},
                ])

    def test_ate_args_type_validation(self):
        self.assertEqual(
            orchestrator.substrate_args({"ateArgs": None}),
            ["--sandbox-classes=gvisor"],
        )
        orchestrator.validate_and_normalize_tests([
            {
                "name": "bench", "targetCluster": "dev", "type": "locust",
                "file": "/app/tests/f.py", "duration": "1m", "users": 1, "ateArgs": None,
            },
        ])
        for bad in ("--cluster-size=size10", [1], ["--cluster-size=size10", True]):
            with self.subTest(ateArgs=bad), self.assertRaisesRegex(ValueError, "list of strings"):
                orchestrator.validate_and_normalize_tests([
                    {"name": "bench", "targetCluster": "dev", "ateArgs": bad},
                ])

    def test_ate_args_only(self):
        self.assertEqual(
            orchestrator.substrate_args({"ateArgs": ["--cluster-size=size10"]}),
            ["--cluster-size=size10", "--sandbox-classes=gvisor"],
        )

    def test_isolate_installs_the_fake_data_plane(self):
        self.assertEqual(
            orchestrator.substrate_args({
                "ateArgs": ["--cluster-size=size10"],
                "isolate": {"delay": "500ms"},
            }),
            # The delay tunes fake-atelet through workers.py, not the install.
            ["--cluster-size=size10", "--fake-data-plane", "--sandbox-classes=gvisor"],
        )

    def test_neither(self):
        self.assertEqual(orchestrator.substrate_args({}), ["--sandbox-classes=gvisor"])

    def test_bare_isolate_key(self):
        self.assertEqual(
            orchestrator.substrate_args({"isolate": None}),
            ["--fake-data-plane", "--sandbox-classes=gvisor"],
        )

    def test_microvm_selects_microvm_sandbox_class(self):
        self.assertEqual(
            orchestrator.substrate_args({
                "sandboxClass": "microvm",
                "ateArgs": ["--cluster-size=size10"],
            }),
            ["--cluster-size=size10", "--sandbox-classes=microvm"],
        )


class DeploySubstrateTest(unittest.TestCase):
    # The runner Job authenticates with its pod certificate, so ate-api-server
    # denies it unless the install makes it an owner, and the Envoy ingress
    # router refuses to deploy without an allowed SPIFFE ID.
    @mock.patch("orchestrator.run")
    def test_runner_and_client_are_bootstrap_owners(self, run):
        orchestrator.deploy_substrate(["--credential-provider={}"])
        cmd = run.call_args.args[0]
        self.assertEqual(cmd, ["go", "run", "./cmd/ate-setup", "deploy", "ate-system", "--credential-provider={}"])
        env = run.call_args.kwargs["env"]
        owners = env["ATE_API_AUTHZ_BOOTSTRAP_OWNERS"].split(",")
        self.assertEqual(
            owners,
            [
                "system:serviceaccount:ate-system:ate-client",
                "spiffe://cluster.local/ns/benchmarking/sa/benchmark-runner",
            ],
        )
        self.assertEqual(
            env["ATE_INGRESS_ALLOWED_SPIFFE_IDS"],
            "spiffe://cluster.local/ns/benchmarking/sa/benchmark-runner",
        )

    @mock.patch("orchestrator.run")
    def test_keeps_the_rest_of_the_environment(self, run):
        with mock.patch.dict(os.environ, {"KO_DOCKER_REPO": "example"}):
            orchestrator.deploy_substrate()
        self.assertEqual(run.call_args.kwargs["env"]["KO_DOCKER_REPO"], "example")

    @mock.patch("orchestrator.run_no_check")
    def test_teardown_substrate(self, run_no_check):
        cluster_args = ["--kubeconfig", "/config", "--context", "bench"]
        orchestrator.teardown_substrate(cluster_args)
        run_no_check.assert_called_once_with(
            ["go", "run", "./cmd/ate-setup", "delete", "ate-system", *cluster_args]
        )


class RunnerSizingTest(unittest.TestCase):
    TMPL = os.path.join(os.path.dirname(__file__), "manifests", "runner-job.yaml.tmpl")

    def render(self, test):
        subs = {"JOB_NAME": "j", "IMAGE": "i", "TAG": "t", "NAME": "n", "RUN_TS": 1}
        subs.update(locust.job_subs(test))
        text = orchestrator.render_template(self.TMPL, subs)
        job = next(d for d in yaml.safe_load_all(text) if d and d.get("kind") == "Job")
        return job["spec"]["template"]["spec"]["containers"][0]["resources"]

    def test_defaults(self):
        res = self.render({"file": "f", "duration": "1m", "users": 1})
        self.assertEqual(res, {"requests": {"cpu": "500m", "memory": "512Mi"}})

    def test_runner_cpu_and_memory(self):
        res = self.render(
            {"file": "f", "duration": "1m", "users": 1000, "runnerCpu": "4", "runnerMemory": "8Gi"}
        )
        self.assertEqual(res["requests"], {"cpu": "4", "memory": "8Gi"})
        self.assertNotIn("limits", res)

    def test_no_placeholder_survives(self):
        subs = {"JOB_NAME": "j", "IMAGE": "i", "TAG": "t", "NAME": "n", "RUN_TS": 1}
        subs.update(locust.job_subs({"file": "f", "duration": "1m", "users": 1}))
        rendered = orchestrator.render_template(self.TMPL, subs)
        self.assertNotIn("${", rendered)
        job = next(d for d in yaml.safe_load_all(rendered) if d and d.get("kind") == "Job")
        self.assertNotIn("--dest", job["spec"]["template"]["spec"]["containers"][0]["args"])

    def test_render_template_does_not_reexpand_substituted_values(self):
        with tempfile.TemporaryDirectory() as d:
            tmpl = Path(d) / "t.yaml"
            tmpl.write_text("a: '${FIRST}'\nb: '${SECOND}'\n")
            rendered = orchestrator.render_template(
                str(tmpl), {"FIRST": '{"k": "${SECOND}"}', "SECOND": "expanded"}
            )
        self.assertEqual(rendered, "a: '{\"k\": \"${SECOND}\"}'\nb: 'expanded'\n")


class RunnerObserverPermissionsTest(unittest.TestCase):
    """Locust runner RBAC and worker pprof NetworkPolicy match the rendered Job."""

    def test_runner_template_declares_pod_list_rbac_and_worker_pprof_policy(self):
        subs = {"JOB_NAME": "j", "IMAGE": "i", "TAG": "t", "NAME": "n", "RUN_TS": 1}
        subs.update(locust.job_subs({"file": "f", "duration": "1m", "users": 1}))
        text = orchestrator.render_template(RunnerSizingTest.TMPL, subs)
        self.assertNotIn("${", text)
        docs = [d for d in yaml.safe_load_all(text) if d]

        by_kind = {(d.get("kind"), d.get("metadata", {}).get("name")): d for d in docs}
        job = by_kind[("Job", "j")]
        job_ns = job["metadata"]["namespace"]
        job_app = job["spec"]["template"]["metadata"]["labels"]["app"]
        job_sa = job["spec"]["template"]["spec"]["serviceAccountName"]
        self.assertIn(("Namespace", job_ns), by_kind)

        cr = by_kind[("ClusterRole", "benchmark-runner-pod-discovery")]
        self.assertEqual(
            cr["rules"],
            [{"apiGroups": [""], "resources": ["pods"], "verbs": ["list"]}],
        )
        crb = by_kind[("ClusterRoleBinding", "benchmark-runner-pod-discovery")]
        self.assertEqual(
            crb["roleRef"],
            {
                "apiGroup": "rbac.authorization.k8s.io",
                "kind": "ClusterRole",
                "name": cr["metadata"]["name"],
            },
        )
        self.assertEqual(
            crb["subjects"],
            [{"kind": "ServiceAccount", "name": job_sa, "namespace": job_ns}],
        )

        np = by_kind[("NetworkPolicy", "benchmark-runner-worker-pprof")]
        self.assertEqual(np["metadata"]["namespace"], "benchmark-workloads")
        self.assertEqual(
            np["spec"]["podSelector"],
            {"matchExpressions": [{"key": "ate.dev/worker-pool", "operator": "Exists"}]},
        )
        self.assertEqual(
            np["spec"]["ingress"],
            [
                {
                    "from": [
                        {
                            "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": job_ns}},
                            "podSelector": {"matchLabels": {"app": job_app}},
                        }
                    ],
                    "ports": [{"port": "pprof", "protocol": "TCP"}],
                }
            ],
        )


class RunnerNamespaceTest(unittest.TestCase):
    """Every runner Job's namespace carries the label ate-system's
    NetworkPolicy admits API clients by; without it the runner cannot reach
    ate-api-server."""

    HERE = os.path.dirname(__file__)
    POLICIES = os.path.join(HERE, "..", "..", "manifests", "ate-install", "ate-system-networkpolicies.yaml")

    def api_client_labels(self):
        for doc in yaml.safe_load_all(open(self.POLICIES)):
            if not doc or doc["metadata"]["name"] != "ate-api-server":
                continue
            for rule in doc["spec"]["ingress"]:
                for peer in rule.get("from", []):
                    if "namespaceSelector" in peer:
                        return peer["namespaceSelector"]["matchLabels"]
        self.fail("ate-api-server NetworkPolicy admits no namespace by label")

    def test_namespace_has_api_access_label(self):
        want = self.api_client_labels()
        for name in (
            "runner-job.yaml.tmpl",
            "nighthawk-ingress-runner-job.yaml.tmpl",
            "nighthawk-egress-runner-job.yaml.tmpl",
        ):
            with self.subTest(template=name):
                text = open(os.path.join(self.HERE, "manifests", name)).read()
                ns = next(
                    yaml.safe_load(d)
                    for d in text.split("\n---\n")
                    if "kind: Namespace" in d
                )
                self.assertEqual(ns["metadata"]["name"], "benchmarking")
                for k, v in want.items():
                    self.assertEqual(ns["metadata"].get("labels", {}).get(k), v)

    def test_status_configmap_flag_and_rbac_in_all_templates(self):
        for name in (
            "runner-job.yaml.tmpl",
            "nighthawk-ingress-runner-job.yaml.tmpl",
            "nighthawk-egress-runner-job.yaml.tmpl",
        ):
            with self.subTest(template=name):
                docs = [
                    d
                    for d in yaml.safe_load_all(open(os.path.join(self.HERE, "manifests", name)).read())
                    if d
                ]
                job = next(d for d in docs if d["kind"] == "Job")
                args = job["spec"]["template"]["spec"]["containers"][0]["args"]
                self.assertIn("--status-configmap", args)
                idx = args.index("--status-configmap")
                self.assertEqual(args[idx + 1], "${JOB_NAME}")

                roles = [
                    d for d in docs if d["kind"] == "Role" and d["metadata"]["name"] == "benchmark-runner-status"
                ]
                self.assertEqual(len(roles), 1)
                self.assertEqual(roles[0]["metadata"]["namespace"], "benchmarking")
                self.assertEqual(
                    roles[0]["rules"],
                    [{"apiGroups": [""], "resources": ["configmaps"], "verbs": ["create"]}],
                )

                bindings = [
                    d
                    for d in docs
                    if d["kind"] == "RoleBinding" and d["metadata"]["name"] == "benchmark-runner-status"
                ]
                self.assertEqual(len(bindings), 1)
                self.assertEqual(bindings[0]["metadata"]["namespace"], "benchmarking")
                self.assertEqual(
                    bindings[0]["roleRef"],
                    {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": "benchmark-runner-status"},
                )
                self.assertEqual(
                    bindings[0]["subjects"],
                    [{"kind": "ServiceAccount", "name": "benchmark-runner", "namespace": "benchmarking"}],
                )


class NighthawkEgressTest(unittest.TestCase):
    def _entry(self, **overrides):
        cfg = {"mode": "mitm", **overrides}
        return {
            "name": "egress_mitm",
            "type": "nighthawk-egress",
            "targetCluster": "dev",
            "duration": "30m",
            "nighthawk-egress": cfg,
        }

    def test_validate_rejects_bad_entries(self):
        from testtypes import nighthawk_egress

        cases = [
            # label, changes to the entry, changes to its nighthawk-egress block, want error
            ("no duration", {"duration": None}, {}, "missing 'duration'"),
            ("microvm", {"sandboxClass": "microvm"}, {}, "only supports sandboxClass 'gvisor'"),
            ("shared-workload field", {"workerCount": 3}, {}, "shared-workload field"),
            ("flags at the top level", {"flags": ["--x"]}, {}, "put knobs under 'nighthawk-egress:'"),
            ("no block", {"nighthawk-egress": None}, {}, "requires 'nighthawk-egress:' block"),
            ("unknown knob", {}, {"connections": 8}, "unknown knob"),
            ("envoyCpu", {}, {"envoyCpu": 1}, "unknown knob"),
            ("no mode", {}, {"mode": None}, "missing nighthawk-egress.mode"),
            ("unknown mode", {}, {"mode": "tcp"}, "mode must be one of"),
        ]
        for label, changes, cfg_changes, want in cases:
            with self.subTest(label=label):
                test = {**self._entry(**cfg_changes), **changes}
                # None removes the key.
                test = {k: v for k, v in test.items() if v is not None}
                if test.get("nighthawk-egress"):
                    test["nighthawk-egress"] = {k: v for k, v in test["nighthawk-egress"].items() if v is not None}
                with self.assertRaisesRegex(ValueError, want):
                    nighthawk_egress.validate(test)

    def test_job_template_renders_args_labels_and_toleration(self):
        from testtypes import nighthawk_egress

        test = self._entry(mode="passthrough")
        subs = {
            "JOB_NAME": "j",
            "IMAGE": "i",
            "TAG": "6949841e",
            "NAME": test["name"],
            "RUN_TS": 1,
            **nighthawk_egress.job_subs(test),
        }
        tmpl = nighthawk_egress.job_tmpl(os.path.join(os.path.dirname(__file__), "manifests"))
        text = orchestrator.render_template(tmpl, subs)
        self.assertNotIn("${", text)
        job = next(d for d in yaml.safe_load_all(text) if d and d.get("kind") == "Job")
        self.assertEqual(job["spec"]["ttlSecondsAfterFinished"], 86400)
        self.assertEqual(job["spec"]["template"]["metadata"]["labels"]["tag"], "6949841e")
        self.assertIn(
            {"key": "ate.dev/benchmarking", "operator": "Equal", "value": "true", "effect": "NoSchedule"},
            job["spec"]["template"]["spec"]["tolerations"],
        )
        args = job["spec"]["template"]["spec"]["containers"][0]["args"]
        self.assertEqual(args[args.index("--mode") + 1], "passthrough")
        self.assertEqual(args[args.index("--envoy-cpu") + 1], "1")
        mounts = job["spec"]["template"]["spec"]["containers"][0]["volumeMounts"]
        self.assertIn({"name": "servicedns-ca", "mountPath": "/run/servicedns-ca", "readOnly": True}, mounts)
        vols = job["spec"]["template"]["spec"]["volumes"]
        ca_vol = next(v for v in vols if v["name"] == "servicedns-ca")
        ctb = ca_vol["projected"]["sources"][0]["clusterTrustBundle"]
        self.assertEqual(ctb["signerName"], "servicedns.podcert.ate.dev/identity")
        self.assertEqual(ctb["path"], "ca.crt")

    def test_job_template_runs_the_invoker_sidecar(self):
        from testtypes import nighthawk_egress

        test = self._entry()
        subs = {
            "JOB_NAME": "j",
            "IMAGE": "i",
            "TAG": "6949841e",
            "NAME": test["name"],
            "RUN_TS": 1,
            **nighthawk_egress.job_subs(test),
        }
        tmpl = nighthawk_egress.job_tmpl(os.path.join(os.path.dirname(__file__), "manifests"))
        docs = [d for d in yaml.safe_load_all(orchestrator.render_template(tmpl, subs)) if d]
        pod = next(d for d in docs if d["kind"] == "Job")["spec"]["template"]["spec"]
        self.assertEqual(pod["serviceAccountName"], "benchmark-runner")

        # restartPolicy Always makes the init container a sidecar: it runs
        # beside the runner and does not keep the Job from completing.
        (invoker,) = pod["initContainers"]
        self.assertEqual(invoker["name"], "invoker")
        self.assertEqual(invoker["restartPolicy"], "Always")
        self.assertEqual(pod["containers"][0]["name"], "runner")

        volumes = {v["name"]: v for v in pod["volumes"]}
        mounts = {m["name"]: m["mountPath"] for m in invoker["volumeMounts"]}
        config = next(
            d for d in docs
            if d["kind"] == "ConfigMap" and d["metadata"]["name"] == volumes["invoker-config"]["configMap"]["name"]
        )
        self.assertEqual(config["metadata"]["namespace"], "benchmarking")
        envoy = yaml.safe_load(config["data"]["envoy.yaml"])

        # Only the runner, in the same pod, reaches the listener. A kubelet
        # probe cannot.
        (listener,) = envoy["static_resources"]["listeners"]
        self.assertEqual(listener["address"]["socket_address"], {"address": "127.0.0.1", "port_value": 19980})
        self.assertNotIn("startupProbe", invoker)

        # Every file the Envoy config names must exist in the sidecar's mounts.
        tls = envoy["static_resources"]["clusters"][0]["transport_socket"]["typed_config"]["common_tls_context"]
        cert_sds = tls["tls_certificate_sds_secret_configs"][0]["sds_config"]["path_config_source"]["path"]
        ca_sds = tls["combined_validation_context"]["validation_context_sds_secret_config"]["sds_config"][
            "path_config_source"
        ]["path"]
        prefix = mounts["invoker-config"] + "/"
        for path in (cert_sds, ca_sds):
            self.assertTrue(path.startswith(prefix), path)
            self.assertIn(path[len(prefix):], config["data"])
        cert = yaml.safe_load(config["data"][cert_sds[len(prefix):]])["resources"][0]["tls_certificate"]
        pod_cert = volumes["podidentity"]["projected"]["sources"][0]["podCertificate"]
        self.assertEqual(pod_cert["signerName"], "podidentity.podcert.ate.dev/identity")
        want = f"{mounts['podidentity']}/{pod_cert['credentialBundlePath']}"
        self.assertEqual(cert["certificate_chain"]["filename"], want)
        self.assertEqual(cert["private_key"]["filename"], want)
        ca = yaml.safe_load(config["data"][ca_sds[len(prefix):]])["resources"][0]["validation_context"]
        bundle = volumes["servicedns-ca"]["projected"]["sources"][0]["clusterTrustBundle"]
        self.assertEqual(ca["trusted_ca"]["filename"], f"{mounts['servicedns-ca']}/{bundle['path']}")

    def _deployment_json(self, envoy_args: list[str]) -> str:
        containers = [{"name": "envoy", "args": envoy_args}, {"name": "ext-proc", "args": ["router", "--mode=egress"]}]
        return json.dumps({"spec": {"replicas": 2, "template": {"spec": {"containers": containers}}}})

    @mock.patch("testtypes.nighthawk_egress.run")
    def test_shape_atenet_egress(self, run):
        from testtypes import nighthawk_egress

        cases = [
            # label, envoy args of the live Deployment, want envoy args in the patch
            (
                "no concurrency flag",
                ["-c", "/etc/envoy/envoy.yaml", "--service-node", "atenet-egress"],
                ["-c", "/etc/envoy/envoy.yaml", "--service-node", "atenet-egress", "--concurrency", "2"],
            ),
            (
                "two-argument flag",
                ["-c", "/etc/envoy/envoy.yaml", "--concurrency", "1", "--service-node", "atenet-egress"],
                ["-c", "/etc/envoy/envoy.yaml", "--service-node", "atenet-egress", "--concurrency", "2"],
            ),
        ]
        cpu = {"requests": {"cpu": "2000m"}, "limits": {"cpu": "2000m"}}
        for label, envoy_args, want_args in cases:
            with self.subTest(label=label):
                run.reset_mock()
                run.side_effect = [
                    subprocess.CompletedProcess(args=[], returncode=0, stdout=self._deployment_json(envoy_args)),
                    subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
                    subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
                ]
                nighthawk_egress.shape_atenet_egress(2)

                get, patch, rollout = (c.args[0] for c in run.call_args_list)
                self.assertEqual(get, ["kubectl", "-n", "ate-system", "get", "deployment/atenet-egress", "-o", "json"])
                # stdout only, so the stderr of a failed read stays on the log.
                self.assertEqual(run.call_args_list[0].kwargs, {"stdout": subprocess.PIPE, "text": True})
                self.assertEqual(
                    patch[:7],
                    ["kubectl", "-n", "ate-system", "patch", "deployment/atenet-egress", "--type=strategic", "-p"],
                )
                self.assertEqual(
                    json.loads(patch[7]),
                    {
                        "spec": {
                            "replicas": 1,
                            "template": {
                                "spec": {
                                    "containers": [
                                        {"name": "envoy", "args": want_args, "resources": cpu},
                                        {"name": "ext-proc", "resources": cpu},
                                    ]
                                }
                            },
                        }
                    },
                )
                self.assertEqual(
                    rollout,
                    ["kubectl", "-n", "ate-system", "rollout", "status", "deployment/atenet-egress", "--timeout=300s"],
                )

    @mock.patch("testtypes.nighthawk_egress.run")
    def test_shape_atenet_egress_needs_the_envoy_container(self, run):
        from testtypes import nighthawk_egress

        dep = {"spec": {"template": {"spec": {"containers": [{"name": "ext-proc"}]}}}}
        run.return_value = subprocess.CompletedProcess(args=[], returncode=0, stdout=json.dumps(dep))
        with self.assertRaisesRegex(RuntimeError, "no envoy container"):
            nighthawk_egress.shape_atenet_egress(1)
        run.assert_called_once()

    @mock.patch("testtypes.nighthawk_egress.run")
    def test_pre_test(self, run):
        from testtypes import nighthawk_egress

        run.side_effect = [
            subprocess.CompletedProcess(args=[], returncode=0, stdout=self._deployment_json(["-c", "/etc/envoy/envoy.yaml"])),
            subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
            subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
            subprocess.CompletedProcess(args=[], returncode=0, stdout="gke_proj_loc_cluster\n"),
            subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
            subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
            subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
        ]
        nighthawk_egress.pre_test(self._entry(mode="mitm"))

        # The first three calls pin the gateway, see test_shape_atenet_egress.
        pin = json.loads(run.call_args_list[1].args[0][7])
        self.assertEqual(pin["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"], {"cpu": "1000m"})
        context, tls, server, driver = run.call_args_list[3:]
        self.assertEqual(context.args[0], ["kubectl", "config", "current-context"])
        self.assertEqual(context.kwargs, {"stdout": subprocess.PIPE, "text": True})
        self.assertEqual(tls.args[0], ["hack/setup-e2e-egress-tls-kind.sh"])
        self.assertEqual(tls.kwargs["env"]["KUBECTL_CONTEXT"], "gke_proj_loc_cluster")
        self.assertEqual(server.args[0], ["benchmarking/nighthawk-egress/deploy.sh", "--deploy"])
        self.assertEqual(driver.args[0], ["benchmarking/nighthawk-egress/deploy-traffic-driver.sh", "--deploy"])

    # The sweep before each test runs locust's teardown_workloads.
    @mock.patch("workers.teardown")
    def test_main_deploys_shared_workloads_only_for_types_that_use_them(self, _):
        from testtypes import nighthawk_egress
        cwd = os.getcwd()
        os.chdir(Path(__file__).resolve().parents[2])
        self.addCleanup(os.chdir, cwd)

        ingress_entry = {
            "name": "ingress_2cpu",
            "type": "nighthawk-ingress",
            "targetCluster": "dev",
            "duration": "30m",
            "workerCount": 50,
            "nighthawk-ingress": {"envoyCpu": 2, "tailLatencySloMs": 25},
        }
        cases = [
            # label, tests.yaml entry, want deploy_workloads calls, want egress teardown calls
            ("nighthawk-ingress", ingress_entry, 1, 1),  # the sweep before the test
            ("nighthawk-egress", self._entry(), 0, 2),  # the sweep, and the teardown after the test
        ]
        for label, entry, want_deploys, want_egress_teardowns in cases:
            with self.subTest(label=label), tempfile.TemporaryDirectory() as tmp:
                tests_path = os.path.join(tmp, "tests.yaml")
                with open(tests_path, "w") as f:
                    yaml.safe_dump({"tests": [entry]}, f)
                args = argparse.Namespace(
                    tests=tests_path,
                    test_name=None,
                    branch="b",
                    repo="r",
                    substrate_dir=None,
                    dest="gs://b/p",
                    out=None,
                    stats_query=None,
                    target_cluster_dir=tmp,
                    env_file=None,
                    manifests_dir=tmp,
                    junit_output=None,
                    context=None,
                    alarm_bells=[],
                )
                ttype = orchestrator.TYPES[entry["type"]]
                with (
                    mock.patch("orchestrator.parse_args", return_value=args),
                    mock.patch("orchestrator.wait_for_docker"),
                    mock.patch("orchestrator.run"),
                    mock.patch("orchestrator.run_no_check"),
                    mock.patch("orchestrator.os.chdir"),
                    # One patch for four: Python caps nested blocks at 20.
                    mock.patch.multiple(
                        "orchestrator",
                        build_tag=mock.DEFAULT,
                        check_env_files=mock.DEFAULT,
                        apply_env_file=mock.DEFAULT,
                        parse_target_cluster_env=mock.DEFAULT,
                        clear_env_file=mock.DEFAULT,
                    ),
                    mock.patch.dict(os.environ),
                    mock.patch("orchestrator.prepare_target_cluster",
                               return_value={"KUBECONFIG": "/config", "KUBECTL_CONTEXT": "bench"}),
                    mock.patch("orchestrator.sweep_all_workloads", return_value=[]),
                    mock.patch("orchestrator.deploy_substrate"),
                    mock.patch("orchestrator.teardown_substrate"),
                    mock.patch("orchestrator.run_test", return_value=("complete", _cm())),
                    mock.patch("workers.install") as install_workers,
                    mock.patch("workloads.glutton.install") as deploy_workloads,
                    mock.patch("workloads.glutton.uninstall"),
                    mock.patch.multiple(
                        ttype,
                        check_workloads=mock.DEFAULT,
                        build_image=mock.Mock(return_value="img"),
                        pre_test=mock.DEFAULT,
                    ),
                    mock.patch.object(nighthawk_egress, "teardown_workloads") as egress_teardown,
                    self.assertRaises(SystemExit) as exit_,
                ):
                    orchestrator.main()
                self.assertEqual(exit_.exception.code, 0)
                self.assertEqual(install_workers.call_count, want_deploys)
                self.assertEqual(deploy_workloads.call_count, want_deploys)
                self.assertEqual(egress_teardown.call_count, want_egress_teardowns)

    @mock.patch("workers.run_no_check")
    @mock.patch("testtypes.nighthawk_egress.run_no_check")
    @mock.patch("orchestrator.run_no_check")
    def test_teardown_workloads_contract(self, orch_run_no_check, egress_run_no_check, workers_run_no_check):
        worker_delete_cmds = [
            ["kubectl", "delete", "workerpool", "benchmark-worker",
             "--namespace=benchmark-workloads", "--ignore-not-found"],
            ["kubectl", "delete", "namespace", "benchmark-workloads", "--ignore-not-found"],
        ]
        # Locust-only teardown removes workers and never touches nighthawk-egress.
        orchestrator.teardown_test_workloads(["locust"])
        orch_run_no_check.assert_not_called()
        self.assertEqual([c.args[0] for c in workers_run_no_check.call_args_list], worker_delete_cmds)
        egress_run_no_check.assert_not_called()

        egress_run_no_check.reset_mock()
        workers_run_no_check.reset_mock()

        # nighthawk-ingress-only teardown removes workers and never touches nighthawk-egress.
        orchestrator.teardown_test_workloads(["nighthawk-ingress"])
        orch_run_no_check.assert_not_called()
        self.assertEqual([c.args[0] for c in workers_run_no_check.call_args_list], worker_delete_cmds)
        egress_run_no_check.assert_not_called()

        egress_run_no_check.reset_mock()
        workers_run_no_check.reset_mock()

        # The sweep over every type skips deploy-traffic-driver.sh --delete when namespace/nighthawk does not exist,
        # so locust / nighthawk-ingress runs do not need kubectl-ate.
        egress_run_no_check.return_value = subprocess.CompletedProcess(args=[], returncode=0, stdout="")
        orchestrator.teardown_test_workloads(orchestrator.TYPES)
        orch_run_no_check.assert_not_called()
        egress_run_no_check.assert_called_once_with(
            ["kubectl", "get", "namespace", "nighthawk", "-o", "name", "--ignore-not-found"],
            stdout=subprocess.PIPE,
            text=True,
        )

        orch_run_no_check.reset_mock()
        egress_run_no_check.reset_mock()

        # nighthawk-egress teardown when ate-api-server exists runs both delete scripts and deletes the namespace.
        egress_run_no_check.side_effect = [
            subprocess.CompletedProcess(args=[], returncode=0, stdout="namespace/nighthawk\n"),
            subprocess.CompletedProcess(args=[], returncode=0, stdout="deployment.apps/ate-api-server\n"),
            subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
            subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
            subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
        ]
        orchestrator.teardown_test_workloads(["nighthawk-egress"])
        orch_run_no_check.assert_not_called()
        self.assertEqual(
            [c.args[0] for c in egress_run_no_check.call_args_list],
            [
                ["kubectl", "get", "namespace", "nighthawk", "-o", "name", "--ignore-not-found"],
                ["kubectl", "get", "deployment", "ate-api-server", "-n", "ate-system", "-o", "name", "--ignore-not-found"],
                ["benchmarking/nighthawk-egress/deploy-traffic-driver.sh", "--delete"],
                ["benchmarking/nighthawk-egress/deploy.sh", "--delete"],
                ["kubectl", "delete", "namespace", "nighthawk", "--ignore-not-found"],
            ],
        )

        egress_run_no_check.reset_mock()

        # When namespace/nighthawk exists but ate-api-server is gone, delete K8s manifests directly, without kubectl-ate.
        egress_run_no_check.side_effect = [
            subprocess.CompletedProcess(args=[], returncode=0, stdout="namespace/nighthawk\n"),
            subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
            subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
            subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
            subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
        ]
        orchestrator.teardown_test_workloads(["nighthawk-egress"])
        self.assertEqual(
            [c.args[0] for c in egress_run_no_check.call_args_list],
            [
                ["kubectl", "get", "namespace", "nighthawk", "-o", "name", "--ignore-not-found"],
                ["kubectl", "get", "deployment", "ate-api-server", "-n", "ate-system", "-o", "name", "--ignore-not-found"],
                ["kubectl", "delete", "--ignore-not-found", "-f", "benchmarking/nighthawk-egress/traffic-driver.yaml.tmpl"],
                ["benchmarking/nighthawk-egress/deploy.sh", "--delete"],
                ["kubectl", "delete", "namespace", "nighthawk", "--ignore-not-found"],
            ],
        )

        egress_run_no_check.reset_mock()

        # A failed read of namespace/nighthawk does not skip the teardown.
        egress_run_no_check.side_effect = [
            subprocess.CompletedProcess(args=[], returncode=1, stdout=""),
            subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
            subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
            subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
            subprocess.CompletedProcess(args=[], returncode=0, stdout=""),
        ]
        orchestrator.teardown_test_workloads(["nighthawk-egress"])
        self.assertEqual(
            [c.args[0] for c in egress_run_no_check.call_args_list],
            [
                ["kubectl", "get", "namespace", "nighthawk", "-o", "name", "--ignore-not-found"],
                ["kubectl", "get", "deployment", "ate-api-server", "-n", "ate-system", "-o", "name", "--ignore-not-found"],
                ["kubectl", "delete", "--ignore-not-found", "-f", "benchmarking/nighthawk-egress/traffic-driver.yaml.tmpl"],
                ["benchmarking/nighthawk-egress/deploy.sh", "--delete"],
                ["kubectl", "delete", "namespace", "nighthawk", "--ignore-not-found"],
            ],
        )


class JobNameTest(unittest.TestCase):
    COMMIT = "ac41c06deadbeef"

    def test_short_name_keeps_full_test_name(self):
        name = orchestrator.job_name("Eng Review", self.COMMIT)
        self.assertRegex(name, r"^runner-eng-review-ac41c06-[0-9a-f]{6}$")

    def test_long_name_fits_a_label_and_keeps_suffix(self):
        test = "very-long-benchmark-name-that-overflows-the-kubernetes-label-limit"
        name = orchestrator.job_name(test, self.COMMIT)
        self.assertLessEqual(len(name), orchestrator.MAX_JOB_NAME_LEN)
        self.assertRegex(name, r"-ac41c06-[0-9a-f]{6}$")
        self.assertTrue(name.startswith("runner-very-long-benchmark-name"))

    def test_truncation_never_leaves_a_double_hyphen(self):
        # Cutting right after a hyphen must not yield "...-x--ac41c06-...".
        for i in range(1, 80):
            test = "-".join(["ab"] * i)
            name = orchestrator.job_name(test, self.COMMIT)
            self.assertLessEqual(len(name), orchestrator.MAX_JOB_NAME_LEN)
            self.assertNotIn("--", name, test)
            self.assertRegex(name, r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")

    def test_two_runs_of_the_same_long_test_differ(self):
        test = "x" * 100
        self.assertNotEqual(
            orchestrator.job_name(test, self.COMMIT),
            orchestrator.job_name(test, self.COMMIT),
        )


CLUSTER_ENV = {"CLUSTER_NAME": "c", "CLUSTER_LOCATION": "l", "PROJECT_ID": "p"}


class TargetClusterCredentialsTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.snapshot = self.root / "target.json"
        self.view = {
            "current-context": "bench", "clusters": [{"cluster": {"server": "https://bench.invalid"}}],
            "users": None,
        }

    @mock.patch("orchestrator.run")
    def test_auth_paths_use_the_first_file_defining_the_user(self, run):
        first, second, third = (self.root / name / "config" for name in ("a", "b", "c"))
        auth = {"tokenFile": "current/../token", "exec": {"command": "bin/../get-token"}}
        config = {"users": [{"name": "2026-11-01", "user": auth}]}
        run.side_effect = [mock.Mock(stdout='["other"]'), mock.Mock(stdout='["2026-11-01"]')]
        with mock.patch.dict(os.environ, {"KUBECONFIG": os.pathsep.join(map(str, (first, second, third)))}):
            orchestrator.prepare_kubeconfig_users(config)
        self.assertEqual([call.args[0][2] for call in run.call_args_list], [str(first), str(second)])
        self.assertEqual(auth["tokenFile"], str(second.parent / "token"))
        self.assertEqual(auth["exec"]["command"], str(second.parent / "get-token"))

    @mock.patch("orchestrator.run")
    def test_existing_credentials_use_private_kubeconfig(self, run):
        cases = [
            ({"KUBECONFIG": "/a:/b"}, "bench", []),
            ({"KUBECTL_CONTEXT": "explicit"}, "explicit", ["--context", "explicit"]),
            ({"ATE_INSTALL_KIND": "true", "KIND_CLUSTER_NAME": "local"},
             "kind-local", ["--context", "kind-local"]),
            ({"ATE_INSTALL_KIND": "1"}, "kind-kind", ["--context", "kind-kind"]),
        ]
        for env, context, flags in cases:
            with self.subTest(env=env), mock.patch.dict(os.environ, env, clear=True):
                run.reset_mock()
                view = {**self.view, "current-context": context}
                run.return_value.stdout = json.dumps(view)
                self.snapshot.write_text("previous kubeconfig")
                target = orchestrator.prepare_target_cluster(self.snapshot, configure_docker=True)
                config, probe = run.call_args_list
                self.assertEqual(config.args[0], [
                    "kubectl", "config", "view", "--minify", "-o", "json",
                    *flags, "--flatten", "--raw",
                ])
                self.assertEqual(target, {"KUBECONFIG": str(self.snapshot), "KUBECTL_CONTEXT": context})
                self.assertEqual(probe.kwargs["env"], {**env, **target})
                self.assertEqual(json.loads(self.snapshot.read_text()), view)
                self.assertEqual(self.snapshot.stat().st_mode & 0o777, 0o600)

    @mock.patch("orchestrator.shutil.which", return_value="/tools/gcloud")
    @mock.patch("orchestrator.run")
    def test_gke_uses_private_kubeconfig(self, run, which):
        def run_in_target(cmd, **kwargs):
            if cmd[:3] == ["gcloud", "container", "clusters"]:
                self.assertEqual(os.environ["KUBECONFIG"], str(self.snapshot))
                self.assertFalse(self.snapshot.exists())
                self.snapshot.write_text(json.dumps(self.view))
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(self.view))

        run.side_effect = run_in_target
        env = {**CLUSTER_ENV, "KO_DOCKER_REPO": "gcr.io/p"}
        with mock.patch.dict(os.environ, env, clear=True):
            self.snapshot.write_text("previous target")
            target = orchestrator.prepare_target_cluster(self.snapshot, configure_docker=True)
        self.assertEqual([c.args[0] for c in run.call_args_list[:2]], [
            ["gcloud", "auth", "configure-docker", "gcr.io", "--quiet"],
            ["gcloud", "container", "clusters", "get-credentials", "c",
             "--location", "l", "--project", "p"],
        ])
        self.assertEqual(target, {"KUBECONFIG": str(self.snapshot), "KUBECTL_CONTEXT": "bench"})
        self.assertEqual(json.loads(self.snapshot.read_text()), self.view)

    @mock.patch("orchestrator.run")
    def test_missing_or_mixed_credentials_fail_before_kubectl(self, run):
        cases = [
            ({}, "Set KUBECONFIG or KUBECTL_CONTEXT"),
            ({"PROJECT_ID": "p"}, "CLUSTER_NAME, CLUSTER_LOCATION missing"),
            ({"ATE_CONFIG": "/install.yaml", "KUBECTL_CONTEXT": "bench"}, "ATE_CONFIG is not supported"),
            ({"ATE_INSTALL_KIND": "TRUE"}, "ATE_INSTALL_KIND must be true or false"),
            ({"ATE_INSTALL_KIND": "t"}, "ATE_INSTALL_KIND must be true or false"),
            ({"ATE_INSTALL_KIND": "false"}, "Set KUBECONFIG or KUBECTL_CONTEXT"),
            ({**CLUSTER_ENV, "KUBECTL_CONTEXT": "legacy"}, "remove KUBECTL_CONTEXT from the env file"),
            ({**CLUSTER_ENV, "KUBECONFIG": "/config"}, "remove KUBECONFIG from the env file"),
            ({**CLUSTER_ENV, "ATE_INSTALL_KIND": "true"}, "remove ATE_INSTALL_KIND from the env file"),
            (
                {**CLUSTER_ENV, "KUBECTL_CONTEXT": "legacy", "KUBECONFIG": "/config"},
                "remove KUBECTL_CONTEXT, KUBECONFIG from the env file",
            ),
        ]
        for env, error in cases:
            with self.subTest(env=env), mock.patch.dict(os.environ, env, clear=True):
                with self.assertRaisesRegex(ValueError, error):
                    orchestrator.prepare_target_cluster(self.snapshot, configure_docker=True)
        run.assert_not_called()

    @mock.patch("orchestrator.teardown_substrate")
    @mock.patch("orchestrator.teardown_test_workloads")
    @mock.patch("orchestrator.run")
    def test_failed_preflight_skips_cleanup(self, run, workloads, substrate):
        oidc = {"name": "oidc", "config": {"refresh-token": "fixture"}}
        cases = [
            ({"clusters": [{"cluster": {"server": ""}}]}, "no cluster server", 1),
            ({"users": [{"name": "bench", "user": {"auth-provider": oidc}}]}, "exec credential plugin", 1),
            ({}, "returned non-zero exit status", 2),
        ]
        test = {"name": "sample", "targetCluster": "bench", "type": "locust"}
        script = self.root / "bench.sh"
        script.write_text("KO_DOCKER_REPO=r/x\nKUBECTL_CONTEXT=bench\n")
        args = argparse.Namespace(substrate_dir=str(self.root), env_file=str(script))
        for fields, message, expected_calls in cases:
            with self.subTest(message=message), mock.patch.dict(os.environ):
                run.reset_mock()
                run.side_effect = [
                    mock.Mock(stdout=json.dumps({**self.view, **fields})),
                    subprocess.CalledProcessError(1, ["kubectl", "get"]),
                ]
                result, = orchestrator.run_tests([test], args, "tag", 0, self.snapshot, {})
                self.assertEqual(result.status, "config-error")
                self.assertIn(message, result.failure_msg)
                self.assertEqual(run.call_count, expected_calls)
                workloads.assert_not_called()
                substrate.assert_not_called()

    def test_failed_target_script_logs_diagnostic_and_removes_copy(self):
        (self.root / "bench.sh").write_text("echo 'fixture diagnostic' >&2\nfalse\n")
        test = {"name": "sample", "targetCluster": "bench"}
        args = argparse.Namespace(
            substrate_dir=str(self.root), env_file=None, target_cluster_dir=str(self.root),
        )
        with (
            mock.patch.dict(os.environ),
            mock.patch("orchestrator.sys.stderr") as stderr,
            mock.patch("orchestrator.prepare_target_cluster") as prepare,
        ):
            result, = orchestrator.run_tests([test], args, "tag", 0, self.snapshot, {})
        self.assertEqual(result.status, "config-error")
        stderr.write.assert_any_call("fixture diagnostic\n")
        prepare.assert_not_called()
        self.assertFalse((self.root / orchestrator.ENV_FILE_NAME).exists())

    def test_env_file_override_pins_workloads_and_cleanup(self):
        env_file = self.root / orchestrator.ENV_FILE_NAME
        content = "KO_DOCKER_REPO=r/x\nKUBECONFIG=/input\nKUBECTL_CONTEXT=bench\n"
        env_file.write_text(content)
        args = argparse.Namespace(
            substrate_dir=str(self.root), env_file=str(env_file), dest="dest", out=None, manifests_dir="m", context=None,
        )
        tests = [{"name": c, "targetCluster": c, "type": "locust"} for c in ("dev", "prod")]
        target = {"KUBECONFIG": str(self.snapshot), "KUBECTL_CONTEXT": "bench"}

        def check_target(*_args, **_kwargs):
            self.assertEqual({k: os.environ[k] for k in target}, target)
            self.assertEqual(os.environ["NO_DEV_ENV"], "1")
            return []

        ttype = mock.Mock()
        ttype.workloads.side_effect = check_target
        with (
            mock.patch.dict(orchestrator.TYPES, {"locust": ttype}, clear=True),
            mock.patch.dict(os.environ),
            mock.patch("orchestrator.prepare_target_cluster", return_value=target) as prepare,
            mock.patch("orchestrator.sweep_all_workloads", return_value=[]),
            mock.patch("orchestrator.teardown_test_workloads", side_effect=check_target) as cleanup,
            mock.patch("orchestrator.deploy_substrate", side_effect=check_target) as install,
            mock.patch("orchestrator.teardown_substrate", side_effect=check_target) as uninstall,
            mock.patch("orchestrator.run_test", return_value=("complete", _cm())),
        ):
            results = orchestrator.run_tests(tests, args, "tag", 0, self.snapshot, {})
        self.assertEqual([result.status for result in results], ["complete", "complete"])
        prepare.assert_called_once_with(self.snapshot, configure_docker=False)
        self.assertEqual(ttype.workloads.call_args_list, [mock.call(test) for test in tests])
        self.assertEqual(cleanup.call_count, 4)
        flags = ["--kubeconfig", str(self.snapshot), "--context", "bench"]
        self.assertEqual(install.call_args.args[0][-len(flags):], flags)
        self.assertEqual(uninstall.call_args_list, [mock.call(flags)] * 4)
        self.assertEqual(env_file.read_text(), content)


    def test_failed_target_switch_invalidates_previous_kubeconfig(self):
        for context in ("bench", "broken"):
            (self.root / f"{context}.sh").write_text(f"KO_DOCKER_REPO=r/x\nKUBECTL_CONTEXT={context}\n")
        args = argparse.Namespace(
            substrate_dir=str(self.root), env_file=None, target_cluster_dir=str(self.root),
            dest="dest", out=None, manifests_dir="m", context=None,
        )
        tests = [
            {"name": c, "targetCluster": c, "type": "locust"}
            for c in ("bench", "broken", "bench")
        ]

        def prepare(path, **_kwargs):
            context = os.environ["KUBECTL_CONTEXT"]
            path.write_text(context)
            if context == "broken":
                raise ValueError("unreachable target")
            return {"KUBECONFIG": str(path), "KUBECTL_CONTEXT": context}

        def check_target(*_args):
            self.assertEqual(self.snapshot.read_text(), "bench")
            return []

        with (
            mock.patch.dict(orchestrator.TYPES, {"locust": mock.Mock()}, clear=True),
            mock.patch.dict(os.environ),
            mock.patch("orchestrator.prepare_target_cluster", side_effect=prepare) as select,
            mock.patch("orchestrator.sweep_all_workloads", return_value=[]),
            mock.patch("orchestrator.teardown_test_workloads", side_effect=check_target) as cleanup,
            mock.patch("orchestrator.teardown_substrate"),
            mock.patch("orchestrator.deploy_substrate"),
            mock.patch("orchestrator.run_test", return_value=("complete", _cm())),
        ):
            results = orchestrator.run_tests(tests, args, "tag", 0, self.snapshot, {})
        self.assertEqual([result.status for result in results], ["complete", "config-error", "complete"])
        self.assertEqual(select.call_count, 3)
        self.assertEqual(cleanup.call_count, 4)

    def test_reused_env_file_validates_on_each_test(self):
        env_file = self.root / orchestrator.ENV_FILE_NAME
        valid = "KO_DOCKER_REPO=r/x\nKUBECTL_CONTEXT=bench\n"
        args = argparse.Namespace(
            substrate_dir=str(self.root), env_file=str(env_file), dest="dest", out=None, manifests_dir="m", context=None,
        )
        tests = [{"name": c, "targetCluster": c, "type": "locust"} for c in ("first", "second")]
        target = {"KUBECONFIG": str(self.snapshot), "KUBECTL_CONTEXT": "bench"}
        cases = [
            ("ATE_CONFIG=second.yaml\n", "ATE_CONFIG is not supported"),
            ("ATE_INSTALL_KIND=TRUE\n", "ATE_INSTALL_KIND must be true or false"),
        ]
        for extra, error in cases:
            with self.subTest(extra=extra.strip()):
                env_file.write_text(valid)

                def mutate_after_first(*_args, extra=extra, **_kwargs):
                    env_file.write_text(valid + extra)
                    return "complete", _cm()

                ttype = mock.Mock()
                with (
                    mock.patch.dict(orchestrator.TYPES, {"locust": ttype}, clear=True),
                    mock.patch.dict(os.environ),
                    mock.patch("orchestrator.prepare_target_cluster", return_value=target) as prepare,
                    mock.patch("orchestrator.sweep_all_workloads", return_value=[]),
                    mock.patch("orchestrator.teardown_test_workloads", return_value=[]) as cleanup,
                    mock.patch("orchestrator.deploy_substrate") as install,
                    mock.patch("orchestrator.teardown_substrate") as uninstall,
                    mock.patch("orchestrator.run_test", side_effect=mutate_after_first) as run_test,
                ):
                    results = orchestrator.run_tests(tests, args, "tag", 0, self.snapshot, {})
                self.assertEqual([result.status for result in results], ["complete", "config-error"])
                self.assertIn(error, results[1].failure_msg)
                prepare.assert_called_once_with(self.snapshot, configure_docker=False)
                self.assertEqual(cleanup.call_count, 2)
                self.assertEqual(uninstall.call_count, 2)
                self.assertEqual(install.call_count, 1)
                ttype.workloads.assert_called_once_with(tests[0])
                self.assertEqual(run_test.call_count, 1)


class RunMetadataTest(unittest.TestCase):
    def test_cluster_env(self):
        with mock.patch.dict(os.environ, CLUSTER_ENV, clear=True):
            self.assertEqual(
                orchestrator.run_metadata(),
                {"cluster_name": "c", "cluster_location": "l", "project_id": "p"},
            )

    def test_benchmark_metadata_is_merged(self):
        env = {**CLUSTER_ENV, "BENCHMARK_METADATA": '{"build_id": "1"}'}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertEqual(orchestrator.run_metadata()["build_id"], "1")

    def test_bad_benchmark_metadata(self):
        for bad in ("not json", "[1]", '"text"'):
            env = {**CLUSTER_ENV, "BENCHMARK_METADATA": bad}
            with self.subTest(bad=bad), mock.patch.dict(os.environ, env, clear=True), \
                 self.assertRaisesRegex(ValueError, "BENCHMARK_METADATA"):
                orchestrator.run_metadata()

    def submitted_args(self, ttype, flags=("--x",), dest="dest", **fields):
        """The extra args run_test hands to render_template for a test type."""

        class Rendered(Exception):
            pass

        fake = mock.Mock(job_tmpl=mock.Mock(return_value="t"), job_subs=mock.Mock(return_value={}))
        test = {"name": "n", "type": ttype, "duration": "1m", "flags": list(flags), **fields}
        with mock.patch.dict(orchestrator.TYPES, {ttype: fake}), \
             mock.patch.dict(os.environ, CLUSTER_ENV, clear=True), \
             mock.patch.object(orchestrator, "dataplane_metadata",
                               return_value={"kata_version": "4.3.1"}), \
             mock.patch.object(orchestrator, "render_template", side_effect=Rendered) as render, \
             self.assertRaises(Rendered):
            orchestrator.run_test(test, "img", dest, "abcdef0123", 1700000000)
        return render.call_args.args[2]

    def test_locust_job_gets_metadata(self):
        args = self.submitted_args("locust")
        self.assertEqual(args[:2], ["--x", "--metadata"])
        self.assertEqual(json.loads(args[2])["cluster_name"], "c")
        self.assertEqual(args[-2:], ["--dest", "dest"])

    def test_locust_job_gets_dataplane_metadata(self):
        args = self.submitted_args("locust")
        self.assertEqual(json.loads(args[2])["kata_version"], "4.3.1")

    def test_other_types_do_not(self):
        self.assertEqual(self.submitted_args("nighthawk-ingress"), ["--x", "--dest", "dest"])

    def test_dest_flag_omitted_when_unset_or_empty(self):
        for dest in (None, ""):
            with self.subTest(dest=dest):
                self.assertEqual(self.submitted_args("nighthawk-ingress", dest=dest), ["--x"])
                locust_args = self.submitted_args("locust", dest=dest)
                self.assertNotIn("--dest", locust_args)

    def test_test_metadata_is_merged_not_overridden(self):
        for own in (["--metadata", '{"cluster_name": "mine", "suite": "s"}'],
                    ['--metadata={"cluster_name": "mine", "suite": "s"}']):
            with self.subTest(own=own):
                args = self.submitted_args("locust", ["--x", *own, "--y"])
                # One merged --metadata, after the test's other flags.
                self.assertEqual(args.count("--metadata"), 1)
                self.assertFalse([a for a in args if a.startswith("--metadata=")])
                self.assertEqual(args[:3], ["--x", "--y", "--metadata"])
                md = json.loads(args[3])
                # Test keys win; run keys the test does not set are kept.
                self.assertEqual(md["cluster_name"], "mine")
                self.assertEqual(md["suite"], "s")
                self.assertEqual(md["project_id"], "p")

    def test_bad_test_metadata_fails_clearly(self):
        for own in (["--metadata", "not json"], ["--metadata=[1]"], ["--metadata"]):
            with self.subTest(own=own), \
                 self.assertRaisesRegex(ValueError, "test 'n': --metadata"):
                orchestrator.split_metadata_flag({"name": "n", "flags": own})

        # Caught by validation, before any cluster work.
        test = {"name": "n", "type": "locust", "targetCluster": "t",
                "file": "/app/tests/glutton.py", "duration": "1m", "users": 1,
                "flags": ["--metadata", "{bad"]}
        with self.assertRaisesRegex(ValueError, "not valid JSON"):
            orchestrator.validate_and_normalize_tests([test])

    def test_locust_job_gets_the_whole_test_entry(self):
        args = self.submitted_args("locust", observers=[{"name": "pprof"}])
        test = {"name": "n", "type": "locust", "duration": "1m", "flags": ["--x"], "observers": [{"name": "pprof"}]}
        self.assertEqual(json.loads(args[args.index("--test-entry") + 1]), test)

    def test_every_job_gets_the_invocation_run_ts(self):
        for ttype in orchestrator.TYPES:
            with self.subTest(ttype=ttype):
                tmpl = orchestrator.TYPES[ttype].job_tmpl(os.path.join(os.path.dirname(__file__), "manifests"))
                subs = {"JOB_NAME": "j", "IMAGE": "i", "TAG": "t", "NAME": "n", "RUN_TS": 1700000000}
                text = orchestrator.render_template(tmpl, subs)
                job = next(d for d in yaml.safe_load_all(text) if d and d.get("kind") == "Job")
                args = job["spec"]["template"]["spec"]["containers"][0]["args"]
                self.assertEqual(args[args.index("--run-ts") + 1], "1700000000")
                self.assertNotIn("--dest", args)

    def test_test_names_must_be_unique(self):
        test = {"name": "n", "type": "locust", "targetCluster": "t", "file": "f", "duration": "1m", "users": 1}
        with self.assertRaisesRegex(ValueError, "test names must be unique: n$"):
            orchestrator.validate_and_normalize_tests([test, dict(test)])

    def test_worker_memory_and_resources_conflict(self):
        test = {"name": "n", "type": "nighthawk-ingress", "targetCluster": "t", "workerCount": 1,
                "workerMemory": "8Gi", "workerResources": {"requests": {"cpu": "2"}}}
        with mock.patch.object(orchestrator.TYPES["nighthawk-ingress"], "validate"), \
                self.assertRaisesRegex(ValueError, "test 'n': set workerMemory or workerResources, not both"):
            orchestrator.validate_and_normalize_tests([test])

    def test_evaluations_only_on_locust(self):
        test = {"name": "n", "type": "nighthawk-ingress", "targetCluster": "t", "evaluations": [{"name": "e"}]}
        with mock.patch.object(orchestrator.TYPES["nighthawk-ingress"], "validate"), \
             self.assertRaisesRegex(ValueError, "test 'n': 'evaluations' is supported only for type locust"):
            orchestrator.validate_and_normalize_tests([test])

    def test_observers_only_on_locust(self):
        cases = [
            {
                "name": "n",
                "type": "nighthawk-ingress",
                "targetCluster": "t",
                "duration": "1m",
                "workerCount": 1,
                "nighthawk-ingress": {"envoyCpu": 2},
                "observers": [{"name": "cp", "type": "pprof"}],
            },
            {
                "name": "n",
                "type": "nighthawk-egress",
                "targetCluster": "t",
                "duration": "1m",
                "nighthawk-egress": {"mode": "mitm"},
                "observers": [{"name": "cp", "type": "pprof"}],
            },
        ]
        for test in cases:
            with (
                self.subTest(ttype=test["type"]),
                self.assertRaisesRegex(
                    ValueError, "test 'n': 'observers' is supported only for type locust"
                ),
            ):
                orchestrator.validate_and_normalize_tests([test])

    def test_locust_observers_shape_validated_via_orchestrator(self):
        base = {
            "name": "n",
            "type": "locust",
            "targetCluster": "t",
            "file": "/app/tests/glutton.py",
            "duration": "1m",
            "users": 1,
        }
        orchestrator.validate_and_normalize_tests([{**base, "observers": None}])
        orchestrator.validate_and_normalize_tests(
            [{**base, "observers": [{"name": "cp", "type": "pprof", "config": None}]}]
        )
        for bad in ("pprof", {"name": "cp"}, 123):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "'observers' must be a list"):
                orchestrator.validate_and_normalize_tests([{**base, "observers": bad}])
        bad_entries = [
            ([{"type": "pprof"}], r"observers\[0\]\.name must match"),
            ([{"name": "cp-1", "type": "pprof"}], r"observers\[0\]\.name must match"),
            ([{"name": "cp", "type": "pprof", "namespace": "x"}], r"observers\[0\] has unknown key 'namespace'"),
        ]
        for bad_obs, pattern in bad_entries:
            with self.subTest(bad_obs=bad_obs), self.assertRaisesRegex(ValueError, pattern):
                orchestrator.validate_and_normalize_tests([{**base, "observers": bad_obs}])

    def test_metadata_survives_yaml(self):
        md = json.dumps({"cluster_name": "c: d", "q": "\"'"})
        subs = {"JOB_NAME": "j", "IMAGE": "i", "TAG": "t", "NAME": "n", "RUN_TS": 1}
        subs.update(locust.job_subs({"file": "f", "duration": "1m", "users": 1}))
        text = orchestrator.render_template(RunnerSizingTest.TMPL, subs, ["--metadata", md])
        job = next(d for d in yaml.safe_load_all(text) if d and d.get("kind") == "Job")
        self.assertEqual(job["spec"]["template"]["spec"]["containers"][0]["args"][-1], md)

    def test_workload_config_survives_yaml(self):
        for wc in (
            {"sweperf_tasks": [{"template": "sweperf-django-11099", "steps": 15}]},
            {"sweperf_tasks": [{"template": "sweperf-django-11099", "steps": 15}], "note": "a'b"},
        ):
            subs = {"JOB_NAME": "j", "IMAGE": "i", "TAG": "t", "NAME": "n", "DEST": "d", "RUN_TS": 1}
            subs.update(locust.job_subs({"file": "f", "duration": "1m", "users": 1}, wc))
            for extra in ((), ("--max-wait-time", "5")):
                with self.subTest(wc=wc, extra=extra):
                    text = orchestrator.render_template(RunnerSizingTest.TMPL, subs, extra)
                    job = next(d for d in yaml.safe_load_all(text) if d and d.get("kind") == "Job")
                    env = {e["name"]: e["value"] for e in job["spec"]["template"]["spec"]["containers"][0]["env"]}
                    self.assertEqual(json.loads(env["WORKLOAD_CONFIG"]), wc)


class CheckWorkloadsTest(unittest.TestCase):
    def test_main_checks_workloads_before_any_cluster_work(self):
        entry = {"name": "t", "type": "locust", "targetCluster": "dev", "file": "/app/tests/glutton.py",
                 "duration": "1m", "users": 1}
        with tempfile.TemporaryDirectory() as tmp:
            tests_path = os.path.join(tmp, "tests.yaml")
            with open(tests_path, "w") as f:
                yaml.safe_dump({"tests": [entry]}, f)
            args = argparse.Namespace(tests=tests_path, test_name=None, branch="b", repo="r", substrate_dir=None,
                                      dest="gs://b/p", out=None, stats_query=None, target_cluster_dir=tmp, env_file=None, manifests_dir=tmp,
                                      junit_output=None, context=None, alarm_bells=[])
            with (
                mock.patch("orchestrator.parse_args", return_value=args),
                mock.patch("orchestrator.check_env_files"),
                mock.patch("orchestrator.wait_for_docker"),
                mock.patch("orchestrator.run"),
                mock.patch("orchestrator.os.chdir"),
                mock.patch.dict(os.environ),
                mock.patch.dict(orchestrator._ORIG_ENV),
                mock.patch("orchestrator.deploy_substrate") as deploy_substrate,
                mock.patch.object(locust, "check_workloads", side_effect=ValueError("bad stub")),
                self.assertRaises(SystemExit) as exit_,
            ):
                orchestrator.main()
        self.assertEqual(exit_.exception.code, "bad stub")
        deploy_substrate.assert_not_called()


class TeardownFailureTest(unittest.TestCase):
    @mock.patch("orchestrator.run_no_check")
    def test_a_failed_type_does_not_stop_the_others(self, _):
        from testtypes import nighthawk_ingress

        with (
            mock.patch.object(locust, "teardown_workloads", side_effect=RuntimeError("stuck")),
            mock.patch.object(nighthawk_ingress, "teardown_workloads") as ingress,
        ):
            failures = orchestrator.teardown_test_workloads(["locust", "nighthawk-ingress"])
        self.assertEqual(failures, ["tearing down locust workloads failed: stuck"])
        ingress.assert_called_once_with()

    def run_main(self, teardowns, sweeps=None):
        """Run main over two nighthawk-ingress tests. Each call to the
        type's teardown_workloads takes the next item of teardowns and
        raises it if it is an exception. Each workload sweep returns the
        next item of sweeps, or no failures. Returns the results and the
        run_test mock."""
        from testtypes import nighthawk_egress, nighthawk_ingress

        def entry(name):
            return {"name": name, "type": "nighthawk-ingress", "targetCluster": "dev", "duration": "30m",
                    "workerCount": 1, "nighthawk-ingress": {"envoyCpu": 2}}

        teardowns = iter(teardowns)

        def ingress_teardown():
            err = next(teardowns)
            if err:
                raise err

        with tempfile.TemporaryDirectory() as tmp:
            tests_path = os.path.join(tmp, "tests.yaml")
            with open(tests_path, "w") as f:
                yaml.safe_dump({"tests": [entry("first"), entry("second")]}, f)
            args = argparse.Namespace(tests=tests_path, test_name=None, branch="b", repo="r", substrate_dir=None,
                                      dest="gs://b/p", out=None, stats_query=None, target_cluster_dir=tmp, env_file=None, manifests_dir=tmp,
                                      junit_output=os.path.join(tmp, "junit.xml"), context=None, alarm_bells=[])
            with (
                mock.patch("orchestrator.parse_args", return_value=args),
                mock.patch("orchestrator.wait_for_docker"),
                mock.patch("orchestrator.run"),
                mock.patch("orchestrator.run_no_check"),
                mock.patch("orchestrator.os.chdir"),
                mock.patch.multiple("orchestrator", build_tag=mock.DEFAULT, check_env_files=mock.DEFAULT,
                                    apply_env_file=mock.DEFAULT, clear_env_file=mock.DEFAULT,
                                    parse_target_cluster_env=mock.DEFAULT),
                mock.patch.dict(os.environ),
                mock.patch("orchestrator.prepare_target_cluster",
                           return_value={"KUBECONFIG": "/config", "KUBECTL_CONTEXT": "bench"}),
                mock.patch("orchestrator.sweep_all_workloads", side_effect=sweeps, return_value=[]),
                mock.patch("orchestrator.deploy_substrate"),
                mock.patch("orchestrator.teardown_substrate"),
                mock.patch("orchestrator.run_test", return_value=("complete", _cm())) as run_test,
                mock.patch("orchestrator.write_junit_xml") as junit,
                mock.patch.multiple(
                    nighthawk_ingress,
                    check_workloads=mock.DEFAULT,
                    workloads=mock.DEFAULT,
                    uninstall_workloads=mock.DEFAULT,
                    build_image=mock.Mock(return_value="img"),
                    pre_test=mock.DEFAULT,
                ),
                mock.patch.object(nighthawk_ingress, "teardown_workloads", ingress_teardown),
                mock.patch.object(nighthawk_egress, "teardown_workloads"),
                self.assertRaises(SystemExit) as exit_,
            ):
                orchestrator.main()
        self.assertEqual(exit_.exception.code, 1)
        return [(item.name, item.status, item.failure_msg) for item in junit.call_args.args[1]], run_test

    def test_main_reports_the_test_failed_and_runs_the_next(self):
        # The first test's sweep, then its teardown fails.
        results, _ = self.run_main([None, RuntimeError("stuck"), None, None])
        self.assertEqual(
            results,
            [
                ("first", "error", "tearing down nighthawk-ingress workloads failed: stuck"),
                ("second", "complete", None),
            ],
        )

    def test_main_skips_the_test_when_the_sweep_fails(self):
        # The first test's sweep fails, so it has no teardown.
        results, run_test = self.run_main([RuntimeError("stuck"), None, None])
        self.assertEqual(
            results,
            [
                ("first", "sweep-error", "not run; tearing down nighthawk-ingress workloads failed: stuck"),
                ("second", "complete", None),
            ],
        )
        self.assertEqual(run_test.call_count, 1)

    def test_main_skips_the_test_when_the_workload_sweep_fails(self):
        results, run_test = self.run_main([None, None, None], sweeps=[["sweeping workload 'sweperf' failed: down"], []])
        self.assertEqual(
            results,
            [
                ("first", "sweep-error", "not run; sweeping workload 'sweperf' failed: down"),
                ("second", "complete", None),
            ],
        )
        self.assertEqual(run_test.call_count, 1)


class UninstallTestWorkloadsTest(unittest.TestCase):
    TEST = {"name": "t", "type": "locust"}

    def test_runs_the_type_hook_and_reports_no_failure(self):
        with mock.patch.object(locust, "uninstall_workloads") as hook:
            self.assertIsNone(orchestrator.uninstall_test_workloads(self.TEST))
        hook.assert_called_once_with(self.TEST)

    def test_failed_hook_returns_its_failure(self):
        with mock.patch.object(locust, "uninstall_workloads", side_effect=ValueError("bad stub")):
            self.assertEqual(orchestrator.uninstall_test_workloads(self.TEST), "uninstalling workloads failed: bad stub")

    def run_main(self, run_status, uninstall_error):
        """Run main for one nighthawk-ingress test whose run ends with
        run_status and whose uninstall raises uninstall_error (or nothing).
        Returns the exit code, the test's result row, and the order of the
        teardown calls."""
        entry = {
            "name": "ingress_2cpu",
            "type": "nighthawk-ingress",
            "targetCluster": "dev",
            "duration": "30m",
            "workerCount": 50,
            "nighthawk-ingress": {"envoyCpu": 2},
        }
        ttype = orchestrator.TYPES[entry["type"]]
        order = mock.Mock()
        order.uninstall.side_effect = uninstall_error
        order.sweep.return_value = []
        order.teardown_test_workloads.return_value = []
        with tempfile.TemporaryDirectory() as tmp:
            tests_path = os.path.join(tmp, "tests.yaml")
            with open(tests_path, "w") as f:
                yaml.safe_dump({"tests": [entry]}, f)
            args = argparse.Namespace(tests=tests_path, test_name=None, branch="b", repo="r", substrate_dir=None,
                                      dest="gs://b/p", out=None, stats_query=None, target_cluster_dir=tmp, env_file=None, manifests_dir=tmp,
                                      junit_output=os.path.join(tmp, "junit.xml"), context=None, alarm_bells=[])
            with (
                mock.patch("orchestrator.parse_args", return_value=args),
                mock.patch("orchestrator.wait_for_docker"),
                mock.patch("orchestrator.run"),
                mock.patch("orchestrator.run_no_check"),
                mock.patch("orchestrator.os.chdir"),
                mock.patch.multiple("orchestrator", build_tag=mock.DEFAULT, check_env_files=mock.DEFAULT,
                                    apply_env_file=mock.DEFAULT, clear_env_file=mock.DEFAULT,
                                    parse_target_cluster_env=mock.DEFAULT),
                mock.patch.dict(os.environ),
                mock.patch("orchestrator.prepare_target_cluster",
                           return_value={"KUBECONFIG": "/config", "KUBECTL_CONTEXT": "bench"}),
                mock.patch("orchestrator.sweep_all_workloads", order.sweep),
                mock.patch("orchestrator.deploy_substrate"),
                mock.patch("orchestrator.teardown_test_workloads", order.teardown_test_workloads),
                mock.patch("orchestrator.teardown_substrate", order.teardown_substrate),
                mock.patch("orchestrator.run_test", return_value=(run_status, _cm())),
                mock.patch("orchestrator.write_junit_xml") as junit,
                mock.patch.multiple(
                    ttype,
                    check_workloads=mock.DEFAULT,
                    workloads=mock.DEFAULT,
                    build_image=mock.Mock(return_value="img"),
                    pre_test=mock.DEFAULT,
                ),
                mock.patch.object(ttype, "uninstall_workloads", order.uninstall),
                self.assertRaises(SystemExit) as exit_,
            ):
                orchestrator.main()
        (item,) = junit.call_args.args[1]
        return exit_.exception.code, (item.status, item.failure_msg), [c[0] for c in order.mock_calls]

    def test_failed_uninstall(self):
        stuck = "uninstalling workloads failed: template stuck"
        for run_status, want in (
            ("complete", ("error", stuck)),
            ("failed", ("failed", f"Test finished with status: failed; {stuck}")),
        ):
            with self.subTest(run_status=run_status):
                code, result, order = self.run_main(run_status, RuntimeError("template stuck"))
                self.assertEqual(code, 1)
                self.assertEqual(result, want)
                # The start-of-run sweep, then the retry after the uninstall
                # and before the control plane goes.
                self.assertEqual(
                    order,
                    ["sweep", "teardown_test_workloads", "teardown_substrate",
                     "uninstall", "sweep", "teardown_test_workloads", "teardown_substrate"],
                )

    def test_clean_uninstall_does_not_sweep_again(self):
        code, result, order = self.run_main("complete", None)
        self.assertEqual((code, result), (0, ("complete", None)))
        self.assertEqual(
            order,
            ["sweep", "teardown_test_workloads", "teardown_substrate",
             "uninstall", "teardown_test_workloads", "teardown_substrate"],
        )


class AlertingIntegrationTest(unittest.TestCase):
    def test_run_test_reads_and_deletes_configmap_for_all_types(self):
        fake = mock.Mock(job_tmpl=mock.Mock(return_value="t"), job_subs=mock.Mock(return_value={}))
        locust_test = {"name": "n", "type": "locust", "duration": "1m", "flags": []}
        events: list[str] = []

        def fake_read_cm(name):
            events.append(f"read_cm:{name}")
            if name == "job-3":
                return _cm({"converged": True})
            return _cm({"locust_exit_code": 0, "stats_generated": True, "alerts": []})

        def fake_run_no_check(cmd):
            if cmd[:3] == ["kubectl", "delete", "job"]:
                events.append(f"del_job:{cmd[3]}")
            elif cmd[:3] == ["kubectl", "delete", "configmap"]:
                if "-l" in cmd:
                    events.append("sweep_cm")
                else:
                    events.append(f"del_cm:{cmd[3]}")

        with mock.patch.dict(orchestrator.TYPES, {"locust": fake}), \
             mock.patch.dict(os.environ, CLUSTER_ENV, clear=True), \
             mock.patch.object(orchestrator, "job_name", return_value="job-1"), \
             mock.patch.object(orchestrator, "render_template", return_value="manifest"), \
             mock.patch.object(orchestrator, "wait_for_no_active_runners", side_effect=lambda: events.append("wait_idle")), \
             mock.patch.object(orchestrator.subprocess, "run"), \
             mock.patch.object(orchestrator, "wait_for_job", return_value="complete"), \
             mock.patch.object(orchestrator, "run_no_check", side_effect=fake_run_no_check), \
             mock.patch.object(orchestrator, "read_status_configmap", side_effect=fake_read_cm):
            status, data = orchestrator.run_test(locust_test, "img", "dest", "abcdef0", 1700000000)

        self.assertEqual(status, "complete")
        self.assertEqual(data, _cm({"locust_exit_code": 0, "stats_generated": True, "alerts": []}))
        self.assertEqual(events, ["wait_idle", "sweep_cm", "read_cm:job-1", "del_job:job-1", "del_cm:job-1"])

        # Cleanup runs in finally even when wait_for_job raises.
        events.clear()
        with mock.patch.dict(orchestrator.TYPES, {"locust": fake}), \
             mock.patch.dict(os.environ, CLUSTER_ENV, clear=True), \
             mock.patch.object(orchestrator, "job_name", return_value="job-2"), \
             mock.patch.object(orchestrator, "render_template", return_value="manifest"), \
             mock.patch.object(orchestrator, "wait_for_no_active_runners", side_effect=lambda: events.append("wait_idle")), \
             mock.patch.object(orchestrator.subprocess, "run"), \
             mock.patch.object(orchestrator, "wait_for_job", side_effect=RuntimeError("boom")), \
             mock.patch.object(orchestrator, "run_no_check", side_effect=fake_run_no_check), \
             self.assertRaises(RuntimeError):
            orchestrator.run_test(locust_test, "img", "dest", "abcdef0", 1700000000)
        self.assertEqual(events, ["wait_idle", "sweep_cm", "del_job:job-2", "del_cm:job-2"])

        # Non-locust test types also run ConfigMap sweep, reads, and deletes.
        events.clear()
        nh_test = {"name": "nh", "type": "nighthawk-ingress", "duration": "1m"}
        with mock.patch.dict(orchestrator.TYPES, {"nighthawk-ingress": fake}), \
             mock.patch.dict(os.environ, CLUSTER_ENV, clear=True), \
             mock.patch.object(orchestrator, "job_name", return_value="job-3"), \
             mock.patch.object(orchestrator, "render_template", return_value="manifest"), \
             mock.patch.object(orchestrator, "wait_for_no_active_runners", side_effect=lambda: events.append("wait_idle")), \
             mock.patch.object(orchestrator.subprocess, "run"), \
             mock.patch.object(orchestrator, "wait_for_job", return_value="complete"), \
             mock.patch.object(orchestrator, "run_no_check", side_effect=fake_run_no_check), \
             mock.patch.object(orchestrator, "read_status_configmap", side_effect=fake_read_cm):
            status, data = orchestrator.run_test(nh_test, "img", "dest", "abcdef0", 1700000000)
        self.assertEqual((status, data), ("complete", _cm({"converged": True})))
        self.assertEqual(events, ["wait_idle", "sweep_cm", "read_cm:job-3", "del_job:job-3", "del_cm:job-3"])

    def _run_main(
        self,
        status_data=None,
        context=None,
        entries=None,
        run_test_side_effect=None,
        out_dir=None,
        dest="gs://b/p",
        stats_query=None,
        write_run_output_side_effect=None,
        deploy_substrate_side_effect=None,
    ):
        if entries is None:
            entries = [{
                "name": "t1",
                "type": "locust",
                "targetCluster": "dev",
                "file": "/app/tests/glutton.py",
                "duration": "1m",
                "users": 1,
            }]
        order: list[str] = []
        with tempfile.TemporaryDirectory() as tmp:
            tests_path = os.path.join(tmp, "tests.yaml")
            junit_path = os.path.join(tmp, "junit.xml")
            with open(tests_path, "w") as f:
                yaml.safe_dump({"tests": entries}, f)
            args = argparse.Namespace(
                tests=tests_path,
                test_name=None,
                branch="b",
                repo="r",
                substrate_dir=None,
                dest=dest,
                out=out_dir,
                stats_query=stats_query,
                target_cluster_dir=tmp,
                env_file=None,
                manifests_dir=tmp,
                junit_output=junit_path,
                context=context,
                alarm_bells=[],
            )
            orig_dispatch = orchestrator.dispatch_alerts
            orig_write_run_output = orchestrator.write_run_output

            def tracked_dispatch(*a, **kw):
                order.append("dispatch")
                return orig_dispatch(*a, **kw)

            def tracked_write_run_output(*a, **kw):
                order.append("write_out")
                if write_run_output_side_effect is not None:
                    if isinstance(write_run_output_side_effect, BaseException):
                        raise write_run_output_side_effect
                    return write_run_output_side_effect(*a, **kw)
                return orig_write_run_output(*a, **kw)

            cm_val = _cm(status_data) if isinstance(status_data, dict) else status_data
            run_test_kwargs = (
                {"side_effect": run_test_side_effect}
                if run_test_side_effect is not None
                else {"return_value": ("complete", cm_val)}
            )
            out = io.StringIO()
            with (
                mock.patch("orchestrator.os.chdir"),
                mock.patch.multiple(
                    "orchestrator",
                    parse_args=mock.Mock(return_value=args),
                    wait_for_docker=mock.DEFAULT,
                    run=mock.DEFAULT,
                    run_no_check=mock.DEFAULT,
                    build_tag=mock.Mock(return_value="abc1234"),
                    check_env_files=mock.DEFAULT,
                    apply_env_file=mock.DEFAULT,
                    clear_env_file=mock.DEFAULT,
                    parse_target_cluster_env=mock.DEFAULT,
                    prepare_target_cluster=mock.Mock(
                        return_value={"KUBECONFIG": "/config", "KUBECTL_CONTEXT": "bench"}
                    ),
                    sweep_all_workloads=mock.Mock(return_value=[]),
                    deploy_substrate=mock.Mock(side_effect=deploy_substrate_side_effect),
                ),
                mock.patch.dict(os.environ),
                mock.patch.dict(orchestrator._ORIG_ENV),
                mock.patch("orchestrator.teardown_test_workloads", side_effect=lambda *_: order.append("teardown_wl") or []),
                mock.patch("orchestrator.teardown_substrate", side_effect=lambda *_: order.append("teardown_sub")),
                mock.patch("orchestrator.run_test", **run_test_kwargs),
                mock.patch("orchestrator.write_run_output", side_effect=tracked_write_run_output),
                mock.patch("orchestrator.dispatch_alerts", side_effect=tracked_dispatch),
                contextlib.ExitStack() as stack,
                contextlib.redirect_stdout(out),
                self.assertRaises(SystemExit) as exit_,
            ):
                for tt in {orchestrator.test_type(e) for e in entries}:
                    tmod = orchestrator.TYPES[tt]
                    stack.enter_context(mock.patch.object(tmod, "check_workloads"))
                    stack.enter_context(mock.patch.object(tmod, "build_image", return_value="img"))
                    stack.enter_context(mock.patch.object(tmod, "pre_test"))
                    stack.enter_context(mock.patch.object(tmod, "workloads"))
                    stack.enter_context(mock.patch.object(tmod, "uninstall_workloads"))
                orchestrator.main()
            xml_text = Path(junit_path).read_text() if Path(junit_path).exists() else ""
        return exit_.exception.code, xml_text, order, out.getvalue()

    def test_main_alert_dispatch_contexts_and_teardown_order(self):
        fired_specific = {
            "alerts": [{
                "evaluation": "ev",
                "condition": "c1",
                "status": "fail",
                "action": "exit_err",
                "message": "ratio=0.5 > 0.01",
                "contexts": ["Nightly"],
                "config": {},
            }],
        }
        # Matching context fails and writes failure to JUnit after teardown.
        code, xml_text, order, _ = self._run_main(fired_specific, context="Nightly")
        self.assertEqual(code, 1)
        failure = ET.fromstring(xml_text).find("./testcase/failure")
        self.assertIsNotNone(failure)
        self.assertIn("ratio=0.5 > 0.01", failure.attrib["message"])
        # Sweep teardown runs once before test, then post-test teardown runs before dispatch.
        self.assertEqual(order[-3:], ["teardown_wl", "teardown_sub", "dispatch"])

        # Unmatched context passes.
        code, xml_text, _, _ = self._run_main(fired_specific, context="BuildPrep")
        self.assertEqual(code, 0)
        self.assertIsNone(ET.fromstring(xml_text).find("./testcase/failure"))

        # Wildcard context matches omitted --context.
        fired_wild = {
            "alerts": [{
                "evaluation": "ev",
                "condition": "c1",
                "status": "fail",
                "action": "exit_err",
                "message": "boom",
                "contexts": ["*"],
                "config": {},
            }],
        }
        code, _, _, _ = self._run_main(fired_wild, context=None)
        self.assertEqual(code, 1)

        # Missing ConfigMap on completed locust job fails loudly.
        code, xml_text, _, _ = self._run_main(None, context=None)
        self.assertEqual(code, 1)
        failure = ET.fromstring(xml_text).find("./testcase/failure")
        self.assertIn("results ConfigMap", failure.attrib["message"])

    def test_main_non_locust_status_configmap_missing_and_present_without_alerts(self):
        nh_entries = [{
            "name": "ingress_2cpu",
            "type": "nighthawk-ingress",
            "targetCluster": "dev",
            "duration": "30m",
            "workerCount": 10,
            "nighthawk-ingress": {"envoyCpu": 2},
        }]
        code, xml_text, _, out = self._run_main(None, entries=nh_entries)
        self.assertEqual(code, 1)
        self.assertIn("ingress_2cpu: missing-status", out)
        failure = ET.fromstring(xml_text).find("./testcase/failure")
        self.assertIsNotNone(failure)
        self.assertIn("results ConfigMap", failure.attrib["message"])

        code, xml_text, _, out = self._run_main({"converged": True}, entries=nh_entries)
        self.assertEqual(code, 0)
        self.assertIn("ingress_2cpu: complete", out)
        self.assertIsNone(ET.fromstring(xml_text).find("./testcase/failure"))

    def test_log_alert_validation_warnings_logs_without_raising(self):
        tests = [{
            "name": "t1",
            "evaluations": [{
                "name": "e",
                "conditions": [{
                    "name": "c",
                    "alerts": [{"action": "nope"}, {"action": "exit_err"}],
                }],
            }],
        }]
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            orchestrator.log_alert_validation_warnings(tests, {"exit_err": object()})
        self.assertIn("unregistered action 'nope'", out.getvalue())

    def test_read_status_configmap_handles_valid_and_malformed_inputs(self):
        def cp(rc, stdout="", stderr=""):
            return subprocess.CompletedProcess(args=[], returncode=rc, stdout=stdout, stderr=stderr)

        raw_status = '{\n  "alerts":  [],\n  "stats_generated": true\n}\n'
        with mock.patch("orchestrator.subprocess.run", return_value=cp(0, json.dumps({
            "data": {"status.json": raw_status, "stats.jsonl": '{"metric": "m"}\n'}
        }))):
            self.assertEqual(
                orchestrator.read_status_configmap("cm-ok"),
                orchestrator.ConfigMapData(
                    status={"alerts": [], "stats_generated": True},
                    raw_status=raw_status,
                    stats_jsonl='{"metric": "m"}\n',
                ),
            )

        with mock.patch("orchestrator.subprocess.run", return_value=cp(0, json.dumps({
            "data": {"status.json": raw_status}
        }))):
            self.assertEqual(
                orchestrator.read_status_configmap("cm-no-stats"),
                orchestrator.ConfigMapData(
                    status={"alerts": [], "stats_generated": True},
                    raw_status=raw_status,
                    stats_jsonl=None,
                ),
            )

        with contextlib.redirect_stdout(io.StringIO()):
            with mock.patch("orchestrator.subprocess.run", return_value=cp(1, stderr="not found")):
                self.assertIsNone(orchestrator.read_status_configmap("cm-missing"))
            with mock.patch("orchestrator.subprocess.run", return_value=cp(0, json.dumps({"data": {}}))):
                self.assertIsNone(orchestrator.read_status_configmap("cm-no-key"))
            with mock.patch("orchestrator.subprocess.run", return_value=cp(0, json.dumps({
                "data": {"status.json": "[]"}
            }))):
                self.assertIsNone(orchestrator.read_status_configmap("cm-list"))
            with mock.patch("orchestrator.subprocess.run", return_value=cp(0, json.dumps({
                "data": {"status.json": "{bad"}
            }))), self.assertRaises(json.JSONDecodeError):
                orchestrator.read_status_configmap("cm-bad-json")

    def test_main_multi_test_continues_after_alert_failure_and_prints_summary_details(self):
        entries = [
            {
                "name": "t1",
                "type": "locust",
                "targetCluster": "dev",
                "file": "/app/tests/glutton.py",
                "duration": "1m",
                "users": 1,
            },
            {
                "name": "t2",
                "type": "locust",
                "targetCluster": "dev",
                "file": "/app/tests/glutton.py",
                "duration": "1m",
                "users": 1,
            },
        ]
        fired = {
            "alerts": [{
                "evaluation": "ev",
                "condition": "c1",
                "status": "fail",
                "action": "exit_err",
                "message": "t1 boom",
                "contexts": ["*"],
                "config": {},
            }],
        }
        code, xml_text, _, summary_out = self._run_main(
            entries=entries,
            dest=None,
            run_test_side_effect=[
                ("complete", _cm(fired, stats_jsonl='{"metric": "m1", "measurements": {"v": 1}}\n')),
                ("complete", _cm({"alerts": []}, stats_jsonl='{"metric": "m2", "measurements": {"v": 2}}\n')),
            ],
        )
        root = ET.fromstring(xml_text)

        self.assertEqual(code, 1)
        self.assertIn("=== summary ===", summary_out)
        self.assertIn("=== details ===", summary_out)
        summary_section, details_section = summary_out.split("=== summary ===", 1)[1].split("=== details ===", 1)
        self.assertIn("t1: alert-failed", summary_section)
        self.assertIn("Alerts failed: ev/c1 (exit_err): t1 boom", summary_section)
        self.assertIn("t2: complete", summary_section)
        self.assertNotIn("    m1\n", summary_section)
        self.assertNotIn("    m2\n", summary_section)
        self.assertIn("    m1\n", details_section)
        self.assertIn("    m2\n", details_section)
        cases = {tc.attrib["name"]: tc for tc in root.findall("./testcase")}
        self.assertEqual(set(cases), {"t1", "t2"})
        self.assertIsNotNone(cases["t1"].find("failure"))
        self.assertIsNone(cases["t2"].find("failure"))

    def test_evaluation_error_fails_only_when_test_has_matching_alert(self):
        def entry_with_alerts(alerts):
            return [{
                "name": "t1",
                "type": "locust",
                "targetCluster": "dev",
                "file": "/app/tests/glutton.py",
                "duration": "1m",
                "users": 1,
                "evaluations": [{
                    "name": "ev",
                    "conditions": [{"name": "c", "cel": "true", "alerts": alerts}],
                }],
            }]

        err_status = {"alerts": [], "evaluation_error": "config: bad cel"}

        # Matching named context fails with evaluation-error.
        code, xml_text, _, out = self._run_main(
            status_data=err_status,
            context="BuildPrep",
            entries=entry_with_alerts([{"action": "exit_err", "message": "m", "contexts": ["BuildPrep"]}]),
        )
        self.assertEqual(code, 1)
        self.assertIn("t1: evaluation-error", out)
        self.assertIn("Evaluation error: config: bad cel", out)
        self.assertIn("Evaluation error: config: bad cel", ET.fromstring(xml_text).find("./testcase/failure").attrib["message"])

        # Default omitted contexts (["*"]) also matches when --context is omitted.
        code, _, _, out = self._run_main(
            status_data=err_status,
            context=None,
            entries=entry_with_alerts([{"action": "exit_err", "message": "m"}]),
        )
        self.assertEqual(code, 1)
        self.assertIn("t1: evaluation-error", out)

        # Alerts only for another context stay warning-only and exit 0.
        code, xml_text, _, out = self._run_main(
            status_data=err_status,
            context="BuildPrep",
            entries=entry_with_alerts([{"action": "exit_err", "message": "m", "contexts": ["Nightly"]}]),
        )
        self.assertEqual(code, 0)
        self.assertIn("Warning: evaluations failed to run for t1: config: bad cel", out)
        self.assertIn("t1: complete", out)
        self.assertIsNone(ET.fromstring(xml_text).find("./testcase/failure"))

        # Passive evaluation with no alerts stays warning-only and exit 0.
        code, xml_text, _, out = self._run_main(
            status_data=err_status,
            context=None,
            entries=entry_with_alerts([]),
        )
        self.assertEqual(code, 0)
        self.assertIn("Warning: evaluations failed to run for t1: config: bad cel", out)
        self.assertIsNone(ET.fromstring(xml_text).find("./testcase/failure"))

        # Malformed alert shapes fail closed with evaluation-error.
        malformed_cases = [
            ("scalar contexts Nightly", [{"action": "exit_err", "message": "m", "contexts": "Nightly"}]),
            ("scalar contexts *", [{"action": "exit_err", "message": "m", "contexts": "*"}]),
            ("mapping alerts", {"action": "exit_err", "message": "m"}),
            ("empty contexts list", [{"action": "exit_err", "message": "m", "contexts": []}]),
            ("empty context string", [{"action": "exit_err", "message": "m", "contexts": [""]}]),
            ("whitespace-padded context", [{"action": "exit_err", "message": "m", "contexts": [" Nightly"]}]),
        ]
        for label, alerts_cfg in malformed_cases:
            with self.subTest(label=label):
                code, xml_text, _, out = self._run_main(
                    status_data=err_status,
                    context="Nightly",
                    entries=entry_with_alerts(alerts_cfg),
                )
                self.assertEqual(code, 1)
                self.assertIn("t1: evaluation-error", out)
                self.assertIn("Evaluation error: config: bad cel", out)
                self.assertIn(
                    "Evaluation error: config: bad cel",
                    ET.fromstring(xml_text).find("./testcase/failure").attrib["message"],
                )

        # Malformed conditions containers fail closed as matching.
        self.assertTrue(
            orchestrator.has_matching_alert(
                {"name": "t1", "evaluations": [{"name": "ev", "conditions": {"c1": {"alerts": []}}}]},
                "Nightly",
            )
        )

    def test_out_writes_byte_identical_status_and_stats_only(self):
        raw_status = '{\n  "alerts":  [],\n  "custom_spacing": 1\n}\n'
        stats = '{"metric": "trial_summary"}\n'
        cm = _cm({"alerts": [], "custom_spacing": 1}, stats_jsonl=stats, raw_status=raw_status)
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "out"
            with mock.patch("orchestrator.time.time", return_value=1791763199):
                code, _, order, _ = self._run_main(cm, out_dir=str(out_dir), dest=None)
            self.assertEqual(code, 0)
            self.assertEqual(order[-4:], ["write_out", "teardown_wl", "teardown_sub", "dispatch"])
            run_dir = out_dir / "runs/t1/run_date=2026-10-11/run_ts=1791763199/run_tag=abc1234"
            self.assertEqual(sorted(p.name for p in run_dir.iterdir()), ["stats.jsonl", "status.json"])
            self.assertEqual((run_dir / "status.json").read_bytes(), raw_status.encode("utf-8"))
            self.assertEqual((run_dir / "stats.jsonl").read_text(encoding="utf-8"), stats)

    def test_without_out_writes_nothing(self):
        code, _, order, _ = self._run_main(_cm({"alerts": []}, stats_jsonl='{"m":1}\n'), out_dir=None, dest=None)
        self.assertEqual(code, 0)
        self.assertNotIn("write_out", order)

    def test_failed_out_write_fails_test_and_keeps_alerts(self):
        cm = _cm({
            "alerts": [{
                "evaluation": "ev",
                "condition": "c1",
                "status": "fail",
                "action": "exit_err",
                "message": "alert fired",
                "contexts": ["*"],
                "config": {},
            }],
        })
        with tempfile.TemporaryDirectory() as tmp:
            code, xml_text, order, summary = self._run_main(
                cm,
                out_dir=tmp,
                dest=None,
                write_run_output_side_effect=OSError("disk full"),
            )
        self.assertEqual(code, 1)
        self.assertIn("dispatch", order)
        self.assertIn("t1: error", summary)
        self.assertIn("writing output failed: disk full", summary)
        self.assertIn("Alerts failed: ev/c1 (exit_err): alert fired", summary)
        failure = ET.fromstring(xml_text).find("./testcase/failure")
        self.assertIn("writing output failed: disk full", failure.attrib["message"])

    def test_failed_run_without_configmap_writes_nothing_and_keeps_single_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "out"
            code, xml_text, _, summary = self._run_main(
                run_test_side_effect=[("failed", None)],
                out_dir=str(out_dir),
                dest=None,
            )
            self.assertEqual(code, 1)
            self.assertEqual(list(out_dir.iterdir()), [])
            self.assertIn("t1: failed", summary)
            self.assertIn("Test finished with status: failed", summary)
            self.assertNotIn("writing output failed", summary)
            failure = ET.fromstring(xml_text).find("./testcase/failure")
            self.assertEqual(failure.attrib["message"], "Test finished with status: failed")

    def test_main_prints_summary_and_still_writes_junit_on_bad_stats(self):
        stats = (
            "{bad json\n"
            '{"metric": "nighthawk_testing", "measurements": {"slo_max_rps": 750.0, "dropped": null}}\n'
        )
        cm = _cm({"alerts": []}, stats_jsonl=stats)
        code, xml_text, _, out = self._run_main(cm, out_dir=None, dest=None)
        self.assertEqual(code, 0)
        self.assertIn("=== summary ===", out)
        self.assertIn("=== details ===", out)
        self.assertIn("t1: complete", out)
        self.assertIn("tag=abc1234", out)
        self.assertIn("warning: stats.jsonl line 1 is not valid JSON", out)
        self.assertIn("nighthawk_testing", out)
        self.assertIn("slo_max_rps: 750.0", out)
        self.assertNotIn("dropped", out)
        self.assertIsNotNone(ET.fromstring(xml_text).find("./testcase"))

        code_dest, _, _, out_dest = self._run_main(cm, out_dir=None, dest="gs://b/p/")
        self.assertEqual(code_dest, 0)
        self.assertIn("=== details ===", out_dest)
        self.assertIn("uri: gs://b/p/runs/t1/", out_dest)
        self.assertNotIn("nighthawk_testing", out_dest)

    def test_main_stats_query_filters_output_and_keeps_out_raw(self):
        require_jq(self)
        row_a = json.dumps({"metric": "ResumeActor", "measurements": {"p50": "12", "p99": "45"}})
        row_b = json.dumps({"metric": "SuspendActor", "measurements": {"p50": "5"}})
        stats = f"{row_a}\n{row_b}\n"
        cm = _cm({"alerts": []}, stats_jsonl=stats)
        query = 'select(.metric == "ResumeActor") | {metric, p99: .measurements.p99}'

        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "out"
            with mock.patch("orchestrator.time.time", return_value=1791763199):
                code, _, _, out = self._run_main(
                    cm, out_dir=str(out_dir), dest=None, stats_query=query,
                )
            self.assertEqual(code, 0)
            self.assertIn('      "metric": "ResumeActor",', out)
            self.assertIn('      "p99": "45"', out)
            self.assertNotIn("SuspendActor", out)
            run_dir = out_dir / "runs/t1/run_date=2026-10-11/run_ts=1791763199/run_tag=abc1234"
            self.assertEqual((run_dir / "stats.jsonl").read_text(encoding="utf-8"), stats)

        # Setting --stats-query also prints queried results when --dest is set.
        code_dest, _, _, out_dest = self._run_main(
            cm, out_dir=None, dest="gs://b/p/", stats_query=query,
        )
        self.assertEqual(code_dest, 0)
        self.assertIn("uri: gs://b/p/runs/t1/", out_dest)
        self.assertIn('      "metric": "ResumeActor",', out_dest)
        self.assertNotIn("SuspendActor", out_dest)

    def test_main_pre_run_failure_omits_uri_and_stats_not_returned(self):
        for label, query in (("without stats_query", None), ("with stats_query", ".")):
            with self.subTest(label=label):
                if query is not None:
                    require_jq(self)
                code, _, _, out = self._run_main(
                    None,
                    out_dir=None,
                    dest="gs://b/p",
                    stats_query=query,
                    deploy_substrate_side_effect=RuntimeError("deploy boom"),
                )
                self.assertEqual(code, 1)
                self.assertIn("t1: error", out)
                self.assertIn("deploy boom", out)
                self.assertNotIn("uri:", out)
                self.assertNotIn("stats.jsonl not returned", out)


class NighthawkIngressWorkloadsTest(unittest.TestCase):
    ENTRY = {
        "name": "ingress_2cpu",
        "type": "nighthawk-ingress",
        "targetCluster": "dev",
        "duration": "30m",
        "workerCount": 50,
        "nighthawk-ingress": {"envoyCpu": 2},
    }

    def setUp(self):
        cwd = os.getcwd()
        os.chdir(Path(__file__).resolve().parents[2])
        self.addCleanup(os.chdir, cwd)

    def test_workloads_installs_workers_then_glutton(self):
        order = []
        test = {**self.ENTRY, "actorMemory": "512Mi", "actorCPU": "500m", "workerWaitTimeout": "600"}
        want_cfg = {"actorMemory": "512Mi", "actorCPU": "500m", "workerWaitTimeout": 600}
        with (
            mock.patch("workers.install", side_effect=lambda t: order.append(("workers.install", t))),
            mock.patch("workloads.glutton.install", side_effect=lambda c: order.append(("glutton.install", c))),
            mock.patch("workloads.glutton.uninstall", side_effect=lambda c: order.append(("glutton.uninstall", c))),
        ):
            orchestrator.TYPES["nighthawk-ingress"].workloads(test)
            orchestrator.TYPES["nighthawk-ingress"].uninstall_workloads(test)
        self.assertEqual(
            order,
            [
                ("workers.install", test),
                ("glutton.install", want_cfg),
                ("glutton.uninstall", want_cfg),
            ],
        )

    def test_invalid_sizing_fails_before_workers(self):
        bad = {**self.ENTRY, "actorMemory": "not-a-size"}
        with mock.patch("workers.install") as pool, self.assertRaisesRegex(ValueError, "glutton: "):
            orchestrator.TYPES["nighthawk-ingress"].workloads(bad)
        pool.assert_not_called()
        with self.assertRaisesRegex(ValueError, "nighthawk-ingress test 'ingress_2cpu': glutton: "):
            orchestrator.TYPES["nighthawk-ingress"].check_workloads(bad)


class DataplaneMetadataTest(unittest.TestCase):
    def test_microvm_versions_reads_the_checkout(self):
        root = Path(__file__).resolve().parents[2]
        versions = orchestrator.microvm_versions(str(root))
        self.assertRegex(versions["kata_version"], r"^\d+\.\d+")
        self.assertRegex(versions["cloud_hypervisor_version"], r"^v\d+")

    def test_gvisor_has_no_microvm_versions(self):
        self.assertEqual(orchestrator.dataplane_metadata({"sandboxClass": "gvisor"}), {})


class RunPathAndOutDirTest(unittest.TestCase):
    def test_run_relpath_uses_utc_date_and_run_uri_strips_trailing_slash(self):
        # 2026-10-11T23:59:59Z is 2026-10-12 in UTC+9.
        pre_midnight_utc = int(datetime(2026, 10, 11, 23, 59, 59, tzinfo=timezone.utc).timestamp())
        with mock.patch.dict(os.environ, {"TZ": "Asia/Tokyo"}):
            if hasattr(orchestrator.time, "tzset"):
                orchestrator.time.tzset()
            rel = orchestrator.run_relpath("t1", pre_midnight_utc, "tag1")
        if hasattr(orchestrator.time, "tzset"):
            orchestrator.time.tzset()
        self.assertEqual(
            rel,
            f"runs/t1/run_date=2026-10-11/run_ts={pre_midnight_utc}/run_tag=tag1",
        )
        cases = [
            ("none", None, None),
            ("empty", "", None),
            ("gcs", "gs://b/p", f"gs://b/p/{rel}"),
            ("trailing slash", "gs://b/p/", f"gs://b/p/{rel}"),
            ("local trailing slash", "/tmp/res///", f"/tmp/res/{rel}"),
        ]
        for label, dest, want in cases:
            with self.subTest(label=label):
                self.assertEqual(orchestrator.run_uri(dest, "t1", pre_midnight_utc, "tag1"), want)

    def test_out_dir_created_at_startup_before_docker_and_fails_fast(self):
        for label, is_readonly_dir in (("regular file", False), ("read-only dir", True)):
            with self.subTest(label=label), tempfile.TemporaryDirectory() as tmp:
                bad_out = Path(tmp) / "bad-out"
                if is_readonly_dir:
                    bad_out.mkdir()
                else:
                    bad_out.write_text("file")
                tests_path = Path(tmp) / "tests.yaml"
                tests_path.write_text(yaml.safe_dump({"tests": []}))
                args = argparse.Namespace(
                    tests=str(tests_path), test_name=[], branch="b", repo="r", substrate_dir=None,
                    dest=None, out=str(bad_out), stats_query=None, target_cluster_dir=tmp, env_file=None,
                    manifests_dir=tmp, junit_output=None, context=None, alarm_bells=[],
                )
                with (
                    mock.patch("orchestrator.parse_args", return_value=args),
                    mock.patch("orchestrator.wait_for_docker") as wait_docker,
                    mock.patch("orchestrator.run_metadata", return_value={}),
                    contextlib.ExitStack() as stack,
                    self.assertRaises(SystemExit) as exit_,
                ):
                    if is_readonly_dir:
                        stack.enter_context(
                            mock.patch.object(
                                orchestrator.tempfile,
                                "TemporaryFile",
                                side_effect=PermissionError("read-only"),
                            )
                        )
                    orchestrator.main()
                self.assertIn("--out", str(exit_.exception.code))
                wait_docker.assert_not_called()

    def test_invalid_stats_query_fails_before_docker(self):
        cases = [
            ("empty query", "", None, "invalid --stats-query"),
            ("syntax error", "select(", None, "invalid --stats-query"),
            ("missing jq", ".", FileNotFoundError("jq"), "--stats-query requires jq on PATH"),
        ]
        for label, query, run_err, want_msg in cases:
            with self.subTest(label=label), tempfile.TemporaryDirectory() as tmp:
                if run_err is None:
                    require_jq(self)
                tests_path = Path(tmp) / "tests.yaml"
                tests_path.write_text(yaml.safe_dump({"tests": []}))
                args = argparse.Namespace(
                    tests=str(tests_path), test_name=[], branch="b", repo="r", substrate_dir=None,
                    dest=None, out=None, stats_query=query, target_cluster_dir=tmp, env_file=None,
                    manifests_dir=tmp, junit_output=None, context=None, alarm_bells=[],
                )
                with (
                    mock.patch("orchestrator.parse_args", return_value=args),
                    mock.patch("orchestrator.wait_for_docker") as wait_docker,
                    mock.patch("orchestrator.run_metadata", return_value={}),
                    contextlib.ExitStack() as stack,
                    self.assertRaises(SystemExit) as exit_,
                ):
                    if run_err is not None:
                        stack.enter_context(
                            mock.patch("summary.subprocess.run", side_effect=run_err)
                        )
                    orchestrator.main()
                self.assertIn(want_msg, str(exit_.exception.code))
                wait_docker.assert_not_called()


if __name__ == "__main__":
    unittest.main()
