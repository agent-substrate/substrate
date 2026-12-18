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

"""Reports the tests that fail on the check-in gate, from what collect.py wrote.

A gate run is a push to main, a scheduled run on main or a merge queue run for
main. GATE lists each test and lane that failed in at least GATE_RUNS gate
runs. The sections after it are watch lists. Also writes <dir>/report.json.
"""

import argparse
import collections
import datetime
import json
import os
import re

GATE_RUNS = 3
ACTIVE_HOURS = 72
BROKEN_STREAK = 5
# pr-workflow.yaml runs these jobs with continue-on-error, so a failure in
# them does not fail the run.
NON_BLOCKING = re.compile(r"agentgateway")
TEST_ERROR = re.compile(r"\S+\.go:\d+: (.*)")


def is_gate(run):
    if run["event"] == "merge_group":
        return run["branch"].startswith("gh-readonly-queue/main/")
    return run["event"] in ("push", "schedule") and run["branch"] == "main"


def source(run):
    """Names the PR behind a merge queue run, or the branch."""
    m = re.search(r"/pr-(\d+)-", run["branch"])
    return "pr-" + m.group(1) if m else run["branch"]


def normalize(msg):
    """Strips addresses, IDs and durations so the same error compares equal across runs."""
    msg = re.sub(r"\b\d+\.\d+\.\d+\.\d+(:\d+)?", "ADDR", msg)
    msg = re.sub(r"\b[0-9a-f]{8}-[0-9a-f-]{27}\b", "UUID", msg)
    msg = re.sub(r"\b[0-9a-f]{12,}\b", "HEX", msg)
    msg = re.sub(r"\b[a-z]{4}-\d{2,4}\b", "RAND", msg)
    msg = re.sub(r"\d+(\.\d+)?(µs|ms|s|m)\b", "DUR", msg)
    return re.sub(r"\b\d{4,}\b", "N", msg)[:160]


def family(job):
    m = re.match(r"e2e \((\w+)", job)
    return "e2e-" + m.group(1) if m else job


def load(directory):
    with open(os.path.join(directory, "runs.json")) as f:
        runs = json.load(f)
    jobs, missing, skipped = [], 0, 0
    for rid in runs:
        path = os.path.join(directory, "results", rid + ".json")
        if not os.path.exists(path):
            missing += 1
            continue
        with open(path) as f:
            result = json.load(f)
        skipped += len(result["skipped"])
        for job in result["jobs"]:
            job["run"] = rid
            jobs.append(job)
    return runs, jobs, missing, skipped


def failed_tests(job):
    """Returns the tests a job failed as {(test, package): message}.

    Unit tests are named with their package, because two packages can have a
    test of the same name. Only junittool's failure blocks give the package.
    """
    if job["lane"] == "unit":
        return {(f["test"], f["package"]): f["message"] for f in job["failures"]}
    failed = {(test, ""): [] for test, result in job["tests"].items() if result == "FAIL"}
    for f in job["failures"]:
        failed[(f["test"], "")] = f["message"]
    return failed


def first_error(message):
    for line in message:
        if m := TEST_ERROR.match(line):
            return normalize(m.group(1))
    return normalize(message[0]) if message else ""


def analyze(runs, jobs):
    """Returns per (test, lane, package) the runs that failed it and the runs that passed it."""
    # key -> run -> attempt -> failed. A run failed a test if any job of any attempt did.
    outcomes = collections.defaultdict(lambda: collections.defaultdict(dict))
    fail_jobs = collections.defaultdict(list)
    messages = collections.defaultdict(collections.Counter)
    for job in jobs:
        lane, rid, attempt = job["lane"], job["run"], job["attempt"]
        if not lane:
            continue
        # A cancelled job can fail the tests it interrupted.
        for (test, package), message in failed_tests(job).items() if job["conclusion"] != "cancelled" else []:
            key = (test, lane, package)
            outcomes[key][rid][attempt] = True
            fail_jobs[key].append(job)
            if error := first_error(message):
                messages[key][error] += 1
    for job in jobs:
        lane, rid, attempt = job["lane"], job["run"], job["attempt"]
        if lane == "unit":
            # Passing unit tests print nothing: a test passed where the job did,
            # or where junittool listed the job's failures without it.
            if job["conclusion"] == "success" or (job["conclusion"] == "failure" and job["failures"]):
                for key in [k for k in outcomes if k[1] == lane]:
                    outcomes[key][rid].setdefault(attempt, False)
        elif lane:
            for test, result in job["tests"].items():
                if result == "PASS" and (test, lane, "") in outcomes:
                    outcomes[(test, lane, "")][rid].setdefault(attempt, False)

    tests = {}
    for key, by_run in outcomes.items():
        failed = {r for r, a in by_run.items() if any(a.values())}
        tests[key] = {
            "failed": failed,
            "clean": set(by_run) - failed,
            "flipped": {r for r, a in by_run.items() if any(a[x] and not a[y] for x in a for y in a if y > x)},
            "jobs": fail_jobs[key],
            "error": messages[key].most_common(1)[0][0] if messages[key] else "",
        }
    return tests


def gate_entry(key, t, runs, newest):
    failed = sorted((r for r in t["failed"] if is_gate(runs[r])), key=lambda r: runs[r]["created"])
    if len(failed) < GATE_RUNS:
        return None
    results = sorted(
        [(runs[r]["created"], r in t["failed"]) for r in t["failed"] | t["clean"] if is_gate(runs[r])]
    )
    streak = 0
    for _, bad in reversed(results):
        if not bad:
            break
        streak += 1
    last = datetime.datetime.fromisoformat(runs[failed[-1]]["created"].replace("Z", "+00:00"))
    # A test that was deleted or skipped stops reporting, which leaves its streak in place.
    if (newest - last).total_seconds() > ACTIVE_HOURS * 3600:
        state = "STALE"
    elif streak >= BROKEN_STREAK:
        state = "BROKEN"
    else:
        state = "ACTIVE"
    gate_jobs = [j for j in t["jobs"] if j["run"] in failed]
    return {
        "test": key[0],
        "lane": key[1],
        "package": key[2],
        "state": state,
        "blocking": any(not NON_BLOCKING.search(j["name"]) for j in gate_jobs),
        "failed_runs": failed,
        "clean_runs": sum(1 for _, bad in results if not bad),
        "sources": sorted({source(runs[r]) for r in failed}),
        "jobs": sorted({j["name"] for j in gate_jobs}),
        "last_failed_at": runs[failed[-1]]["created"],
        "error": t["error"],
    }


def explained_by_subtest(key, tests):
    """Reports whether one subtest failed in every run that key failed in."""
    return any(
        k[1:] == key[1:] and k[0].startswith(key[0] + "/") and t["failed"] >= tests[key]["failed"]
        for k, t in tests.items()
    )


def gate_entries(tests, runs):
    """Returns the GATE section as {key: entry}, most urgent first."""
    gate_times = [r["created"] for r in runs.values() if is_gate(r)]
    if not gate_times:
        return {}
    newest = datetime.datetime.fromisoformat(max(gate_times).replace("Z", "+00:00"))
    gate = {k: e for k, t in tests.items() if (e := gate_entry(k, t, runs, newest))}
    # A parent test fails whenever a subtest does. Keep the subtest when it explains every gate failure.
    for (test, lane, package), e in list(gate.items()):
        for k, sub in gate.items():
            if k[1:] == (lane, package) and k[0].startswith(test + "/") and set(sub["failed_runs"]) >= set(e["failed_runs"]):
                del gate[(test, lane, package)]
                break
    states = ["BROKEN", "ACTIVE", "STALE"]
    order = sorted(gate, key=lambda k: (states.index(gate[k]["state"]), not gate[k]["blocking"], -len(gate[k]["failed_runs"])))
    return {k: gate[k] for k in order}


def name(key):
    return f"{key[2]} {key[0]} [{key[1]}]".strip()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--dir", default="/tmp/flaky-tests")
    args = p.parse_args()

    runs, jobs, missing, skipped = load(args.dir)
    tests = analyze(runs, jobs)
    gate_runs = [r for r in runs.values() if is_gate(r)]
    print(f"{len(runs)} runs, {len(gate_runs)} gate runs, {missing} runs not collected, {skipped} jobs skipped for a missing log")

    gate = gate_entries(tests, runs)
    print(f"\nGATE: failed in >={GATE_RUNS} gate runs")
    for k, e in gate.items():
        print(
            f"  {e['state']:6} {'blocking' if e['blocking'] else 'non-blocking'} {name(k)} "
            f"failed={len(e['failed_runs'])} clean={e['clean_runs']} last={e['last_failed_at'][:16]} "
            f"sources={','.join(e['sources'][:4])} jobs={','.join(e['jobs'][:4])}"
        )
        if e["error"]:
            print(f"         {e['error']}")

    print("\nWATCH: failed in >=3 runs on >=3 branches")
    for k, t in sorted(tests.items(), key=lambda kt: -len(kt[1]["failed"])):
        branches = {source(runs[r]) for r in t["failed"]}
        covered = any(g[1:] == k[1:] and (g[0] + "/").startswith(k[0] + "/") for g in gate)
        if not covered and not explained_by_subtest(k, tests) and len(t["failed"]) >= 3 and len(branches) >= 3:
            print(f"  {name(k)} failed={len(t['failed'])} clean={len(t['clean'])} branches={len(branches)}")
            if t["error"]:
                print(f"         {t['error']}")

    print("\nWATCH: failed, then passed on a rerun, in >=2 runs")
    for k, t in sorted(tests.items(), key=lambda kt: -len(kt[1]["flipped"])):
        if k not in gate and not explained_by_subtest(k, tests) and len(t["flipped"]) >= 2:
            print(f"  {name(k)} runs={len(t['flipped'])}")

    print("\nWATCH: one test error in >=3 tests, in >=3 runs on >=3 branches")
    causes = collections.defaultdict(lambda: (set(), set()))
    for job in jobs:
        for (test, _), message in failed_tests(job).items() if job["lane"] else []:
            if error := first_error(message):
                seen_runs, seen_tests = causes[error]
                seen_runs.add(job["run"])
                seen_tests.add(test.split("/")[0])
    for cause, (seen_runs, seen_tests) in sorted(causes.items(), key=lambda kv: -len(kv[1][0])):
        if len(seen_tests) >= 3 and len(seen_runs) >= 3 and len({source(runs[r]) for r in seen_runs}) >= 3:
            print(f"  {len(seen_runs)} runs, {len(seen_tests)} tests: {cause}")

    print("\nWATCH: gate job failed or timed out with no failed test, in >=2 runs")
    steps = collections.defaultdict(set)
    infra = []
    for job in jobs:
        bad = job["conclusion"] in ("failure", "timed_out")
        if bad and is_gate(runs[job["run"]]) and not (job["lane"] and failed_tests(job)):
            error = next((normalize(e) for e in job["errors"] if "exit code" not in e), "")
            steps[(family(job["name"]), job["failed_step"], error)].add(job["run"])
    for (job_name, step, error), seen_runs in sorted(steps.items(), key=lambda kv: -len(kv[1])):
        if len(seen_runs) >= 2:
            print(f"  {len(seen_runs)} runs: {job_name}, step {step!r}: {error}")
            infra.append({"job": job_name, "step": step, "runs": sorted(seen_runs), "error": error})

    with open(os.path.join(args.dir, "report.json"), "w") as f:
        json.dump(
            {
                "runs": len(runs),
                "gate_runs": len(gate_runs),
                "runs_not_collected": missing,
                "gate": list(gate.values()),
                "infra": infra,
            },
            f,
            indent=1,
        )


if __name__ == "__main__":
    main()
