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

"""Collects test results from the last days of pr-workflow.yaml runs.

Writes <dir>/runs.json and one <dir>/results/<run id>.json per run. A run that
is already collected is not fetched again, so a rerun only fetches new runs
and the ones that failed to fetch. Exits 1 if any run is still missing.
"""

import argparse
import concurrent.futures
import datetime
import json
import os
import re
import subprocess
import sys

MODULE = "go.ate.dev/substrate/"
# Jobs that only report the result of other jobs.
AGGREGATE_JOBS = {"e2e-test"}

TIMESTAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T[0-9:.]+Z ?")
ANSI = re.compile(r"\x1b\[[0-9;]*m")
RESULT = re.compile(r"^\s*--- (PASS|FAIL): (\S+) \(")
# `junittool report` prints one block per failure at the end of a job: the
# package and test, then the message indented.
FAILURE = re.compile(r"^--- FAIL: (\S+) (.+)")
# Failure titles junittool uses when no one test is to blame. "did not finish"
# names up to five tests that were running when the binary timed out or crashed.
NOT_A_TEST = re.compile(r"build failed$|failed outside of a test$|did not finish: ")
ERROR = re.compile(r"##\[error\](.*)")


class NotFound(RuntimeError):
    pass


def lane_of(job):
    """Returns unit, e2e-gvisor or e2e-microvm, or None for any other job."""
    if job == "run-tests":
        return "unit"
    m = re.match(r"e2e \(\w+, (gvisor|microvm)\b", job)
    return "e2e-" + m.group(1) if m else None


def parse_log(text):
    """Parses one job log.

    "tests" has the go test result lines, which the unit job prints only for
    failed tests. "failures" has junittool's failure blocks, which name the
    package and the message.
    """
    tests, failures, errors = {}, [], []
    current = None
    for raw in text.splitlines():
        line = ANSI.sub("", TIMESTAMP.sub("", raw, count=1))
        if current is not None and line.startswith("    ") and not RESULT.match(line):
            if len(current["message"]) < 5:
                current["message"].append(line.strip()[:300])
            continue
        current = None
        m = ERROR.search(line)
        if m:
            errors.append(m.group(1).strip()[:300])
            continue
        m = RESULT.match(line)
        if m:
            if tests.get(m.group(2)) != "FAIL":
                tests[m.group(2)] = m.group(1)
            continue
        m = FAILURE.match(line)
        if m:
            package, title = m.group(1).removeprefix(MODULE), m.group(2)
            if NOT_A_TEST.match(title):
                errors.append(f"{package}: {title}"[:300])
                continue
            current = {"package": package, "test": title, "message": []}
            failures.append(current)
    return {"tests": tests, "failures": failures, "errors": errors[:20]}


def gh(repo, path, *args, timeout=300):
    r = subprocess.run(["gh", "api", f"repos/{repo}/{path}", *args], capture_output=True, timeout=timeout)
    if r.returncode != 0:
        err = r.stderr.decode(errors="replace").strip()[:200]
        raise NotFound(err) if re.search(r"HTTP 4(04|10)", err) else RuntimeError(err)
    return r.stdout.decode(errors="replace")


def list_runs(repo, days):
    """Lists runs one day at a time: a single query returns at most 1000.

    A run that is being rerun is listed with the attempts that have finished.
    """
    now = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    runs = {}
    for i in range(days):
        start = now - datetime.timedelta(days=days - i)
        end = start + datetime.timedelta(days=1)
        out = gh(
            repo,
            f"actions/workflows/pr-workflow.yaml/runs?per_page=100&created={start.strftime(fmt)}..{end.strftime(fmt)}",
            "--paginate",
            "--jq",
            '.workflow_runs[] | {id, status, sha: .head_sha, created: .created_at, branch: (.head_branch // ""), event, attempts: .run_attempt}',
        )
        for line in out.splitlines():
            run = json.loads(line)
            if run.pop("status") != "completed":
                run["attempts"] -= 1
            if run["attempts"]:
                runs[str(run["id"])] = run
    return runs


def collect_run(repo, run, path):
    """Fetches every attempt of a run: a rerun hides the failure it replaced.

    Only a 404 or 410 skips a job, because the result file is not fetched again.
    """
    jobs, skipped, wanted = [], [], []
    for attempt in range(1, run["attempts"] + 1):
        try:
            listed = json.loads(gh(repo, f"actions/runs/{run['id']}/attempts/{attempt}/jobs?per_page=100"))["jobs"]
        except NotFound:
            skipped.append(f"attempt {attempt}: no job list")
            continue
        for job in listed:
            # A rerun of failed jobs lists the jobs it did not rerun too.
            if job["run_attempt"] != attempt or job["name"] in AGGREGATE_JOBS:
                continue
            lane = lane_of(job["name"])
            if not lane and job["conclusion"] not in ("failure", "timed_out"):
                continue
            steps = job.get("steps") or []
            # A job cancelled before its first step has no log.
            if job["conclusion"] == "skipped" or not steps:
                continue
            entry = {
                "attempt": attempt,
                "name": job["name"],
                "lane": lane,
                "conclusion": job["conclusion"],
                "failed_step": next((s["name"] for s in steps if s["conclusion"] == "failure"), ""),
            }
            wanted.append((entry, job["id"]))

    def fetch(item):
        entry, job_id = item
        try:
            # Without --allow-escape-sequences gh prints a warning instead of the log.
            entry.update(parse_log(gh(repo, f"actions/jobs/{job_id}/logs", "--allow-escape-sequences")))
        except NotFound:
            return f"attempt {entry['attempt']}: {entry['name']}: no log"

    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        for (entry, _), error in zip(wanted, pool.map(fetch, wanted)):
            if error:
                skipped.append(error)
            else:
                jobs.append(entry)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump({"attempts": run["attempts"], "jobs": jobs, "skipped": skipped}, f)
    os.replace(tmp, path)


def collected(run, path):
    """Reports whether path holds every attempt of run. A run can be rerun after it was collected."""
    if not os.path.exists(path):
        return False
    with open(path) as f:
        return json.load(f)["attempts"] == run["attempts"]


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--repo", default="agent-substrate/substrate")
    p.add_argument("--dir", default="/tmp/flaky-tests")
    p.add_argument("--days", type=int, default=7)
    args = p.parse_args()

    results = os.path.join(args.dir, "results")
    os.makedirs(results, exist_ok=True)
    try:
        runs = list_runs(args.repo, args.days)
    except (RuntimeError, subprocess.TimeoutExpired, ValueError, OSError) as e:
        sys.exit(f"listing runs: {e}")
    with open(os.path.join(args.dir, "runs.json"), "w") as f:
        json.dump(runs, f)

    todo = [r for r in runs.values() if not collected(r, os.path.join(results, f"{r['id']}.json"))]
    print(f"{len(runs)} runs in the window, {len(todo)} to fetch", flush=True)
    failed = 0
    with concurrent.futures.ThreadPoolExecutor(6) as pool:
        futures = {pool.submit(collect_run, args.repo, r, os.path.join(results, f"{r['id']}.json")): r for r in todo}
        for future in concurrent.futures.as_completed(futures):
            try:
                future.result()
            except (RuntimeError, subprocess.TimeoutExpired, ValueError) as e:
                failed += 1
                print(f"run {futures[future]['id']}: {e}", file=sys.stderr)
    if failed:
        sys.exit(f"{failed} runs failed to fetch. Run again to retry them. A rate limit lifts within the hour.")


if __name__ == "__main__":
    main()
