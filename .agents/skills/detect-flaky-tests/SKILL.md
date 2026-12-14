---
name: detect-flaky-tests
description: >
  Finds the Go tests that fail on the check-in gate (pushes to main and merge queue runs)
  over the last 7 days of pr-workflow.yaml runs, covering the unit job and the e2e jobs
  for gVisor and microVM. Opens a GitHub issue with evidence for each one that has no
  issue yet. Does not open fix PRs and does not touch BigQuery, dashboards, or any
  external storage.
---

# Detect Flaky Tests

A **gate run** is a `pr-workflow.yaml` run on `main` (a push or the schedule) or in the
merge queue for `main`. Those runs test code that already passed review, so a test that
fails there is flaky or broken, and it is what stops other PRs from merging. PR-branch
runs are collected too, but a failure there is usually the PR's own.

## Rule

A test is flagged per lane (`unit`, `e2e-gvisor`, `e2e-microvm`) when both hold in the
7-day window:

| Condition | Rationale |
|---|---|
| It failed in 3 or more gate runs | One or two failures can be a bad merge that was reverted |
| One of those failures is in the 72 hours before the latest gate run | Older failures have usually been fixed |

A run fails a test if the test failed in any job of any attempt. A rerun that passes does
not erase the failure. The rule counts runs and has no rate floor, because a test that
blocks ten merges in a week can still fail under 1% of the time.

## Step 1: Collect

```bash
python3 .agents/skills/detect-flaky-tests/scripts/collect.py
```

This lists the window's runs and writes one result file per run under
`/tmp/flaky-tests`. It needs `gh`, and makes one API call per job, which for a full week
can exceed the hourly quota. It exits 1 if any run failed to fetch. Run it again until it
exits 0: it only fetches what is missing. When it reports a rate limit, wait and run it
again. The limit lifts within the hour.

What the script handles, in case the workflow changes under it:

- The lane comes from the job name: `run-tests` is `unit`, and `e2e (<dataplane>,
  <sandbox>, ...)` is `e2e-<sandbox>`.
- The unit job runs through `tools/junittool`, which prints a result line only for
  failed tests. A unit test counts as passed in a unit job that passed, or that failed
  and did not list it. Unit tests are named with their package.
- Unit failures come from the blocks that `junittool report` prints at the end of the
  job. E2E failures come from the `--- FAIL` lines, with the message from those blocks.
- A test binary that times out or crashes blames no test. It is recorded as a job error.
- Every attempt of a run is read, through `/runs/<id>/attempts/<n>/jobs`.
- Any other failed job, such as `verify`, is recorded with its failed step.

## Step 2: Report

```bash
python3 .agents/skills/detect-flaky-tests/scripts/report.py
```

The `GATE` section lists each test and lane with 3 or more failed gate runs.
`/tmp/flaky-tests/report.json` has the same entries with the IDs of the failed runs and
the full list of jobs. Each has a state:

| State | Meaning | Action |
|---|---|---|
| `ACTIVE` | Failed in the 72 hours before the latest gate run | Verify, then file |
| `BROKEN` | `ACTIVE`, and failed in its latest 5 or more gate runs | Verify, then file as broken |
| `STALE` | No failure in those 72 hours | Report only |

An entry is `non-blocking` when it only failed in jobs that `pr-workflow.yaml` runs with
`continue-on-error`. Those failures do not stop a merge. File them too, and say in the
issue that the test is non-blocking.

The `WATCH` sections list tests that fail across several PR branches, tests that pass on
a rerun, one error shared by several tests, and gate jobs that fail or time out before or
outside the tests. The last one feeds Step 5. The others are for the summary only.

## Step 3: Verify

For each `ACTIVE` or `BROKEN` entry, before filing:

1. Open the logs of two or three failing runs and read the `##[error]` lines. Confirm the
   failures share a cause inside the test. Do not classify by searching the log for words
   like `proxy.golang.org`: the environment dump in every log matches.
2. If the job failed in a step before the tests ran (the failed step is in the result
   file), it is an infra failure. Handle it under Step 5.
3. If the test never failed on a push to `main`, check the merge queue runs. A queue run
   also tests the PRs queued ahead of it, so one bad PR fails the runs behind it too.
   Failures that start with one PR and stop when it leaves the queue are that PR's
   regression. Drop them.
4. Compare the entry's jobs with the e2e matrix. A test that fails only in the jobs
   without `preview`, or only on one IP family, is missing a gate or a skip. Say so in
   the issue.
5. When several tests fail with one error, such as a database timeout, file one issue for
   the cause and list the tests in it.

## Step 4: File issues for tests

Search before creating. An issue covers a test if its title or body names the test.

```bash
gh issue list --repo agent-substrate/substrate --state open \
  --search "<TEST_NAME>" --json number,title
```

If one exists, add a comment only when this run has new evidence, such as a new lane or
error. Otherwise create one issue per test, covering both lanes and any subtests listed:

```bash
gh issue create --repo agent-substrate/substrate \
  --title "flaky: <TEST_NAME>" \
  --label "kind/bug,area/tests" \
  --body-file <file>
```

Use the title `broken on main: <TEST_NAME>` for a `BROKEN` entry. The body gives:

- the test, its package, and the lanes and jobs it fails in
- whether it blocks merging
- failed and clean gate run counts for the window
- links to the first and last failing runs
- the shared error text, in a code block

Follow the writing rules in `AGENTS.md`. Do not open a fix PR. Fixing a flaky test needs
a root cause, and a retry or a looser assertion can hide a real bug.

## Step 5: File issues for infra failures

A gate job that fails or times out outside the tests with the same failed step and error
in 2 or more runs (`infra` in `report.json`) gets one issue, titled `infra: <SUMMARY>`,
with labels `kind/bug,area/dev-infra`. Search for an existing one first. Include the job,
the failed step, the run links and three to five lines of the error.

## Step 6: Summarize

Output:

| Test | Lane | State | Blocking | Failed/Clean gate runs | Last failure | Issue | Action |
|---|---|---|---|---|---|---|---|
| TestFoo | e2e-gvisor | ACTIVE | yes | 4/95 | 2026-12-11 | #NNN | created |

Then list the `STALE` entries, the entries dropped in Step 3 with the
reason, the infra issues, and the `WATCH` sections. Say how many runs were not collected.
If nothing was found: `No tests are failing on the gate.`

## Notes

- If a label does not exist on the repo, create the issue without it and say so in the
  report.
- To test the scripts:
  `python3 -m unittest discover -s .agents/skills/detect-flaky-tests/scripts -p '*_test.py'`
