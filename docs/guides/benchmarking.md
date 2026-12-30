---
title: "Benchmarking"
linkTitle: "Benchmarking"
weight: 15
docsite: false
description: >
  Measure Agent Substrate performance, actor density frontiers, and OpenTelemetry throughput at scale.
---

# Substrate Benchmarking

This is the nascent suite for benchmarking Substrate's performance at scale.

The suite also measures the telemetry volume and the capacity of the OTel
collector: how much trace data and metric data substrate and its actors send,
and if the collector can accept it. To make a measurement, read
[telemetry/README.md](../../benchmarking/telemetry/README.md). For the prerequisites and the
scenario ladder, read [observability.md](observability.md).

## Deploy benchmarks

> [!IMPORTANT]
> Source the environment configuration file (e.g., `source .ate-dev-env.sh`)
> first so `PROJECT_ID` etc. are set.
>
> The deploy scripts also source `.ate-dev-env.sh` themselves, which overrides
> anything set in the shell. When driving a cluster other than the one that file
> describes, set `NO_DEV_ENV=1` and export every setting explicitly instead.
>
> **For Local Kind Clusters**: Set `KO_DOCKER_REPO` to the local registry so images are pulled without remote cloud credentials:
> ```bash
> export KO_DOCKER_REPO="localhost:5001"
> ```

> [!IMPORTANT]
> The ate-api-server checks every call against
> [authorization](authorization.md), and Locust calls it as the
> `benchmarking/default` ServiceAccount. The Envoy ingress router also requires
> an allowlist of client SPIFFE IDs at install time. Install Substrate with
> `benchmarking/default` in both settings alongside the default `ate-client`
> owner:
> ```bash
> ATE_API_AUTHZ_BOOTSTRAP_OWNERS=system:serviceaccount:ate-system:ate-client,spiffe://cluster.local/ns/benchmarking/sa/default \
> ATE_INGRESS_ALLOWED_SPIFFE_IDS=spiffe://cluster.local/ns/benchmarking/sa/default \
>   go run ./cmd/ate-setup deploy ate-system
> ```
> The nightly automation sets both itself; see
> [automation/README.md](../../benchmarking/automation/README.md).

Note that deploying the benchmarks does not run them. You must visit Locust's
web UI to start a test.

A single wrapper deploys the scale workloads, builds and pushes the Locust
image, then deploys the Locust workers:

```bash
./benchmarking/deploy_locust.sh --deploy
```

Useful flags:

* `--worker-count N` — number of `WorkerPool` replicas (default 1).
* `--worker-memory SIZE` — memory request and limit for each `WorkerPool` pod
  (default unset, the pod is unsized). Set it above half a node's allocatable
  memory to get one worker per node.
* `--skip-build` — reuse the existing `:latest` locust image (skip the
  `docker build && docker push` step).

To tear everything down (locust then workloads, in reverse order):

```bash
./benchmarking/deploy_locust.sh --delete
```

The same operations are also reachable from the top-level installer for
convenience:

```bash
go run ./cmd/ate-setup deploy benchmarks
go run ./cmd/ate-setup delete benchmarks
```

`--skip-build` and `--worker-memory` are only available when invoking
`benchmarking/deploy_locust.sh` directly.

### Settings

`ate-setup` reads these settings in addition to those in
[docs/guides/operator-install.md](operator-install.md#settings), through the same
flag, environment variable, and configuration document channels.

| Key                      | Environment variable          | Flag                       | Default  | Applies to                               |
|--------------------------|-------------------------------|----------------------------|----------|------------------------------------------|
| `benchmark.actorMemory`  | `BENCHMARK_ACTOR_MEMORY`      | `--benchmark-actor-memory` | —        | (global)                                 |
| `benchmark.sandboxClass` | `ATE_BENCHMARK_SANDBOX_CLASS` | `--sandbox-class`          | `gvisor` | `deploy benchmarks`, `delete benchmarks` |
| `benchmark.workerCount`  | `ATE_BENCHMARK_WORKER_COUNT`  | `--worker-count`           | `1`      | `deploy benchmarks`, `delete benchmarks` |

## Running Tests

### Locust Web UI
* Run `kubectl port-forward svc/locust -n benchmarking 8089:8089`
* Visit `http://localhost:8089` in your browser to configure and start the load test.

You can configure things like the number of users, how quickly those users
are spawned, the frequency with which requests are made and whether or not
tracing is enabled through the Web UI.

Each user class is a different type of load you can throw at the system. The
class is selected at deploy time, and the stack runs one per deployment:

```bash
./benchmarking/locust/deploy.sh --deploy --user-class durdir
```

### Headless (automation only)

`runner.py` runs a test without the web UI, writing CSVs, logs and traces to
`--dest`. The nightly automation submits it as a Job on the test cluster; it is
not a local entry point. See [automation/README.md](../../benchmarking/automation/README.md).

```bash
python3 runner.py -f tests/<user-class>.py -t 1m -u 1 --name <run-name> --dest /tmp/bench
```

Four flags control the optional post-run measurements described in
[Benchmark output files](#benchmark-output-files):

* `--cluster-facts` / `--no-cluster-facts`: read node capacity and worker pod
  count from the Kubernetes API once the run ends, to derive density frontiers,
  and worker pod restarts and evictions around the run, for `oom_events`.
  On by default. Pass `--no-cluster-facts` to skip Kubernetes API discovery.
* `--prometheus-url`: the Prometheus to harvest server-side telemetry from.
  Defaults to the in-cluster service installed by
  [Optional: Prometheus + Grafana](#optional-prometheus--grafana).
* `--atelet-lag-s`: how long to wait after the run before reading the
  atelet's metrics. Defaults to 70.
* `--phase-breakdown` / `--no-phase-breakdown`: read the atelet and worker pod
  logs once the run ends and add the suspend/resume phase percentiles to
  `stats.jsonl`. On by default; needs `pods/log` access in `ate-system` and
  `benchmark-workloads` (granted in `automation/manifests/runner-job.yaml.tmpl`).
  See [analysis/README.md](../../benchmarking/analysis/README.md#automated-runs).

Test-specific flags are appended to the same command; see the sections below.

### Glutton Benchmark

`tests/glutton.py` runs `GluttonUser`. Each user creates actors and cycles each
one through resume, pings and suspend.

* `--glutton-template`: the ActorTemplate actors are created from (default
  `glutton`). `glutton-node` serves the same ping and memory routes from
  Node.js, but not `--cpu-cores`. The orchestrator installs the template
  through the `glutton` workload.

#### Glutton Reported Metrics

* `CreateAtespace`, `CreateActor`, `ResumeActor`, `SuspendActor` (or
  `SuspendActorAsync`), `DeleteActor`: client latency of each call.
* `ResumeActorFirstResume`: an actor's first resume, from the golden snapshot.
* `SuspendActorFirstSuspend` (or `SuspendActorAsyncFirstSuspend`) and
  `ResumeActorAfterFirstSuspend`: an actor's first suspend and the resume
  after it, the first from the actor's own snapshot. They are left out of the
  `SuspendActor` and `ResumeActor` rows.
* `ColdStart`: client latency of `CreateActor` plus the first resume.
* `GluttonPing`: latency of each ping.

### DurDir Benchmark

The DurDir benchmark evaluates actor suspend/resume performance, disk persistence overhead,
and state restoration latency when a durable directory is attached to the actor.

#### DurDir Configuration Knobs

* `--durdir-file-size-bytes`: Size in bytes of each data file (default `8388608` = 8 MiB). Fixed per VU at bootstrap in multi-file mode.
* `--durdir-read-bytes`: Bytes read each cycle after bootstrap in multi-file mode, rounded up to whole files (default `0` = read all files; requires `--durdir-num-files > 1`).
* `--durdir-churn-bytes`: Bytes overwritten each cycle after bootstrap (default `0` = rewrite all data). Single-file mode uses a rotating cursor, and glutton computes and returns the whole-file SHA-256 after each overwrite so subsequent reads can verify durability (`DurDirOverwrite` latency includes reading and hashing the full file). Multi-file mode rounds up to whole files.
* `--durdir-num-files`: Number of files written and read via `/runscript` (default `1` = single-file mode; max `65536`; fixed per VU at bootstrap). Because `/runscript` returns aggregated stats only, multi-file mode always streams reads server-side with `READ_MODE_DIGEST_ONLY` and verifies file counts and total byte counts rather than per-file SHA-256 digests.
* `--durdir-access-mode`: Multi-file access pattern:
  * `sequential` (default): Steps through files in order and rewrites with `WRITE_MODE_TRUNCATE`.
  * `random`: Samples a uniform random subset of files each cycle and overwrites them in-place with `WRITE_MODE_OVERWRITE` (requires `--durdir-num-files > 1`).
* `--resume-mode`: Resume trigger mode:
  * `explicit` (default): Client invokes the `ResumeActor` RPC before sending traffic.
  * `implicit`: Client sends traffic through the router without an explicit wake RPC, testing traffic-triggered resume.
* `--durdir-read-mode`: Verification read mode for single-file mode (`--durdir-num-files=1`; multi-file `/runscript` mode always uses server-side `digest` reads):
  * `data` (default): Server returns full payload bytes for client-side SHA-256 verification.
  * `digest`: Server hashes the file and returns size and digest, reducing network transfer.
* `--durdir-template`: ActorTemplate name:
  * `glutton-durdir-data` (default): Attaches a durable data directory without memory snapshot restore.
  * `glutton-durdir-full`: Attaches a durable data directory and performs a full memory snapshot restore.
  * `glutton-storage`: Attaches an external CSI volume instead of a durable
    directory. `deploy_locust.sh` and `deploy_workloads.sh` deploy it only
    when `--external-volume-class` names an existing `ExternalVolumeClass`. To
    run it on NFS, install with `go run ./cmd/ate-setup setup csi nfs` (with
    `ExternalVolumes` enabled on `ate-api-server`) and pass
    `--external-volume-class csi-nfs`, the class the e2e tests also use.

#### DurDir Reported Metrics

* `DurDirWrite`: Initial truncate-write creating the data file.
* `DurDirServeInitial`: First read immediately following file creation.
* `SuspendActor`: Actor suspend latency (snapshot creation + persistence upload).
* `ResumeActor`: Actor resume latency.
* `DurDirServeAfterResume`: First read after resume (measures page faults / lazy load overhead on restored volume).
* `DurDirServeWarm`: Subsequent read within the same active cycle (cached state baseline).
* `DurDirOverwrite`: File overwrite (full truncate-write, rotating partial write in single-file mode, or file-subset write in multi-file mode when `--durdir-churn-bytes` is set). Single-file mode verifies whole-file SHA-256; multi-file mode verifies file count and total written bytes via `/runscript`.

### Sweperf Benchmark

The sweperf benchmark replays a recorded SWE-Perf task inside an actor, suspending and
resuming between cycles to measure the cost of actor state transitions under a realistic
agent workload. One task is four cycles by default. Each task runs on a fresh actor: once
the last cycle finishes, the actor is deleted and the user creates a new one for the next
task.

#### Sweperf Tasks

Each task is one entry (name, digest-pinned image, step count) in
`workloads/manifests/sweperf/sweperf-images.json`. Its ActorTemplate, `sweperf-<name>`,
is generated into `workloads/manifests/sweperf/generated/` and checked in. To add or change
a task, edit the catalog and regenerate:

```bash
SWEPERF=benchmarking/workloads/manifests/sweperf
python3 -m venv "${SWEPERF}/venv" && "${SWEPERF}/venv/bin/pip" install --require-hashes -r "${SWEPERF}/requirements.txt"
"${SWEPERF}/venv/bin/python" "${SWEPERF}/generate_sweperf_templates.py" '*'
"${SWEPERF}/venv/bin/python" "${SWEPERF}/generate_sweperf_templates.py" --check   # fail if generated/ is missing or stale
hack/test-benchmarking-python.sh   # unit tests, as CI runs them
```

Deploy a task and the sweperf user class:

```bash
./benchmarking/deploy_workloads.sh --deploy --template sweperf-django-11099
./benchmarking/locust/deploy.sh --deploy --user-class sweperf
```

Then start the run with `--sweperf-template sweperf-django-11099` and
`--sweperf-total-steps 15`, set in the Locust web UI or through `LOCUST_SWEPERF_TEMPLATE`
and `LOCUST_SWEPERF_TOTAL_STEPS`. The client takes the step count from that option, not
from the template, so it must match the catalog.

* `--sweperf-resume-retry-budget`: seconds a cycle keeps retrying a `ResumeActor` the fleet
  had no room for (`ResourceExhausted` or `Unavailable`), with 50ms-to-4s backoff (plus up to
  10% jitter), before giving the cycle up. The retry stops when the next wait would pass the
  budget, so it can end up to one backoff (4.4s) early. Default `0` (off): every refusal
  fails the task, so overload shows up as task failures. Keep it at `0` for goodput and
  host-scale sweeps. Set it (about the size of the wake SLO) only to count completed tasks on
  a capacity-limited run; refusals then become wake latency, so read `ResumeWithRetry` as the
  wake time.

To run sweperf from the orchestrator, add a `tests.yaml` entry with the sweperf
stub. The orchestrator installs the selected tasks' templates and deletes them
after the test:

```yaml
  - name: sweperf_django_150_users
    type: locust
    targetCluster: dev
    file: /app/tests/sweperf.py
    duration: 30m
    users: 150
    sandboxClass: microvm
    workerWaitTimeout: 900
    workloads:
      tasks: [django-11099, sympy-13647]
```

* `workloads.tasks` is required for automated tests and lists task names or
  globs from the catalog, such as `django-*`, or `"*"` for every task. Each
  must match at least one task.
* The orchestrator passes the selected tasks and their catalog step counts to
  the runner in `WORKLOAD_CONFIG` (`sweperf_tasks`), so `--sweperf-template`
  and `--sweperf-total-steps` cannot be set in `flags`.
* Boomer distributes session starts evenly across the selected tasks in
  round-robin order, running each task with its configured step count (so
  longer tasks hold more concurrent VUs at any moment).
* `workerWaitTimeout` also caps the wait for each golden snapshot.
* A bad selection, an unknown task, or disallowed `--sweperf-template` /
  `--sweperf-total-steps` flags fail before any cluster work.

#### Sweperf Reported Metrics

All rows are in milliseconds. CEL (command execution latency) is the time the trace commands
ran inside the sandbox, as reported by `replay.py`.

* `ResumeWithRetry`: Full resume wall time from the first `ResumeActor` attempt until
  `ResumeActor` finishes, including any capacity-retry backoff wait (only the final attempt
  is recorded on `ResumeActor`; retried refusals are on `ResumeActorRefused`).
* `ResumeActorRefused`: retried `ResumeActor` attempts the fleet had no room for (only with a
  retry budget); its requests/s is the refused attempt rate. These attempts are not recorded
  on `ResumeActor` or `ResumeActor_rtt`. Not on the dashboard yet.
* `ResumeRetryGiveUp`: Resumes that still failed with `ResourceExhausted` or `Unavailable`
  when `--sweperf-resume-retry-budget` could no longer fit another backoff (up to 4.4s before
  the budget ends).
* `ResumeToFirstExec`: Resume RPC start until the sandbox accepts the cycle's `/execute`.
* `CycleCEL`: CEL for one cycle.
* `TaskCEL`: CEL summed over one task.
* `TaskWallClock`: Client wall clock for one task, excluding inter-cycle think time and actor
  startup.
* `ColdStart`: `CreateActor` until the new actor's sandbox answers `/status`.
* `SuspendActorFirstSuspend` (or `SuspendActorAsyncFirstSuspend`) and
  `ResumeActorAfterFirstSuspend`: the suspend that ends cycle 1 and the resume that starts
  cycle 2, the first from the actor's own snapshot. They are left out of the `SuspendActor`
  and `ResumeActor` rows.
* `CreateAtespace`, `CreateActor`, `ResumeActor`, `SuspendActor`, `DeleteActor`: Server-side
  elapsed time for each control-plane RPC from the response trailer, or client time without one.
* `<rpc>_rtt`: Client round trip for the RPC of the same name, recorded only when the trailer is
  present, so network and queueing overhead stays visible separately.
* `Workload_Cycle_<n>`: Client time for cycle `n`: `POST /execute` plus `/status` polling until
  the job finishes. Polled every `--sweperf-poll-interval-ms` (default 100), so this row sits
  up to one interval above the job's actual end.

When more than one task is configured via `sweperf_tasks`, task-dependent rows
(`ResumeToFirstExec`, `CycleCEL`, `TaskCEL`, `TaskWallClock`, and
`Workload_Cycle_<n>`) are reported per task with a space and template name
appended (for example, `TaskCEL sweperf-django-11099`). Control-plane RPC rows
stay shared. Single-task runs keep the bare row names.

The liveness check on a new actor already has it running, so the first cycle of every task
runs on a freshly started actor and its resume is a no-op. Its successful `ResumeActor`,
`ResumeActor_rtt`, `ResumeWithRetry` and `ResumeToFirstExec` samples are not recorded;
failures still are.

The last cycle of a task is not suspended: the actor is deleted straight from running. A
task of `n` cycles therefore records `n - 1` suspend samples, and `TaskWallClock`
does not include a final suspend. `DeleteActor` therefore times deleting a running actor,
including its sandbox teardown, so it is not comparable with older runs that suspended the
actor before deleting it.

A `DeleteActor` that fails with `Aborted`, `Unavailable` or `DeadlineExceeded` is retried
with backoff for up to 60 seconds. A first attempt that fails with any other error is
retried once. An actor's first attempt is the `DeleteActor` row (with its `DeleteActor_rtt`),
so `DeleteActor` has at most one request per actor and its failure ratio is the share of
deletes that failed the first time. A retry that succeeds is a `DeleteActorRetry` success,
whose latency is the total time from the first attempt to that retry. A failed retry is
recorded in Prometheus only with that attempt's latency, so it does not count against the
run's failure ratio, and an actor the client gives up on is one `DeleteActorGiveUp` failure.
While a delete is retried, its user starts no new task.

Once boomer starts to quit, boomer workers record samples in Prometheus only: boomer stops
draining its stats channel then, and a send to it would block. Those samples never reach
`stats.csv`, which the master has already written.

`locust_users` counts live actors rather than virtual users: it rises when a user starts an
actor and falls when that actor is deleted, so it dips between tasks while a user waits to
start its next actor.

`CreateAtespace` is sent once per worker, not per task, and again only if `CreateActor`
reports the atespace missing.

When the run ends, shutdown cancels cycles still in flight. Calls cut short this way record
nothing, and the interrupted task records no `TaskCEL` or `TaskWallClock` row, so the end of
a run does not show up as a burst of failures.

#### Sweperf Log Lines

The boomer log also carries per-task facts for post-processing, which run
evaluations can read with the `cel` source's `json_lines` reader
(`benchmarking/evaluate/README.md`), where a test entry's config decides
whether a task was good. The benchmark judges nothing. Durations are in
milliseconds.

* `Completed sweperf cycle`: `actor`, `cycle`, `cel_ms` (0 when the execute failed),
  `wall_ms` (resume start to cycle end), `ok` (the execute succeeded, and so did the suspend
  if there was one), `resume_ms` (as on the `ResumeActor` row), `resume_with_retry_ms` (as
  on the `ResumeWithRetry` row) and `resume_retries` (refused attempts retried), all three
  omitted for a no-op resume, and `ttfe_ms` (resume start to the asynchronous ack; omitted
  without one, and for a no-op resume even when its execute got one).
* `ResumeActor failed in step`: also carries `wall_ms`, `resume_retries` and `gave_up` (no
  budget left for another backoff). The cycle is retried on the next iteration, and the failed
  attempt's time counts toward the task's `wall_ms`.
* `sweperf task record`, one per finished task: `v` (1), `user` (boomer goroutine ID, unique
  per boomer process), `actor`, `template`, `cycles` and `steps` (the cycle and trace step
  counts the task ran, resolved when it started, so a mid-run change to
  `--sweperf-num-cycles` or `--sweperf-total-steps` (ignored when `sweperf_tasks` is set)
  applies from the next task; `cycles` is
  capped at `steps`), `task_start` (when the session started) and `end`, `startup_ms`
  (`CreateActor` until the sandbox answers `/status`), `cel_ms` and `wall_ms` (as in `TaskCEL`
  and `TaskWallClock`), `think_ms` (think time between the task's cycles), `resume_max_ms`
  (slowest non-no-op resume: server time, or client wall time including capacity-retry waits
  when the resume was retried), `ttfe_max_ms` (slowest `ttfe_ms`; omitted when no cycle after
  the no-op resume got an asynchronous ack, so always for a one-cycle task), `retries`
  (failed resumes), `capacity_retries` (ResumeActor attempts refused for capacity and retried
  within the budget), `failed`, and the first failure's `fail_step` (`resume`, `execute` or
  `suspend`) and `fail_cycle`.
* `SuspendActorAsync failed` (`SuspendActor failed` in the sync lifecycle mode): `actor` and
  `err`. Like the other failure lines, it ties a task that never logged a record to its actor.
* `sweperf on_start failed`: also carries `user`, to tie a failed start to its user.
* `DeleteActor failed; the actor is leaked`: `actor`, `attempts` and `err`. The client gave
  up on the delete and the actor was left behind.
* `sweperf shutdown started`: the worker began tearing down. Startups and cycles in flight
  are canceled: interrupted tasks log no task record, and startup failures logged after it
  belong to the teardown, not the run.
* `sweperf shutdown finished`: `actors_left` (actors this worker created and did not delete;
  above zero means actors were leaked), and `delete_retries` and `delete_failures` (failed
  `DeleteActor` attempts that were retried, and actors given up on, over the whole run).
  Use `actors_left` for leaks: `delete_failures` misses deletes still retrying when shutdown
  ran out of time.

### ate-env Benchmark

The `ate-env` benchmark (`--user-class ate_env`) exercises the
[`ate-env-guest`](https://github.com/agent-substrate/env/tree/1c08a7a578afd896373511a83beb242aec1425c0/cmd/ate-env-guest)
sandbox image from `agent-substrate/env`. It follows `glutton`'s
wake/hold/hibernate lifecycle, but replaces synthetic HTTP `/ping` calls with a
real `"hello world"` process execution inside the guest (`StartProcess(["echo",
"hello world"])` + `StreamProcessOutput(follow: true)`) over gRPC directly
through `atenet-router` (`1 dns:///` gRPC channel per VU).

Build the guest image from `agent-substrate/env` at commit `1c08a7a` (see
[`workloads/manifests/ate-env-template.yaml.tmpl`](../../benchmarking/workloads/manifests/ate-env-template.yaml.tmpl)),
then deploy the `ate-env` template and user class:

```bash
./benchmarking/deploy_workloads.sh --deploy --template ate-env --ate-env-image <image>
./benchmarking/locust/deploy.sh --deploy --user-class ate_env
```

#### ate-env Configuration Knobs

Reuses `glutton`'s runtime and startup knobs:
`--min-wait-time`, `--max-wait-time`, `--min-live-time`, `--max-live-time`,
`--max-pings-per-wake`, `--lifecycle-mode` (`sync` | `async` | `none`),
`--trace-probability`, and `--actors-per-user`.

#### ate-env Reported Metrics

* `CreateAtespace`, `CreateActor`, `ResumeActorFirstResume`, `ResumeActor`,
  `SuspendActor`, `SuspendActorAsync`, `DeleteActor`: Control-plane lifecycle
  RPC latencies.
* `AteEnvExec`: Combined end-to-end latency of `"hello world"` (`StartProcess` +
  `StreamProcessOutput` to exit with `exit_code == 0` and
  `stdout == "hello world\n"`).
* `CrashCount`: Actors that entered `ACTOR_STATE_CRASHED` during resume.

### Agent-Session Benchmark

The agent-session benchmark (`--user-class agentsession`) emulates a fleet of
coding agents on Substrate. Each locust user is one session: an actor driven
through a scripted 20-step coding task ("clone a repo, build it, fix a test,
refactor, package it"), where every step costs the sandbox the CPU, memory,
disk, and network a real coding agent's action would. Between steps the agent
is "waiting for the LLM to think": the driver **suspends the actor** for the
step's think time, and the next step's first request **wakes it through the
atenet router** (request parking). Mostly-idle sessions plus fast wake is
exactly the oversubscription story this measures.

The entire workload is a YAML script. The default,
[`internal/benchmarking/boomer/agentsession/scripts/coding-session.yaml`](../../internal/benchmarking/boomer/agentsession/scripts/coding-session.yaml),
has one entry per step naming what the agent is doing and the resource ops
that act it out. To change the workload, edit it or add a sibling file and
select it with `--agentsession-script` (see [Writing a
script](#writing-an-agent-session-script)). Each session is an actor from
the stock `glutton` template; steps are sequences of glutton RPCs:

| Step | The agent is… | Sandbox effect |
|---|---|---|
| 01_read_task | reading the task prompt | fill 32Mi RAM (agent context) |
| 02_clone_repo | `git clone` | 16Mi arrives over the network → disk; 0.5s CPU |
| 03_explore_tree | listing/grepping the tree | disk read (digest); 0.2s CPU |
| 04_read_key_files | opening files into context | disk read shipped back out; 8Mi RAM churn |
| 05_install_deps | `pip install` / `go mod download` | 32Mi over the network → disk; 1.5s CPU ×2 |
| 06_first_build | first full build | fill 64Mi RAM; 3s CPU ×2; 24Mi disk write |
| 07_run_unit_tests | running the test suite (one fails) | disk read; 2.5s CPU ×2 |
| 08_reason_about_failure | tracing the bug (long LLM turn, 8s think) | full RAM page-walk after the wake |
| 09_edit_source | applying the fix | 64Ki patch over the network; 4Mi disk write |
| 10_incremental_build | rebuilding changed packages | 1.2s CPU ×2; 8Mi disk write |
| 11_rerun_failed_test | re-running the failing test | 0.8s CPU |
| 12_write_new_tests | authoring regression tests (6s think) | 128Ki over the network; 2Mi disk write |
| 13_run_new_tests | running the new tests | disk read; 1s CPU |
| 14_full_test_suite | full-suite regression run | 4s CPU ×2; disk read; 8Mi RAM churn |
| 15_lint_format | lint + format pass | disk read; 0.9s CPU |
| 16_refactor | multi-file refactor (8s think) | 512Ki over the network; 6Mi disk write; 0.6s CPU |
| 17_rebuild | full rebuild | 32Mi RAM churn; 2s CPU ×2; 16Mi disk write |
| 18_final_test_suite | final full-suite run | 3.5s CPU ×2 |
| 19_package_artifact | building the release package | disk read; 1s CPU; 24Mi disk write |
| 20_commit_and_summarize | committing + summarizing | 256Ki disk write; 24Mi shipped back out; RAM walk |

The script needs bigger actors than the 256Mi default: it holds ~96Mi of
RAM arrays + ~110Mi of files on the rootfs, and the observed guest peak with
allocator transients is ~320Mi (512Mi OOMs). Deploy the workloads with
`--actor-memory 1Gi`. Every script declares that floor as
`min_actor_memory`; the worker reads the `glutton` template's memory limit
at start and refuses to run a script against a smaller actor, so a too-small
deployment fails loudly instead of showing up as OOM-flaky steps.

```sh
./benchmarking/deploy_locust.sh --deploy --sandbox-class gvisor --actor-memory 1Gi
./benchmarking/locust/deploy.sh --deploy --user-class agentsession
```

#### Agent-Session Configuration Knobs

* `--agentsession-script` — built-in script variant to run, by file name
  under `internal/benchmarking/boomer/agentsession/scripts/` (default
  `coding-session`). Resolved when a session starts, so a change takes
  effect for sessions started after the next swarm; sessions already
  running finish on the script they started with.
* `--agentsession-script-file` — path, on the boomer worker, of a script
  YAML to run instead of a built-in variant; wins over
  `--agentsession-script`. Normally set for you by
  `locust/deploy.sh --agentsession-script FILE` (below).
* `--agentsession-think-scale` — multiplier on every think gap; 0.5 makes the
  fleet twice as chatty, 4.0 models slow reasoning models (default 1.0). Each
  gap gets ±20% jitter so sessions don't move in lockstep.
* `--resume-mode implicit|explicit` — implicit (default) lets the parked
  first request wake the actor; explicit issues ResumeActor before traffic.
* `--lifecycle-mode sync|async|none` — synchronous suspend (`sync`,
  uploads the snapshot before returning), asynchronous suspend (`async`,
  default, uploads the snapshot in the background), or `none` to keep actors
  resident in memory between steps without hibernating. A resident session
  runs step 1 as soon as its actor serves, before step 1's think gap.
* `--agentsession-snapshot-steps` — comma-separated 1-based step numbers after
  which the actor is hibernated (for example, `3,10,20,30,40,50,61`); between
  all other steps the actor stays resident.
* `--agentsession-phase-in` — seconds over which session starts are spread:
  each user waits a uniform random share of it before creating its actor
  (default 0, every session starts at once). Locust's ramp spreads the fleet
  over seconds and every session begins at step 1, so without it the
  sessions reach each later step together; a step that dwells longer than
  the ramp then asks every worker for more slots at once than it has. Set
  it to a few think gaps for density runs.
* `--agentsession-resume-retry-budget` — seconds a step keeps retrying a
  wake the fleet had no room for (ResumeActor `ResourceExhausted` or
  `Unavailable`, router 503/504/429) with 50ms-to-1s backoff before giving
  the step up until its next think gap (default 60; `0` gives the wake one
  attempt). Each attempt is its own
  `ResumeActor` or `WakeFirstTouch` sample; the whole wait lands in
  `TimeToWake` (for `sweperf`, see `--sweperf-resume-retry-budget`).
* `--agentsession-awake` — turnover mode when above 0 (default 0, off). Each
  session registers by creating its actor, running step 1, and parking it.
  After registration is idle for 1 minute, the worker wakes this many sessions
  and then swaps idle awake sessions with parked ones at `--target-rps` swaps
  per second, evenly spaced (both per worker; tracked in
  `agentsession_turnover_sessions`). Each woken
  session runs its next step immediately (ignoring the script's think times).
  Requires a fixed user count, and a stop from the master ends turnover for
  that worker process until it restarts. See
  [Analyzing a Turnover Run](#analyzing-a-turnover-run) for its results.

#### Analyzing a Turnover Run

A turnover run registers its whole fleet before it swaps, so `stats.csv` and
the whole-run rows of `stats.jsonl` would blend the registration into the
turnover. Three things keep them apart:

* The park each session makes as it registers is recorded as
  `SuspendActor_Register` (`SuspendActorAsync_Register` in async mode), so
  the `SuspendActor` and `SuspendActorAsync` rows hold only the turnover's
  parks.
* The runner finds the end of the fill in boomer's log line
  `agentsession: turnover fill done` and adds a `turnover_<name>` row for
  each request to `stats.jsonl` ([`locust/turnover_window.py`](../../benchmarking/locust/turnover_window.py)).
  Each holds the request's `request_count`, `failure_count`, `requests_per_s`
  and `failures_per_s` from there to the end of the run (`window_start`,
  `window_end`), read from `stats_history.csv`. These are the keys of the
  whole-run rows. Read the swap rate from the `requests_per_s` of
  `turnover_TimeToWake` against `--target-rps`.
* The server telemetry's steady-state window starts at the same point, so the
  memory, PSI and snapshot figures cover the turnover only.

The fill's wakes stay in the `TimeToWake` and `WakeFirstTouch` rows (and
`ResumeActor` in explicit resume mode): there are `--agentsession-awake` of
them, at most 8 at a time.

#### Writing an agent-session script

A script is a named step list with a memory floor:

```yaml
name: coding-session
min_actor_memory: 1Gi
steps:
  - name: 01_read_task
    agent: Boots, reads the task prompt, loads its context window
    think: 2s
    ops:
      - fill_ram: {key: agent_context, size: 32Mi}
      - ping: {}
  - name: 02_clone_repo
    agent: git clone of the target repository
    think: 3s
    ops:
      - ingest: {key: repo_tarball, size: 16Mi}
      - burn_cpu: {millis: 500, parallel: 1}
```

`think` is the suspended gap before the step (a Go duration, scaled by
`--agentsession-think-scale`); `name` keys the `Step_<name>` stats row.
Sizes are Kubernetes quantities. Each op is one glutton RPC:

| Op | Arguments | Sandbox effect |
|---|---|---|
| `ingest` | `key`, `size` | bytes cross the network from the driver and land in a file: a download |
| `burn_cpu` | `millis`, `parallel` (default 1) | spins `parallel` goroutines for `millis` of wall clock |
| `write_disk` | `key`, `size` | writes locally generated bytes to a file |
| `read_disk_digest` | `key` | reads and hashes a file; nothing ships back |
| `read_disk_data` | `key` | reads a file and returns its bytes: disk read plus egress |
| `fill_ram` | `key`, `size` | allocates a resident RAM array |
| `churn_ram` | `key`, `size` | re-randomizes part of an array in place, dirtying pages |
| `walk_ram` | `key` | touches one byte per page: demand-paging cost after a resume |
| `ping` | none | a minimal round trip through the router |
| `dwell` | `millis` | no request: the actor stays resident and idle, as a gateway does during a model round trip or a typing gap |

Loading is strict: unknown op kinds or fields, an argument a kind does not
take, a read of a file nothing wrote, a walk of an array nothing filled, a
duplicate step name, or a `min_actor_memory` below the declared RAM plus
disk all fail before any actor is created. Built-in variants are checked by
`TestEmbeddedScriptsAreValid`, so a broken file cannot merge.

#### Built-in script variants

`coding-session` (default) is a coding agent working one task: 20 steps of
build, test and edit work, each preceded by a few seconds of LLM thinking
spent suspended; about 40 CPU-seconds of sandbox work per lap.

`personal-assistant` is an always-on assistant of the OpenClaw or Hermes
Agent kind: one lap is one day in real time, with about 30 user messages
in 7 clusters, a heartbeat turn every 30 minutes while the user is awake,
hourly system-event crons, a morning briefing, model-catalog refreshes,
one context compaction and a nightly memory sweep (61 wakes, about 65
CPU-seconds and 150 MiB written per lap, a 640Mi resident heap that grows
to about 960Mi). Each turn reads its session store, ships a 50 to 110 KiB
context out through the router, dwells for the model round trip, and
appends to its store, sized from an strace profile of OpenClaw; the
script's header comment lists the figures. Its think gaps are the real
idle gaps, so run it with a fractional think scale:
`--agentsession-script personal-assistant --agentsession-think-scale 0.02`
plays a day in about 30 minutes. Because every heartbeat and cron is a
wake, the script also shows what an always-on agent costs a system that
suspends it between events: an internal timer cannot fire in a suspended
sandbox, so each of those turns needs an external wake.

`personal-assistant-light` is the same day with the RAM arrays scaled
down to 28Mi and everything else unchanged (files, reads, CPU, dwell and
the 61 wakes), for runs that want the always-on wake pattern with a small
memory image: about 40 to 95 MB per pause under gVisor, and under microVM
about 100 MB of guest before the script writes anything, bounded by the
actor's memory limit. It fits a 256Mi actor. Run it with the same
fractional think scale.

To run a script of your own without rebuilding anything, hand it to the
locust deploy:

```sh
./benchmarking/locust/deploy.sh --deploy --user-class agentsession --agentsession-script ./my-session.yaml
```

The script validates the file locally first (the same check the worker
runs, via `boomer-worker --check-agentsession-script`), uploads it as the
`agentsession-script` ConfigMap, mounts it into the boomer workers at
`/etc/agentsession/script.yaml`, and points the master's
`--agentsession-script-file` default at that path. Workers log the loaded
script's name, step count, and declared budgets on their first iteration.
To go back to a built-in variant, redeploy without the flag.

#### Agent-Session Reported Metrics

* `WakeFirstTouch`: latency of a dedicated ping sent before each step's ops —
  in implicit mode that ping is what triggers the parked wake, so this row
  **is** the user-visible wake latency, unpolluted by the step's own work.
* `TimeToWake`: the whole wake of a parked actor, from the first
  `ResumeActor` attempt (in implicit mode, the first wake ping) to the ping
  that found the actor serving, including every retry while the fleet had no
  room. In implicit mode a first-attempt wake is the `WakeFirstTouch` sample;
  in explicit mode it is `WakeFirstTouch` plus `ResumeActor`. A failed row is
  a wake that failed: a step given up after
  `--agentsession-resume-retry-budget`, or one that failed at once with an
  error that is not a capacity error, such as a crashed actor or a router
  404 or 500.
* `Step_<name>` (e.g. `Step_06_first_build`): wall time of that step's ops,
  think gap excluded.
* `SuspendActor` / `ResumeActor` / `CreateActor` / `DeleteActor`: control-plane
  lifecycle latencies.

### Spawn Benchmark

The Spawn benchmark creates a batch of actors once and measures how long each
actor takes from creation to its first answered ping, and how long the whole
batch takes. `tests.yaml` runs it as `spawn_smoke_10_actors` with
`shapes/spawn_shape.py`, which holds one user and ends the run once
`TimeToAllReady` is recorded.

Each boomer process creates one batch; extra users in the same process do
nothing. Actors are named `spawn-<run-id>-<n>` and deleted when boomer exits.

#### Spawn Configuration Knobs

* `--total-actors`: Actors in the batch (default `100`).
* `--spawn-concurrency`: Actors created concurrently (default `1`).
* `--actor-deadline`: Per-actor timeout in seconds, covering create, resume and
  first ping (default `120`).

The web UI shows the same fields; `0` keeps the value boomer-worker started with.

#### Spawn Reported Metrics

* `CreateActor`, `ResumeActor`, `GluttonPing`: Latency of each call.
* `ActorTimeToReady`: Per actor, from its first `CreateActor` attempt to its
  first successful ping.
* `TimeToReady_<k>pct` (`k` = 10, 20, … 100): From batch start until `k`% of
  the batch was ready.
* `TimeToAllReady`: From batch start until the last ready actor answered.
  Actors that failed show up as `ActorTimeToReady` failures instead.
* `CrashCount`: Actors that crashed during resume.

The `actors_per_*` ratios in `trial_summary` are wrong for this test: they
count users × `--actors-per-user`, not `--total-actors`.

### ResumePaused Benchmark

The ResumePaused benchmark drives ate-api-server's cold resume path at a set
rate. A cold resume here is a ResumeActor of a suspended actor: ateapi takes the
actor lease, binds a worker, and restores the actor from its snapshot. A
ResumeActor of a running actor does none of that. Each user owns one actor
from the `glutton` template. On its first iteration the user creates the actor
and makes it cold with a resume and a suspend; every later iteration resumes the
actor and suspends it again, so every measured resume is cold.

The warm-up runs in the step that added the user, unpaced, and is recorded
under its own names.

It sends no requests to the actors themselves, so it runs on the fake data
plane, where it measures what a cold resume costs ate-api-server and Postgres
without the router or the restore in the way. The suspends run at the resume
rate, so a capacity it finds is one of resume and suspend cycles, not of resumes
alone.

Actors are named `rp-<uuid>` and deleted when boomer exits. If the atespace
cannot be ensured, boomer exits at startup. An actor that fails to warm is
deleted, and its user creates another on its next iteration. When a step lowers
the user count, the actors of the stopped users stay suspended, unused, until
boomer exits.

To run the cold resume tests in `automation/tests.yaml` from a workstation,
see [automation/ateapi-cold-resume.md](../../benchmarking/automation/ateapi-cold-resume.md).

#### ResumePaused Configuration Knobs

* `--target-rps`: Cold resumes per second the whole boomer process paces to
  (default `0`, unpaced). A `--ladder` step ending in `@target_rps`, as in
  `200:3m@1000`, changes it as the step starts. Keep the users at or above the
  rate times the p99 of one resume plus one suspend in seconds, or the step falls
  short of its rate.
* `--burst-size`: Release cold resumes in waves of up to this many users at an
  interval of `burst_size / target_rps` seconds instead of spacing them one by
  one (default `0`, smooth pacing). Positive values require `--target-rps > 0`
  on the command line and in every `--ladder` step. With `p99` as one resume
  plus one suspend in seconds, keep the users at or above `burst_size` times
  `floor(p99 / interval) + 1`, or `resume_rps` falls short of `target_rps`.
  When users equal `burst_size`, this keeps `interval` above `p99`.

The web UI shows the same fields.

Trim the start of each ladder step. A rate change reaches boomer at its next
poll of the master, within 10 s, and a step that adds users carries their
warm-up until they have all joined at the spawn rate.

#### ResumePaused Reported Metrics

* `ResumeActorCold`: Latency of each measured resume. A resume that finds its
  actor already running fails, as no cold resume happened.
* `SuspendActorAsync`: Latency of the async SuspendActor that makes the actor
  cold again.
* `SuspendActorAsyncRecovery`: After a failed cycle, the async SuspendActor that
  makes the actor cold for the next one. It is load on the server, so it is
  recorded, but apart from `SuspendActorAsync`. A recovery suspend that finds
  the actor already suspended counts as a success.
* `CreateActor`, `ResumeActorWarmup`, `SuspendActorAsyncWarmup`: A user's
  warm-up of its actor, in the step that added the user.

#### Analyzing a ResumePaused Ladder Run

`stats.csv` and the other rows of `stats.jsonl` cover a whole run, so they
blend every step of a ladder. After a ladder run the runner adds one
`stats.jsonl` row per step, with `metric` `ladder_step_001`,
`ladder_step_002`, and so on ([`locust/ladder_steps.py`](../../benchmarking/locust/ladder_steps.py)).
It reads each step's start and end from the run's log and queries the
benchmarking Prometheus over the step's steady window, from 30 s after the
step starts to 5 s before it ends (`window_start` and `window_end`). A row
holds the cold resume and pause rates, failures by operation
(`failures_<name>`), client and server latency, the CPU and memory of
ate-api-server, Postgres and fake-atelet, and Postgres's connections,
commits and waits.

The runner logs and skips a step with no end in the log and a step too short
to leave a window after the trim. A failed query adds no step rows at all
rather than a ladder with gaps, and leaves the run's other results as they
are. Read a step's figures against its `target_rps`: a `resume_rps` below it
means the step fell short of its rate.

To pull the step rows out of a run's results:

```bash
RUN=<dest>/runs/<test>/run_date=<YYYY-MM-DD>/run_ts=<ts>/run_tag=<commit>
gcloud storage cat "$RUN/stats.jsonl" | grep '"metric": "ladder_step_'
```

`<dest>` is the orchestrator's `--dest`, and the orchestrator prints the full
`RUN` URI in its summary when `--dest` is set. All runs of one orchestrator
invocation share its `run_ts`.

### Storage Benchmark

The Storage benchmark measures lifecycle latency, stepped actor density, and
scripted coding workloads on actors backed by external CSI volumes. Deploy
workers with `--user-class storage` (`tests/storage.py`); headless runs
(`runner.py` / `tests.yaml`) pair it with `-f /app/tests/storage.py,/app/shapes/storage_shape.py`,
which holds one user and ends the run once `StorageRunDone` is recorded or
`--run-time` expires.

Each boomer process runs one benchmark and deletes its actors on completion or
shutdown. Select one of three modes with `--storage-mode`:

* `lifecycle`: runs `--storage-repeat` cycles. Each cycle creates
  `--storage-actors` actors, runs a first resume, suspends them, resumes them
  again, and deletes them, pausing `--storage-settle` seconds between phases.
* `density`: starts at `--storage-density-start` actors and adds
  `--storage-density-step` actors per step up to `--storage-density-max`,
  creating and resuming each batch. It stops when a step fails or reaches the
  maximum, records the highest completed actor count, and deletes all actors.
* `script`: runs `--storage-actors` actors (at most
  `--storage-create-concurrency` at once) through a `.steps` script via the
  guest `ProcessService` (`ate-env-guest`), then deletes each actor. The
  built-in `build` and `gitrepos` scripts expect the external volume mounted at
  `/data`, plus `git` (with user identity configured) and build tools.

#### Storage Configuration Knobs

| Flag | Default | Description |
|---|---|---|
| `--storage-mode` | `lifecycle` | Mode to run: `lifecycle`, `density`, or `script`. |
| `--storage-template` | `glutton-storage` | `ActorTemplate` name. |
| `--storage-template-atespace` | `benchmark-workloads` | Atespace of the `ActorTemplate`. |
| `--storage-actors` | `1` | Actors per cycle in `lifecycle` mode, or total actors in `script` mode (bounded by `--storage-create-concurrency`). |
| `--storage-repeat` | `30` | Number of cycles in `lifecycle` mode. |
| `--storage-create-concurrency` | `20` | Concurrent calls in create, resume, and suspend phases, and concurrent actors in `script` mode (`0` runs all at once). |
| `--storage-delete-concurrency` | `0` | Concurrent `DeleteActor` calls (`0` runs all at once). |
| `--storage-settle` | `15.0` | Seconds to pause between phases, excluded from call times. |
| `--storage-call-timeout` | `900.0` | Timeout in seconds for each `ateapi` RPC including retries (`CreateAtespace` uses 30 s). |
| `--storage-max-conflict-retries` | `20` | Retries on `Aborted` concurrent update or lease conflicts. |
| `--storage-retry-contention` | `false` | Retry `ResumeActor` on CSI volume pool concurrency contention (`true`/`false`). |
| `--storage-retry-no-room` | `false` | Retry `ResumeActor` on `ResourceExhausted` when no worker has room (`true`/`false`). |
| `--storage-density-start` | `40` | Actors in the first `density` step. |
| `--storage-density-step` | `20` | Actors added in each later `density` step. |
| `--storage-density-max` | `200` | Maximum actors in `density` mode. |
| `--storage-preview` | `true` | Send the `Ate-Preview-Allowed` header on `ateapi` calls (`true`/`false`). |
| `--storage-script` | `""` | Built-in script name (`build` or `gitrepos`) or inline steps for `script` mode. |
| `--storage-script-file` | `""` | Path on the boomer worker to a `.steps` file (overrides `--storage-script`). |
| `--storage-idle` | `60.0` | Seconds an actor stays suspended during each `cycle` in `script` mode. |
| `--storage-env` | `""` | Comma-separated `KEY=VALUE` environment variables for `script` mode commands. |
| `--storage-allow-http` | `""` | Comma-separated `HOST:PORT` destinations added to each actor's `EgressPolicy` in `script` mode. |
| `--lifecycle-mode` | per mode | `SuspendActor` durability mode (`sync` or `async`; `none` is rejected). Defaults to `async` in `lifecycle` mode and `sync` in `script` mode; unused in `density` mode. |

`--resume-mode=implicit` is rejected because `storage` resumes actors with
`ResumeActor`.

#### Storage Script Format

A `.steps` script is a line-oriented text file. Blank lines and `#` comments
are ignored, and each active line uses one of two forms:

* `run <name> <command>`: executes `<command>` inside the actor with `sh -c`
  and records its duration under `script:<name>`. The names `create`,
  `egress-policy`, `first-resume`, `suspend`, `resume`, and `delete` are
  reserved.
* `cycle`: suspends the actor, waits `--storage-idle` seconds, and resumes it.

Two built-in scripts are embedded in `boomer-worker` and selected with
`--storage-script`:

* `build`: clones Linux, builds it, edits and commits 10 files, and runs an
  incremental build across suspend/idle/resume cycles. Requires `MIRROR` and
  `JOBS` in `--storage-env`.
* `gitrepos`: clones a repository, checks out an older ref, edits and commits
  10 files, and runs cold and warm `git status` and `git grep` across cycles.
  Requires `MIRROR`, `REPO`, `OLD_REF`, and `SRC_GLOB` in `--storage-env`.

#### Storage Reported Metrics

* `grpc:CreateActor`: `CreateActor` RPC latency.
* `grpc:CreateActorEgressPolicy`: `CreateActorEgressPolicy` RPC latency in
  `script` mode when `--storage-allow-http` is set.
* `grpc:ResumeActorFirstResume`: first `ResumeActor` latency after actor
  creation (includes external volume provisioning and initial mount).
* `grpc:SuspendActorAsync` / `grpc:SuspendActor`: `SuspendActor` latency for
  `async` and `sync` durability modes.
* `grpc:ResumeActor`: subsequent `ResumeActor` latency after a suspend.
* `grpc:DeleteActor`: `DeleteActor` latency (`NotFound` responses are excluded).
* `actor:CrashCount`: actors that entered `ACTOR_STATE_CRASHED` during resume.
* `script:<step>`: elapsed duration of each `run <step>` command in `script`
  mode (using guest `StartedAt`/`FinishedAt` timestamps when present).
* `summary:DensityStep`: elapsed time of each completed `density` step.
* `summary:StorageDensityMaxActors`: single summary row emitted at the end of a
  `density` run; `Average Content Size` in Locust's `stats.csv` holds the
  highest actor count reached.
* `summary:StorageRunDone`: overall run duration and status; `StorageShape`
  waits for this row to finish the test.

### Isolate Mode

A real cold resume is limited by the node's restore capacity, which hides the
limits of ate-api-server and Postgres. Isolate mode takes the nodes out by
installing substrate with a fake data plane:

```bash
go run ./cmd/ate-setup deploy ate-system --fake-data-plane
./benchmarking/deploy_workloads.sh --deploy --worker-count 200 \
  --fake-atelet-env FAKE_ATELET_DELAY=500ms
```

`deploy_workloads.sh` deploys the usual WorkerPool, but the install serves it with two
fakes from `cmd/benchmarking/isolate/` instead of worker pods:

* `fake-workersync` stands in for ate-controller's WorkerPool controller and
  worker syncer. It honors each pool's `spec.replicas` with fake Workers, none
  backed by a pod, round robin on the nodes that run fake-atelet, and scales them
  up and down with the pool, draining a Worker before deleting it. Each Worker
  reports what a real worker would: cpu and memory from the pool's
  `template.resources.limits`, or the node's allocatable without one, and 1000
  actors, ateworker's default, unless the pool's `ate.dev/fake-max-actors`
  annotation says otherwise. It writes the pool's status, so
  `kubectl get workerpool` and `kubectl scale workerpool` work. A node keeps
  its Workers for `--node-grace`, five minutes by default, after its
  fake-atelet pod goes, so a DaemonSet rollout does not move them; past that
  they move to a node that still runs fake-atelet.
* `fake-atelet` takes atelet's place in its DaemonSet, on every node atelet
  would run on, and answers every
  lifecycle call with success after its `--delay`, without running or
  saving any workload. It writes one placeholder object per snapshot, because
  ate-api-server refuses to tag an empty one. Like ateworker, it mints the actor's
  certificate from ate-api-server on every run and restore that names an
  egress gateway, which the default install does; the mint is ate-api-server's
  time, so it adds to `--delay`, the data plane's share of the call.
  It also relays fake-workersync's capacity reports, as atelet relays ateworker's:
  ate-api-server accepts a report only from the atelet on the Worker's node.
  The relay admits only fake-workersync's pod identity. fake-atelet remembers
  the epoch each Worker registers with and reports it from every run and
  restore, as a worker process does; ate-api-server commits a resumed actor
  only under its Worker's current epoch. It keeps the epochs in memory only,
  and fake-workersync registers a Worker once, so a fake-atelet that restarts
  after its Workers registered, in a DaemonSet rollout for example, fails
  every resume on those Workers with Unavailable until they are replaced,
  such as by redeploying the benchmark.

The install also scales ate-controller to zero, whose worker syncer would
delete the fake Workers. Its other controllers stop with it: no NetworkPolicy
is made for a WorkerPool, and the egress MITM trust bundle is not derived.
Fake actors need neither. fake-atelet takes the storage settings of atelet's
objectstore-plugin sidecar, whose writes it takes over, so its snapshot
placeholders go to the storage the install points atelet at. The install
refuses a cluster whose WorkerPools still have worker pods, which would
outlive ate-controller. A normal `ate-setup deploy ate-system`
puts the real data plane back, and `delete ate-system` removes the fakes
either way. Never use the mode on a
cluster that serves real actors: actors placed on fake Workers do not exist.

The installer only chooses the fake data plane; the benchmark tunes it.
fake-atelet reads each tuning flag from a `FAKE_ATELET_<FLAG>` variable in the
optional `fake-atelet-tuning` ConfigMap, which no install creates or resets:
`FAKE_ATELET_DELAY` sets `--delay`, `FAKE_ATELET_DELAY_RESTORE` overrides it
for Restore alone, and `FAKE_ATELET_MINT_ACTOR_CERTIFICATE=false` skips the
certificate mint. `deploy_workloads.sh --fake-atelet-env NAME=VALUE`, repeatable, writes
that ConfigMap to exactly the given entries and restarts fake-atelet when it
changes, before the WorkerPool is applied.

Nothing answers behind the router, so the mode suits only a user class that
sends the actors no requests, such as `resumepaused.py`, which resumes and
pauses actors. In `tests.yaml`, an `isolate` block selects the mode, and `workers.py`
writes its keys to the `fake-atelet-tuning` ConfigMap: `delay` sets
`FAKE_ATELET_DELAY`, and so on.

### Viewing Traces
You must have enabled otel tracing for your cluster to view traces.

You can find trace IDs by viewing the `logs` tab in the Locust UI

## Running at scale

A dense run meets limits the demo path never reaches. The ones met so far, and
what to set before the run:

* **Reaching the API and the router from outside the cluster.** The Locust
  and boomer workers in this document run in the cluster and reach the
  Services directly. A load generator outside it must not go through
  `kubectl port-forward`: the forward resets under load and takes every
  in-flight resume and pause down with it. Expose `svc/api` and
  `svc/atenet-router` through a NodePort or LoadBalancer Service instead.
  The port-forwards in this document are for the UIs only.
* **PostgreSQL connection slots.** Each ateapi replica opens up to
  `pool_max_conns` connections in its read/write pool plus 5 for its owner
  and watch pools. Unset, pgx sizes the pool at the node's CPU count (at
  least 4), not the container's limit, so on a large node one replica can
  take most of PostgreSQL's default `max_connections` of 100. Set it with
  `--ateapi-postgres-pool-max-conns` on ate-setup and keep
  `replicas x (pool max + 5)` under `max_connections` with slack for `psql`
  and migrations (see
  [connection sizing](../dev/cloud-sql-scaling-guide.md#connection-sizing-for-a-target-throughput)).
  To raise `max_connections`, add a `-c` argument to the StatefulSet in
  `manifests/ate-install/postgres/postgres.yaml`, or install with
  `--cluster-size size10`, which sets 300 and pins the pool at 64 but sizes
  PostgreSQL for a dedicated node. When the slots run out, requests fail with
  `INTERNAL` and `remaining connection slots are reserved`.
* **PostgreSQL probes.** Under load the probes miss their default 1 s
  timeout. Three misses of the liveness probe (`pg_isready`) restart
  postgres mid-run; three misses of the readiness probe (`nc`) drop the pod
  from the Service, and ateapi loses its connections without a restart. Give
  both `timeoutSeconds: 5` and `failureThreshold: 6`, and give the postgres
  container CPU and memory requests sized for the run: on a saturated node
  the request is its share of the CPU, and a starved postgres is what misses
  the probes.
* **Parking budget.** `--parked-request-budget` (default `5s`) has to cover a
  pause-and-resume cycle under load, tens of seconds, times the
  oversubscription (live actors per worker slot); at 2x that is minutes. Watch
  `atenet.router.parking.wait.duration{outcome="budget_exhausted"}`. See
  [docs/concepts/request-parking.md](../concepts/request-parking.md).
* **Synchronized bursts.** Clients that step in lockstep send one request per
  actor at the same instant. Above the ext_proc circuit breaker Envoy answers
  `503 ... reset reason: overflow` and the router never sees it. Jitter the
  clients, or size `--extproc-max-requests`.
* **Kernel neighbor table.** Every sandbox has a link-local address, and
  `net.ipv4.neigh.default.gc_thresh3` is global across network namespaces.
  Above about a thousand sandboxes per host, raise the thresholds
  (`gc_thresh1/2/3` = 4096/16384/32768). The symptom is an idle host with
  `connection timed out` to its sandboxes and `arp_cache: neighbor table
  overflow!` in `dmesg`.
* **Restores under full load.** A node's restore throughput falls as its
  sandboxes burn CPU, and a restore wave onto a saturated node makes the
  wakeup probe time out: the actor is crashed. Substrate does not steer
  restores away from busy nodes, so keep CPU headroom instead: fewer resident
  sandboxes per node, and admission (creates per second) paced to the restore
  rate.
* **The kubelet.** Hundreds of sandboxes per node starve its heartbeat; after
  the 300 s toleration the taint manager evicts every pod on the node.
  Reserve CPU for it (`systemReserved`, `kubeReserved`) before going above a
  few hundred sandboxes per node, and watch node `Ready`.

Besides the Locust statistics, watch `ate.actor.crashes` (a crash is a finding,
not noise), `atenet.router.parking.*`, atelet restore and checkpoint p99,
`pg_stat_activity` against `max_connections`, node conditions, and `dmesg` for
OOM and neighbor-table lines. ateapi logs every RPC at INFO and its container
log rotates at 10 MiB, so read lifecycle events from the collector rather than
from `kubectl logs`.

## Benchmark output files

A run uploads the following to `--dest` when set. `status.json`, and
`stats.jsonl` when it fits in the ConfigMap, also come back through the
status ConfigMap. Each run produces them fresh; none of them are checked
into the repository.

* `status.json`: `locust_exit_code`, `stats_generated`, `alerts` (empty when none
  fired), optional `evaluation_error`, and optional `observers`. Runners also
  write `status.json` and (when within 1 MiB) `stats.jsonl` to a per-Job
  `ConfigMap` in `benchmarking` when `--status-configmap` is set, for the
  orchestrator to read.
* `stats.csv`, `stats_history.csv`, `failures.csv`, `exceptions.csv`: Locust's
  own CSV output. `stats_history.csv` has a row per operation every second as
  well as the `Aggregated` row, so each operation's latency can be charted
  over the run; filter to `Aggregated` for run-wide numbers.
* `logs.txt`, `traces.txt`: the runner log, and the trace IDs seen during the run.
* `stats.jsonl`: one JSON object per line, one per metric. Every row carries
  the same five keys: `timestamp`, `tag`, `test_name`, `metric`, and a flat
  `measurements` map holding that metric's numbers. The `phase_*` rows and
  the `phase_breakdown_summary` row are the suspend/resume phase percentiles
  read from the node logs (see
  [analysis/README.md](../../benchmarking/analysis/README.md#automated-runs)).
* `server_summary.json`: server-side telemetry harvested from Prometheus,
  including the per-sample bin-packing timeseries.
* `evaluation.json`: for a test entry with `evaluations`, the run judged
  against them: a summary verdict, and per evaluation each condition with its
  CEL expression and verdict and every value its sources read. `stats.jsonl`
  then also has one `evaluation_<name>` row per evaluation and an
  `evaluations` row for the summary. Evaluation verdicts never change the
  runner exit code; fired alerts and any `evaluation_error` are recorded in
  `status.json` for the orchestrator. See [evaluate/README.md](../../benchmarking/evaluate/README.md);
  to judge a stored run again, run `python3 -m evaluate <run> --from-run` from
  `benchmarking/`.

### Density frontiers

With cluster discovery enabled, `stats.jsonl` gains a `trial_summary` row
describing how densely actors are packed onto the hardware. Its `measurements`
map holds the raw facts and the derived numbers side by side.

* `machine_type`, `node_count`, `allocatable_cores`, `allocatable_ram_gb`
  (GiB), `worker_pod_count`: the measured facts, before any arithmetic.
  Capacity covers the nodes the worker pods are running on rather than the
  whole cluster, so a separate infrastructure pool is not counted. They are
  recorded so the ratios below can be re-derived later, or recomputed against
  a different denominator.
* `kubernetes_version`: the worker nodes' Kubernetes version (kubelet version).
* `capacity_cores`, `capacity_ram_gb` (GiB): the worker nodes' full size,
  before the kubelet's and system reservations. `zone`, `os_image`,
  `kernel_version`, `container_runtime_version`, `node_architecture`: the
  worker nodes' labels and node info. A mixed pool gives a sorted
  comma-joined list.
* `worker_image`: the worker container image, by digest when ko built it.
  `microvm_assets`: for a microVM pool, the `microvm` SandboxConfig's default
  version and the first 12 characters of each guest asset's sha256 for the
  nodes' architecture, such as `v2:cloud-hypervisor=448af3d4e59b,...`.
* `worker_actor_capacity`, `worker_memory_limit_gb` (GiB): the capacity each
  worker pod declares, its ateworker `--max-actors` (1000 when unset) and its
  container memory limit (null when unset, as the node bounds it instead).
  `sandbox_class`: `gvisor` or `microvm`, from the worker image. A mixed pool
  gives a sorted comma-joined list for each. An unreadable value is skipped
  without affecting the others, and logged once.
* `multi_actor_worker`: `true` when `actors_per_pod_p50` is above 1.
* `run_start`, `run_end`: Unix seconds bracketing the run, for finding its
  server-side metrics after the cluster is deleted.
* `metadata_<key>`: one per key of the free-form `--metadata '<json>'` object,
  for facts only the caller knows. Non-string values are stored as JSON, and
  null values are skipped. The orchestrator passes `cluster_name`,
  `cluster_location` and `project_id` from the target cluster, and for
  microVM tests `kata_version` and `cloud_hypervisor_version`, the releases
  `ate-setup` installs from the checkout. It also adds any keys in
  the `BENCHMARK_METADATA` environment variable (a JSON object) and in the
  test's own `--metadata` flag, whose keys win on conflict.
* `actors_per_node`, `actors_per_vcpu`, `actors_per_gb_ram`: the most actors
  Locust reported running, over the matching capacity. The `-u` flag only
  stands in when no sample was read.
* `actors_per_pod_p50`, `actors_per_pod_p90`, `actors_per_pod_p99`: actors per
  worker pod across the run. Reported as a distribution rather than one
  average, and it spans ramp-up too, because a custom load shape has no
  single user count to call steady.
* `aggregate_failure_ratio`: failures over requests for the run.
* `<operation>_failure_ratio`: the same ratio for every operation Locust
  reported, so each test carries its own names through. The operation name is
  lowercased with underscores, so `DurDirWrite` becomes
  `dur_dir_write_failure_ratio`. A key is absent when the test has no such
  row, and null when the row ran no requests.

The six `actors_per_*` ratios rest on three assumptions. Read them before
comparing numbers across runs:

* **Actors are derived, not counted.** Locust only sees virtual users, so the
  numerator is the peak user count times `--actors-per-user`. No server-side
  gauge counts resident actors: `ate.actor.stats.sampled_actors` drops any
  actor without a live resource measurement, so suspended ones fall out. It
  is recorded as `active_actors` in `server_summary.json`, a running-actor
  count rather than a resident one.
* **The denominators are read once, after the run.** A cluster that autoscaled
  mid-run is measured at its final size, so the ratio pairs a peak from one
  moment with a capacity from another. The same holds for every worker and
  node fact above, including `kubernetes_version` and the worker capacity, and
  so for `multi_actor_worker`, which is derived from `actors_per_pod`.
* **The peak assumes every actor is alive at once.** A workload that creates
  and deletes actors as it goes never holds them all at the same time, so its
  real density is lower than reported.

### Server ground truth

With a reachable Prometheus, `server_summary.json` records what the server
actually did, independent of what the load generator reported.

* `cluster_packing`: workers holding at least one actor (`partial` or
  `at_capacity`) over the pool size at each sample (the sum of all
  `ate_workerpool_workers` states), as a percentile `summary` plus the
  per-sample `timeseries` it was computed from.
* `node_psi.cpu_stall_pct`, `mem_stall_pct`, `io_stall_pct`: kernel pressure
  stall percentages on the nodes hosting a worker pod, with every node's
  samples pooled. `node_psi.nodes` is how many nodes were seen.
* `pod_psi.cpu_stall_pct`, `mem_stall_pct`, `io_stall_pct`: the same for each
  worker pod's cgroup slice, which also holds its gVisor sandbox, with every
  pod's samples pooled. `pod_psi.pods` is how many pods were seen.
* `node_disk.read_mb_s`, `write_mb_s`: disk throughput in MiB/s per device
  (such as `/dev/nvme0n1`) on the nodes hosting a worker pod, from cAdvisor's
  `container_fs_{reads,writes}_bytes_total` on the root cgroup, with every
  node's samples pooled per device. Every device cAdvisor reports is kept,
  including `/dev/root`, which can read 0 while the disk holding it carries the
  traffic. `node_disk.nodes` is how many nodes were seen. In `stats.jsonl` the
  keys name the device without `/dev/`, as in
  `node_disk_nvme0n1_write_p99_mb_s`. A device's keys are absent when it was
  never seen, and `null` when it was seen only outside the steady-state window.
* `node_system.net_rx_mb_s`, `net_tx_mb_s`: network throughput (MiB/s),
  from cAdvisor's root cgroup on the nodes hosting a worker pod, with every
  node's samples pooled and `max` added.
  A one-minute rate read every 10s. It sums only interfaces named `eth*`,
  `eno*`, `enp*`, `ens*` or `enx*`: the node's NICs, without the host side of
  each pod's interface.
* `snapshots.size_p50_mb` through `size_p99_mb`: actor memory image sizes.
* `snapshots.size_avg_mb`: mean memory image size.
* `snapshots.restore_p50_s` through `restore_p99_s`, `restore_mean_s`, and the
  same for `checkpoint_*`: how long the atelet took to resume or suspend an
  actor (`ate_actor_{restore,checkpoint}_duration`, `total` phase). Every
  snapshot kind counts, as in the sizes: the actor's own snapshot and a
  template's first start from its golden snapshot. The buckets reach 60s, so a
  slower operation reads as 60s.
* `snapshots.checkpoints_in_window`, `checkpoints_cumulative`: checkpoint
  volume over the steady-state window, and since the atelet started.
* `snapshots.checkpoint_mb_s`: bytes written per second spent checkpointing,
  not per second of wall clock.
* `active_actors`: running actors (`ate_actor_stats_sampled_actors`), as a
  percentile `summary` of the cluster-wide count, `atelets` seen, and a
  `timeseries` every 10s over the whole run (ramp-up included). Each point has
  the cluster-wide count and `active_atelets` hosting an actor. As the
  assumptions above note, the gauge drops actors without a live measurement,
  so suspended ones fall out and the count dips while actors are suspended.
  The atelet stops exporting when a node has no running actor, so at a step
  where at least one atelet reported, a missing one counts as 0. A step where
  none reported is skipped, not 0, since a failed scrape looks the same; this
  mostly hits 1-user runs. If the metric never appeared during the run, every
  field is `null`. `atelets` counts atelet processes seen in the run, not
  nodes: the collector keeps an exited atelet's last value for about 5
  minutes, so a restart can briefly count twice, and an atelet scraped both
  directly and through a collector counts twice.
* `working_set.node`, `worker`, `atelet`: memory working set in GiB from
  cAdvisor on the nodes hosting a worker pod, per worker pod (every actor on it
  included), and per atelet on those nodes. Each has a percentile `summary`
  (plus `max`) over the steady-state window, `count` of series seen in it, and
  a `timeseries` every 10s over the whole run with the sum (`total_gb`) and
  largest (`max_gb`). A spike shorter than 10s can be missed.
* `working_set.actor`, `per_actor`: the same shape for the actors' own working
  set as the atelet reports it (`ate_actor_stats_memory_working_set_bytes`),
  per atelet with every template summed, and the average per measured actor
  (`ate_actor_stats_sampled_actors`) on each atelet; `count` is atelet
  processes, keyed like `active_actors`. As `per_actor` is an average per
  atelet, its `max` is the highest atelet average, not the largest actor, and
  its `total_gb` has no meaning. A gVisor actor is read from its sandbox cgroup
  on the host, a microVM actor from inside the guest. As with `active_actors`,
  suspended actors fall out, but through the telemetry-meter a series that
  stops being exported keeps its last value for up to 5m. Missing samples are
  skipped, not counted as 0. The atelet samples every
  `--actor-stats-poll-interval` (default 1m), so these move in steps of a
  minute or more. `actor` matches one worker pod's actors only when the node
  runs one worker pod.
* `cpu.node`, `worker`, `atelet`, `actor`: CPU cores used, in the shape of
  `working_set` with `total_cores` and `max_cores`. `node`, `worker` and
  `atelet` are one-minute rates from cAdvisor. `worker` is the whole worker
  pod: its actors and the suspend, restore and sandbox work done for them.
  `actor` is the actors' own CPU time as the atelet reports it
  (`ate_actor_stats_cpu_time_seconds_total`), a three-minute rate per atelet
  with every template summed. The longer window flattens short peaks, so
  compare `actor` with the other blocks by p50, not by p99 or `max`. `actor`
  can undercount: an activation loses the CPU it used after the atelet's last
  sample of it, so a short one can lose most of it (see the note on
  `ate.actor.stats.cpu.time` in
  [`metrics.yaml`](../metrics/registry/metrics.yaml)). In a run with many
  suspends and resumes, `worker` minus `actor` then overstates the work done
  outside the actors.
* `oom_events.node`, `pod`: OOM kills over the run, from cAdvisor's
  `container_oom_events_total`. `node` counts only global OOMs. `pod` counts
  kills inside a worker pod (actor sandboxes and the worker container) and is
  best effort: a non-zero value is real, but a kill whose cgroup is gone before
  the scrape is missed. A node-allocatable OOM (`oom_memcg=/kubepods.slice`)
  isn't global, so it isn't in `node`, and `pod` usually misses it; the kubelet
  evictions that often come with it show in `evicted`. OOMs inside a microVM
  guest are invisible and show up as task failures. Memory PSI (`node_psi` /
  `pod_psi`) is the early warning.
* `oom_events.worker_restarts`, `worker_oomkilled_pods`, `evicted`,
  `worker_pods_lost`: from the Kubernetes API, read before and after the run.
  Restarts on a pod deleted during the run are lost. `worker_oomkilled_pods`
  counts pods whose last restart was `OOMKilled`, not kills; a group kill of
  the whole worker (`memory.oom.group=1`) shows here. `evicted` is kubelet
  eviction under node pressure (usually memory), not a kernel OOM kill. It also
  counts replacement pods the kubelet refused to start while the node was under
  pressure, as they get the same `Evicted` reason. It comes from `Evicted`
  events, which last about 1h, so a run longer than that can undercount.
  `worker_pods_lost` is pods gone by the end for any reason (eviction,
  scale-down, recycling), not an OOM count; a pod created and deleted within
  the run isn't counted. A node OOM can also show as a worker `OOMKilled`
  restart, so never add the fields. A field is `null` when its Kubernetes read
  fails, and all are with `--no-cluster-facts`.

Every distribution reports p50, p90, p95 and p99 over the steady-state window.
The steady-state window runs from the first to the last Locust sample at 90% or
more of the run's peak user count, so ramp-up and teardown are left out. Under
a step-ladder load shape it covers only the top step. In a turnover run it
starts when the fill ends instead (see
[Analyzing a Turnover Run](#analyzing-a-turnover-run)).
Counts, means and `checkpoint_mb_s` come from the growth of the histogram's sum
and count across the window, and the size, restore and checkpoint percentiles
are interpolated inside its buckets. PSI and disk throughput are one-minute
rolling averages read every 10s.

The atelet exports before Prometheus scrapes it, so the harvest waits
`--atelet-lag-s` seconds (default 70, enough for the OTel SDK's 60s default
export and a 10s scrape) and reads the snapshot, `active_actors`, actor
working set and actor CPU windows half that late, stamping `active_actors`,
actor working set and actor CPU points back by the same amount. The window
ends at the last full-load sample, so teardown suspends are left out.

`metadata.start_ts` and `end_ts` bound the whole run, which the packing,
`active_actors`, `working_set` and `cpu` timeseries cover. `steady_start_ts` and
`steady_end_ts` bound the steady-state window. A flat subset of the numbers
also goes into a `server_summary` row in `stats.jsonl`.

Neither the Kubernetes API nor Prometheus is required. If either is unreachable,
or discovery was skipped, the affected fields are written as `null` and the run
still succeeds. A `null` means the value was not measured. It never means zero.

## Suspend/resume phase breakdown

`SuspendActor` and `ResumeActor` latency can be attributed to the phases
inside them (object-storage transfer, hypervisor snapshot/restore, rootfs
assembly, ...) from the structured log records atelet and ateworker-microvm
emit. `analysis/collect_logs.sh` dumps the node logs of a run and
`analysis/phase_report.py` aggregates them into per-phase percentiles and
waterfalls of the slowest operations. See
[analysis/README.md](../../benchmarking/analysis/README.md).

## Optional: Prometheus + Grafana

Locust provides graphs, statistics, etc. via the UI. However, you
can install Prometheus/Grafana if you want richer details or
the ability to perform deeper analysis. Skip this section if
you're only using the Locust web UI.

```bash
kubectl apply -f benchmarking/monitoring.yaml
```

Once installed:

* Run `kubectl port-forward svc/grafana -n benchmarking 3000:3000`
* Visit `http://localhost:3000` in your browser.

## Development

### Generating gRPC Python clients

The clients are not checked in. The nighthawk-ingress image generates them
at build time, and `hack/verify/python-protos.sh` compiles them
on every PR, so a proto change needs no extra step. For local use, such as
editor completion, run `benchmarking/locust/codegen/generate.sh`. It manages
its own virtual environment under `locust/codegen/venv`.

### Unit tests

`locust/unit_tests` covers the runner's helpers and needs no cluster. From the
repository root:

```bash
python3 -m unittest discover -s benchmarking/locust/unit_tests
```

`analysis/test_phase_report.py` covers the phase-log report's parser and
aggregation:

```bash
python3 -m unittest discover -s benchmarking/analysis
```
