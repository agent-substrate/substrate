# Substrate benchmark automation

Scheduled, repeatable benchmark runs of a substrate branch. A CronJob on an
**orchestration cluster** drives the full build/deploy/run/teardown cycle
against a separate **test cluster**, once per entry in [tests.yaml](tests.yaml).
Each run uploads results to GCS via `benchmarking/locust/runner.py`
(`type: locust`), `benchmarking/nighthawk-ingress/runner.py` (`type: nighthawk-ingress`,
the router capacity benchmark — see
[benchmarking/nighthawk-ingress/README.md](../nighthawk-ingress/README.md)), or
`benchmarking/nighthawk-egress/runner.py` (`type: nighthawk-egress`, the egress
gateway capacity benchmark, see
[benchmarking/nighthawk-egress/README.md](../nighthawk-egress/README.md)).
To run the cold resume tests from your workstation instead, see
[ateapi-cold-resume.md](ateapi-cold-resume.md).

## How it works

1. CronJob fires on the orchestration cluster; pod starts (orchestrator +
   DIND sidecar).
2. Orchestrator waits for Docker and shallow-clones `--repo` at `--branch`
   or uses the checkout at `--substrate-dir`.
3. Sources each target's env file and selects its
   [cluster credentials](#target-cluster-credentials).
4. `docker build && docker push` builds the runner image for each test type
   in use, tagged with the commit hash: `${KO_DOCKER_REPO}/locust-test:<commit>`,
   `${KO_DOCKER_REPO}/nighthawk-ingress-test:<commit>` and/or
   `${KO_DOCKER_REPO}/nighthawk-egress-test:<commit>`.
5. `go run ./cmd/ate-setup deploy ate-system` (with `ATE_CREDENTIAL_PROVIDER`
   in `.ate-dev-env.sh`, or `--credential-provider` in the test's
   `ateArgs`; passes `--sandbox-classes=<class>` so `deploy ate-system`
   installs the test's class and, for `microvm`, stages the microVM guest
   assets to `<BUCKET_NAME>-assets` and applies the cluster-wide `microvm`
   `SandboxConfig`) + the test's workloads: `benchmarking/workloads/deploy.sh
   --deploy --sandbox-class <class>` unless the test's stub picks others,
   such as the sweperf tasks in its `workloads:` block (these build & push
   substrate / workload images via `ko` as part of their deploy steps;
   there's no separate image build step). The install sets `ATE_API_AUTHZ_BOOTSTRAP_OWNERS` to
   the `ate-client` and `benchmarking/benchmark-runner` ServiceAccounts so the
   runner's calls pass [authorization](../../docs/guides/authorization.md), and sets
   `ATE_INGRESS_ALLOWED_SPIFFE_IDS` to `benchmarking/benchmark-runner` for the
   Envoy ingress router.
   For a `nighthawk-ingress` test the orchestrator additionally patches the
   `atenet-router` Deployment right after `deploy_substrate`: `envoyCpu`
   is the benchmark's independent variable and the shipped manifest sets
   no cpu resources or `--concurrency`, so each test pins cpu
   requests=limits and Envoy's thread count to its own `envoyCpu`, then
   waits for the rollout before deploying workloads. The teardown after
   each test redeploys substrate, so the pin never outlives its run.
   For a `nighthawk-egress` test `benchmarking/workloads/deploy.sh --deploy`
   does not run (`USES_SHARED_WORKLOADS = False`). The orchestrator pins
   `deployment/atenet-egress` to 1 replica with the cpu requests=limits of
   `envoy` and `ext-proc` and Envoy's thread count at 1, runs
   `hack/setup-e2e-egress-tls-kind.sh`, and deploys `nighthawk-server` and
   the `nighthawk/tester` actor. The teardown after each test deletes them.
6. For each test in `tests.yaml`, or only those named by `--test-name`:
   - Deletes leftover `app=substrate-benchmark-runner` ConfigMaps before
     submitting the Job. Submits a Job using the just-built image for the
     test's type (`runner-job.yaml.tmpl` for locust,
     `nighthawk-ingress-runner-job.yaml.tmpl` for nighthawk-ingress,
     `nighthawk-egress-runner-job.yaml.tmpl` for nighthawk-egress).
     Every Job gets `--run-ts`, one timestamp for the whole invocation,
     which names where each run is stored, so all runs of an invocation
     share their `run_ts=` path segment. Every Job also gets
     `--status-configmap ${JOB_NAME}`.
     A locust Job also gets `--metadata` with the target cluster's name,
     location and project, merged with the `BENCHMARK_METADATA` environment
     variable (a JSON object) if set. A `--metadata` in the test's own
     `flags` is merged in too, its keys winning on conflict.
   - Polls until complete/failed/timeout; tails logs; reads `status.json` from
     the `<job-name>` ConfigMap in `benchmarking`, and deletes the Job and the
     ConfigMap.
   - Uninstalls the test's workloads, sweeping every workload if that
     fails, then tears down workloads + substrate.
   - Dispatches fired alerts from `status.json` matching `--context` via
     `alerts/` (see [Alerts](#alerts)).
   - If not the last test, redeploys them so the next run starts clean.

## Choosing a sandbox class

Each entry in `tests.yaml` may set `sandboxClass: gvisor | microvm` (default
`gvisor`). This controls both `spec.sandboxClasses[0].name` on the benchmark WorkerPool
and its `workerImage` (`ateworker-gvisor` vs `ateworker-microvm`). `nighthawk-egress`
deploys its own gVisor rig and accepts only `gvisor`.

For `microvm` tests the target cluster must have KVM-capable nodes. The
orchestrator uploads the microVM assets, so its Workload Identity principal
must be able to write to the bucket they go to. On GKE that is
`<BUCKET_NAME>-assets`, where `BUCKET_NAME` comes from `.ate-dev-env.sh`.

## Setup

```bash
./benchmarking/automation/setup.sh
```

The wizard treats the repo's `.ate-dev-env.sh` as the source of truth for the
target cluster's environment and snapshots it to
`scratch/target-clusters/<name>.sh`. It only prompts for the target cluster
name (the routing key in `tests.yaml`) and the GCP project ID of the
orchestrator image registry. It then builds + pushes the orchestrator image
to `gcr.io/<ORCH_PROJECT_ID>/ate-images/substrate-benchmark-orchestrator:<short-commit>`
(with a `-dirty` suffix if `benchmarking/automation/` has uncommitted
changes) and renders `scratch/cronjob.yaml`, `scratch/test-list.yaml`, and
`scratch/target-clusters.yaml`. You can edit the `.ate-dev-env.sh` for your
workload cluster directly in the config map. 

Then edit the `--repo / --branch / --dest` args in `scratch/cronjob.yaml` and
apply:

```bash
kubectl --context=<orchestration-cluster> apply -f scratch/cronjob.yaml
```

To trigger immediately instead of waiting for the schedule:

```bash
kubectl --context=<orchestration-cluster> -n substrate-benchmark \
  create job --from=cronjob/substrate-benchmark manual-$(date +%s)
```

To change the schedule, edit `spec.schedule` in `scratch/cronjob.yaml` (the
default is `0 3 * * *`, 3am UTC).

## Running from a workstation

Two flags replace the CronJob's clone and ConfigMap:

- `--substrate-dir DIR` builds that checkout as it is, uncommitted changes
  included, instead of cloning `--repo` at `--branch`. Passing `--repo` or
  `--branch` with it is an error. A dirty tree tags its images and results
  `<commit>-dirty-<random>`.
- `--env-file FILE` sources that file for every test, whatever its
  `targetCluster`, instead of `--target-cluster-dir/<targetCluster>.sh`.
  Passing `--target-cluster-dir` with it is an error. The checkout's own `.ate-dev-env.sh` is sourced where it is and left
  alone; any other file is copied in as `.ate-dev-env.sh` for each test and
  removed after it, and the run refuses to start if that would overwrite the
  checkout's own file.

Every test runs `ate-setup delete ate-system` and
`benchmarking/workloads/deploy.sh --delete` on the cluster the env file
names, both before and after the test. Use a dedicated test cluster. Set up
Docker auth for the env file's `KO_DOCKER_REPO` registry before you run it.

You need Python 3.10 or newer, Docker, Git, Go, and `kubectl` on the PATH.
Install any credential plugin your kubeconfig needs. For GKE discovery,
install `gcloud` and `gke-gcloud-auth-plugin`. ko runs from `hack/tools/ko`
through `go tool`. The orchestrator waits up to two minutes for Docker.
Relative paths in command-line flags resolve against your current directory.

```bash
python3 -m venv benchmarking/automation/venv
benchmarking/automation/venv/bin/pip install --require-hashes -r benchmarking/automation/requirements.txt
benchmarking/automation/venv/bin/python -u benchmarking/automation/orchestrator.py \
  --substrate-dir . --env-file .ate-dev-env.sh \
  --dest gs://<DEST_BUCKET>/<PREFIX> \
  --tests benchmarking/automation/tests.yaml --test-name <NAME>
```

[ateapi-cold-resume.md](ateapi-cold-resume.md) walks through a complete run
of the cold resume tests this way. For a quicker loop that only rebuilds the
runner against a cluster that already has substrate, see
[benchmarking/nighthawk-ingress/run-dev.sh](../nighthawk-ingress/run-dev.sh).

## Target cluster credentials

Each target env file sets `KO_DOCKER_REPO` and chooses one credential mode:

- **Existing kubeconfig.** Set `KUBECONFIG` to use that file's current context
  or set `KUBECTL_CONTEXT` to choose a named context. With only
  `KUBECTL_CONTEXT`, the orchestrator looks in the default kubeconfig.
  For a CronJob, mount the kubeconfig in the orchestrator and set its
  absolute path in the target env file. Use an exec plugin for OIDC credentials
  that need refresh. For Kind, set `ATE_INSTALL_KIND=true` to use the Kind
  profile. The default context for that profile is `kind-${KIND_CLUSTER_NAME:-kind}`.
- **GKE discovery.** Set `PROJECT_ID`, `CLUSTER_NAME`, and `CLUSTER_LOCATION`.
  Remove `KUBECTL_CONTEXT` and `KUBECONFIG` from GKE target scripts
  copied by `setup.sh` so the CronJob can fetch its own credentials.

The orchestrator rejects ambiguous or missing target settings before it
deploys or deletes anything. It selects the cluster in a private kubeconfig
and uses it for installation, workloads, Jobs, and cleanup. The source
kubeconfig and its current context stay intact.

## Test cluster prerequisites

Create the test cluster with the substrate-required beta APIs, Workload
Identity, and Managed OpenTelemetry enabled. The control plane must be on
Kubernetes 1.36+. Substrate discovers PodCertificateRequest and
ClusterTrustBundle independently, preferring `certificates.k8s.io/v1` for each
and using `v1beta1` when the stable resource is not served. On GKE 1.36,
enable both beta APIs at cluster creation:

```bash
gcloud container clusters create <CLUSTER_NAME> \
  --location=<CLUSTER_LOCATION> \
  --num-nodes=5 \
  --workload-pool=<PROJECT_ID>.svc.id.goog \
  --managed-otel-scope=COLLECTION_AND_INSTRUMENTATION_COMPONENTS \
  --enable-kubernetes-unstable-apis=certificates.k8s.io/v1beta1/podcertificaterequests,certificates.k8s.io/v1beta1/clustertrustbundles
```

On GKE 1.37 or higher, omit `--enable-kubernetes-unstable-apis`; the
required APIs are served by default. See the [cluster setup guide](https://github.com/ai-on-gke/substrate-gke/blob/main/tools/setup-gcp/README.md#2-create-cluster) in substrate-gke for details.

The orchestration cluster needs Workload Identity but no special APIs. It only
ever runs one pod (the orchestrator + DIND sidecar), so a single zonal node
keeps costs to the minimum:

```bash
gcloud container clusters create <ORCH_CLUSTER_NAME> \
  --location=<ORCH_ZONE> \
  --workload-pool=<ORCH_PROJECT_ID>.svc.id.goog \
  --num-nodes=1
```

## IAM prerequisites

This setup assumes both clusters and the destination GCS bucket already exist.
Two Workload Identity bindings are needed.

Both ServiceAccounts are created by the manifests (`cronjob.yaml` for the
orchestrator KSA, `runner-job.yaml.tmpl` for the runner KSA — applied by
`orchestrator.py` at runtime), so no `kubectl create serviceaccount` steps are
needed. Grant IAM roles directly to each KSA's Workload Identity principal
(no GSA / annotation required). The principal format is:

```
principal://iam.googleapis.com/projects/<PROJECT_NUMBER>/locations/global/workloadIdentityPools/<PROJECT_ID>.svc.id.goog/subject/ns/<NAMESPACE>/sa/<KSA>
```

**Orchestrator pod** (KSA `substrate-benchmark-orchestrator` in namespace
`substrate-benchmark` on the orchestration cluster's project) needs:

- `roles/container.admin` on the test cluster's project — required to manage
  cluster-scoped resources (CRDs, ClusterRoles, ClusterRoleBindings,
  Namespaces) that `ate-setup deploy ate-system` creates.
  `container.developer` is not enough — it intentionally omits the
  `container.clusterRoles.*` and `container.customResourceDefinitions.*`
  permissions.
- `roles/artifactregistry.writer` on `KO_DOCKER_REPO` — for `ko` (substrate
  images) and `docker push` (locust image).
- For tests with a `sweep:` block writing to a `gs://` destination, `roles/storage.objectViewer`
  and `roles/storage.objectCreator` on `gs://<DEST_BUCKET>` so the orchestrator
  can promote the winning step's artifacts from `staging/` to `runs/`.

```bash
ORCH_PRINCIPAL="principal://iam.googleapis.com/projects/<ORCH_PROJECT_NUMBER>/locations/global/workloadIdentityPools/<ORCH_PROJECT_ID>.svc.id.goog/subject/ns/substrate-benchmark/sa/substrate-benchmark-orchestrator"
gcloud projects add-iam-policy-binding <TEST_PROJECT_ID> \
  --role=roles/container.admin --member="${ORCH_PRINCIPAL}"
gcloud projects add-iam-policy-binding <TEST_PROJECT_ID> \
  --role=roles/artifactregistry.writer --member="${ORCH_PRINCIPAL}"
# Required only when tests use a sweep: block with a gs:// destination:
gcloud storage buckets add-iam-policy-binding gs://<DEST_BUCKET> \
  --role=roles/storage.objectViewer --member="${ORCH_PRINCIPAL}"
gcloud storage buckets add-iam-policy-binding gs://<DEST_BUCKET> \
  --role=roles/storage.objectCreator --member="${ORCH_PRINCIPAL}"
```

**Runner Job pod** (KSA `benchmark-runner` in namespace `benchmarking` on the
test cluster's project) needs `roles/storage.objectCreator` on the destination
bucket so `runner.py` can upload results, and `roles/storage.objectViewer` so
that a `cel` input with a `from_test` can find and read that test's run (such as
the suite's 1-user run) under `--dest` (without it, the variable is
`invalid` and says why):

```bash
RUNNER_PRINCIPAL="principal://iam.googleapis.com/projects/<TEST_PROJECT_NUMBER>/locations/global/workloadIdentityPools/<TEST_PROJECT_ID>.svc.id.goog/subject/ns/benchmarking/sa/benchmark-runner"
gcloud storage buckets add-iam-policy-binding gs://<DEST_BUCKET> \
  --role=roles/storage.objectCreator --member="${RUNNER_PRINCIPAL}"
gcloud storage buckets add-iam-policy-binding gs://<DEST_BUCKET> \
  --role=roles/storage.objectViewer --member="${RUNNER_PRINCIPAL}"
```

## Updating tests

`tests.yaml` is delivered to the orchestrator via a ConfigMap mounted at
`/etc/orchestrator/tests.yaml`, so the image doesn't need to be rebuilt when
the test list changes. Just reapply the config map.

## Alerts

Every benchmark runner writes `status.json` to a per-job `ConfigMap` in the
`benchmarking` namespace via `--status-configmap`. `alerts` and
`evaluation_error` are optional keys in `status.json`: runners without
evaluations omit them, and the orchestrator tolerates their absence. Each
runner Job template grants the `benchmark-runner` ServiceAccount a
namespace-scoped `Role` (`benchmark-runner-status`) with `create` on
`configmaps` in `benchmarking`. The orchestrator reads and deletes that
`ConfigMap` with the `Job`, then dispatches matching alerts after cluster
teardown. A matching alert fails the test if its handler raises or names an
unknown action. An `evaluation_error` fails the test as `evaluation-error`
when the test has a matching alert, and logs a warning otherwise:

- `--context CTX`: execution context matched against each alert's `contexts`
  list (`*` always matches, including when `--context` is omitted).
- `--alarm-bells PATH_OR_MODULE`: repeatable flag pointing to a `.py` file or
  dotted Python module exporting `ALARM_BELLS` (a list of classes with `action`
  and `@staticmethod def Act(message, config)`). Built-in actions: `exit_err`
  (raises `AlertFailure` so the orchestrator marks the test failed and exits
  non-zero) and `fail_step` (used by `sweep:` entries to mark a sweep step as
  failed and trigger bisection).

## Sweeps

A `type: locust` entry in `tests.yaml` may add a `sweep:` block (`stepDuration`,
plus optional `start`, `resolution`, and `cleanup`) to search for the highest
passing user count up to `users` within the entry's `duration` budget. Each step
runs as a normal runner Job with `--staging-subdir uNNNN`, uploading under
`<dest>/staging/<name>/run_date=.../run_ts=.../run_tag=<tag>/uNNNN` so per-step
files stay outside `<dest>/runs/`. The orchestrator extends `-t` by
`ceil(users / spawn_rate)`, defaulting `spawn_rate` to `1`.

`cleanup` controls between-step teardown. `full` (default) reinstalls Substrate
and workloads around every step. `on_fail` deploys once and reinstalls only
after a failed step. `none` deploys once and skips between-step teardown. All
modes tear down at the end of the sweep.

Step pass/fail comes from evaluations firing sweep-control AlarmBell plugins.
`fail_step` raises `StepFailure` to bisect down, and custom bells may raise
`SweepAbort`. A job crash, missing `status.json`, `evaluation_error`, or
`invalid` gating condition aborts the sweep. On completion, the orchestrator
copies the highest passing step's artifacts to `<dest>/runs/`, appends
`density_step_NNN` and `density_limit` rows to `stats.jsonl`, writes
`status.json` last, and dispatches any non-sweep-control alerts from the
promoted step.
