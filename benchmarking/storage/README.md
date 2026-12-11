# Storage benchmarks for external volumes

## Overview

This guide measures actors that use external volumes on Agent Substrate. It
answers these questions:

1. **Latency:** how fast does one actor with a volume suspend and resume?
2. **Density:** how many actors with volumes fit on one node, and what runs
   out first?
3. **Build:** how long does a coding agent take to clone and build the Linux
   kernel on a volume, alone and with 10 actors at once?
4. **Git repositories:** how long do common git commands take on a volume
   with the full Kubernetes or Linux history, before and after a resume?

The steps work with any CSI driver that Substrate supports. Only the
ExternalVolumeClass changes between backends. The example uses
[Filestore agent volumes](https://docs.cloud.google.com/filestore/docs/agent-substrate).

| Backend | Setup | ExternalVolumeClass |
|---|---|---|
| Filestore agent volumes | [manifests/backends/filestore](manifests/backends/filestore/README.md) | [external_volume_class.yaml](manifests/backends/filestore/external_volume_class.yaml) |

All four scenarios run through Locust and `boomer-worker`
(`internal/benchmarking/boomer/storage`), which drives the Substrate API and
records per-phase latencies. Scenarios 3 and 4 also run commands inside the
actors through `atenet-router` (`--storage-mode script`).

## Supported runtimes

| Runtime | Status |
|---|---|
| gVisor | Validated with the reference results below |
| microVM | Not validated yet |

## Prerequisites

- Install `gcloud`, `kubectl`, `kubectl ate`, `go`, `jq` and `envsubst`.
  Scenarios 3 and 4 also need `docker` to build their actor image.

- Plan for one node pool of `c3-standard-4` nodes: two infra nodes plus one
  node per worker (see [Size the nodes](#3-size-the-nodes)). Scenarios 3 and 4
  add a node pool with one `c3-standard-44`.

- For Filestore, get volume pool access for your project, as the
  [Filestore setup](manifests/backends/filestore/README.md) describes.

- Use a cluster made for these benchmarks. The setup turns off the GKE
  Filestore add-on and runs a privileged DaemonSet on every node except the
  infra nodes.

### Get the guide

Run every command from a clone of this repository:

```bash
git clone https://github.com/agent-substrate/substrate.git && cd substrate
```

### Configure the environment

```bash
export PROJECT_ID=<project>
export REGION=<region>            # for example us-west1
export ZONE=<zone>                # for example us-west1-c
export CLUSTER=<cluster>
export POOL=<volume-pool-name>
export EXTERNAL_VOLUME_CLASS=storage-bench
```

## Installation Instructions

### 1. Install Agent Substrate

Create the cluster with the
[GKE installation guide](https://docs.cloud.google.com/kubernetes-engine/ai-ml/install-overview-substrate).
Then create the snapshot bucket and the snapshot transfer service account with
`tools/setup-gcp create bucket` and `create iam` from
[substrate-gke](https://github.com/ai-on-gke/substrate-gke/tree/main/tools/setup-gcp).

Install Substrate from this checkout with the `ExternalVolumes` preview gate
on:

```bash
gcloud container clusters get-credentials "${CLUSTER}" --location "${ZONE}" --project "${PROJECT_ID}"
export CLUSTER_NAME="${CLUSTER}" CLUSTER_LOCATION="${ZONE}"
export KO_DOCKER_REPO=<registry>             # where ko pushes the images it builds
export SNAPSHOT_LOCATION=gs://<bucket>/      # the bucket setup-gcp created
export SNAPSHOT_TRANSFER_GSA_NAME=ate-snapshot-transfer
ATE_PREVIEW=ExternalVolumes \
  ATE_INGRESS_ALLOWED_SPIFFE_IDS=spiffe://cluster.local/ns/benchmarking/sa/default \
  KO_DEFAULTPLATFORMS=linux/amd64 go run ./cmd/ate-setup deploy ate-system \
  --sandbox-classes=gvisor --credential-provider='{"enabled":false}'
```

`ATE_INGRESS_ALLOWED_SPIFFE_IDS` allows `boomer-worker` to reach actors through
`atenet-router` in scenarios 3 and 4. `KO_DEFAULTPLATFORMS` builds the images
for amd64 nodes only, which the default `docker` builder can do for the
`envoy-dataplane` image. [ate-setup](../../cmd/ate-setup/README.md) lists the
other install settings.

### 2. Set up the storage backend

Follow the backend's README. It installs the CSI driver, creates the storage,
registers the driver with a `CsiDriver` and creates `${EXTERNAL_VOLUME_CLASS}`.
For Filestore, see
[manifests/backends/filestore](manifests/backends/filestore/README.md).

### 3. Size the nodes

Resize the node pool to `NODES` plus two infra nodes. Pin the autoscaler first
so it does not move actors during a run:

```bash
export NODES=1          # one worker node for scenarios 1 and 2
export NODE_POOL=<node-pool>
gcloud container node-pools update "${NODE_POOL}" --cluster "${CLUSTER}" --zone "${ZONE}" --project "${PROJECT_ID}" \
  --enable-autoscaling --min-nodes $((NODES + 2)) --max-nodes $((NODES + 2)) --quiet
gcloud container clusters resize "${CLUSTER}" --node-pool "${NODE_POOL}" --num-nodes $((NODES + 2)) \
  --zone "${ZONE}" --project "${PROJECT_ID}" --quiet
```

### 4. Deploy the actor template and workers

[`workloads/deploy.sh`](../workloads/deploy.sh) creates the `glutton-storage`
actor template on your ExternalVolumeClass and the `benchmark-worker`
WorkerPool:

```bash
./benchmarking/workloads/deploy.sh --deploy --external-volume-class "${EXTERNAL_VOLUME_CLASS}" \
  --actor-cpu 95m --actor-memory 256Mi --worker-count "${NODES}"
```

Then size the workers. A 2 CPU request fits one worker per `c3-standard-4`.
A worker reports its limits as its capacity, and Substrate places actors by
that capacity. Limits far above the node let actors fill the node itself.
Without them, 95m actors stop at about 40 per worker with `no worker has room`.

```bash
kubectl patch workerpool benchmark-worker -n benchmark-workloads --type merge -p '{"spec":{"template":{
  "resources":{"requests":{"cpu":"2","memory":"1Gi"},"limits":{"cpu":"128","memory":"256Gi"}}}}}'
```

Create the `benchmark` atespace, where the verification and every scenario put
their actors:

```bash
kubectl ate create atespace benchmark
```

### 5. Keep the control plane off the worker nodes

Pick two nodes for infra. [`isolate_infra.sh`](scenarios/isolate_infra.sh)
labels them, moves the control plane and the CSI controller onto them, and
keeps workers off them:

```bash
kubectl get nodes
benchmarking/storage/scenarios/isolate_infra.sh <infra-node-1> <infra-node-2>
kubectl get pods -n benchmark-workloads -l ate.dev/worker-pool=benchmark-worker -o wide
```

Each worker pod should run on its own node, and no worker should run on an
infra node.

### 6. Deploy Locust with the `storage` user class

The scenarios run inside the cluster through Locust and `boomer-worker`, so
call times do not include a port forward from your machine:

```bash
benchmarking/locust/build_and_push.sh
benchmarking/locust/deploy.sh --deploy --user-class storage
kubectl patch deployment locust -n benchmarking --type merge \
  -p '{"spec":{"template":{"spec":{"nodeSelector":{"bench-role":"infra"}}}}}'
```

The patch keeps Locust on the infra nodes, so it doesn't use memory on the
measured worker nodes. `run_locust.sh` runs its pod with the same node
selector.

Grant the `benchmarking/default` pod identity owner access so `boomer-worker`
can create and delete actors:

```bash
cat <<'EOF' | kubectl ate create access-policy --global -f -
bindings:
- role: owner
  members:
  - user:system:serviceaccount:ate-system:ate-client
  - user:spiffe://cluster.local/ns/benchmarking/sa/default
EOF
```

If a global access policy already exists, fetch it with
`kubectl ate get access-policy --global -o yaml`, add the `benchmarking/default`
member, and apply it with `kubectl ate update access-policy --global -f -`. You
can also pass both principals in `ATE_API_AUTHZ_BOOTSTRAP_OWNERS` during
[step 1](#1-install-agent-substrate).

## Verification

### 1. One actor suspends and resumes

```bash
kubectl ate --preview create actor storage-check -a benchmark --template benchmark-workloads/glutton-storage
kubectl ate resume actor storage-check -a benchmark
kubectl ate suspend actor storage-check -a benchmark
kubectl ate resume actor storage-check -a benchmark
kubectl ate get actor storage-check -a benchmark
```

Every call should succeed, and the actor should end in `ACTOR_STATE_RUNNING`.

### 2. The CSI driver mounted the volume

The first resume creates the volume, and every resume mounts it. For
Filestore:

```bash
kubectl logs -n gcp-filestore-csi-driver -l app=gcp-filestore-csi-driver -c gcp-filestore-driver --since 10m \
  | grep -E 'NodeStageVolume|NodePublishVolume' | tail
kubectl ate delete actor storage-check -a benchmark
```

The log should show `NodeStageVolume` and `NodePublishVolume` for the actor's
volume.

## Scenario 1: Latency

One actor runs 30 cycles of create, first resume, suspend, resume and delete.
Each cycle uses a new actor, so every first resume creates a new volume.

| Input | Value |
|---|---|
| Actors | 1 |
| Cycles | 30 |
| Actor resources | 95m CPU, 256 MiB memory |
| Volume | 1 GiB from `${EXTERNAL_VOLUME_CLASS}` |
| Suspend mode | `DURABILITY_MODE_ASYNCHRONOUS` (`SuspendActorAsync`) by default; pass `--lifecycle-mode sync` for `DURABILITY_MODE_SYNCHRONOUS` |
| Pause between steps | 15 s, excluded from the call times |
| Retries | `--storage-retry-contention false` by default (pass `true` for volume pool contention) |
| Client | Locust / `boomer-worker` (`--user-class storage`) |

```bash
benchmarking/storage/scenarios/latency.sh /tmp/latency 30
```

A local output directory saves `logs.txt` with the Locust summary table and
`[boomer]` logs. Passing a `gs://...` path also uploads `stats.csv`,
`stats_history.csv`, `failures.csv`, `stats.jsonl`, `traces.txt`, `status.json`,
and `logs.txt`. Local directories need no GCS grant. To write to a GCS bucket,
grant `benchmarking/default` object creator access on it first:

```bash
PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')"
gcloud storage buckets add-iam-policy-binding gs://<bucket> \
  --role=roles/storage.objectCreator \
  --member="principal://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog/subject/ns/benchmarking/sa/default"
```

### Reference results

P50 / P90 over 30 cycles:

| Call | Time |
|---|---|
| CreateActor | 0.01 / 0.09 s |
| First ResumeActor, which creates the volume | 0.28 / 0.41 s |
| SuspendActorAsync | 0.23 / 0.28 s |
| ResumeActor | 0.15 / 0.20 s |
| DeleteActor | 0.20 / 0.22 s |

The CSI driver logs from the same run give mount (`NodeStageVolume`) at
37 / 53 ms and unmount (`NodeUnstageVolume`) at 15 / 17 ms. A resume mounts
the volume but does not create it.

With only the default options (`vers=3,proto=tcp,mountproto=tcp,nolock`) and
the kernel's 128 KiB read ahead, the same pool gave a first resume of
0.25 / 0.34 s, a resume of 0.13 / 0.15 s and a mount of 28 / 46 ms. The tuned
options cost about 9 ms per mount here, because this workload reads no files.
They are the Filestore recommendation for workloads that read and write data.

Environment: Substrate at `94e0a26a` with `7be78c4c` applied, gVisor
`release-20261102.0`, `c3-standard-4` nodes in `us-west1-c` (two infra, one
worker), Filestore agent volumes from a zone aware pool with the
[reference layout](manifests/backends/filestore/README.md#2-create-a-volume-pool),
`mount-options: vers=3,proto=tcp,mountproto=tcp,nolock,nconnect=8,rsize=524288,wsize=524288,actimeo=60`,
and a 16 MiB read ahead (`read_ahead_kb=16384`).

## Scenario 2: Density

Actors with volumes are added in steps and kept running until a step fails or
the target maximum is reached. Each step records `CreateActor`,
`ResumeActorFirstResume`, and `DensityStep` latencies.

| Input | Value |
|---|---|
| Worker nodes | `${NODES}` `c3-standard-4`, one worker each, sized as in [step 4](#4-deploy-the-actor-template-and-workers) |
| First step | 40 actors (`START`), created and resumed at once |
| Later steps | 20 more actors (`STEP`) at once |
| Settle between steps | 15 s (`--storage-settle`) |
| Stop when | a create or first resume fails, or `max_actors` is reached |
| Actor resources | 95m CPU, 256 MiB memory |
| Volume | 1 GiB from `${EXTERNAL_VOLUME_CLASS}` |
| Retries | `Aborted` conflicts only (`--storage-retry-contention false` by default). Any other failed create or first resume ends the run |
| Client | Locust / `boomer-worker` (`--storage-mode density`) |

```bash
benchmarking/storage/scenarios/density.sh /tmp/density 1000
```

`boomer-worker` deletes all created actors when the run finishes. If you stop
`run_locust.sh` early, delete the runner pod and any remaining `storage-*`
actors in atespace `benchmark` (see [Troubleshooting](#troubleshooting)). Each
completed step and the final `max_actors` count are logged in
`/tmp/density/logs.txt`. Passing a `gs://...` path also saves
`StorageDensityMaxActors` in `stats.csv` (in the `Average Content Size` column).

### Reference results

One `c3-standard-4` worker node with 16 GiB of memory. The NFS mounts and node
memory columns came from node sampling during the reference run. These
historical reference results were recorded over a local port forward, while
`run_locust.sh` runs inside the cluster:

| Running actors | First resume P50 / P90 | NFS mounts | Node memory free | Worker node working set |
|---|---|---|---|---|
| 40 | 2.49 / 3.13 s | 80 | 13,439 MiB | 2,556 MiB |
| 100 | 1.36 / 1.71 s | 200 | 12,509 MiB | 3,486 MiB |
| 200 | 1.65 / 1.95 s | 400 | 10,890 MiB | 5,105 MiB |
| 300 | 1.86 / 2.22 s | 600 | 9,332 MiB | 6,664 MiB |
| 400 | 2.20 / 2.59 s | 800 | 7,780 MiB | 8,215 MiB |
| 500 | 1.74 / 2.55 s | 1,000 | 6,275 MiB | 9,721 MiB |
| 600 | 2.22 / 2.91 s | 1,200 | 4,615 MiB | 11,381 MiB |
| 700 | 5.28 / 7.42 s | 1,400 | 3,180 MiB | 12,815 MiB |
| 720 | 20 failed with `Unavailable` | worker evicted | | |

**700 actors fit, and node memory is the limit.** Both the tuned and default
mount settings reached 700 actors and evicted at 720. Each running actor uses
about 17 MiB. At 720, the node fell below kubelet's 100 MiB eviction threshold
while the new actors resumed. Kubelet evicted the worker pod, which held about
12.5 GiB, and all its actors crashed. Each actor has two NFS mounts, and neither
the mount count nor the mount time was a limit.

The free memory that the kubelet summary API reports stopped falling at about
3.2 GiB after 600 actors. The working set column shows the node filling up.

Environment: Substrate at `94e0a26a` with `7be78c4c` applied, gVisor
`release-20261102.0`, one worker on one `c3-standard-4` in `us-west1-c` plus two
infra nodes, and the same pool, mount options and read ahead as scenario 1.

## Coding scenario setup

Scenarios 3 and 4 run a coding agent's commands in actors with 10 GiB volumes
on a `c3-standard-44` node. Do these steps after the installation steps above.

### 1. Add the node and move the worker

```bash
gcloud container node-pools create coding --cluster "${CLUSTER}" --zone "${ZONE}" --project "${PROJECT_ID}" \
  --machine-type c3-standard-44 --num-nodes 1 --node-labels bench-role=coding --quiet
kubectl patch workerpool benchmark-worker -n benchmark-workloads --type merge -p '{"spec":{"template":{"nodeAffinity":{
  "requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[
  {"matchExpressions":[{"key":"bench-role","operator":"In","values":["coding"]}]}]}}}}}'
kubectl get pods -n benchmark-workloads -l ate.dev/worker-pool=benchmark-worker -o wide
```

The worker should run on the new node. The read ahead DaemonSet from the
backend setup also runs there.

### 2. Create a pool of 10 GiB volumes

The coding scenarios use 10 GiB volumes from a pool of their own, as the
reference results did. Create it as in the
[Filestore setup](manifests/backends/filestore/README.md#2-create-a-volume-pool)
with `defaultVolumeQuotaMib` set to 10240, then its ExternalVolumeClass:

```bash
export CODING_POOL=<coding-volume-pool-name>
export CODING_VOLUME_CLASS=storage-bench-coding
POOL="${CODING_POOL}" EXTERNAL_VOLUME_CLASS="${CODING_VOLUME_CLASS}" \
  envsubst < benchmarking/storage/manifests/backends/filestore/external_volume_class.yaml \
  | kubectl ate --preview create external-volume-class -f -
```

The reference results used one regional 4 TiB instance with up to 100
volumes. Ask the Filestore team for that layout.

### 3. Build the actor image

The image has git, the kernel build tools and
[ate-env-guest](https://github.com/agent-substrate/env), which runs the
commands. Templates need the image pinned by digest:

```bash
export CODING_REPO=<registry>/storage-bench-coding
docker build --platform linux/amd64 -t "${CODING_REPO}" benchmarking/storage/images/coding
docker push "${CODING_REPO}"
export CODING_IMAGE="${CODING_REPO}@$(go run github.com/google/go-containerregistry/cmd/crane@latest digest "${CODING_REPO}")"
```

### 4. Start the git mirror

Actors clone from a mirror in the cluster, so GitHub's speed doesn't change the
results. It runs on an infra node from
[step 5](#5-keep-the-control-plane-off-the-worker-nodes) and fetches the
repositories once, which takes about 20 minutes:

```bash
kubectl create configmap git-mirror-scripts -n benchmarking \
  --from-file=benchmarking/storage/manifests/git-mirror/fetch.sh \
  --from-file=benchmarking/storage/manifests/git-mirror/serve.sh \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f benchmarking/storage/manifests/git-mirror/git-mirror.yaml
kubectl wait --for=condition=Available deployment/git-mirror -n benchmarking --timeout=60m
```

### 5. Create the actor templates

Scenario 3 uses `coding-build` and scenario 4 uses `coding-git`:

```bash
TEMPLATE_NAME=coding-build ACTOR_CPU_MILLICORES=3000 ACTOR_MEMORY_BYTES=8589934592 \
  envsubst < benchmarking/storage/manifests/coding-template.yaml | kubectl ate --preview create actor-template -f -
TEMPLATE_NAME=coding-git ACTOR_CPU_MILLICORES=4000 ACTOR_MEMORY_BYTES=8589934592 \
  envsubst < benchmarking/storage/manifests/coding-template.yaml | kubectl ate --preview create actor-template -f -
```

## Scenario 3: Build

Each actor clones the Linux kernel, builds it, edits and commits 10 files, and
builds again. After each step but the last build, the actor suspends, stays
idle and resumes, and `git status` runs on the remounted volume.

| Input | Value |
|---|---|
| Worker node | One `c3-standard-44` with one worker, from [coding setup](#coding-scenario-setup) |
| Actors | 1, then 10 at once |
| Actor resources | 3 vCPU, 8 GiB memory |
| Volume | 10 GiB from `${CODING_VOLUME_CLASS}` |
| Repository | One commit of the Linux tree from the git mirror, served over dumb HTTP |
| Steps | [build.steps](scenarios/build.steps): `git clone`, `make defconfig` and `make -j3`, edit and commit 10 files, `make -j3` again |
| Git setting | `checkout.workers=20` (`CHECKOUT_WORKERS`) |
| Suspend mode | `DURABILITY_MODE_SYNCHRONOUS`, which returns once the snapshot is in durable storage |
| Idle between suspend and resume | 60 s (`IDLE`) |
| Client | Locust / `boomer-worker` (`--storage-mode script --storage-script build`) |

```bash
benchmarking/storage/scenarios/build.sh /tmp/build 1
benchmarking/storage/scenarios/build.sh /tmp/build-10 10
```

Step times come from the process start and exit times in the actor and are
recorded in Locust's output under `/tmp/build`. `boomer-worker` deletes its
actors when the run finishes. If you stop `run_locust.sh` early, delete the
runner pod and any remaining `storage-*` actors in atespace `benchmark` (see
[Troubleshooting](#troubleshooting)).

### Reference results

P50 per step. Each column is one run. Suspend, resume and `git status` show the
P50 over all actors of the 3 times each ran. These historical reference results
were recorded over a local port forward, while `run_locust.sh` runs inside the
cluster.

| Step | 1 actor | 10 actors |
|---|---|---|
| `git clone` | 386 s | 941 s |
| `make defconfig` and `make -j3` | 1,377 s | 2,215 s |
| Edit and commit 10 files | 17.5 s | 91.5 s |
| Incremental `make -j3` | 138 s | 296 s |
| SuspendActor / ResumeActor | 0.88 / 0.14 s | 0.91 / 0.11 s |
| `git status` after resume | 50.9 s | 183 s |

With 10 actors at once, clone, edit and commit, the incremental build and
`git status` take 2 to 5 times as long as with one actor, and the full build
1.6 times as long. The 10 actors share one Filestore instance. Suspend and
resume times barely change.

Environment: Substrate at `94e0a26a` with `7be78c4c` applied, gVisor
`release-20261102.0`, one `c3-standard-44` worker node in `us-west1-c`, and a
Filestore pool of one regional 4 TiB instance with the mount options and read
ahead from scenario 1.

## Scenario 4: Git repositories

One actor clones a repository with its full history, checks out an older
release, edits and commits 10 files, and runs `git grep` twice. After clone,
checkout, edit and commit, and the second grep, the actor suspends, stays idle
and resumes. `git status` then runs twice, cold and warm, except before
`git grep`, so the first grep starts cold.

| Input | Value |
|---|---|
| Worker node | One `c3-standard-44` with one worker, from [coding setup](#coding-scenario-setup) |
| Actors | 1 |
| Actor resources | 4 vCPU, 8 GiB memory |
| Volume | 10 GiB from `${CODING_VOLUME_CLASS}` |
| Repositories | Kubernetes (older release `release-1.28`, edits `*.go` files) and Linux (`v6.6`, `*.c` files), from the git mirror over smart HTTP |
| Steps | [gitrepos.steps](scenarios/gitrepos.steps) |
| Git settings | `checkout.workers=20` (`CHECKOUT_WORKERS`). `CHECK_STAT=minimal` adds `core.checkStat=minimal` |
| Suspend mode | `DURABILITY_MODE_SYNCHRONOUS` |
| Idle between suspend and resume | 30 s (`IDLE`) |
| Client | Locust / `boomer-worker` (`--storage-mode script --storage-script gitrepos`) |

```bash
benchmarking/storage/scenarios/gitrepos.sh /tmp/git-kubernetes kubernetes
benchmarking/storage/scenarios/gitrepos.sh /tmp/git-linux linux
CHECK_STAT=minimal benchmarking/storage/scenarios/gitrepos.sh /tmp/git-linux-checkstat linux
```

### Reference results

One run per column. Suspend, resume and `git status` show the P50 of the 3 or
4 times each ran in that run. The other steps ran once. These historical
reference results were recorded over a local port forward, while `run_locust.sh`
runs inside the cluster.

| Step | Kubernetes | Kubernetes, `checkStat=minimal` | Linux | Linux, `checkStat=minimal` |
|---|---|---|---|---|
| `git clone` | 202 s | 204 s | 727 s | 715 s |
| `git checkout` of the older release | 106 s | 113 s | 320 s | 311 s |
| Edit and commit 10 files | 4.81 s | 5.49 s | 14.0 s | 14.5 s |
| `git grep` after resume | 20.4 s | 21.3 s | 66.4 s | 70.9 s |
| `git grep` again | 8.34 s | 8.96 s | 26.1 s | 25.9 s |
| SuspendActor / ResumeActor | 0.46 / 0.14 s | 0.51 / 0.14 s | 0.69 / 0.16 s | 0.71 / 0.14 s |
| `git status` after resume | 17.6 s | 19.4 s | 47.4 s | 42.3 s |
| `git status` again | 7.11 s | 7.82 s | 16.7 s | 16.7 s |

The repositories are 1.4 GiB (Kubernetes) and 6.2 GiB (Linux) of git history.
`core.checkStat=minimal` changes `git status` by about 10% at most, in both
directions.

Environment: the same cluster, node, worker and volume pool as scenario 3.

## Troubleshooting

### Common failure modes

- **Density stops at about 40 actors per worker with `no worker has room`**:
  the worker's limits cap its capacity. Apply the limits from
  [step 4](#4-deploy-the-actor-template-and-workers).
- **Creating `glutton-storage` fails with a preview error**: the template has
  an external volume, which needs the `ExternalVolumes` gate on the server and
  `--preview` on the client.
- **First resume fails with `concurrency contention ... please retry`**: many
  first resumes are claiming volumes from the pool at once. Run
  `benchmarking/storage/scenarios/latency.sh /tmp/latency 30 --storage-retry-contention true`
  to retry it (extra flags come after `repeat`). Density counts it as a failure.
- **First resume fails with `429` or `no available volumes`**: the volume pool
  is empty. If it never had volumes, your project is not set up for volume
  pools, so ask the Filestore team. Otherwise wait for it to refill or ask for
  more spare volumes.
- **NFS mount options have no effect**: check that they are in the
  ExternalVolumeClass's `parameters.mount-options`, where the reference results
  set them, and that `grep nfs /proc/mounts` on a worker node shows them.
- **Changing `nconnect` has no effect on an existing node**: the Linux NFS
  client reuses the first active mount's connection count per Filestore IP.
  Suspend or delete running actors on the node before mounting with new options.
- **Volume calls fail after about a day**: the Filestore CSI controller's mTLS
  certificate expired. Restart `gcp-filestore-csi-controller`.
- **Volume calls fail with `Unavailable` after you reinstall Substrate**: the
  Filestore CSI controller still trusts the old install's CA. Restart
  `gcp-filestore-csi-controller`.
- **Cleanup fails with `ResourceExhausted` from `DeleteVolume`**: Filestore
  limits how fast volumes are deleted. Wait a minute and run the delete again.
- **Every actor on a node crashes at once during density**: this is the limit.
  Kubelet evicted the worker for low memory, and the step before is the
  result.
- **A script step fails**: `logs.txt` under the output directory (and
  `failures.csv` when using a `gs://...` path) includes the tail of the
  command's stderr.
- **Leftover `storage-*` actors after stopping a run early**: if you interrupt
  `run_locust.sh` and delete the running pod before `boomer-worker` finishes
  cleanup, list and delete the remaining actors in atespace `benchmark`:

  ```bash
  kubectl ate get actors -a benchmark
  kubectl ate get actors -a benchmark -o json \
    | jq -r '.actors[]?.metadata.name // empty | select(startswith("storage-"))' \
    | while IFS= read -r actor; do kubectl ate delete actor "${actor}" -a benchmark; done
  ```

## Cleanup

```bash
kubectl ate --preview delete actor-template coding-build -a benchmark-workloads
kubectl ate --preview delete actor-template coding-git -a benchmark-workloads
kubectl delete -f benchmarking/storage/manifests/git-mirror/git-mirror.yaml
kubectl delete configmap git-mirror-scripts -n benchmarking
kubectl ate delete external-volume-class "${CODING_VOLUME_CLASS}"
curl -s -X DELETE -H "Authorization: Bearer $(gcloud auth print-access-token)" -H "x-goog-user-project: ${PROJECT_ID}" \
  "https://file.googleapis.com/v1beta1/projects/${PROJECT_ID}/locations/${REGION}/volumePools/${CODING_POOL}"
gcloud container node-pools delete coding --cluster "${CLUSTER}" --zone "${ZONE}" --project "${PROJECT_ID}" --quiet
kubectl ate delete atespace benchmark
./benchmarking/locust/deploy.sh --delete
./benchmarking/workloads/deploy.sh --delete
benchmarking/storage/scenarios/isolate_infra.sh --undo
```

Then delete the backend's storage as its
[README](manifests/backends/filestore/README.md#cleanup) describes, and scale
the node pool back down.

If you delete the cluster too, delete the Postgres volume first. Deleting the
cluster leaves its 500 GiB disk behind:

```bash
kubectl scale statefulset postgres -n ate-system --replicas=0
kubectl delete pvc data-postgres-0 -n ate-system
```
