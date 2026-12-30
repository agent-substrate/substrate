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
ExternalVolumeClass changes between backends. The example uses `csi-nfs`, the
in-cluster NFS server and CSI driver that the e2e tests use.

All four scenarios run through Locust and `boomer-worker`
(`internal/benchmarking/boomer/storage`), which drives the Substrate API and
records per-phase latencies. Scenarios 3 and 4 also run commands inside the
actors through `atenet-router` (`--storage-mode script`).

## Supported runtimes

| Runtime | Status |
|---|---|
| gVisor | Validated on `csi-nfs` at a small scale |
| microVM | Not validated yet |

## Prerequisites

- Install `gcloud`, `kubectl`, `kubectl ate`, `go`, `jq`, `envsubst`, `docker`
  with `buildx`, and `python3` with `venv`.

- Plan for one node pool of `c3-standard-4` nodes: two infra nodes plus one
  node per worker (see [Size the nodes](#3-size-the-nodes)). Scenarios 3 and 4
  add a node pool with one `c3-standard-44`.

- Use a cluster made for these benchmarks. The setup moves the control plane
  onto the infra nodes and runs a privileged NFS server.

### Get the guide

Run every command from a clone of this repository:

```bash
git clone https://github.com/agent-substrate/substrate.git && cd substrate
```

### Configure the environment

```bash
export PROJECT_ID=<project>
export ZONE=<zone>                # for example us-west1-c
export CLUSTER=<cluster>
export EXTERNAL_VOLUME_CLASS=csi-nfs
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

Install the NFS server and the CSI driver. This also creates the `csi-nfs`
`CsiDriver` and ExternalVolumeClass:

```bash
KO_DEFAULTPLATFORMS=linux/amd64 go run ./cmd/ate-setup setup csi nfs
```

The cluster nodes need the `nfsd` kernel module. On Linux, `ate-setup` also
checks `/proc/filesystems` on your local machine, even for a remote cluster.
If it reports `nfsd` is not active, run `sudo modprobe nfsd` locally and
retry.

The server keeps every volume on its node's boot disk and loses them when its
pod restarts. Scenario 3 with 10 actors needs room there for 10 kernel builds.

To use another backend, install its CSI driver, create its `CsiDriver` and
ExternalVolumeClass as in [CSI volumes](../../docs/guides/csi-volumes.md), and
set `EXTERNAL_VOLUME_CLASS`. Set `CSI_NAMESPACE` and `CSI_CONTROLLER` for
[step 4](#4-keep-the-control-plane-off-the-worker-nodes).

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

### 4. Keep the control plane off the worker nodes

Pick two nodes for infra. [`isolate_infra.sh`](scenarios/isolate_infra.sh)
labels them and moves the control plane, the CSI controller, and the NFS server
onto them before any templates or volumes exist:

```bash
kubectl get nodes
benchmarking/storage/scenarios/isolate_infra.sh <infra-node-1> <infra-node-2>
```

### 5. Deploy the actor template and workers

[`deploy_workloads.sh`](../deploy_workloads.sh) creates the `glutton-storage`
actor template on your ExternalVolumeClass and the `benchmark-worker`
WorkerPool, pinned off the infra nodes:

```bash
./benchmarking/deploy_workloads.sh --deploy --template glutton-storage \
  --external-volume-class "${EXTERNAL_VOLUME_CLASS}" \
  --actor-cpu 95m --actor-memory 256Mi --worker-count "${NODES}" \
  --worker-resources '{"requests":{"cpu":"2","memory":"1Gi"},"limits":{"cpu":"128","memory":"256Gi"}}' \
  --worker-node-affinity '{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"bench-role","operator":"NotIn","values":["infra"]}]}]}}'
kubectl get pods -n benchmark-workloads -l ate.dev/worker-pool=benchmark-worker -o wide
```

Each worker pod should run on its own node, and no worker should run on an
infra node. A 2 CPU request fits one worker per `c3-standard-4`.
A worker reports its limits as its capacity, and Substrate places actors by
that capacity. Limits far above the node let actors fill the node itself.
Without them, density stops early with `no worker has room`.

Create the `benchmark` atespace, where the verification and every scenario put
their actors:

```bash
kubectl ate create atespace benchmark
```

### 6. Deploy Locust with the `storage` user class

The scenarios run inside the cluster through Locust and `boomer-worker`, so
call times do not include a port forward from your machine:

```bash
benchmarking/locust/build_and_push.sh
benchmarking/locust/deploy.sh --deploy --user-class storage
kubectl scale deployment locust -n benchmarking --replicas=0
```

`run_locust.sh` only copies settings from the `locust` Deployment into its own
pod on an infra node, so the Deployment doesn't need a running pod.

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
`csi-nfs`:

```bash
kubectl logs -n kube-system -l app=csi-nfs-node -c nfs --since 10m --tail=-1 | grep NodePublishVolume | tail
```

The log should show `NodePublishVolume` for the actor's volume.

Then delete the test actor:

```bash
kubectl ate delete actor storage-check -a benchmark
```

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
| Retries | `Aborted` conflicts only |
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

## Scenario 2: Density

Actors with volumes are added in steps and kept running until a step fails or
the target maximum is reached. Each step records `CreateActor`,
`ResumeActorFirstResume`, and `DensityStep` latencies.

| Input | Value |
|---|---|
| Worker nodes | `${NODES}` `c3-standard-4`, one worker each, sized as in [step 5](#5-deploy-the-actor-template-and-workers) |
| First step | 40 actors (`START`), created and resumed at once |
| Later steps | 20 more actors (`STEP`) at once |
| Settle between steps | 15 s (`--storage-settle`) |
| Stop when | a create or first resume fails, or `max_actors` is reached |
| Actor resources | 95m CPU, 256 MiB memory |
| Volume | 1 GiB from `${EXTERNAL_VOLUME_CLASS}` |
| Retries | `Aborted` conflicts only. Any other failed create or first resume ends the run |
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

The worker should run on the new node.

### 2. Build the actor image

The image has git, the kernel build tools and
[ate-env-guest](https://github.com/agent-substrate/env), which runs the
commands. Templates need the image pinned by digest:

```bash
export CODING_REPO=<registry>/storage-bench-coding
docker build --platform linux/amd64 -t "${CODING_REPO}" benchmarking/storage/images/coding
docker push "${CODING_REPO}"
export CODING_IMAGE="${CODING_REPO}@$(go run github.com/google/go-containerregistry/cmd/crane@latest digest "${CODING_REPO}")"
```

### 3. Start the git mirror

Actors clone from a mirror in the cluster, so GitHub's speed doesn't change the
results. It runs on an infra node from
[step 4](#4-keep-the-control-plane-off-the-worker-nodes) and fetches the
repositories once, which takes about 20 minutes:

```bash
kubectl create configmap git-mirror-scripts -n benchmarking \
  --from-file=benchmarking/storage/manifests/git-mirror/fetch.sh \
  --from-file=benchmarking/storage/manifests/git-mirror/serve.sh \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f benchmarking/storage/manifests/git-mirror/git-mirror.yaml
kubectl wait --for=condition=Available deployment/git-mirror -n benchmarking --timeout=60m
```

### 4. Create the actor templates

Scenario 3 uses `coding-build` and scenario 4 uses `coding-git`:

```bash
TEMPLATE_NAME=coding-build ACTOR_CPU_MILLICORES=3000 ACTOR_MEMORY_BYTES=8589934592 \
  envsubst < benchmarking/storage/manifests/coding-template.yaml | kubectl ate --preview create actor-template -f -
TEMPLATE_NAME=coding-git ACTOR_CPU_MILLICORES=4000 ACTOR_MEMORY_BYTES=8589934592 \
  envsubst < benchmarking/storage/manifests/coding-template.yaml | kubectl ate --preview create actor-template -f -
```

Wait until both templates report a `goldenTag` before running scenarios 3 and 4:

```bash
for t in coding-build coding-git; do
  kubectl ate get actor-template "${t}" -a benchmark-workloads -o json \
    | jq '{name: .metadata.name, golden: .status.goldenSnapshotStatus}'
done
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
| Volume | 10 GiB from `${EXTERNAL_VOLUME_CLASS}` |
| Repository | One commit of the Linux tree from the git mirror, served over dumb HTTP |
| Steps | [build.steps](../../internal/benchmarking/boomer/storage/scripts/build.steps): `git clone`, `make defconfig` and `make -j3`, edit and commit 10 files, `make -j3` again |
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
| Volume | 10 GiB from `${EXTERNAL_VOLUME_CLASS}` |
| Repositories | Kubernetes (older release `release-1.28`, edits `*.go` files) and Linux (`v6.6`, `*.c` files), from the git mirror over smart HTTP |
| Steps | [gitrepos.steps](../../internal/benchmarking/boomer/storage/scripts/gitrepos.steps) |
| Git settings | `checkout.workers=20` (`CHECKOUT_WORKERS`). `CHECK_STAT=minimal` adds `core.checkStat=minimal` |
| Suspend mode | `DURABILITY_MODE_SYNCHRONOUS` |
| Idle between suspend and resume | 30 s (`IDLE`) |
| Client | Locust / `boomer-worker` (`--storage-mode script --storage-script gitrepos`) |

```bash
benchmarking/storage/scenarios/gitrepos.sh /tmp/git-kubernetes kubernetes
benchmarking/storage/scenarios/gitrepos.sh /tmp/git-linux linux
CHECK_STAT=minimal benchmarking/storage/scenarios/gitrepos.sh /tmp/git-linux-checkstat linux
```

## Troubleshooting

### Common failure modes

- **Density stops early with `no worker has room`**:
  the worker's limits cap its capacity. Apply the limits from
  [step 5](#5-deploy-the-actor-template-and-workers).
- **Creating `glutton-storage` fails with a preview error**: the template has
  an external volume, which needs the `ExternalVolumes` gate on the server and
  `--preview` on the client.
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
kubectl ate delete actor-template coding-build -a benchmark-workloads
kubectl ate delete actor-template coding-git -a benchmark-workloads
kubectl delete -f benchmarking/storage/manifests/git-mirror/git-mirror.yaml
kubectl delete configmap git-mirror-scripts -n benchmarking
gcloud container node-pools delete coding --cluster "${CLUSTER}" --zone "${ZONE}" --project "${PROJECT_ID}" --quiet
kubectl ate delete atespace benchmark
./benchmarking/locust/deploy.sh --delete
./benchmarking/deploy_workloads.sh --delete
benchmarking/storage/scenarios/isolate_infra.sh --undo
kubectl ate delete external-volume-class csi-nfs
kubectl ate delete csi-driver csi-nfs
kubectl delete -f hack/third_party/csi-driver-nfs/deploy/ -f hack/csi/nfs-server.yaml
kubectl delete service/csi-nfs-controller configmap/csi-nfs-envoy-config -n kube-system
```

Then scale the node pool back down.

If you delete the cluster too, delete the Postgres volume first. Deleting the
cluster leaves its 500 GiB disk behind:

```bash
kubectl scale statefulset postgres -n ate-system --replicas=0
kubectl delete pvc data-postgres-0 -n ate-system
```
