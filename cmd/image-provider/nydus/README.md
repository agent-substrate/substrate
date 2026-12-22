# Nydus Image Provider Plugin

`cmd/image-provider/nydus` implements the `imageprovider.v1preview.ImageProviderPlugin`
gRPC service (`api/imageprovider/v1preview`) backed by [Nydus](https://nydus.dev/)
for on-demand container image loading on Kubernetes and Linux nodes, using the
shared plugin driver library in `internal/imageprovider/plugin`.

## Implemented scope (standalone fusedev)

This plugin implements the portable **Standalone Nydus (`fusedev`)** mode:

- Runs `containerd-nydus-grpc` with a shared `nydusd` daemon in FUSE mode
  (`--fs-driver=fusedev`), reading Nydus RAFS v6 images directly from any OCI
  registry.
- Bundles `nydusd` v2.4.7 into `nydus-snapshotter` v0.16.1 via the multi-arch
  Dockerfile in `cmd/image-provider/nydus/snapshotter/Dockerfile`, avoiding
  runtime downloads from GitHub on private or egress-restricted clusters.
- Works on `kind` clusters and standard Kubernetes nodes (including GKE Ubuntu
  and COS) using `/dev/fuse`, with no Dragonfly control plane, no dedicated
  seed nodes, and no runtime kernel-module compilation.
- Exercises the full `ImageProviderPlugin` gRPC contract (`GetPluginInfo`,
  `SetCredentials`, `PrepareImage`, `ReleaseImage`, `ReconcileImages`,
  decline/fallback for non-Nydus images, and `SIGTERM` drain). `SetCredentials`
  writes username/password credentials (including OAuth access tokens such as
  Artifact Registry `oauth2accesstoken`, or base64-decoded Docker `Auth`
  values) into a pod-local tmpfs `DOCKER_CONFIG`, which `containerd-nydus-grpc`
  v0.16.1 periodically hot-reloads into active `fusedev` mounts. Token-only
  credentials (`IdentityToken` / `RegistryToken`) are declined with
  `FailedPrecondition` so callers fall back cleanly.

### Known limitations

- **Single credential per registry host (`DOCKER_CONFIG`):** Docker
  `config.json` stores one entry per registry host (for example one entry for
  `us-docker.pkg.dev`). Different tenants sharing the same registry host with
  distinct credentials overwrite each other's entry, and anonymous pulls clear
  any stale entry for that host from `config.json`. True per-tenant or
  per-repository isolation on a shared registry host requires a per-mount
  credential API rather than shared `DOCKER_CONFIG`.
- **Blob cache and committed snapshot growth:** `containerd-nydus-grpc`
  persists committed snapshots and cached data blobs under
  `/var/lib/ate/image-provider-cache/nydus-snapshotter` for the lifetime of
  the pod (reset on pod restart). Size node disk space accordingly on
  long-lived nodes pulling many distinct images.
- **Native sidecar and `system-cluster-critical`:**
  `manifests/image-provider/nydus/base/node.yaml` runs `nydus-snapshotter` as a
  Kubernetes native sidecar (`initContainers` with `restartPolicy: Always`,
  requires Kubernetes 1.29+) and requests `priorityClassName:
  system-cluster-critical`, matching `atelet`. Agent Substrate's `atelet.yaml`
  creates the `atelet-critical-pods` `ResourceQuota` in `ate-system`;
  standalone installs outside Agent Substrate must create that quota or
  override `priorityClassName`.

### Performance recipes (informational, not implemented here)

Once node kernels natively support EROFS on-demand fscache
(`CONFIG_EROFS_FS_ONDEMAND` and `CONFIG_CACHEFILES_ONDEMAND`), Nydus
deployments can layer additional optimizations:

- **EROFS over fscache:** Replaces the userspace FUSE hop with kernel EROFS
  and a shared fscache domain (`--fs-driver=fscache`).
- **Dragonfly P2P:** Adds a Dragonfly control plane and per-node `dfdaemon`
  mirror proxy so nodes share blob pieces over P2P.
- **HTTP blob seeds:** Places preloaded HTTP blob seed servers in front of
  Dragonfly so on-demand reads bypass P2P scheduling and registry round trips.

## Prerequisites

- Linux nodes exposing `/dev/fuse` (available on `kind`, GKE Ubuntu, and GKE COS).
- Container images converted to Nydus RAFS v6 (for example with
  `nydusify convert --fs-version 6`). Plain OCI images are declined so `atelet`
  falls back to its built-in image cache.
- Docker with `buildx`, `kubectl`, and `ko` with `KO_DOCKER_REPO` set to a
  registry your cluster nodes can pull from.
- `atelet` configured with `--preview=ImageProviderPlugin`,
  `--image-provider-socket=/run/ate/image-provider/plugin.sock`, and mount root
  `/var/lib/ate/image-provider`.

## Deploy

For a local `kind` cluster, run `hack/setup-image-provider-nydus-kind.sh`. It
builds and pushes the bundled `nydus-snapshotter` image, deploys
`manifests/image-provider/nydus/overlays/kind`, and converts the e2e probe
image to Nydus RAFS v6.

For a cluster using HTTPS registries (amd64, arm64, or mixed multi-arch nodes):

```sh
export NYDUS_SNAPSHOTTER_IMAGE="${KO_DOCKER_REPO}/nydus-snapshotter:v0.16.1-nydusd2.4.7"
docker buildx build --platform=linux/amd64,linux/arm64 --push \
  -t "${NYDUS_SNAPSHOTTER_IMAGE}" cmd/image-provider/nydus/snapshotter

kubectl kustomize manifests/image-provider/nydus/base \
  | awk -v img="${NYDUS_SNAPSHOTTER_IMAGE}" '{ gsub(/\$\{NYDUS_SNAPSHOTTER_IMAGE\}/, img); print }' \
  | hack/run-tool.sh ko resolve -f - \
  | kubectl apply -f -
```

## Verify

Wait for the DaemonSet pods on every node to become ready:

```sh
kubectl -n ate-system rollout status daemonset/image-provider-nydus
```

Inspect logs from the plugin and native sidecar snapshotter containers:

```sh
kubectl -n ate-system logs -l ate.dev/image-provider=nydus -c image-provider
kubectl -n ate-system logs -l ate.dev/image-provider=nydus -c nydus-snapshotter
```

## Uninstall

Delete using the same kustomize directory you deployed (for example
`manifests/image-provider/nydus/base` or
`manifests/image-provider/nydus/overlays/kind`):

```sh
kubectl kustomize manifests/image-provider/nydus/base \
  | kubectl delete --ignore-not-found -f -
```

## Running checks locally

```sh
go test -race ./cmd/image-provider/nydus/... ./internal/imageprovider/...
hack/verify-all.sh
```
