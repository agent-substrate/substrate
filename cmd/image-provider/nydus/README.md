# image-provider-plugin-nydus

`image-provider-plugin-nydus` implements the
[`imageprovider.v1alpha1.ImageProviderPlugin`](https://github.com/ai-on-gke/image-provider-plugin)
gRPC service backed by [Nydus](https://nydus.dev/) for on-demand container
image loading on Kubernetes and Linux container nodes.

## Project scope and consumers

This repository serves as a temporary public, vendor-neutral hub for the
Nydus image provider plugin. Our long-term goal is to prove a shared,
non-divergent plugin across runtimes and move it to a permanent vendor-neutral
repository that consumers vendor directly.

Currently consumed in-tree by:

- **[Agent Substrate](https://github.com/agent-substrate/substrate):**
  synced into `substrate/image-provider/nydus-plugin`
- **Ray:** synced into `ray/image-provider/nydus-plugin`

Companion API and library repository:
[`ai-on-gke/image-provider-plugin`](https://github.com/ai-on-gke/image-provider-plugin)
(synced into `image-provider/api` in both repositories).

### Implemented scope (base case only)

This repository implements only the portable **Standalone Nydus (`fusedev`)**
base case:

- Runs `containerd-nydus-grpc` with a shared `nydusd` daemon in FUSE mode
  (`--fs-driver=fusedev`), reading Nydus RAFS v6 images directly from any OCI
  registry.
- Works on `kind` clusters and standard Kubernetes nodes (including GKE
  Ubuntu and COS) using `/dev/fuse`, with no Dragonfly control plane, no
  dedicated seed nodes, and no runtime kernel-module compilation.
- Exercises the full `ImageProviderPlugin` gRPC contract (`GetPluginInfo`,
  `GetPluginInfo`, `SetCredentials`, `PrepareImage`, `ReleaseImage`,
  `ReconcileImages`, decline/fallback for non-Nydus images, and `SIGTERM`
  drain). `SetCredentials` writes username/password credentials (including
  OAuth access tokens such as Artifact Registry `oauth2accesstoken`, or
  base64-decoded Docker `Auth` values) into a pod-local tmpfs `DOCKER_CONFIG`,
  which `containerd-nydus-grpc` v0.16.1 periodically hot-reloads into active
  `fusedev` mounts. Token-only credentials (`IdentityToken` / `RegistryToken`)
  are declined with `FailedPrecondition` so callers fall back cleanly.

### Known limitations

- **Single credential per registry host (`DOCKER_CONFIG`):** Docker
  `config.json` stores one entry per registry host (for example one entry for
  `us-docker.pkg.dev`). Different tenants sharing the same registry host with
  distinct credentials overwrite each other's entry, and credentials remain in
  `config.json` until overwritten or the pod restarts. True per-tenant /
  per-repository isolation on a shared registry host requires a per-mount
  credential API rather than shared `DOCKER_CONFIG`.
- **Blob cache and committed snapshot growth:** `containerd-nydus-grpc`
  persists committed snapshots and cached data blobs under
  `/var/lib/ate/image-provider-cache/nydus-snapshotter` for the lifetime of
  the pod (reset on pod restart). Size node disk space accordingly on
  long-lived nodes pulling many distinct images.
- **Native sidecar and `system-node-critical`:** `manifests/base/node.yaml`
  runs `nydus-snapshotter` as a Kubernetes native sidecar (`initContainers`
  with `restartPolicy: Always`, requires Kubernetes 1.29+) and requests
  `priorityClassName: system-node-critical`. Agent Substrate's `atelet.yaml`
  creates the `atelet-critical-pods` `ResourceQuota` in `ate-system`;
  standalone GKE installs outside Agent Substrate must create that quota (or
  override `priorityClassName`).

### Performance recipes (informational, not implemented here)

For dedicated high-density performance benchmarking (separate from this
reference E2E plugin), Nydus deployments can layer additional optimizations
once the node OS natively supports kernel EROFS on-demand fscache
(`CONFIG_EROFS_FS_ONDEMAND` and `CONFIG_CACHEFILES_ONDEMAND`):

- **EROFS over fscache:** Replaces the userspace FUSE hop with kernel EROFS
  and a shared fscache domain (`--fs-driver=fscache`).
- **Recipe 1 (Dragonfly P2P):** Adds a Dragonfly v2.5 control plane and
  per-node `dfdaemon` mirror proxy so nodes share blob pieces over P2P.
- **Recipe 3 (HTTP blob seeds):** Places preloaded nginx HTTP blob seed
  servers in front of Dragonfly so on-demand reads bypass P2P scheduling and
  registry round trips.

These recipes are not implemented in this repository because EROFS on-demand
kernel support is not yet generally available across standard node images.

## Prerequisites

- Linux nodes exposing `/dev/fuse` (available on `kind`, GKE Ubuntu, and GKE COS).
- Container images converted to Nydus RAFS v6 (for example with
  `nydusify convert --fs-version 6`). Plain OCI images are declined so the
  client falls back to its default pull path.
- [`kustomize`](https://kustomize.io/) and [`ko`](https://ko.build/) with
  `KO_DOCKER_REPO` set to a registry your cluster nodes can pull from.
- A client (such as Agent Substrate's `atelet`) configured to connect to
  `/run/ate/image-provider/plugin.sock` and use mount root
  `/var/lib/ate/image-provider`.

## Deploy

The manifests target the `ate-system` namespace. If you are deploying outside
an existing Agent Substrate install, create the namespace first
(`kubectl create namespace ate-system`).

Deploy the base DaemonSet (`linux/amd64`, HTTPS registries):

```sh
kustomize build manifests/base | ko resolve -f - | kubectl apply -f -
```

On `linux/arm64` nodes, deploy `manifests/overlays/arm64` instead (upstream
`nydus-snapshotter` v0.16.1 publishes per-arch tags instead of a multi-arch
manifest list):

```sh
kustomize build manifests/overlays/arm64 | ko resolve -f - | kubectl apply -f -
```

For a local `kind` cluster using a plain-HTTP registry, deploy the `kind`
overlay (or `manifests/overlays/kind-arm64` on arm64 / Apple Silicon). It sets
`REGISTRY_SCHEME=http` globally for `nydusd` and passes `--insecure-registry`
to `image-provider-nydus` (use only for local dev clusters, never with
production credentials):

```sh
kustomize build manifests/overlays/kind | ko resolve -f - | kubectl apply -f -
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
`manifests/base` or `manifests/overlays/kind`):

```sh
kustomize build manifests/base | kubectl delete --ignore-not-found -f -
```

## Development workflow

This repository is the authoritative source for the Nydus plugin:

1. **Make changes here first:** Land all Nydus plugin changes in
   `ai-on-gke/image-provider-plugin-nydus` before syncing them downstream to
   Agent Substrate and Ray.
2. **Keep 1:1 parity:** Downstream repositories sync snapshots from this hub
   into `image-provider/nydus-plugin`. If a downstream PR review requires
   changes under `image-provider/nydus-plugin`, backport those changes back to
   this repository so Agent Substrate and Ray do not diverge.

### Running checks locally

```sh
hack/test.sh         # unit tests (go test -race ./...)
hack/verify-all.sh   # gofmt, golangci-lint, shellcheck, license headers, go mod tidy, manifests
```

## Contributing

This project is licensed under the [Apache 2.0 License](LICENSE).

We welcome contributions! Please see [docs/contributing.md](docs/contributing.md) for more information.

We follow [Google's Open Source Community Guidelines](https://opensource.google/conduct/).

## Disclaimer

This is not an officially supported Google product.

Eligibility for the [Google Open Source Software Vulnerability Rewards Program](https://bughunters.google.com/open-source-security) is determined by the [Google Open Source Software Vulnerability Reward Program Rules](https://bughunters.google.com/about/rules/open-source/google-open-source-software-vulnerability-reward-program-rules).
