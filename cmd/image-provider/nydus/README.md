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
  `CanProvide`, `SetCredentials`, `PrepareImage`, `ReleaseImage`,
  `ReconcileImages`, decline/fallback for non-Nydus images, and `SIGTERM`
  drain).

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
hack/verify-all.sh   # gofmt, golangci-lint, shellcheck, license headers, go mod tidy
```

## Contributing

This project is licensed under the [Apache 2.0 License](LICENSE).

We welcome contributions! Please see [docs/contributing.md](docs/contributing.md) for more information.

We follow [Google's Open Source Community Guidelines](https://opensource.google/conduct/).

## Disclaimer

This is not an officially supported Google product.

Eligibility for the [Google Open Source Software Vulnerability Rewards Program](https://bughunters.google.com/open-source-security) is determined by the [Google Open Source Software Vulnerability Reward Program Rules](https://bughunters.google.com/about/rules/open-source/google-open-source-software-vulnerability-reward-program-rules).
