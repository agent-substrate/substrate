# Local Firecracker Dev: Command Reference

The commands that take a checkout from "code compiles" to "a `firecracker`
`WorkerPool` can schedule a pod," run against a Lima VM with nested
virtualization (so `/dev/kvm` passes through to its Docker/kind nodes) and a
kind cluster inside it. Grouped by workflow stage, not by when they happened
to get used.

## 1. Compiling

From the repo root, inside the Lima VM (the worker binaries are
`//go:build linux`, so they won't build on macOS):

```sh
go build ./...                                    # whole module, compile-check only
go build -o ateworker-firecracker ./cmd/ateworker-firecracker   # one binary, written to cwd
```

`go build ./...` across multiple packages never writes a binary anywhere —
it's purely a compile check. To get an actual executable, build the single
`main` package by its import path with `-o`.

## 2. Running a worker binary standalone (no Kubernetes at all)

Fastest way to check a worker's gRPC server comes up, decoupled from any
cluster/CRD/image concerns:

```sh
./ateworker-firecracker --pod-uid=test-worker-1
```

`--pod-uid` is required and validated as an RFC 1123 label (lowercase
alphanumeric + hyphens) — it has no default. The next thing worker boot does
is `cgroup.Delegate()` (see
[cgroups-and-worker-delegation.md](cgroups-and-worker-delegation.md)), which
hard-fails outside a private cgroup namespace. A plain shell isn't one; fake
it with:

```sh
sudo unshare --cgroup ./ateworker-firecracker --pod-uid=test-worker-1
```

`unshare --cgroup` creates a fresh cgroup namespace rooted at the caller's
current cgroup, which is exactly what a container runtime gives a real pod.
Needs `sudo` for the namespace creation and the mount/`subtree_control`
writes inside `Delegate()`.

## 3. Regenerating CRDs after changing an API type

This project has no Makefile — codegen is `go generate` directives
(`api/infra/k8s/ate/v1/gen.go:17`, running `controller-gen` via
`hack/run-tool.sh`):

```sh
go generate ./api/infra/k8s/ate/v1/...
```

Rewrites `manifests/ate-install/generated/*.yaml` (and the client/lister/
informer code) from the current Go struct tags. Needed any time a
`+kubebuilder:validation:...` marker changes — the installed CRD's OpenAPI
schema is what the API server actually validates against, not the Go source.
Verify a specific enum landed:

```sh
grep -A4 "enum:" manifests/ate-install/generated/ate.dev_workerpools.yaml
```

## 4. Kind cluster lifecycle

```sh
kind get clusters                          # list clusters
kind delete cluster --name <name>          # delete one (irreversible)
KIND_CLUSTER_NAME=<name> ./hack/create-kind-cluster.sh   # create one
```

Cluster names can't contain underscores (they become Docker container names
and Kubernetes context names, both RFC 1123-constrained) — use hyphens.
`create-kind-cluster.sh` prints whether it found `/dev/kvm`, which gates
whether microVM/Firecracker workers can be placed at all.

`KIND_CLUSTER_NAME` is also read directly by `ate-setup` itself
(`config/setting.go:82`) to resolve the default cluster name/context — if
it's set in your shell from an earlier session, it silently overrides
whatever cluster you think you're targeting. Check it if a command complains
about a context name you didn't expect:

```sh
echo $KIND_CLUSTER_NAME        # check
unset KIND_CLUSTER_NAME        # clear for this shell
```

Context management, once a cluster exists:

```sh
kubectl config get-contexts
kubectl config use-context kind-<name>
kubectl config current-context
```

Passing `--context kind-<name>` explicitly on an `ate-setup` command is more
robust than relying on whatever the current context happens to be.

## 5. Installing the control plane and SandboxConfigs

Brand-new cluster, nothing installed yet — installs CRDs, RBAC, the
podcertificate controller, the store, ate-api-server, ate-controller,
atenet, atelet, rustfs, and (once wired, see §7) the enabled sandbox
classes' `SandboxConfig`s:

```sh
go run ./cmd/ate-setup --kind deploy ate-system \
  --credential-provider='{"name":"k8s.io"}' \
  --ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/ate-system/sa/atenet-client
```

Control plane already up, just want to (re)apply `SandboxConfig`s (lighter,
skips reinstalling everything else):

```sh
go run ./cmd/ate-setup --kind deploy sandboxconfig
```

Both default `--sandbox-classes` to `gvisor,microvm,firecracker`; pass it
explicitly to narrow which classes get prepared/applied.

Verify:

```sh
kubectl -n ate-system get pods
kubectl get sandboxconfig firecracker -o yaml
```

Look for the `v1` version resolving with a real SHA-256 under
`firecracker-assets/<arch>/...` in `status` — that confirms both the asset
upload to rustfs and the `SandboxConfig` apply worked. See
[asset-distribution.md](asset-distribution.md) for how a `SandboxConfig`'s
pinned URL turns into a real local file path a worker reads off a
`RunWorkload` request.

## 6. Publishing worker images

Builds and pushes one image per sandbox-class worker binary via `ko`, and
prints each pushed reference — needed before any `WorkerPool` can actually
schedule a pod running that worker's code:

```sh
go run ./cmd/ate-setup --kind publish worker-images
```

With `--kind`, `KO_DOCKER_REPO` defaults to `localhost:5001` — the local
registry `create-kind-cluster.sh` sets up and that the kind nodes are
already configured to pull from, so no extra registry config is needed.
Output is one `<package>: <ref>` line per worker, e.g.
`cmd/ateworker-firecracker: localhost:5001/ateworker-firecracker:<tag>`.
That ref is what a `WorkerPool`'s `spec.workerImage` points at
(`cmd/ate-setup/internal/cmd/publish.go:44`: "A WorkerPool moves to a build
by pointing spec.workerImage at that build's worker ref").

## 7. A standalone rustfs/S3-compatible server (not the kind cluster's own)

For developing/testing the *non-kind* asset-staging path (the one that'll
eventually use a real S3 bucket) without needing real AWS credentials yet.
This is a separate, unconnected instance from the rustfs pod that runs
inside the kind cluster's own `ate-system` namespace — uploading to this one
does **not** feed a kind cluster's `SandboxConfig` assets.

```sh
docker run -d --name rustfs -p 9000:9000 -p 9001:9001 \
  -e RUSTFS_ADDRESS=":9000" \
  -e RUSTFS_CONSOLE_ADDRESS=":9001" \
  -e RUSTFS_CONSOLE_ENABLE=true \
  -e RUSTFS_VOLUMES=/data \
  -e RUSTFS_ACCESS_KEY=rustfsadmin \
  -e RUSTFS_SECRET_KEY=rustfsadmin \
  rustfs/rustfs:1.0.3@sha256:9ca9559533b537d10482fe923288b676ad08f92a7069d9a17327fbae3cab688b
```

Same image, tag, and digest as `manifests/ate-install/kind/rustfs.yaml` —
chosen specifically because MinIO (the more commonly reached-for
S3-compatible server) restricted free distribution of its binaries and
container images in 2025 (pinned Homebrew releases pulled from `dl.min.io`,
and `quay.io/minio/minio` now requiring auth) — rustfs has no such
restriction and is already proven to work with this project's object-storage
client code.

## 8. Redeploying a single control-plane component after a code change

A fix inside `internal/otlprelay` (or any package the control plane links
in, not the worker) doesn't take effect just by editing the source — it
needs that component's image rebuilt and redeployed. Full `deploy ate-system`
does this for everything; to redeploy just one piece without touching the
rest:

```sh
go run ./cmd/ate-setup --kind deploy atelet
```

Same pattern exists for the other components (`deploy apiserver`,
`deploy ate-controller`, `deploy atenet`, `deploy podcertificate-controller`
— see `cmd/ate-setup/internal/cmd/deploy.go`). Each rebuilds+pushes that
component's image via `ko` and re-applies just its own manifest.

A DaemonSet/Deployment update alone doesn't always evict and replace a pod
already running on the same node fast enough to matter — force it and wait
for it to finish:

```sh
kubectl -n ate-system rollout restart daemonset/atelet
kubectl -n ate-system rollout status daemonset/atelet
```

(`deployment/<name>` instead of `daemonset/atelet` for the other
components.)
