# Sandbox Asset Distribution: SandboxConfig to Local File Path

How a sandbox runtime's binaries (Firecracker, Cloud Hypervisor, `runsc`,
...) get from a pinned URL in a `SandboxConfig` to a concrete local file path
a worker actually execs — six hops, no step of which is implicit or
"automatic" in a way that isn't traceable in code.

```
SandboxConfig (CR)  --ate-setup-->  object store (rustfs/GCS/S3)
       |
       v
WorkerPool resolves it, atecontroller creates the worker Deployment
       |
       v
atelet (per-node daemon) watches Pods/WorkerPools/SandboxConfigs
       |
       v
ensureSandboxAssets: download+verify+cache, returns name -> local path
       |
       v
RunWorkload RPC carries that map as RuntimeAssetPaths
       |
       v
the worker reads req.GetRuntimeAssetPaths()[name] and execs it directly
```

## 1. A `SandboxConfig` is just data

A Kubernetes custom resource naming a sandbox class and, per architecture, a
map of asset name to `{url, sha256}`. `firecracker` has one asset
(`firecracker`); `microvm` has four (`cloud-hypervisor`, `virtiofsd`,
`kata-kernel`, `kata-image`). It does nothing by existing — no controller
reconciles its "body," it's read by two different downstream things: the
`WorkerPool` resolution logic and atelet's asset syncer, described below.

## 2. `ate-setup` makes the URLs real, once, ahead of time

Uploading a checked-in or freshly-assembled binary to the object store at
the exact key a `SandboxConfig`'s URL names, then applying the
`SandboxConfig` — see
[local-dev-commands.md](local-dev-commands.md) §5-6 for the actual commands.
After that apply, `ate-setup` is out of the picture; the `SandboxConfig` is
ordinary cluster state.

## 3. A `WorkerPool` resolves to a config and gets a Deployment

`atecontroller`'s `everyClassHasConfig`
(`cmd/atecontroller/internal/controllers/workerpool_controller.go:217`) is
the gate: no resolvable `SandboxConfig` for a declared class, no Deployment,
no pod, nothing downstream happens at all.

## 4. Atelet notices the worker pod via Kubernetes informers, not polling

`cmd/atelet/worker_sandbox_syncer.go` wires three informers — Pods,
WorkerPools, SandboxConfigs — through the standard Kubernetes watch
mechanism (`startWorkerSandboxSyncer`, line 239). Any of the three changing
enqueues the affected pod UIDs onto a work queue; a pool or config change
gets a random jitter delay (`syncMaxJitter`) so a fleet-wide change doesn't
make every node hit the API server at once.

## 5. Atelet builds an asset record and fetches it

For a given pod, atelet resolves the sandbox class + this node's
architecture's asset map from the `SandboxConfig` into a
`sandboxAssetsRecord`, then calls `ensureSandboxAssets(ctx, rec, dstDir)`
(`cmd/atelet/sandbox_assets.go:130`). For each named asset:

- Computes a content-addressed cache key from the pinned SHA-256
  (`assetKey`).
- On a cache miss, downloads from the URL and verifies the digest
  (`downloadVerified`); on a hit, skips the download entirely.
- Hard-links it from the node's shared content-addressed cache into a
  directory specific to this worker pod/activation — one download per node
  no matter how many actors/workers want the same asset, but each caller
  gets its own stable path.
- Returns a plain `map[string]string`: asset name to **local filesystem
  path on this node**.

At this point the `SandboxConfig`, the bucket, and the SHA-256 have all been
fully consumed. What's left is just files on disk.

## 6. The path map rides the `RunWorkload` RPC itself

When atelet calls `RunWorkload` on the worker's `worker.sock`, the request
carries that map as `RuntimeAssetPaths`, e.g.
`{"cloud-hypervisor": "/var/lib/ate/workers/<uid>/.../cloud-hypervisor"}`.
The worker reads it directly off the request
(`cmd/ateworker-microvm/run.go:245`, validated against the actor's own
sandbox-assets directory so a request can't point outside it; stored at
`run.go:270`) and execs it. **The worker itself never touches
`SandboxConfig`, buckets, or SHA-256s at all** — all of that was atelet's
job, finished before the RPC ever arrived.

For Firecracker: `RunWorkload` isn't implemented yet, but this is exactly
the mechanism it plugs into once it is — `req.GetRuntimeAssetPaths()["firecracker"]`
for the real local path, not the `--firecracker-binary` flag's bare
`"firecracker"` default (which only matters if nothing more specific is
ever supplied).

## Where `ASSET_BUCKET_NAME`/`BUCKET_SCHEME` actually point, on Kind

`SandboxConfig` templates (`manifests/ate-install/sandboxconfig-*.yaml.tmpl`)
use `${BUCKET_SCHEME}://${ASSET_BUCKET_NAME}/...` placeholders, rendered by
`ate-setup` at apply time. On Kind, `BUCKET_SCHEME` is `s3` and
`ASSET_BUCKET_NAME` is the in-cluster rustfs bucket (`ate-snapshots` by
default — one shared bucket, every sandbox class under its own key prefix).

The thing that makes a plain `s3://` URL actually land on rustfs instead of
real AWS: atelet's own pod has `AWS_ENDPOINT_URL=http://rustfs.ate-system.svc:9000`
set (`manifests/ate-install/kind/atelet/kustomization.yaml:69-70`).
`AWS_ENDPOINT_URL` is a standard AWS SDK environment variable, not anything
custom here — the SDK checks it before ever reaching the real
`amazonaws.com` endpoints and redirects every S3 call there instead. Same
credentials (`rustfsadmin`/`rustfsadmin`) are set alongside it, matching
what `rustfs.yaml` configures the server to accept and what `ate-setup`'s
own upload step authenticates with — uploader and consumer are both pointed
at the exact same instance, bucket, and credentials, with no separate wiring
between them.

On a non-Kind cluster, there's no such override (or a real one pointing at
an actual S3 endpoint), the scheme is `gs://` instead, and
`ASSET_BUCKET_NAME` is a real GCS bucket name (`<BucketName>-assets`) — same
template, same six-hop mechanism, different real target underneath it.
