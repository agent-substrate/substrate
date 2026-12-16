# substrate-dev

**For development only.** The PostgreSQL and RustFS of this chart have one replica, no backups and static credentials. The chart is not published.

`substrate-dev` installs the [`substrate`](../../charts/substrate/README.md) chart with a PostgreSQL and a RustFS for it, in one release. It depends on `charts/substrate` from this checkout under the alias `core`, so the values of the `substrate` chart go under `core`.

| Part | Objects |
|---|---|
| `core` | The `substrate` chart. The defaults of this chart turn on the key pool and authentication config tasks of the bootstrap Job, turn on PostgreSQL client certificates, and point the object-store plugin at RustFS |
| `devPostgres` | A PostgreSQL StatefulSet, Service and ConfigMap, the `substrate-postgres-readwrite` and `substrate-postgres-owner` connection Secrets, and a NetworkPolicy that admits ate-api-server. The container runs the setup SQL of `pkg/postgressetup` in its `postStart` hook |
| `devRustfs` | A RustFS Deployment, Service and PVC, the `rustfs-credentials` Secret, a Job that creates the snapshot bucket, and a NetworkPolicy that admits ate-api-server and atelet |

## Install on kind

`hack/install-charts-kind.sh` builds the images into the kind registry and installs this chart with the values in `hack/kind-chart-values`:

```bash
hack/create-kind-cluster.sh
hack/install-charts-kind.sh [envoy|agentgateway]
```

To install it yourself:

```bash
helm dependency build examples/substrate-dev
helm upgrade --install substrate examples/substrate-dev \
  --namespace ate-system --create-namespace \
  --wait --wait-for-jobs --timeout=15m \
  --set core.image.tag=<tag>
```

Set `core.atenetDataPlane=agentgateway` for the agentgateway data plane. Run `helm dependency build` again after a change to `charts/substrate`.

## Release name

The PostgreSQL object names follow the release name. The RustFS objects keep the names `rustfs`, `rustfs-credentials` and `rustfs-data` under every release name, so the `objectStorePlugin` values of `values.yaml` and the microVM steps of `ate-setup` find them. The bucket Job is `rustfs-bucket-init-<hash>`, with the label `app: rustfs-bucket-init`. The hash follows its pod template, so a change, such as a new bucket, replaces the Job.

## Values

| Value | Default | Description |
|---|---|---|
| `devPostgres.enabled` | `true` | Deploy PostgreSQL. Needs `core.postgres.clientCertificates.enabled` |
| `devPostgres.image` | `postgres:18-alpine@sha256:…` | PostgreSQL image |
| `devPostgres.storage`, `devPostgres.storageClassName` | `1Gi`, `""` | PVC size and StorageClass. Empty uses the cluster default |
| `devPostgres.resources` | 250m and 1Gi requests, 2 and 2Gi limits | PostgreSQL container resources |
| `devPostgres.nodeSelector` | `{}` | Nodes for PostgreSQL. Set it at install: the volume stays on the node or zone where PostgreSQL first ran, so a later change can leave the pod `Pending` |
| `devRustfs.enabled` | `true` | Deploy RustFS |
| `devRustfs.image` | `rustfs/rustfs:1.0.3@sha256:…` | RustFS image |
| `devRustfs.bucketInitImage` | `amazon/aws-cli:2.38.5@sha256:…` | Image of the Job that creates the bucket |
| `devRustfs.bucket` | `ate-snapshots` | Snapshot bucket. Keep it in step with `core.ateApi.snapshotLocation` |
| `devRustfs.storage`, `devRustfs.storageClassName` | `1Gi`, `""` | PVC size and StorageClass. Empty uses the cluster default |
| `devRustfs.resources` | `{}` | RustFS container resources |
| `devRustfs.nodeSelector` | `{}` | Nodes for RustFS and the bucket Job. Set it at install: the volume stays on the node or zone where RustFS first ran, so a later change can leave the pod `Pending` |
| `core.*` | See `values.yaml` | Values of the [`substrate`](../../charts/substrate/README.md#values) chart |

## Uninstall

```bash
helm uninstall substrate -n ate-system
```

The PVCs of PostgreSQL stay, as for any StatefulSet. The objects that the `substrate` chart keeps are listed in its README.
