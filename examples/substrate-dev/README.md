# substrate-dev

**For development only.** The PostgreSQL and RustFS of this chart have one replica, no backups and static credentials. The chart is not published.

`substrate-dev` installs the [`substrate`](../../charts/substrate/README.md) chart with a PostgreSQL and a RustFS for it, in one release. It depends on `charts/substrate` from this checkout under the alias `core`, so the values of the `substrate` chart go under `core`.

| Part | Objects |
|---|---|
| `core` | The `substrate` chart. The defaults of this chart turn on the key pool and authentication config tasks of the bootstrap Job, turn on PostgreSQL client certificates, and point the object-store plugin at RustFS |
| `devPostgres` | A PostgreSQL StatefulSet, Service and ConfigMap, and the `substrate-postgres-readwrite` and `substrate-postgres-owner` connection Secrets. The container runs the setup SQL of `pkg/postgressetup` in its `postStart` hook |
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

The object names follow the release name. Use the release name `substrate`. Under another release name `<name>`, set `core.objectStorePlugin.credentialsSecret` to `<name>-rustfs-credentials` and the `AWS_ENDPOINT_URL` entry of `core.objectStorePlugin.extraEnv` to `http://<name>-rustfs:9000`.

## Values

| Value | Default | Description |
|---|---|---|
| `devPostgres.enabled` | `true` | Deploy PostgreSQL. Needs `core.postgres.clientCertificates.enabled` |
| `devPostgres.image` | `postgres:18-alpine@sha256:…` | PostgreSQL image |
| `devPostgres.storage`, `devPostgres.storageClassName` | `1Gi`, `""` | PVC size and StorageClass. Empty uses the cluster default |
| `devPostgres.resources` | 250m and 1Gi requests, 2 and 2Gi limits | PostgreSQL container resources |
| `devRustfs.enabled` | `true` | Deploy RustFS |
| `devRustfs.image` | `rustfs/rustfs:1.0.3@sha256:…` | RustFS image |
| `devRustfs.bucketInitImage` | `amazon/aws-cli:2.38.5@sha256:…` | Image of the Job that creates the bucket |
| `devRustfs.bucket` | `ate-snapshots` | Snapshot bucket. Keep it in step with `core.ateApi.snapshotLocation`. To change it on an existing release, delete the `rustfs-bucket-init` Job first, because a Job cannot change |
| `devRustfs.storage`, `devRustfs.storageClassName` | `1Gi`, `""` | PVC size and StorageClass. Empty uses the cluster default |
| `core.*` | See `values.yaml` | Values of the [`substrate`](../../charts/substrate/README.md#values) chart |

## Uninstall

```bash
helm uninstall substrate -n ate-system
```

The PVCs of PostgreSQL stay, as for any StatefulSet. The objects that the `substrate` chart keeps are listed in its README.
