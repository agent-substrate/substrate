# substrate-apiserver

**Preview:** these charts support new installs only. Upgrades across minor releases are not supported yet, and the split into charts can change in 1.2.

Helm chart for the Agent Substrate API server, ate-api-server, and the actor JWT discovery server, ate-idp-server. The chart also has the NetworkPolicy of the bundled PostgreSQL.

The chart uses mTLS and requires a prepared PostgreSQL database. It requires the `ClusterTrustBundle`, `ClusterTrustBundleProjection`, and `PodCertificateRequest` feature gates plus the `certificates.k8s.io/v1beta1` API.

ate-idp-server is in this chart because it shares its configuration with the API server: the issuer that the API server puts in actor JWTs is the issuer that ate-idp-server serves. Both come from `ateApi.actorJWTIssuer`, so one release sets them.

## Install

Install the [substrate-base](../substrate-base/README.md) chart first. Then install this chart, and then the [substrate-runtime](../substrate-runtime/README.md) chart in the same namespace. The [substrate-runtime chart README](../substrate-runtime/README.md) has the full install steps.

Before the install, prepare PostgreSQL (see "PostgreSQL setup") and run the `ate-setup create` steps of the substrate-runtime chart README. The API server does not start until these objects exist. The chart reads them by their fixed names: `actor-id-ca-pool`, `actor-id-jwt-pool` and `ate-api-authentication`.

Set `<tag>` to the release tag of your checkout, for example `v1.1.0`. The images and the charts must come from the same release. `--wait` keeps the substrate-runtime install from starting before the API server is ready.

```bash
helm upgrade --install substrate-apiserver ./charts/substrate-apiserver \
  --namespace ate-system --wait \
  -f object-store.yaml \
  --set image.tag=<tag> \
  --set ateApi.snapshotLocation=gs://<bucket>/ \
  --set objectStorePlugin.transferServiceAccount=<account>@<project>.iam.gserviceaccount.com \
  --set postgres.readWriteConnectionStringSecretRef.name=substrate-postgres-readwrite \
  --set postgres.ownerConnectionStringSecretRef.name=substrate-postgres-owner
```

`object-store.yaml` holds the `objectStorePlugin` values for your object store. Use the same file for the substrate-runtime release. See "Object store" in the [substrate-runtime chart README](../substrate-runtime/README.md#object-store).

## Release name

Set `substrateReleaseName` to the release name of the substrate-runtime chart. It defaults to `substrate-runtime`. The objects of this release take their names from it, so that the objects of both releases have one prefix. The API server also uses it to find atelet, ate-controller, the router and the egress gateway, which are in the substrate-runtime release. Names other than `substrate-runtime` prefix each object with the name, for example `team-ate-api-server`. The name of this release itself does not change the object names.

## Render manifests without applying

```bash
helm template substrate-apiserver ./charts/substrate-apiserver \
  --set image.tag=<tag> \
  --set ateApi.snapshotLocation=gs://<bucket>/ \
  --set objectStorePlugin.transferServiceAccount=<account>@<project>.iam.gserviceaccount.com
```

## Values

See `values.yaml` for the full set. The object store, `preview`, `otel`, `podLabels`, `podAnnotations`, `image`, `imagePullSecrets` and `global` values have the same paths as in the substrate-runtime chart, so one values file can configure both releases. Each release applies them only to its own pods.

The important keys:

| Key | Default | Notes |
|-----|---------|-------|
| `substrateReleaseName` | `substrate-runtime` | Release name of the substrate-runtime chart. The objects of this release take their names from it. See "Release name" |
| `ateApi.snapshotLocation` | none, required | Cluster-wide snapshot URI, `gs://<bucket>/<prefix>` for both backends. Optional with the `PerTemplateSnapshotLocation` preview gate |
| `postgres.readWriteConnectionStringSecretRef` | `substrate-postgres-readwrite` | Read the read/write connection from a pre-created Secret |
| `postgres.ownerConnectionStringSecretRef` | `substrate-postgres-owner` | Read the owner connection from a pre-created Secret |
| `postgres.readWriteRole` | `substrate_readwrite` | Role assumed by read/write connections |
| `postgres.ownerRole` | `substrate_owner` | Role assumed by owner connections |
| `postgres.schema` | `substrate` | Store the Substrate tables in this PostgreSQL schema |
| `postgres.clientCertificates.enabled` | `false` | Project separate owner and runtime login certificates into the API server |
| `preview` | `[]` | Preview gates for the API server, its object-store plugin and ate-idp-server; set the same gates in the substrate-runtime release. `[ALL]` enables every gate. Set `[ExternalVolumes]` to enable external volume APIs and mounts |
| `ateApi.resources`, `ateIdpServer.resources`, `objectStorePlugin.control.resources` | see `values.yaml` | Requests and limits of the API server, ate-idp-server and the object-store sidecar of the API server |
| `ateApi.defaultEgressGatewayAddress` | the egress gateway of the substrate-runtime release | Address (`host:port`) of the egress gateway that each actor's `atunnel` dials. Set it to use your own gateway with `atenetEgress.enabled=false` in the substrate-runtime release, and add a NetworkPolicy that lets the worker pods reach that gateway |
| `ateApi.ingressRouterSPIFFEIDs`, `ateApi.egressGatewaySPIFFEIDs` | unset | mTLS SPIFFE IDs that hold the `ingress_router` and `egress_gateway` roles of the API server. Unset gives each role to the router or the egress gateway of the substrate-runtime release. `[]` gives the role to no client: set it when the substrate-runtime release disables that gateway. A list gives the role to those IDs only, such as your own gateway or a credential provider that mints actor JWTs. Include the ID of the gateway of the substrate-runtime release if it runs |
| `ateApi.actorJWTIssuer` | `https://<idp-service>.<namespace>.svc` | Issuer placed in actor JWTs and served by ate-idp-server; set a stable URL reachable by relying parties |
| `ateApi.logLevel` | `info` | API server log level in its mounted config; one of `debug`, `info`, `warn`, or `error` |
| `ateApi.authorization.bootstrapOwners` | `[]` | Global owners; empty defaults to the release's shared `ate-client` ServiceAccount |
| `ateApi.extraArgs` | `[]` | Additional command-line arguments appended to the ateapi defaults. For a flag that takes one value, the last value wins. Use it when the built-in gateways are turned off. See "Optional gateways" in the substrate-runtime chart README |
| `<component>.serviceAccount.labels`, `<component>.serviceAccount.annotations` | `{}` | Labels and annotations on the ServiceAccount of a component: `ateApi`, `ateIdpServer` or `ateClient`. A label cannot replace a label of the chart. For workload identity, annotate `ateApi` here and `atelet` in the substrate-runtime release. See "Object store" in the substrate-runtime chart README |
| `ateApi.podLabels` | `{}` | Labels on the ate-api-server pods, for workload identity. They win over `podLabels` |
| `objectStorePlugin.extraEnv` | `[]` | Environment of the object-store plugin, which selects and configures the object store. Set the same values in the substrate-runtime release |
| `objectStorePlugin.credentialsSecret` | `""` | Secret whose keys the object-store plugin gets as environment variables. Set the same value in the substrate-runtime release |
| `objectStorePlugin.transferServiceAccount` | `""` | Required for GCS: the Google service account that the exchange impersonates for actor-scoped snapshot transfers. The render fails when it is empty and `ATE_STORAGE_BACKEND` in `objectStorePlugin.extraEnv` is not `s3`, unless `objectStorePlugin.control.args` is set. Unused by S3 |
| `objectStorePlugin.image` | `""` | Image of another object-store plugin, as a full reference. Empty uses the in-tree plugin. `global.imageRegistry` replaces its registry |
| `objectStorePlugin.control.args` | `[]` | Arguments of the API server's object-store plugin. Empty uses the in-tree plugin's arguments |
| `objectStorePlugin.control.startupProbe` | `{}` | Startup probe of the API server's object-store plugin. Empty uses the in-tree plugin's probe |
| `objectStorePlugin.extraVolumes` | `[]` | Volumes added to the API server pods for the object-store plugin |
| `objectStorePlugin.extraVolumeMounts` | `[]` | Volume mounts added to the object-store plugin container |
| `podLabels` | `{}` | Labels on every pod of the release, such as the tenant label of a telemetry collector. Cannot set `app`, which the workloads select their pods by. Set the same labels in the substrate-runtime release |
| `podAnnotations` | `{}` | Annotations on every pod of the release. They replace a chart annotation with the same key, such as `prometheus.io/port` |
| `otel.endpoint` | `""` | Set to an OTLP endpoint to export traces, metrics and the actor lifecycle events of the API server. The substrate-runtime release has its own `otel` values |
| `otel.traces.enabled` | `true` | Set to `false` to export no traces from the components of this release |
| `otel.traces.samplingRatio` | `0.01` | Fraction of parentless requests that start a trace, applied to the components of this release |
| `otel.metrics.enabled` | `true` | Set to `false` to disable OTLP metrics push; Prometheus scraping remains available |
| `otel.logs.enabled` | `true` | Enable OTLP actor events from ateapi. Actor events go to stdout when OTLP logs are disabled |

## PostgreSQL setup

The chart does not deploy or initialize PostgreSQL. Prepare the database, schema, login users, and the configured `readWriteRole` and `ownerRole` before installing the chart. For development Helm installations in `ate-system`, run `hack/install-postgres.sh` after installing the separate certificate controller and its CA pools. It deploys certificate-protected PostgreSQL, runs the shared bootstrap SQL, and creates both connection Secrets. Use `--kind` for the smaller Kind deployment; set `KUBECTL_CONTEXT` to select a cluster. Standalone manifest installations can continue to use `ate-setup`.

When using `hack/install-postgres.sh`, install the chart with `--set postgres.clientCertificates.enabled=true`. Its connection Secrets use the projected owner and runtime certificates. For external databases using password or provider-managed authentication, leave this setting disabled. Service-DNS and pod-identity certificates remain enabled for Substrate's internal connections. Standalone manifest generation enables the PostgreSQL certificates for the bundled development database.

For an operator-managed database, the operator must provision the identities, schema, and grants, and create both connection Secrets in the release namespace.

To verify the server certificate of an external database, create the `postgres-server-ca` Secret in the release namespace with the CA in the `server-ca.pem` key. The API server mounts it at `/run/postgres-server-ca`. Add `sslmode=verify-ca&sslrootcert=/run/postgres-server-ca/server-ca.pem` to both connection strings. For Cloud SQL, get the CA with `gcloud sql ssl server-ca-certs list --instance=<name> --format="value(cert)"`.

Substrate runs `SET ROLE` for each new connection. It rejects a login without the required membership.

Create both group roles and all grants before installation, then set `postgres.readWriteRole` and `postgres.ownerRole` to those names. Use distinct roles and table schemas for separate installs sharing one database. Give each install separate logins and grant each login membership only in its install's roles. With `postgres.clientCertificates.enabled`, the logins are always `substrate_owner_user` and `substrate_readwrite_user`, so installs that share a database also share the logins.
