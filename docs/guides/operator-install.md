---
title: "Operator Install"
linkTitle: "Operator Install"
weight: 1
description: >
  Configure the installer with a settings document, and how it resolves flags, environment, and config.
---

# Installing Agent Substrate as an operator

Every setting the installer reads can be supplied three ways: a flag, an
environment variable, or a configuration document. This page describes the
document, because it is the only one of the three an operator owns as a file,
reviews in a change, and reuses across runs.

## Cluster requirements

Agent Substrate needs Kubernetes 1.36 or later. Its components use the
PodCertificateRequest and ClusterTrustBundle APIs in `certificates.k8s.io`,
served at `v1` or `v1beta1`, and its pods mount `podCertificate` and
`clusterTrustBundle` projected volumes.

Worker nodes need Linux 6.7 or later, or 6.6.23 or later on the 6.6 line. Actor
root filesystems use the overlayfs `lowerdir+` option.

Kubernetes 1.37 and later serve both APIs at `v1` and turn these features on by
default.

On Kubernetes 1.36 they are beta and off by default. Turn on the
`ClusterTrustBundle`, `ClusterTrustBundleProjection` and
`PodCertificateRequest` feature gates on the control plane and on every
kubelet, and serve the beta API with
`--runtime-config=certificates.k8s.io/v1beta1=true` on kube-apiserver.
[hack/create-kind-cluster.sh](../../hack/create-kind-cluster.sh) does this for
kind.

Kubernetes 1.35 and earlier do not work. Their `v1beta1` PodCertificateRequest
has no `stubPKCS10Request` field, which Agent Substrate sets when it requests
certificates.

On a cluster without these APIs, podcertificate-controller exits at startup
with `neither v1 nor v1beta1 PodCertificateRequest is served`.

## The document

```yaml
apiVersion: install.ate.dev/v1alpha1
kind: SubstrateInstall

namespace: ate-system
atenet:
  dataplane: envoy
images:
  repo: registry.example.com/substrate
  tag: v0.4.1
```

Pass it with `--config`, or name it in `ATE_CONFIG`:

```bash
ate-setup deploy ate-system --config substrate-install.yaml
ATE_CONFIG=substrate-install.yaml ate-setup deploy ate-system
```

A worked example is at [docs/examples/substrate-install.yaml](../examples/substrate-install.yaml).

### Keys are nested; the table below is flat

A key written `ateapi.postgres.schema` is nested in the document:

```yaml
ateapi:
  postgres:
    schema: public
```

An unrecognized key is rejected rather than ignored, naming the file:

```
Error: install.yaml: unknown setting "ateapi.postgres.schemas"
```

A typo would otherwise leave the install running on the default with nothing
on screen to say so.

## Precedence

Lowest to highest:

```
default  <  environment  <  configuration file  <  flag
```

The file outranks the environment deliberately: the file is the artifact an
operator wrote and can review, and ambient state left in a shell must not
silently outrank it. A flag outranks both because it was typed for this run.

A channel that does not mention a setting leaves the one below it in place, so
a document need only name what differs from the defaults.

## Empty values

A setting a channel mentions is set, whatever it is set to. An empty value is
a value:

```yaml
namespace: ""
```

```bash
export ATE_NAMESPACE=      # the same thing
ate-setup deploy ate-system --namespace=
```

All three clear the setting rather than falling through to the default. That
is how a setting is removed from an installation: write its zero value and
re-apply.

Only an *absent* setting falls through. In the shell that distinction is the
difference between `export FOO=` and `unset FOO`, and the two do not mean the
same thing here:

| Shell                           | Meaning                          |
|---------------------------------|----------------------------------|
| `unset ATE_NAMESPACE`           | not set; the layer below applies |
| `export ATE_NAMESPACE=`         | set to empty                     |
| `export ATE_NAMESPACE=ate-prod` | set to `ate-prod`                |

A script that exports an empty variable to mean "unset" is configuring the
setting. The report names the channel each value came from, so when that
happens it is visible rather than mysterious.

For a setting that is not a string, an empty value is not a value of its kind
and is reported as such -- `ATE_INSTALL_PODCERT_WORKERS_PER_SIGNER=` is
rejected, naming the variable, rather than quietly ignored.

## Every run reports what it resolved

Every setting is listed with the channel that supplied it:

```
configuration: 6 set, 35 default
  ateapi.expectedJWTIssuer                    ""            (from default)
  ateapi.postgres.readWrite.connectionString  <set>         (from ATE_API_POSTGRES_READ_WRITE_CONNECTION_STRING)
  ...
  atenet.dataplane                            agentgateway  (from ATE_ATENET_DATAPLANE)
  benchmark.sandboxClass                      microvm       (from --sandbox-class)
  benchmark.workerCount                       7             (from config.benchmark.workerCount)
  clusterSize                                 size0         (from default)
  context                                     kind-kind     (from the --kind profile)
  namespace                                   ate-prod      (from config.namespace)
```

An install that succeeds with the wrong value never produces an error, so this
report is the only place an inherited variable or a forgotten file becomes
visible -- and a value that came from a default is worth seeing for the same
reason, because next release it may be a different default.

A setting marked secret in the table below prints as `<set>` when something
supplied it, with the channel still named so you know where to change it. One
nothing supplied prints its default, which is empty: no credential appears
either way.

To list only what was set:

```bash
ate-setup deploy ate-system --no-report-defaults
export ATE_NO_REPORT_DEFAULTS=1          # the same, for a shell that runs it repeatedly
```

```
configuration: 6 set, 35 default
  ateapi.postgres.readWrite.connectionString  <set>         (from ATE_API_POSTGRES_READ_WRITE_CONNECTION_STRING)
  atenet.dataplane                            agentgateway  (from ATE_ATENET_DATAPLANE)
  benchmark.sandboxClass                      microvm       (from --sandbox-class)
  benchmark.workerCount                       7             (from config.benchmark.workerCount)
  context                                     kind-kind     (from the --kind profile)
  namespace                                   ate-prod      (from config.namespace)
```

## Errors name the channel

```
Error: atenet.dataplane must be envoy or agentgateway, got "nginx" (from config.atenet.dataplane)
Error: at least one of ATE_API_POSTGRES_READ_WRITE_CONNECTION_STRING or
       config.ateapi.postgres.readWrite.connectionString must be set, got none
```

## Command-scoped settings

Most settings apply to every command and are flags on the root. A few belong
to one command and are flags only there — but they are still reachable from
the environment and the file, so one document can describe a whole install:

```yaml
csi:
  setup: nfs
benchmark:
  workerCount: 4
```

## Install runs record what they used

A `deploy` command that installs Substrate writes the settings it resolved to
a file, so a later run can reproduce it without anyone remembering what was
typed. `deploy demo` and `deploy benchmarks` write nothing: they deploy on top
of the system with only their own settings.

```
recorded this configuration in ~/.cache/ate-setup/installs/prod.yaml
```

Records go under the user cache directory, or wherever `record.dir` points.
Nothing reads them on its own -- a record only takes effect when you pass it
to `--config`.

| Outcome   | Path                                             | Retention                                                  |
|-----------|--------------------------------------------------|------------------------------------------------------------|
| Succeeded | `<record.dir>/installs/<context>.yaml`           | replaced each run: a cluster has one current configuration |
| Failed    | `<record.dir>/failed/<context>-<timestamp>.yaml` | kept: each attempt is its own artifact                     |

### Retrying a failed install

A run that fails prints the record it wrote and the command that replays it:

```
Error: while reading kubeconfig: context "prod" does not exist
the settings this run used were written to ~/.cache/ate-setup/failed/prod-20260929T231438Z.yaml
retry with: ate-setup deploy atenet --config ~/.cache/ate-setup/failed/prod-20260929T231438Z.yaml
1 secret setting(s) were not written and must be supplied again: ateapi.postgres.readWrite.connectionString
```

The record is ordinary `--config` input. Nothing has to be stripped from it
first: the `cluster:` block holding the timestamp and outcome is skipped when
the file is read back.

**A retry is not a complete replay.** Secrets are never written, so the last
line above lists what to supply again:

```bash
export ATE_API_POSTGRES_READ_WRITE_CONNECTION_STRING='postgres://...'
ate-setup deploy atenet --config ~/.cache/ate-setup/failed/prod-20260929T231438Z.yaml
```

A failed run changes nothing about later runs. Its record is inert until you
name it -- a value that caused the failure must not become the default that
reaches the cluster on the next success.

### Reusing a successful install

The same applies to the success record, which is the one to keep:

```bash
# Rebuild a cluster the way it was, or set up a second one to match.
ate-setup deploy ate-system --config ~/.cache/ate-setup/installs/prod.yaml
```

Point `record.dir` at a checkout to keep these under version control, which is
how several operators share one configuration and how an install survives a
cluster that no longer exists:

```bash
export ATE_RECORD_DIR=~/ops/substrate-installs
```

Records hold no credentials, so they are safe to commit. They are written
readable only by you regardless.

### What a record looks like

```yaml
apiVersion: install.ate.dev/v1alpha1
kind: SubstrateInstall
cluster:
  context: prod
  outcome: succeeded
  substrateVersion: v0.4.1
  writtenAt: "2026-09-29T23:14:38Z"
  writtenBy: ate-setup v0.4.1
atenet:
  dataplane: agentgateway
context: prod
namespace: ate-prod
```

`cluster.substrateVersion` is the Substrate release the run installed: the
version stamped into the binaries it built, or the image tag of a prebuilt
install. `cluster.writtenBy` is the `ate-setup` that wrote the file.

Only settings something supplied are recorded. A setting left on its default
is left out on purpose, so it keeps following the default if a later release
changes it.

## Settings

Defaults are also shown by `ate-setup --help` and by `--help` on the owning
command. A setting with no default is unset unless something supplies it.
The `ateapi.authz.*` settings are described in
[authorization.md](authorization.md), and `ateapi.expectedJWTIssuer` in
[authentication.md](authentication.md#configuring-jwt-providers).

Settings for the demos, benchmarks, and e2e tests are listed with them: the
[counter](../../demos/counter/README.md#settings) and
[claude-code-multiplex](../../demos/claude-code-multiplex/README.md#settings)
demos, the [benchmarks](benchmarking.md#settings), and the
[e2e tests](../../internal/e2e/README.md#settings).

| Key                                          | Environment variable                            | Flag                                               | Default               | Applies to                               |
|----------------------------------------------|-------------------------------------------------|----------------------------------------------------|-----------------------|------------------------------------------|
| `actorJWT.algorithm`                         | `ACTOR_JWT_ALGORITHM`                           | `--actor-jwt-algorithm`                            | `ES256`               | (global)                                 |
| `actorJWT.issuer`                            | `ACTOR_JWT_ISSUER`                              | `--actor-jwt-issuer`                               | —                     | (global)                                 |
| `ateapi.authz.bootstrapOwners`               | `ATE_API_AUTHZ_BOOTSTRAP_OWNERS`                | `--ateapi-authz-bootstrap-owners`                  | `system:serviceaccount:<namespace>:ate-client` | (global)                                 |
| `ateapi.authz.egressGatewayExtraSPIFFEIDs`   | `ATE_EGRESS_GATEWAY_EXTRA_SPIFFE_IDS`           | `--egress-gateway-extra-spiffe-ids`                | —                     | (global)                                 |
| `ateapi.defaultEgressGatewayAddress`         | `ATE_DEFAULT_EGRESS_GATEWAY_ADDRESS`            | `--default-egress-gateway-address`                 | `atenet-egress.ate-system.svc:443` | (global)                                 |
| `ateapi.expectedJWTIssuer`                   | `EXPECTED_JWT_ISSUER`                           | `--ateapi-expected-jwt-issuer`                     | —                     | (global)                                 |
| `ateapi.logLevel`                            | `ATE_API_LOG_LEVEL`                             | `--ateapi-log-level`                               | —                     | (global)                                 |
| `ateapi.postgres.cloudsql.gsa`               | `ATE_API_POSTGRES_CLOUDSQL_GSA`                 | `--ateapi-postgres-cloudsql-gsa`                   | —                     | (global)                                 |
| `ateapi.postgres.cloudsql.iamAuth`           | `ATE_API_POSTGRES_CLOUDSQL_IAM_AUTH`            | `--ateapi-postgres-cloudsql-iam-auth`              | —                     | (global)                                 |
| `ateapi.postgres.cloudsql.instance`          | `ATE_API_POSTGRES_CLOUDSQL_INSTANCE`            | `--ateapi-postgres-cloudsql-instance`              | —                     | (global)                                 |
| `ateapi.postgres.cloudsql.ipType`            | `ATE_API_POSTGRES_CLOUDSQL_IP_TYPE`             | `--ateapi-postgres-cloudsql-ip-type`               | —                     | (global)                                 |
| `ateapi.postgres.owner.connectionString`     | `ATE_API_POSTGRES_OWNER_CONNECTION_STRING`      | — (no flag)                                        | — (secret)            | (global)                                 |
| `ateapi.postgres.owner.role`                 | `ATE_API_POSTGRES_OWNER_ROLE`                   | `--ateapi-postgres-owner-role`                     | `substrate_owner`     | (global)                                 |
| `ateapi.postgres.poolMaxConns`               | `ATE_API_POSTGRES_POOL_MAX_CONNS`               | `--ateapi-postgres-pool-max-conns`                 | —                     | (global)                                 |
| `ateapi.postgres.readWrite.connectionString` | `ATE_API_POSTGRES_READ_WRITE_CONNECTION_STRING` | — (no flag)                                        | — (secret)            | (global)                                 |
| `ateapi.postgres.readWrite.role`             | `ATE_API_POSTGRES_READ_WRITE_ROLE`              | `--ateapi-postgres-read-write-role`                | `substrate_readwrite` | (global)                                 |
| `ateapi.postgres.schema`                     | `ATE_API_POSTGRES_SCHEMA`                       | `--ateapi-postgres-schema`                         | —                     | (global)                                 |
| `ateapi.postgres.serverCAFile`               | `ATE_API_POSTGRES_SERVER_CA_FILE`               | `--ateapi-postgres-server-ca-file`                 | —                     | (global)                                 |
| `ateapi.postgres.storageClass`               | `ATE_API_POSTGRES_STORAGE_CLASS`                | `--ateapi-postgres-storage-class`                  | —                     | (global)                                 |
| `atenet.dataplane`                           | `ATE_ATENET_DATAPLANE`                          | `--atenet-dataplane`                               | `envoy`               | (global)                                 |
| `atenet.egress.additionalExtprocService`     | `ATE_ADDITIONAL_EGRESS_EXTPROC_SERVICE`         | `--experimental-additional-egress-extproc-service` | —                     | (global)                                 |
| `atenet.egress.credentialProvider`           | `ATE_CREDENTIAL_PROVIDER`                       | `--credential-provider`                            | —                     | (global)                                 |
| `atenet.egress.pepCacheTTL`                  | `ATE_EGRESS_PEP_CACHE_TTL`                      | `--egress-pep-cache-ttl`                           | `5s`                  | (global)                                 |
| `atenet.egress.skip`                         | `ATE_INSTALL_NO_ATENET_EGRESS`                  | `--no-atenet-egress`                               | `false`               | (global)                                 |
| `atenet.egress.upstreamCABundleConfigMap`    | `ATE_EGRESS_UPSTREAM_CA_BUNDLE_CONFIGMAP`       | `--egress-upstream-ca-bundle-configmap`            | —                     | (global)                                 |
| `atenet.router.skip`                         | `ATE_INSTALL_NO_ATENET_ROUTER`                  | `--no-atenet-router`                               | `false`               | (global)                                 |
| `clusterSize`                                | `ATE_INSTALL_CLUSTER_SIZE`                      | `--cluster-size`                                   | `size0`               | (global)                                 |
| `components`                                 | `ATE_INSTALL_COMPONENTS`                        | `--component`                                      | —                     | (global)                                 |
| `context`                                    | `KUBECTL_CONTEXT`                               | `--context`                                        | —                     | (global)                                 |
| `cordonSystemInfraComponents`                | `ATE_INSTALL_CORDON_SYSTEM_INFRA_COMPONENTS`    | `--cordon-system-infra-components`                 | `false`               | (global)                                 |
| `csi.setup`                                  | `SETUP_CSI`                                     | `--setup-csi`                                      | `none`                | `deploy ate-system`                      |
| `docker.buildFlags`                          | `DOCKER_BUILD_FLAGS`                            | `--docker-build-flags`                             | —                     | (global)                                 |
| `fakeDataPlane.enabled`                      | `ATE_INSTALL_FAKE_DATA_PLANE`                   | `--fake-data-plane`                                | `false`               | (global)                                 |
| `gcp.clusterLocation`                        | `CLUSTER_LOCATION`                              | `--gcp-cluster-location`                           | —                     | (global)                                 |
| `gcp.clusterName`                            | `CLUSTER_NAME`                                  | `--gcp-cluster-name`                               | —                     | (global)                                 |
| `gcp.projectID`                              | `PROJECT_ID`                                    | `--gcp-project-id`                                 | —                     | (global)                                 |
| `images.repo`                                | `ATE_IMAGE_REPO`                                | `--image-repo`                                     | —                     | (global)                                 |
| `images.tag`                                 | `ATE_IMAGE_TAG`                                 | `--image-tag`                                      | —                     | (global)                                 |
| `ingressAllowedSPIFFEIDs`                    | `ATE_INGRESS_ALLOWED_SPIFFE_IDS`                | `--ingress-allowed-spiffe-ids`                     | —                     | (global)                                 |
| `kindCluster.enabled`                        | `ATE_INSTALL_KIND`                              | `--kind`                                           | `false`               | (global)                                 |
| `kindCluster.name`                           | `KIND_CLUSTER_NAME`                             | `--kind-cluster-name`                              | `kind`                | (global)                                 |
| `ko.defaultPlatforms`                        | `KO_DEFAULTPLATFORMS`                           | `--ko-default-platforms`                           | —                     | (global)                                 |
| `ko.dockerRepo`                              | `KO_DOCKER_REPO`                                | `--ko-docker-repo`                                 | —                     | (global)                                 |
| `kubeconfig`                                 | `KUBECONFIG`                                    | `--kubeconfig`                                     | —                     | (global)                                 |
| `namespace`                                  | `ATE_NAMESPACE`                                 | `--namespace`                                      | `ate-system`          | (global)                                 |
| `otlpEndpoint`                               | `ATE_OTLP_ENDPOINT`                             | `--otlp-endpoint`                                  | —                     | (global)                                 |
| `podcert.workersPerSigner`                   | `ATE_INSTALL_PODCERT_WORKERS_PER_SIGNER`        | `--podcert-workers-per-signer`                     | `0`                   | (global)                                 |
| `pprof`                                      | `ATE_INSTALL_PPROF`                             | `--pprof`                                          | `off`                 | (global)                                 |
| `preview`                                    | `ATE_PREVIEW`                                   | `--preview`                                        | —                     | (global)                                 |
| `publish.binariesDir`                        | `ATE_PUBLISH_BINARIES_DIR`                      | `--out`                                            | `bin/release`         | `publish release-binaries`               |
| `publish.overwrite`                          | `ATE_PUBLISH_OVERWRITE`                         | `--overwrite`                                      | `false`               | `publish release-images`                 |
| `record.dir`                                 | `ATE_RECORD_DIR`                                | `--record-dir`                                     | —                     | (global)                                 |
| `rolloutTimeout`                             | `ATE_INSTALL_ROLLOUT_TIMEOUT`                   | `--rollout-timeout`                                | `1m0s`                | (global)                                 |
| `sandboxClasses`                             | `ATE_INSTALL_SANDBOX_CLASSES`                   | `--sandbox-classes`                                | `gvisor,microvm`      | `deploy ate-system`, `deploy sandboxconfig` |
| `storage.backend`                            | `STORAGE_BACKEND`                               | `--storage-backend`                                | `gcs`                 | (global)                                 |
| `storage.bucketName`                         | `BUCKET_NAME`                                   | `--storage-bucket-name`                            | —                     | (global)                                 |
| `storage.microVMAssetLocation`               | `MICROVM_ASSET_LOCATION`                        | `--microvm-asset-location`                         | —                     | (global)                                 |
| `storage.snapshotLocation`                   | `SNAPSHOT_LOCATION`                             | `--snapshot-location`                              | —                     | (global)                                 |
| `storage.transferGSAName`                    | `SNAPSHOT_TRANSFER_GSA_NAME`                    | `--snapshot-transfer-gsa-name`                     | —                     | (global)                                 |

## Snapshot storage

ate-api-server stores every actor and tag snapshot under a cluster-wide
`--snapshot-location`, an object-storage URI such as `gs://BUCKET/PREFIX/`.
Its path segments may contain only ASCII letters, digits, `_` and `-` (see
[Snapshot Storage Layout](../reference/api-guide.md#snapshot-storage-layout)).
Keep a `gs://` location's bucket name and path within 338 characters together.
Under a longer one, ate-api-server logs a warning at startup, and an actor
whose prefix does not fit the 512 bytes GCS accepts in a locally minted
snapshot transfer token gets its token from STS, which counts against the STS
quota.
Set it with `SNAPSHOT_LOCATION` (or ate-setup's `--snapshot-location`). It has
no default, and ate-setup fails before deploying without it unless the
`PerTemplateSnapshotLocation` preview gate is enabled. Even with the gate, the
demos and benchmarks need it, since they do not set
`snapshotConfig.storageLocation`. So do e2e runs, which deploy the demos. If you deploy ate-api-server
some other way, pass the flag yourself; without the gate, the server refuses to
start without it.

On GCS, ate-api-server's credential exchange runs snapshot transfers as a
dedicated Google service account, so GCS audit logs name that account. Set
its name with `SNAPSHOT_TRANSFER_GSA_NAME` (or ate-setup's
`--snapshot-transfer-gsa-name`), and ate-setup builds its email in
`gcp.projectID`. ate-setup refuses to deploy ate-api-server on GKE without
one. The exchange impersonates the account, so
ate-api-server's identity needs `roles/iam.serviceAccountTokenCreator` on it,
and the account needs object admin and bucket viewer on every snapshot bucket.
`tools/setup-gcp create iam` in [substrate-gke](https://github.com/ai-on-gke/substrate-gke) creates it under that name,
`ate-snapshot-transfer` by default, with both grants.
kind does not use it.

The exchange verifies the actor JWT with keys it fetches from `actorJWT.issuer`
through OpenID Connect discovery. The default issuer is the install's
ate-idp-server. A custom issuer must route to that ate-idp-server, which
serves the keys the install signs actor JWTs with. It must also be reachable
from the ate-api-server pod and serve a certificate that the install's
service DNS CA trusts. For an issuer whose host does not end in `.svc`, a
certificate the system roots trust works too.
The exchange fetches the keys once at start, and exits if the issuer's
certificate does not verify. Then ate-api-server does not start either.

`storage.backend` selects the object store the objectstore-plugin sidecars
use. `gcs`, the default, is the only in-tree backend off kind; kind uses `s3` against
its in-cluster rustfs. `external` removes the in-tree storage settings from both
sidecars and leaves them to a `--component` that replaces the sidecars, as
[the object store plugin sidecar contract](../reference/object-store-plugin-sidecar.md)
describes. ate-setup refuses `external` without a component, and sets no
snapshot transfer service account under it. It does not stage the microVM
assets either: upload them yourself and name the location with
`storage.microVMAssetLocation`, as
[microVM assets](../reference/object-store-plugin-sidecar.md#microvm-assets)
shows.

With `--kind`, ate-setup defaults `storage.snapshotLocation` to
`gs://<storage.bucketName>/` (`gs://ate-snapshots/`, the bucket the in-cluster
rustfs creates) and ignores an ambient `SNAPSHOT_LOCATION`, unless
`storage.backend` is `external`. On GKE, ate-setup
does not create the bucket or grant access to it: run substrate-gke's
`tools/setup-gcp create bucket` and `create iam` first, or `bootstrap` for both
(see [tools/setup-gcp](https://github.com/ai-on-gke/substrate-gke/blob/main/tools/setup-gcp/README.md) in substrate-gke).

substrate-gke's setup-gcp also creates an asset bucket, `<BUCKET_NAME>-assets`, where
`ate-setup` stages microVM sandbox assets, and gives atelet
read access to it. atelet gets no access to the snapshot bucket: every snapshot
transfer runs on a token scoped to its actor, issued by ate-api-server's
credential exchange. A GCP project set up before the asset bucket existed
keeps atelet's old grants, since substrate-gke's setup-gcp only adds bindings. Remove them as
[tools/setup-gcp](https://github.com/ai-on-gke/substrate-gke/blob/main/tools/setup-gcp/README.md#moving-to-per-actor-snapshot-credentials) in substrate-gke
shows, which also covers recreating a cluster with microVM workers.

With the `PerTemplateSnapshotLocation` preview gate, an ActorTemplate may set
`snapshotConfig.storageLocation` to store its snapshots elsewhere; templates
that leave it empty use `--snapshot-location`. Grant ate-api-server's identity
and the snapshot transfer service account object admin and bucket viewer on
any other bucket a template names, as substrate-gke's setup-gcp does on the snapshot bucket. Without the gate,
ate-api-server rejects templates that set `snapshotConfig.storageLocation`. See
[Snapshot Storage Layout](../reference/api-guide.md#snapshot-storage-layout).

## Ingress to actors

> [!IMPORTANT]
> atenet-router lets a client reach actors only if the client's SPIFFE ID is
> in `ingressAllowedSPIFFEIDs` (`--ingress-allowed-spiffe-ids`). The setting
> has no default, so an install that leaves it unset accepts no ingress
> traffic.

List every client that calls atenet-router. If all traffic reaches actors
through one frontend or gateway, list that gateway's identity. If several
services call the router, list each of them. Any listed client may reach any
actor.

## Secrets

Credentials should come from the environment, not from a document that gets
committed:

```bash
export ATE_API_POSTGRES_READ_WRITE_CONNECTION_STRING='postgres://...'
ate-setup deploy ate-system --config substrate-install.yaml
```

These settings have no flag. A command line is visible in `ps` to every user
on the host and is written to shell history, so a credential is supplied
through the environment or through a file you can permission.

The run report prints `<set>` for these rather than the value.
