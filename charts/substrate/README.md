# substrate

**Preview:** this chart supports new installs only. An upgrade from 1.1 to 1.2 is not supported.

Helm chart for installing Agent Substrate in one release: the CRDs, the pod certificate controller, ate-api-server, ate-idp-server, ate-controller, atelet, the atenet router and egress gateway, the credential provider, and a bootstrap Job that creates the default SandboxConfigs.

The chart uses mTLS. It requires the `ClusterTrustBundle`, `ClusterTrustBundleProjection`, and `PodCertificateRequest` feature gates plus the `certificates.k8s.io/v1beta1` API. It requires a prepared PostgreSQL database and an object store. See "PostgreSQL setup" and "Object store".

## Namespaces and object names

podcertificate-controller runs in its own namespace, which `podcertificateController.namespace` names. It defaults to `podcertificate-controller-system`. The chart creates this Namespace when `podcertificateController.createNamespace` is true and the namespace is not the release namespace. The Namespace has the `helm.sh/resource-policy: keep` annotation, so an uninstall leaves it and its CA pool Secrets. Set `podcertificateController.createNamespace=false` when the namespace exists already, for example after `ate-setup create podcertificate-controller-cas`.

Everything else goes in the release namespace. The manifests and `ate-setup` use `ate-system`. The chart does not create the release namespace: create it, or use the option of your tool, such as `helm install --create-namespace`, the `CreateNamespace=true` sync option of Argo CD or `install.createNamespace` in a Flux HelmRelease.

A release named `substrate` keeps the object names of `manifests/ate-install`. Any other release name prefixes each object with the release name, for example `team-atelet`. podcertificate-controller keeps its names under every release name. A cluster has one podcertificate-controller, because it signs for cluster-wide signer names. Set `podcertificateController.enabled=false` when podcertificate-controller is installed separately.

The CRDs are WorkerPool and SandboxConfig. They have the `helm.sh/resource-policy: keep` annotation, so an uninstall leaves them and their custom resources in the cluster. Set `crds.install=false` when something else installs them.

## Install

Set `<tag>` to the release tag of your checkout, for example `v1.1.0`. The images and the chart must come from the same release.

1. Prepare PostgreSQL, and create its connection Secrets in the release namespace. See "PostgreSQL setup".
2. Prepare the object store. Put the `objectStorePlugin` values for it in `object-store.yaml`. See "Object store".
3. Install the chart:

```bash
helm upgrade --install substrate ./charts/substrate \
  --namespace ate-system --create-namespace \
  --wait --wait-for-jobs \
  -f object-store.yaml \
  --set image.tag=<tag> \
  --set bootstrap.createKeyPools=true \
  --set bootstrap.createAuthConfig=true \
  --set ateApi.snapshotLocation=gs://<bucket>/ \
  --set objectStorePlugin.transferServiceAccount=<account>@<project>.iam.gserviceaccount.com \
  --set postgres.readWriteConnectionStringSecretRef.name=substrate-postgres-readwrite \
  --set postgres.ownerConnectionStringSecretRef.name=substrate-postgres-owner
```

To keep these settings in a file, copy the parts you need from `values-example.yaml`, and install with `-f`. Do not copy `values.yaml`: a copied default stays pinned when a later chart release changes it.

For a development install on kind, with PostgreSQL and RustFS, see [`examples/substrate-dev`](../../examples/substrate-dev/README.md).

By default, component images are pulled from `ghcr.io/agent-substrate/substrate` using the chart `appVersion` as the tag. Each release publishes the chart to `oci://ghcr.io/agent-substrate/charts/substrate` with the chart version `X.Y.Z-preview` and the `appVersion` `vX.Y.Z`, so a published chart pulls the images of its release. To install release `vX.Y.Z`, replace `./charts/substrate` in the command above with `oci://ghcr.io/agent-substrate/charts/substrate --version X.Y.Z-preview`, and leave out `--set image.tag`. A preview chart version is a semver prerelease, so Helm does not select it without `--version` or `--devel`.

The chart in the repository has `appVersion` 0.1.0, which names no image, so the command above sets `image.tag`. Override `image.registry` to install from a different image repository.

## Keys and the authentication config

The pods mount key pool Secrets, and ate-api-server mounts the `ate-api-authentication` ConfigMap. The pods do not start until these objects exist. The chart reads them by their fixed names.

By default, the chart does not create Secrets. Choose one of these:

- Set `bootstrap.createKeyPools=true` and `bootstrap.createAuthConfig=true`. The bootstrap Job creates the objects that do not exist. See "Bootstrap Job".
- Set `ateApi.authentication.issuer` to the issuer of the cluster's ServiceAccount tokens, or `ateApi.authentication.jwtProviders` to the full provider list, as in `values.yaml`. The chart checks the providers as ate-api-server does, renders them into the `ate-api-authentication` ConfigMap, restarts ate-api-server when it changes, and the Job leaves the ConfigMap alone. The key pools still come from the Job or from `ate-setup`.
- Create them before or after the install with `ate-setup`:

```bash
# Pass --namespace when the release namespace is not ate-system.
go run ./cmd/ate-setup create podcertificate-controller-cas
go run ./cmd/ate-setup create actor-id-ca-pool
go run ./cmd/ate-setup create actor-id-ca-certs
go run ./cmd/ate-setup create jwt-authority-pool
go run ./cmd/ate-setup create egress-mitm-ca-pool
go run ./cmd/ate-setup create api-authentication-config
```

`ate-setup create podcertificate-controller-cas` creates the `podcertificate-controller-system` namespace, so install the chart with `--set podcertificateController.createNamespace=false`.

The objects are:

| Object | Namespace | Used by |
|---|---|---|
| Secrets `service-dns-ca-pool`, `pod-identity-ca-pool`, `postgres-ca-pool` | podcertificate-controller | podcertificate-controller |
| Secrets `actor-id-ca-pool`, `actor-id-jwt-pool` | release | ate-api-server |
| Secrets `actor-id-ca-certs`, `egress-mitm-ca-pool` | release | the egress gateway |
| ConfigMap `ate-api-authentication` | release | ate-api-server |

## Bootstrap Job

The chart runs a Job, with the `ate-bootstrap` image, for the setup that a template cannot render. It is a plain Job, not a Helm hook, so `helm template`, Argo CD and Flux run it the same way. Its name has a hash of its inputs, so a change to them runs a new Job. It has these tasks:

| Value | Default | Task |
|---|---|---|
| `bootstrap.applySandboxConfigs` | `true` | Waits for the SandboxConfig CRD, then creates the default SandboxConfigs from the `default-sandboxconfigs` ConfigMap. With `bootstrap.sandboxConfigMode=apply`, it also updates them with server-side apply. The default, `createIfMissing`, keeps a SandboxConfig that exists |
| `bootstrap.createKeyPools` | `false` | Creates the key pool Secrets that do not exist, in the release namespace and in the podcertificate-controller namespace. `bootstrap.actorJWTAlgorithm` sets the key of a new actor JWT pool: `ES256` or `RS256` |
| `bootstrap.createAuthConfig` | `false` | Creates the `ate-api-authentication` ConfigMap when it does not exist. It trusts the service account tokens of the cluster for the audience `<api-service>.<namespace>.svc`. `bootstrap.serviceAccountIssuer` sets the issuer; empty reads it from the cluster's OpenID discovery document |

The Job never replaces a key pool, because a new key invalidates every certificate and token issued from the old one. It also keeps an `ate-api-authentication` ConfigMap that exists.

The SandboxConfigs that the Job creates are not part of the release. `helm uninstall` leaves them.

## Data plane

`atenetDataPlane` selects the data plane of the router and the egress gateway: `envoy` (the default, as in `ate-setup`) or `agentgateway`. Set `atenetDataPlane=agentgateway` for agentgateway. The chart has the templates of both data planes. The envoy data plane uses the `envoy-dataplane` and `atenet` component images.

The router and the egress gateway read the same values for both data planes. A value for one data plane is ignored by the other:

- Both: `atenetRouter.ingressAllowedSPIFFEIDs`, `atenetRouter.requestParking.budget`, `atenetEgress.extraCredentialProviders`, and `atenetRouter.resources` and `atenetEgress.resources`, which size the proxy container.
- agentgateway only: `atenetRouter.requestTimeout`, `atenetEgress.logLevel` and the `cacheTtl` of `atenetEgress.extraCredentialProviders`. With envoy, a `cacheTtl` fails the render.
- envoy only: `atenetRouter.atenet`, `atenetEgress.atenet` and `atenetEgress.sdsmint`, which size the atenet and sdsmint sidecars.

## Optional components

Each component has an `enabled` value: `podcertificateController.enabled`, `ateApi.enabled`, `ateIdpServer.enabled`, `ateController.enabled`, `atelet.enabled`, `atenetRouter.enabled`, `atenetEgress.enabled` and `credentialProvider.enabled`. A disabled component also loses its NetworkPolicy. The other components still use its name and identity.

`networkPolicies.enabled=false` leaves out every NetworkPolicy of the chart: the default deny of the release namespace, the rules that admit each component, and the credential provider's. Set it only when your own policies keep the same rules, such as only ate-api-server reaching the database and only atenet-egress reaching the credential provider. ate-controller still creates a NetworkPolicy for each WorkerPool.

`sandboxConfigs.validation.enabled=false` leaves out the `sandboxconfig-assets` ValidatingAdmissionPolicy and its binding, for clusters that manage their own admission policies.

Set `atenetRouter.enabled` or `atenetEgress.enabled` to `false` to leave out the router or the egress gateway, for example to run your own. ate-api-server and ate-controller still expect the gateway's name and identity. With the egress gateway disabled, ate-api-server sends no egress address, so actors have no TCP egress, as with `ate-setup --no-atenet-egress`. Also set `credentialProvider.enabled=false`, because only the egress gateway uses the credential provider.

With a gateway turned off, configure ate-api-server:

- `ateApi.defaultEgressGatewayAddress` sends actors to your own egress gateway. The NetworkPolicy of each WorkerPool lets the worker pods reach only the `app: atenet-egress` pods of the release namespace, on ports 443 and 8443, and DNS on port 53. Add a NetworkPolicy that lets the worker pods reach your gateway.
- `ateApi.extraArgs` sets everything else. The arguments come after the chart's arguments.
- `--default-egress-gateway-address=` (empty) in `ateApi.extraArgs` turns off the TCP egress of actors while the egress gateway runs.
- `ateApi.ingressRouterSPIFFEIDs` and `ateApi.egressGatewaySPIFFEIDs` give the gateway role to the identity of your gateway. `[]` gives it to no client, which is the default for a disabled gateway.

## Router timeouts

`atenetRouter.requestParking.budget` bounds how long the router holds a request while its actor resumes or waits for a worker with room. After the budget, the request gets a retryable 503. Both data planes use it. It applies to direct and CONNECT-tunneled HTTP/gRPC routes. It defaults to `5s`.

With envoy, the router's drain timeout is the budget plus 15s. The router's shutdown, a 13s drain delay, the Envoy drain and the drain timeout, must fit in the pod's 60s termination grace period, or the kubelet stops the pod mid-drain. That is about 43s plus the budget, so keep the budget at 15s or less with envoy.

With agentgateway, the router uses `ResumeActor` to resolve actor assignments, including actors that already run. `atenetRouter.requestTimeout` sets the HTTP backend request timeout for those API calls, `60s` by default. A resume must finish within both the per-call timeout and the remaining parking budget. A shorter client deadline can still cancel it. A parking budget of `0s` uses agentgateway's default budget; it does not disable the limit.

Raise the budget when slow restores need more time, for example:

```yaml
atenetRouter:
  requestParking:
    budget: "15s"
```

Choose limits using measured restore latency. These settings govern API calls during routing, not the actor's application request duration.

## Object store

The chart does not include an object store. The object-store plugin, a sidecar of the API server and of atelet, connects to one. Configure the plugin through its environment:

- `objectStorePlugin.extraEnv`: `ATE_STORAGE_BACKEND` selects `gcs`, the default, or `s3`. The S3 backend reads the AWS SDK settings, such as `AWS_REGION`, `AWS_ENDPOINT_URL` and `AWS_S3_USE_PATH_STYLE`.
- `objectStorePlugin.credentialsSecret`: a Secret whose keys the plugin gets as environment variables, such as `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.
- `objectStorePlugin.transferServiceAccount`: on GCS, the Google service account that the plugin impersonates for actor-scoped snapshot transfers. The render fails on GCS when it is empty. The chart reads the backend from `objectStorePlugin.extraEnv` only, so set `ATE_STORAGE_BACKEND` there and not in the Secret. S3 does not use this value.

`ateApi.snapshotLocation` names the bucket, as `gs://<bucket>/<prefix>` for both backends.

For workload identity that reads ServiceAccount annotations, such as EKS IAM roles for service accounts, set `atelet.serviceAccount.annotations` and `ateApi.serviceAccount.annotations`. The pods get the identity when they start, so restart atelet and ate-api-server after you change the annotations. GKE Workload Identity Federation needs no annotations: grant access to the ServiceAccounts as IAM principals. For workload identity that also needs pod labels, such as Azure Workload Identity, set `atelet.podLabels` and `ateApi.podLabels`.

To run another plugin, set `objectStorePlugin.image`, and set `objectStorePlugin.node.args`, `objectStorePlugin.node.startupProbe`, `objectStorePlugin.control.args` and `objectStorePlugin.control.startupProbe`. Empty args and probes use the ones of the in-tree plugin. The chart owns the socket: the plugin must serve the `objectstore.v1` API on `/run/objectstore-plugin/node.sock` in the atelet pods and on `/run/objectstore-plugin/control.sock` in the API server pods. `objectStorePlugin.extraVolumes` and `objectStorePlugin.extraVolumeMounts` add volumes for the plugin.

For development, [`examples/substrate-dev`](../../examples/substrate-dev/README.md) deploys RustFS next to the chart.

## PostgreSQL setup

The chart does not deploy or initialize PostgreSQL. Prepare the database, schema, login users, and the configured `readWriteRole` and `ownerRole` before installing the chart. For development, use [`examples/substrate-dev`](../../examples/substrate-dev/README.md).

With a database that verifies the PostgreSQL client certificates that podcertificate-controller issues, install the chart with `--set postgres.clientCertificates.enabled=true`. For external databases using password or provider-managed authentication, leave this setting disabled. Service-DNS and pod-identity certificates remain enabled for Substrate's internal connections.

For an operator-managed database, the operator must provision the identities, schema, and grants, and create both connection Secrets in the release namespace.

With `networkPolicies.enabled` (the default), the chart denies ingress to every pod of the release namespace that its policies do not admit. A database in the release namespace, such as the one from `manifests/ate-install/postgres`, then needs its own policy that admits ate-api-server. A database in another namespace or outside the cluster needs no policy. For example, for a database with the label `app: postgres` on port 5432:

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: postgres
  namespace: ate-system
spec:
  podSelector:
    matchLabels:
      app: postgres
  policyTypes:
  - Ingress
  ingress:
  - from:
    - podSelector:
        matchLabels:
          app: ate-api-server
    ports:
    - protocol: TCP
      port: 5432
```

To verify the server certificate of an external database, create the `postgres-server-ca` Secret in the release namespace with the CA in the `server-ca.pem` key. The API server mounts it at `/run/postgres-server-ca`. Add `sslmode=verify-ca&sslrootcert=/run/postgres-server-ca/server-ca.pem` to both connection strings. For Cloud SQL, get the CA with `gcloud sql ssl server-ca-certs list --instance=<name> --format="value(cert)"`.

Substrate runs `SET ROLE` for each new connection. It rejects a login without the required membership.

Create both group roles and all grants before installation, then set `postgres.readWriteRole` and `postgres.ownerRole` to those names. Use distinct roles and table schemas for separate installs sharing one database. Give each install separate logins and grant each login membership only in its install's roles. With `postgres.clientCertificates.enabled`, the logins are always `substrate_owner_user` and `substrate_readwrite_user`, so installs that share a database also share the logins.

podcertificate-controller issues PostgreSQL client certificates to the ate-api-server ServiceAccount of the release. Use `podcertificateController.postgresClients` to authorize more service accounts to request fixed PostgreSQL login identities. Entries use `namespace/service-account=username[,username]` form. The controller refuses the administrator login `postgres` and the Substrate logins `substrate_owner_user` and `substrate_readwrite_user`.

## microVM sandboxes

The bootstrap Job creates the class-default SandboxConfigs: `gvisor-default` unless `sandboxConfigs.gvisor.enabled` is false, and `microvm` when `sandboxConfigs.microvm.enabled` is true. Nodes for microVM workers need `/dev/kvm`.

atelet fetches the microVM assets (cloud-hypervisor, virtiofsd, the guest kernel and the guest image) from `sandboxConfigs.microvm.assetBucket`, under `microvm-assets/<arch>/<sha256>`. The chart does not upload them. After the install, run:

```bash
go run ./cmd/ate-setup deploy sandboxconfig --sandbox-classes=microvm
```

It assembles and verifies the assets, uploads them, and applies the same `microvm` SandboxConfig. On kind it uploads to the RustFS bucket, so set `assetBucket: s3://ate-snapshots`. Elsewhere it uploads to `<bucket>-assets` in GCS, where `<bucket>` is its `--storage-bucket-name`, so set `assetBucket: gs://<bucket>-assets`.

In the default `createIfMissing` mode, the bootstrap Job keeps a `microvm` SandboxConfig that `ate-setup` applied.

`ate-setup deploy sandboxconfig` also applies the `sandboxconfig-assets` ValidatingAdmissionPolicy and binding, with server-side apply. After it runs, Helm and `ate-setup` both manage these objects. A later `helm upgrade` that changes them can then fail with a field conflict.

## Egress credential injection

The egress gateway does not start until the `actor-id-ca-certs` and `egress-mitm-ca-pool` Secrets exist. See "Keys and the authentication config". It intercepts HTTPS egress with the `egress-mitm-ca-pool` Secret.

The chart installs the Kubernetes credential provider. Configure actor trust as described in [egress credential injection](../../docs/guides/egress-credential-injection.md). Namespace grants default to an empty list, denying credential access.

## Actor JWT discovery

ate-idp-server serves the issuer that ate-api-server puts in actor JWTs. Both come from `ateApi.actorJWTIssuer`. Set it to a stable URL that relying parties can reach.

## Uninstall

A SandboxConfig has a finalizer that keeps it while a WorkerPool uses it. ate-controller removes the finalizer from a SandboxConfig that is being deleted once no WorkerPool uses it.

1. Delete the WorkerPools while the control plane runs. This stops every actor on them.
2. To remove the SandboxConfigs too, delete them while ate-controller runs.
3. Uninstall the release.

```bash
kubectl delete workerpools --all --all-namespaces --wait
kubectl delete sandboxconfigs --all --wait
helm uninstall substrate --namespace ate-system
```

The CRDs, the podcertificate-controller namespace, the key pool Secrets and the `ate-api-authentication` ConfigMap stay.

## Render manifests without applying

```bash
helm template substrate ./charts/substrate --namespace ate-system \
  --set image.tag=<tag> \
  --set ateApi.snapshotLocation=gs://<bucket>/ \
  --set objectStorePlugin.transferServiceAccount=<account>@<project>.iam.gserviceaccount.com
```

## Values

See `values.yaml` for the full set. Each component with a ServiceAccount takes `serviceAccount.labels` and `serviceAccount.annotations`. A label cannot replace a label of the chart.

The important keys:

| Key | Default | Notes |
|-----|---------|-------|
| `atenetDataPlane` | `envoy` | Data plane of the router and the egress gateway: `envoy` or `agentgateway`. See "Data plane" |
| `crds.install` | `true` | Install the WorkerPool and SandboxConfig CRDs |
| `podcertificateController.enabled` | `true` | Install podcertificate-controller. A cluster has one |
| `podcertificateController.namespace` | `podcertificate-controller-system` | Namespace of podcertificate-controller and its CA pool Secrets. See "Namespaces and object names" |
| `podcertificateController.createNamespace` | `true` | Create the podcertificate-controller namespace when it is not the release namespace |
| `podcertificateController.postgresClients` | `[]` | More service accounts that may request PostgreSQL login identities. See "PostgreSQL setup" |
| `<component>.enabled` | `true` | Install the component. See "Optional components" |
| `bootstrap.applySandboxConfigs` | `true` | Create the default SandboxConfigs. See "Bootstrap Job" |
| `bootstrap.sandboxConfigMode` | `createIfMissing` | `createIfMissing` or `apply` |
| `bootstrap.createKeyPools` | `false` | Create the missing key pool Secrets |
| `bootstrap.actorJWTAlgorithm` | `ES256` | Key of a new actor JWT pool: `ES256` or `RS256` |
| `bootstrap.createAuthConfig` | `false` | Create the `ate-api-authentication` ConfigMap when it does not exist |
| `bootstrap.serviceAccountIssuer` | `""` | Issuer that the authentication config trusts. Empty reads it from the cluster |
| `preview` | `[]` | Preview gates for every substrate component in the release. `[ALL]` enables every gate. Set `[ExternalVolumes]` to enable external volume APIs and mounts |
| `<component>.resources` | see `values.yaml` | Requests and limits for each container, e.g. `ateApi.resources`, `ateController.resources`, `atelet.resources` and `podcertificateController.resources` |
| `<component>.replicas` | `2` for `ateApi` and `ateIdpServer`, `1` for the rest | Replicas of each Deployment |
| `<component>.podLabels` | `{}` | Labels added to the pods of each component, including `bootstrap`. They win over `podLabels` |
| `<component>.nodeSelector` | see `values.yaml` | Node labels for the pods of each component. podcertificate-controller defaults to `kubernetes.io/os: linux` |
| `ateApi.snapshotLocation` | none, required | Cluster-wide snapshot URI, `gs://<bucket>/<prefix>` for both backends. Optional with the `PerTemplateSnapshotLocation` preview gate |
| `ateApi.actorJWTIssuer` | `https://<idp-service>.<namespace>.svc` | Issuer placed in actor JWTs and served by ate-idp-server |
| `ateApi.authentication.issuer` | `""` | Issuer of the cluster's ServiceAccount tokens. The chart trusts it for the audience `<api Service>.<namespace>.svc`, as the bootstrap Job does. Not with `jwtProviders` |
| `ateApi.authentication.jwtProviders` | `[]` | JWT providers of the API server, in its format. When `issuer` or `jwtProviders` is set, the chart renders the `ate-api-authentication` ConfigMap. See "Keys and the authentication config" |
| `ateApi.envVarsConfigMap` | `ate-api-server-envvars` | Name of the ConfigMap of ate-api-server environment overrides, which the chart creates |
| `ateApi.logLevel` | `info` | API server log level; one of `debug`, `info`, `warn`, or `error` |
| `ateApi.authorization.bootstrapOwners` | `[]` | Global owners; empty defaults to the release's shared `ate-client` ServiceAccount |
| `ateApi.defaultEgressGatewayAddress` | the egress gateway of the release, or empty when it is disabled | Address (`host:port`) of the egress gateway that each actor's `atunnel` dials. See "Optional components" |
| `ateApi.ingressRouterSPIFFEIDs`, `ateApi.egressGatewaySPIFFEIDs` | unset | mTLS SPIFFE IDs that hold the `ingress_router` and `egress_gateway` roles of the API server. Unset gives each role to the router or the egress gateway of the release, or to no client when that gateway is disabled. `[]` gives the role to no client. A list gives the role to those IDs only. Include the ID of the gateway of the release if it runs |
| `ateApi.extraArgs` | `[]` | Additional command-line arguments appended to the ateapi defaults. For a flag that takes one value, the last value wins |
| `postgres.readWriteConnectionStringSecretRef` | `substrate-postgres-readwrite` | Read the read/write connection from a pre-created Secret |
| `postgres.ownerConnectionStringSecretRef` | `substrate-postgres-owner` | Read the owner connection from a pre-created Secret |
| `postgres.readWriteRole`, `postgres.ownerRole` | `substrate_readwrite`, `substrate_owner` | Roles assumed by read/write and owner connections |
| `postgres.schema` | `substrate` | Store the Substrate tables in this PostgreSQL schema |
| `postgres.clientCertificates.enabled` | `false` | Project separate owner and runtime login certificates into the API server |
| `networkPolicies.enabled` | `true` | Render the NetworkPolicies of the chart. See "Optional components" |
| `sandboxConfigs.validation.enabled` | `true` | Render the `sandboxconfig-assets` ValidatingAdmissionPolicy and its binding |
| `sandboxConfigs.gvisor.enabled` | `true` | Create the class-default gVisor SandboxConfig, `gvisor-default` |
| `sandboxConfigs.microvm.enabled` | `false` | Create the class-default microVM SandboxConfig, `microvm`. See "microVM sandboxes" |
| `sandboxConfigs.microvm.assetBucket` | `""` | Bucket that holds the microVM assets, as `s3://<bucket>` or `gs://<bucket>`. Required with microVM |
| `credentialProvider.namespacePolicies` | `[]` | Default-deny atespace-to-namespace grants; the chart includes get-only Secret RBAC for the provider |
| `atenetRouter.ingressAllowedSPIFFEIDs` | `[]` | mTLS client identities allowed to reach actors through the router. Empty denies all ingress |
| `atenetRouter.requestParking.budget` | `5s` | Maximum time the router holds a request while its actor resumes. See "Router timeouts" |
| `atenetRouter.requestTimeout` | `60s` | agentgateway only. Timeout for each Substrate ingress API call, including actor resolution |
| `atenetEgress.extraCredentialProviders` | `[]` | Credential providers you deploy, added after the bundled `k8s.io` provider, each `{name, address, cacheTtl}`. `name` is the host of the `ate-secret://` URIs it serves; `address` is the `host:port` the egress gateway dials over mTLS. Its serving certificate must chain to the servicedns CA and, with agentgateway, name the host of `address`. Optional `cacheTtl`, for agentgateway only, sets how long the gateway reuses a fetched credential (default `5m`; `0s` disables caching). See [egress credential injection](../../docs/guides/egress-credential-injection.md#the-plugin-api) |
| `atenetEgress.upstreamCABundle.configMap`, `atenetEgress.upstreamCABundle.key` | `""`, `ca.crt` | A ConfigMap key in the release namespace with a PEM bundle that replaces the roots the egress gateway trusts for HTTPS origins. Add the public roots to the bundle if origins need them. A change to the ConfigMap reloads without a restart. Unlike `ate-setup`, the chart does not check the ConfigMap or its contents. A missing ConfigMap or key keeps the gateway pod from starting. See [origins signed by a private CA](../../docs/guides/egress-credential-injection.md#origins-signed-by-a-private-ca) |
| `atenetEgress.logLevel` | `info` | agentgateway only. Egress proxy `RUST_LOG` filter |
| `objectStorePlugin.extraEnv` | `[]` | Environment of the object-store plugin, which selects and configures the object store. See "Object store" |
| `objectStorePlugin.credentialsSecret` | `""` | Secret whose keys the object-store plugin gets as environment variables |
| `objectStorePlugin.transferServiceAccount` | `""` | Required for GCS: the Google service account that the exchange impersonates for actor-scoped snapshot transfers. Unused by S3 |
| `objectStorePlugin.image` | `""` | Image of another object-store plugin, as a full reference. Empty uses the in-tree plugin |
| `podLabels` | `{}` | Labels on every pod of the release. Cannot set `app`, which the workloads select their pods by |
| `global.imagePullPolicy` | `""` | `imagePullPolicy` of every container. Empty uses `IfNotPresent` |
| `podAnnotations` | `{}` | Annotations on every pod of the release. They replace a chart annotation with the same key |
| `otel.endpoint` | `""` | Set to an OTLP endpoint to export traces, metrics and the actor lifecycle events |
| `otel.traces.enabled` | `true` | Set to `false` to export no traces |
| `otel.traces.samplingRatio` | `0.01` | Fraction of parentless requests that start a trace |
| `otel.metrics.enabled` | `true` | Set to `false` to disable OTLP metrics push; Prometheus scraping remains available |
| `otel.logs.enabled` | `true` | Enable OTLP actor events. Actor events go to stdout when OTLP logs are disabled |
