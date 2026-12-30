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

By default, component images are pulled from `ghcr.io/agent-substrate/substrate` using the chart `appVersion` as the tag. Each release publishes the chart to `oci://ghcr.io/agent-substrate/substrate/charts/substrate` with the chart version `X.Y.Z-preview` and the `appVersion` `vX.Y.Z`, so a published chart pulls the images of its release. To install release `vX.Y.Z`, replace `./charts/substrate` in the command above with `oci://ghcr.io/agent-substrate/substrate/charts/substrate --version X.Y.Z-preview`, and leave out `--set image.tag`. A preview chart version is a semver prerelease, so pass the exact version with `--version`. Do not use `--devel`: semver puts `X.Y.Z-preview` below `X.Y.Z-rc.N-preview`, so it can select a release candidate over its release. In a GitOps tool, such as Argo CD or Flux, set the same exact version: a version range does not match a prerelease unless the range names one.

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

Set `atenetRouter.enabled` or `atenetEgress.enabled` to `false` to leave out the router or the egress gateway, for example to run your own. ate-api-server and ate-controller still expect the gateway's name, but not its identity. With the egress gateway disabled, ate-api-server sends no egress address, so actors have no TCP egress, as with `ate-setup --no-atenet-egress`. Also set `credentialProvider.enabled=false`, because only the egress gateway uses the credential provider.

With a gateway turned off, configure ate-api-server:

- `ateApi.defaultEgressGatewayAddress` sends actors to your own egress gateway. The NetworkPolicy of each WorkerPool lets the worker pods reach only the `app: atenet-egress` pods of the release namespace, on ports 443 and 8443, and DNS on port 53. Add a NetworkPolicy that lets the worker pods reach your gateway.
- `ateApi.extraArgs` sets everything else. The arguments come after the chart's arguments.
- `--default-egress-gateway-address=` (empty) in `ateApi.extraArgs` turns off the TCP egress of actors while the egress gateway runs.
- `ateApi.ingressRouterSPIFFEIDs` and `ateApi.egressGatewaySPIFFEIDs` give the gateway role to the identity of your gateway. `[]` gives it to no client, which is the default for a disabled gateway.

Run your own ingress router in a namespace of its own, under its own ServiceAccount. The ServiceAccounts and the NetworkPolicies of the release namespace are for the components of the release. The chart opens no network path for your router. Label its namespace `ate.dev/api-access=true`, and add a NetworkPolicy that lets its pods reach the worker pods on ports 443 and 8443.

`ateController.workerIngressAllowedSPIFFEIDs` lists the SPIFFE IDs that each worker admits on actor ingress. It follows the rule of `ateApi.ingressRouterSPIFFEIDs`: unset admits the router of this release, or no client when the router is disabled, and a list admits those IDs only. For this value, the chart also refuses a list without the ID of the router of this release while the router is enabled. To move from the router of this release, first list both IDs, also in `ateApi.ingressRouterSPIFFEIDs`, and wait until each WorkerPool has rolled. Then disable the router and list only your own.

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

The egress gateway verifies token exchange endpoints against the system roots. For an endpoint with a private certificate, create a `ClusterTrustBundle` named `atenet-token-exchange-ca` with its PEM CA certificates, as described under [private token endpoints](../../docs/guides/egress-credential-injection.md#private-token-endpoints), then restart `atenet-egress`. With agentgateway, `atenetEgress.tokenExchangeCABundle.clusterTrustBundle` changes the name, and `atenetEgress.tokenExchangeCABundle.configMap` reads the certificates from a ConfigMap in the release namespace instead or as well.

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

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| preview | list | `[]` | Preview gates for every substrate component, such as the API server, the controller, atelet and the gateways. `[ALL]` enables every gate. `ExternalVolumes` is required for external volume APIs and mounts. |
| atenetDataPlane | string | `"envoy"` | Data plane of the router and the egress gateway: `envoy` or `agentgateway`. See "Data plane". |
| crds.install | bool | `true` | Install the WorkerPool and SandboxConfig CRDs. Helm upgrades them, and an uninstall keeps them, with the WorkerPools and the other custom resources. Set `false` when an admin manages the CRDs outside this chart. |
| podcertificateController.enabled | bool | `true` | Deploy podcertificate-controller. A cluster has one. Set `false` when the cluster installs it separately. |
| podcertificateController.namespace | string | `"podcertificate-controller-system"` | Namespace of podcertificate-controller and its CA pool Secrets, which stay apart from the workloads in the release namespace. See "Namespaces and object names". |
| podcertificateController.createNamespace | bool | `true` | Create the namespace, unless it is the release namespace. An uninstall keeps it. Set `false` when the namespace exists and another tool or release owns it. |
| podcertificateController.workersPerSigner | int | `1` | Number of concurrent workers for each signer. |
| podcertificateController.postgresClientNamespace | string | `""` | Namespace of the API server, which may request PostgreSQL login certificates. Empty uses the release namespace. |
| podcertificateController.postgresClientServiceAccount | string | `""` | ServiceAccount of the API server, which may request PostgreSQL login certificates. Empty uses the ate-api-server ServiceAccount of this release. |
| podcertificateController.postgresClients | list | `[]` | More service accounts that may request PostgreSQL login certificates, each as `namespace/service-account=username[,username]`. See "PostgreSQL setup". |
| podcertificateController.serviceAccount | object | `{"annotations":{},"labels":{}}` | Labels and annotations on the ServiceAccount. A label cannot replace the chart's `app` label. |
| podcertificateController.replicas | int | `1` | Replicas of the Deployment. |
| podcertificateController.podLabels | object | `{}` | Labels added to the pods. They win over the top-level `podLabels`. |
| podcertificateController.nodeSelector | object | `{"kubernetes.io/os":"linux"}` | Runs the controller only on nodes that have these labels. |
| podcertificateController.resources | object | `{"limits":{"cpu":"500m","memory":"256Mi"},"requests":{"cpu":"10m","memory":"64Mi"}}` | Requests and limits of the container. |
| postgres.clientCertificates.enabled | bool | `false` | Project separate owner and runtime login certificates into the API server. Turn it on only when the connection strings use them. |
| postgres.readWriteConnectionStringSecretRef | object | `{"key":"readWriteConnectionString","name":"substrate-postgres-readwrite"}` | The pre-created Secret and key that hold the read/write connection string. See "PostgreSQL setup". |
| postgres.ownerConnectionStringSecretRef | object | `{"key":"ownerConnectionString","name":"substrate-postgres-owner"}` | The pre-created Secret and key that hold the owner connection string. See "PostgreSQL setup". |
| postgres.readWriteRole | string | `"substrate_readwrite"` | Role assumed on each read/write connection. Use distinct roles for installs that share a database. |
| postgres.ownerRole | string | `"substrate_owner"` | Role assumed on each owner connection. Use distinct roles for installs that share a database. |
| postgres.schema | string | `"substrate"` | PostgreSQL schema of the Substrate tables. |
| ateApi.enabled | bool | `true` | Deploy ate-api-server, its ConfigMaps, the ate-client ServiceAccount and their NetworkPolicies. |
| ateApi.snapshotLocation | string | `""` | Required. Cluster-wide snapshot URI, as `gs://<bucket>/<prefix>`. The S3 backend also uses `gs://` URIs. Optional when `preview` has `PerTemplateSnapshotLocation` or `ALL`. |
| ateApi.serviceAccount | object | `{"annotations":{},"labels":{}}` | Labels and annotations on the ServiceAccount, for workload identity such as EKS IAM roles for service accounts. |
| ateApi.podLabels | object | `{}` | Labels added to the pods, for workload identity such as Azure Workload Identity. They win over the top-level `podLabels`. |
| ateApi.replicas | int | `2` | Replicas of the Deployment. |
| ateApi.logLevel | string | `"info"` | Log level: `debug`, `info`, `warn` or `error`. |
| ateApi.authentication.issuer | string | `""` | Issuer of the cluster's ServiceAccount tokens, as an HTTPS URL. The chart trusts it for the audience `<api Service>.<namespace>.svc`, as the bootstrap Job does. For `https://kubernetes.default.svc` and `https://kubernetes.default.svc.cluster.local`, it also uses the cluster CA and a ServiceAccount token to read the discovery document. Not with `jwtProviders`. When set, the chart renders the `ate-api-authentication` ConfigMap. |
| ateApi.authentication.jwtProviders | list | `[]` | The full list of JWT providers, in the format of ate-api-server. Not with `issuer`. When set, the chart renders the `ate-api-authentication` ConfigMap. See "Keys and the authentication config". |
| ateApi.envVarsConfigMap | string | `"ate-api-server-envvars"` | Name of the ConfigMap that the chart creates with the environment of ate-api-server, such as `ATE_API_SNAPSHOT_LOCATION` and `ATE_API_POSTGRES_SCHEMA`. The API server reads it with `envFrom`, and the object-store plugin reads keys from it. |
| ateApi.authorization.bootstrapOwners | list | `[]` | Global owners. Empty uses the release's shared `ate-client` ServiceAccount. Use explicit operator principals for shared installs. See [authorization](../../docs/guides/authorization.md). |
| ateApi.actorJWTIssuer | string | `https://<idp Service>.<namespace>.svc` | Issuer of actor JWTs. ate-idp-server serves the discovery document for the same issuer. Set a stable issuer for external consumers. |
| ateApi.defaultEgressGatewayAddress | string | the egress gateway of the release | Address (`host:port`) of the egress gateway that each actor's `atunnel` dials. Empty uses the egress gateway of this release, or gives actors no TCP egress when `atenetEgress.enabled` is `false`. See "Optional components". |
| ateApi.ingressRouterSPIFFEIDs | list | unset | mTLS SPIFFE IDs of the clients that hold the `ingress_router` role, which resumes and lists actors. Unset gives the role to the router of this release, or to no client when the router is disabled. `[]` gives the role to no client. A list gives the role to those IDs only, so include the ID of the router of this release if it runs. |
| ateApi.egressGatewaySPIFFEIDs | list | unset | mTLS SPIFFE IDs of the clients that hold the `egress_gateway` role, which reads and lists actors and reads their egress policies. Unset gives the role to the egress gateway of this release, or to no client when the egress gateway is disabled. `[]` gives the role to no client. A list gives the role to those IDs only, so include the ID of the egress gateway of this release if it runs. |
| ateApi.extraArgs | list | `[]` | More arguments, after the default arguments of ate-api-server. For a flag that takes one value, the last value wins. |
| ateApi.nodeSelector | object | `{}` | Runs the pods only on nodes that have these labels. |
| ateApi.resources | object | `{"limits":{"cpu":"2","memory":"1Gi"},"requests":{"cpu":"100m","memory":"256Mi"}}` | Requests and limits of the container. |
| ateIdpServer.enabled | bool | `true` | Deploy ate-idp-server, which serves the discovery document of `ateApi.actorJWTIssuer`. |
| ateIdpServer.serviceAccount | object | `{"annotations":{},"labels":{}}` | Labels and annotations on the ServiceAccount. A label cannot replace the chart's `apps` label. |
| ateIdpServer.replicas | int | `2` | Replicas of the Deployment. |
| ateIdpServer.podLabels | object | `{}` | Labels added to the pods. They win over the top-level `podLabels`. |
| ateIdpServer.nodeSelector | object | `{}` | Runs the pods only on nodes that have these labels. |
| ateIdpServer.resources | object | `{}` | Requests and limits of the container. |
| ateClient.serviceAccount | object | `{"annotations":{},"labels":{}}` | Labels and annotations on the `ate-client` ServiceAccount. A label cannot replace the chart's `apps` label. |
| sandboxConfigs.gvisor.enabled | bool | `true` | Create the class-default gVisor SandboxConfig, `gvisor-default`. The bootstrap Job applies it when `bootstrap.applySandboxConfigs` is on. |
| sandboxConfigs.microvm.enabled | bool | `false` | Create the class-default microVM SandboxConfig, `microvm`. The bootstrap Job applies it when `bootstrap.applySandboxConfigs` is on. The chart does not upload the assets. See "microVM sandboxes". |
| sandboxConfigs.microvm.assetBucket | string | `""` | Required with microVM. Bucket that holds the microVM assets, as `s3://<bucket>` or `gs://<bucket>`. atelet fetches them from `microvm-assets/`. Use the scheme of the object store that the atelet object-store plugin serves. |
| sandboxConfigs.validation.enabled | bool | `true` | Render the `sandboxconfig-assets` ValidatingAdmissionPolicy and its binding, which check the assets of each SandboxConfig version for its sandbox class. Set `false` when the cluster manages its own admission policies. |
| bootstrap.applySandboxConfigs | bool | `true` | Apply the SandboxConfigs of `sandboxConfigs` from their ConfigMap, after the SandboxConfig CRD exists. |
| bootstrap.sandboxConfigMode | string | `"createIfMissing"` | `createIfMissing` creates a missing SandboxConfig and keeps the edits of an operator. `apply` also updates an existing SandboxConfig to the chart's. |
| bootstrap.createKeyPools | bool | `false` | Create the missing key pools in the release namespace and, with `podcertificateController.enabled`, the CA pools of `podcertificateController.namespace`. An existing pool is never rotated. The Job then needs permission to create Secrets, which RBAC cannot limit to these names. Leave it off when the pools come from outside the cluster. |
| bootstrap.actorJWTAlgorithm | string | `"ES256"` | Signing algorithm of the key in a new actor JWT pool: `ES256` or `RS256`. |
| bootstrap.createAuthConfig | bool | `false` | Create the `ate-api-authentication` ConfigMap of the API server when it does not exist. It trusts the service account tokens of the cluster. Does nothing when `ateApi.authentication` sets `issuer` or `jwtProviders`. |
| bootstrap.serviceAccountIssuer | string | `""` | Service account issuer that the authentication config trusts. Empty reads it from the cluster's OpenID discovery document. |
| bootstrap.podLabels | object | `{}` | Labels added to the pods. They win over the top-level `podLabels`. |
| bootstrap.nodeSelector | object | `{}` | Runs the Job only on nodes that have these labels. |
| bootstrap.resources | object | `{"limits":{"cpu":"500m","memory":"128Mi"},"requests":{"cpu":"10m","memory":"32Mi"}}` | Requests and limits of the container. |
| atenetRouter.enabled | bool | `true` | Deploy the router. Disabled, actors get no ingress through the router. |
| atenetRouter.serviceAccount | object | `{"annotations":{},"labels":{}}` | Labels and annotations on the ServiceAccount. A label cannot replace the chart's `app` label. |
| atenetRouter.ingressAllowedSPIFFEIDs | list | `[]` | mTLS client identities allowed to reach actors through the router. Empty denies all ingress. |
| atenetRouter.requestParking.budget | string | `"5s"` | Maximum time the router holds a request while its actor resumes or waits for a worker with room. Then the request gets a retryable 503. With envoy, the router's drain timeout is this budget plus 15s, and the whole shutdown must fit in the pod's 60s termination grace period. Keep it at 15s or less with envoy. See "Router timeouts". |
| atenetRouter.requestTimeout | string | `"60s"` | agentgateway only. Timeout for each Substrate ingress API call, including actor resolution. |
| atenetRouter.replicas | int | `1` | Replicas of the Deployment. |
| atenetRouter.podLabels | object | `{}` | Labels added to the pods. They win over the top-level `podLabels`. |
| atenetRouter.nodeSelector | object | `{}` | Runs the pods only on nodes that have these labels. |
| atenetRouter.resources | object | `{"limits":{"cpu":"2","memory":"1Gi"},"requests":{"cpu":"100m","memory":"128Mi"}}` | Requests and limits of the proxy container: agentgateway or Envoy. |
| atenetRouter.atenet.resources | object | `{"limits":{"cpu":"1","memory":"512Mi"},"requests":{"cpu":"50m","memory":"128Mi"}}` | envoy only. Requests and limits of the atenet-router container, which serves Envoy its configuration and resolves actors. |
| atenetEgress.enabled | bool | `true` | Deploy the egress gateway. Disabled, ate-api-server sends actors no egress address, so they have no TCP egress, unless `ateApi.defaultEgressGatewayAddress` is set. |
| atenetEgress.serviceAccount | object | `{"annotations":{},"labels":{}}` | Labels and annotations on the ServiceAccount. |
| atenetEgress.extraCredentialProviders | list | `[]` | Credential providers you deploy, each `{name, address, cacheTtl}`, added after the bundled `k8s.io` provider, which `credentialProvider.enabled` adds. `name` is the host of the `ate-secret://` URIs the provider serves, and `address` is the `host:port` the gateway dials over mTLS. The provider's serving certificate must chain to the servicedns CA and name the host of `address`. Optional `cacheTtl`, for agentgateway only, sets how long the gateway reuses a fetched credential, `5m` by default. A grant the provider revokes keeps working until then. `0s` sends every request to the provider. With envoy, a `cacheTtl` fails the render. See [egress credential injection](../../docs/guides/egress-credential-injection.md#the-plugin-api). |
| atenetEgress.upstreamCABundle.configMap | string | `""` | ConfigMap in the release namespace with a PEM bundle that replaces the roots the gateway trusts for HTTPS origins. The bundle replaces the public roots, so add them to it if origins need them. A change to the ConfigMap reloads without a restart. Unlike `ate-setup`, the chart does not check the ConfigMap or its contents, and a missing ConfigMap or key keeps the gateway pod from starting. Empty keeps the roots of the image. See [origins signed by a private CA](../../docs/guides/egress-credential-injection.md#origins-signed-by-a-private-ca). |
| atenetEgress.upstreamCABundle.key | string | `"ca.crt"` | Key of the PEM bundle in `upstreamCABundle.configMap`. |
| atenetEgress.tokenExchangeCABundle.clusterTrustBundle | string | `"atenet-token-exchange-ca"` | agentgateway only. Name of a ClusterTrustBundle with PEM CA certificates that the gateway trusts for token exchange endpoints, in addition to the roots of the image. The pod starts without the bundle. The gateway reads it at startup, so restart `atenet-egress` after you create or update it. Every agentgateway connection that uses the system roots trusts these certificates. HTTPS origins do not. Empty turns it off. See [private token endpoints](../../docs/guides/egress-credential-injection.md#private-token-endpoints). |
| atenetEgress.tokenExchangeCABundle.configMap | string | `""` | agentgateway only. ConfigMap in the release namespace with more PEM CA certificates for token exchange endpoints, trusted like the ClusterTrustBundle and together with it. A missing ConfigMap or key keeps the gateway pod from starting. Restart `atenet-egress` after you update it. Empty adds none. |
| atenetEgress.tokenExchangeCABundle.key | string | `"ca.crt"` | Key of the PEM certificates in `tokenExchangeCABundle.configMap`. |
| atenetEgress.logLevel | string | `"info"` | agentgateway only. The `RUST_LOG` filter of the proxy, such as `debug` or `info,agentgateway=debug`. |
| atenetEgress.replicas | int | `1` | Replicas of the Deployment. |
| atenetEgress.podLabels | object | `{}` | Labels added to the pods. They win over the top-level `podLabels`. |
| atenetEgress.nodeSelector | object | `{}` | Runs the pods only on nodes that have these labels. |
| atenetEgress.resources | object | `{"limits":{"cpu":"2","memory":"1Gi"},"requests":{"cpu":"50m","memory":"128Mi"}}` | Requests and limits of the proxy container: agentgateway or Envoy. |
| atenetEgress.atenet.resources | object | `{"limits":{"cpu":"1","memory":"512Mi"},"requests":{"cpu":"50m","memory":"128Mi"}}` | envoy only. Requests and limits of the atenet ext-proc container, which authorizes actors and injects credentials. |
| atenetEgress.sdsmint.resources | object | `{"limits":{"memory":"768Mi"},"requests":{"cpu":"200m","memory":"512Mi"}}` | envoy only. Requests and limits of sdsmint, which mints the certificates for HTTPS interception. |
| ateController.enabled | bool | `true` | Deploy ate-controller. |
| ateController.serviceAccount | object | `{"annotations":{},"labels":{}}` | Labels and annotations on the ServiceAccount. |
| ateController.replicas | int | `1` | Replicas of the Deployment. |
| ateController.podLabels | object | `{}` | Labels added to the pods. They win over the top-level `podLabels`. |
| ateController.workerIngressAllowedSPIFFEIDs | list | unset | SPIFFE IDs of the ingress routers or proxies that connect to the workers and that each worker's atunnel admits on actor ingress. Unset admits the router of this release, or no client when the router is disabled. `[]` admits no client. A list admits those IDs only. While the router of this release is enabled, the chart refuses a list without its ID, also `[]`. ate-controller requires the form `spiffe://cluster.local/ns/<namespace>/sa/<service account>`. A change rolls each WorkerPool. |
| ateController.nodeSelector | object | `{}` | Runs the pods only on nodes that have these labels. |
| ateController.resources | object | `{"limits":{"cpu":"1","memory":"512Mi"},"requests":{"cpu":"50m","memory":"128Mi"}}` | Requests and limits of the container. |
| credentialProvider.enabled | bool | `true` | Deploy the Kubernetes Secret provider, and route the `k8s.io` credential URIs of the egress gateway to it. |
| credentialProvider.serviceAccount | object | `{"annotations":{},"labels":{}}` | Labels and annotations on the ServiceAccount. |
| credentialProvider.namespacePolicies | list | `[]` | Atespace-to-namespace grants, each `{atespace, allowedNamespaces}`. Empty denies every grant. The chart gives the provider get-only Secret RBAC. |
| credentialProvider.replicas | int | `1` | Replicas of the Deployment. |
| credentialProvider.podLabels | object | `{}` | Labels added to the pods. They win over the top-level `podLabels`. |
| credentialProvider.nodeSelector | object | `{}` | Runs the pods only on nodes that have these labels. |
| credentialProvider.resources | object | `{"limits":{"cpu":"500m","memory":"256Mi"},"requests":{"cpu":"10m","memory":"64Mi"}}` | Requests and limits of the container. |
| atelet.enabled | bool | `true` | Deploy the atelet DaemonSet. |
| atelet.imageCredentialProviderConfig | string | `""` | Host path of the node's kubelet image credential provider config, for private registry authentication, such as `/etc/srv/kubernetes/cri_auth_config.yaml` on GKE. Needs `imageCredentialProviderBinDir`. Leave empty on nodes without a provider, like kind. |
| atelet.imageCredentialProviderConfigYAML | string | `""` | The provider config itself, rendered into a ConfigMap, for nodes whose image owns the kubelet's copy (EKS) and for a provider environment that has to differ from the kubelet's. Set this or `imageCredentialProviderConfig`, not both. Either one needs `imageCredentialProviderBinDir`. |
| atelet.imageCredentialProviderBinDir | string | `""` | Host path of the image credential provider binaries, such as `/home/kubernetes/bin` on GKE. Needs `imageCredentialProviderConfig` or `imageCredentialProviderConfigYAML`. |
| atelet.imageCredentialProviderHostFiles | list | `[]` | Host files that the provider reads, such as `/etc/kubernetes/azure.json` for the ACR provider on AKS. Each file is mounted read-only at the same path in the atelet container. Needs a provider config. |
| atelet.nodeSelector | object | `{}` | Runs atelet only on nodes that have these labels. Every node that runs WorkerPool pods needs an atelet, so cover the `nodeSelector` of each pool. |
| atelet.serviceAccount | object | `{"annotations":{},"labels":{}}` | Labels and annotations on the ServiceAccount, for workload identity such as EKS IAM roles for service accounts. |
| atelet.podLabels | object | `{}` | Labels added to the pods, for workload identity such as Azure Workload Identity. They win over the top-level `podLabels`. |
| atelet.extraArgs | list | `[]` | More arguments of atelet, appended as they are, such as a registry replacement for kind. |
| atelet.extraEnv | list | `[]` | More environment variables of atelet, appended as they are. |
| atelet.resources | object | `{"requests":{"cpu":"50m","memory":"256Mi"}}` | Requests and limits of the container. No limits by default, so that atelet can grow with the actors on its node. Set limits when an admission policy requires them. |
| objectStorePlugin.image | string | `""` | Image of the plugin, as a full reference. Empty uses the in-tree objectstore-plugin component image. `global.imageRegistry` replaces the registry of the reference. Another plugin also needs its own args and startupProbe. |
| objectStorePlugin.credentialsSecret | string | `""` | Secret whose keys the plugin gets as environment variables, such as `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. Empty adds none. |
| objectStorePlugin.extraEnv | list | `[]` | Environment of the plugin. `ATE_STORAGE_BACKEND` selects the store: `gcs`, the default, or `s3`. The S3 backend reads the AWS SDK settings, such as `AWS_REGION`, `AWS_ENDPOINT_URL` and `AWS_S3_USE_PATH_STYLE`. |
| objectStorePlugin.transferServiceAccount | string | `""` | Required for GCS. The Google service account that the exchange impersonates for actor-scoped snapshot transfers. The render fails when it is empty and `ATE_STORAGE_BACKEND` in `extraEnv` is unset or `gcs`, unless `control.args` is set. Unused by S3. |
| objectStorePlugin.extraVolumes | list | `[]` | Volumes added to the pods of the plugin. |
| objectStorePlugin.extraVolumeMounts | list | `[]` | Mounts added to the plugin containers. |
| objectStorePlugin.control.args | list | `[]` | Arguments of the plugin in the API server pods. Empty uses the in-tree plugin's arguments. |
| objectStorePlugin.control.startupProbe | object | `{}` | Startup probe of the plugin in the API server pods. Empty uses the in-tree plugin's probe. |
| objectStorePlugin.control.resources | object | `{}` | Requests and limits of the plugin in the API server pods. |
| objectStorePlugin.node.args | list | `[]` | Arguments of the plugin in the atelet pods. Empty uses the in-tree plugin's arguments. |
| objectStorePlugin.node.startupProbe | object | `{}` | Startup probe of the plugin in the atelet pods. Empty uses the in-tree plugin's probe. |
| objectStorePlugin.node.resources | object | `{"requests":{"cpu":"50m","memory":"128Mi"}}` | Requests and limits of the plugin in the atelet pods. |
| otel.endpoint | string | `""` | OTLP endpoint for every signal: traces, metrics and the actor lifecycle events. To send signals to different backends, route them in the collector. |
| otel.traces.enabled | bool | `true` | Push OTLP traces from the components of this release. |
| otel.traces.samplingRatio | float | `0.01` | Fraction of parentless requests that start a trace. |
| otel.metrics.enabled | bool | `true` | Push OTLP metrics from the components of this release. Prometheus scraping stays available, except on ate-controller and the workers, which `false` also turns off. |
| otel.logs.enabled | bool | `true` | Send actor events from ateapi and the ateworkers over OTLP. Actor events go to stdout when OTLP logs are disabled or no endpoint resolves. |
| global.imageRegistry | string | `""` | Mirror registry that overrides where every image is pulled from. This is the air-gap knob. It wins over `image.registry` for component images. Repository paths are preserved, so a mirror only has to copy images under their existing paths. For control without the override, leave this unset and set `image.registry`. |
| global.imagePullSecrets | list | `[]` | Pull secrets merged (union) into each pod's own `imagePullSecrets` list. |
| global.imagePullPolicy | string | `""` | `imagePullPolicy` of every container. Empty uses `IfNotPresent`. |
| networkPolicies.enabled | bool | `true` | Render the NetworkPolicies of the chart: the default deny of the release namespace, the rules that admit each component, and the credential provider's. Set `false` only when your own policies keep the same rules, such as only ate-api-server reaching the database and only atenet-egress reaching the credential provider. ate-controller still creates a NetworkPolicy for each WorkerPool. See "Optional components". |
| podLabels | object | `{}` | Labels on every pod this chart renders, for example the tenant label that a telemetry collector routes OTLP exports by. They cannot set `app`, the label that the workloads select their pods by. |
| podAnnotations | object | `{}` | Annotations on every pod this chart renders. They replace an annotation of the chart with the same key. |
| imagePullSecrets | list | `[]` | Pull secrets for every pod this chart renders. Merged with `global.imagePullSecrets`. |
| image.registry | string | `"ghcr.io"` | Registry host for the component images, and nothing else. To change environments, change only this value or `global.imageRegistry`, which overrides it. A path inside `registry` fails the render, and the error names this split. |
| image.repository | string | `"agent-substrate/substrate"` | Image path prefix under the registry, ahead of each component name. The path is identical on every registry that serves the images. A mirror copies the images under this same path. |
| image.tag | string | the chart's `appVersion` | Tag of the component images. |
| images.agentgateway | string | `"cr.agentgateway.dev/agentgateway:v0.0.0-alpha.9dcde506@sha256:73f8032edd52b7c9776e032f3e6663a74806eaf4974a9a193d034c85ea05d1e9"` | The agentgateway image, for `atenetDataPlane: agentgateway`. `global.imageRegistry` replaces its registry. |
