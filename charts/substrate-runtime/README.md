# substrate-runtime

**Preview:** these charts support new installs only. Upgrades across minor releases are not supported yet, and the split into charts can change in 1.2.

Helm chart for installing Agent Substrate: ate-controller, atelet, the atenet
router and egress gateway, the credential provider and the SandboxConfigs.

The chart uses mTLS. It requires the `ClusterTrustBundle`,
`ClusterTrustBundleProjection`, and `PodCertificateRequest` feature gates plus
the `certificates.k8s.io/v1beta1` API.

Install the [substrate-base](../substrate-base/README.md) chart, with the CRDs
and the certificate controller, as a separate release before preparing
PostgreSQL. One controller serves the cluster; the application charts do not
deploy it. Then install the
[substrate-apiserver](../substrate-apiserver/README.md) chart, with
ate-api-server and ate-idp-server, in the namespace of this chart. Install this
chart last.

Set `<tag>` to the release tag of your checkout, for example `v1.1.0`. The
images and the charts must come from the same release.

```bash
# Create CA pools, then install the CRDs and the certificate controller
go run ./cmd/ate-setup create podcertificate-controller-cas
helm upgrade --install substrate-base ./charts/substrate-base \
  --namespace podcertificate-controller-system --create-namespace --wait \
  --set image.tag=<tag>

# Create the key pools and the API server authentication config. The API
# server and the egress gateway mount them.
# Pass --namespace when the release namespace is not ate-system.
kubectl create namespace ate-system
go run ./cmd/ate-setup create actor-id-ca-pool
go run ./cmd/ate-setup create actor-id-ca-certs
go run ./cmd/ate-setup create jwt-authority-pool
go run ./cmd/ate-setup create egress-mitm-ca-pool
go run ./cmd/ate-setup create api-authentication-config

# Install the API server after creating the database identities and Secrets.
# object-store.yaml holds the objectStorePlugin values for your object store:
# see "Object store".
helm upgrade --install substrate-apiserver ./charts/substrate-apiserver \
  --namespace ate-system --wait \
  -f object-store.yaml \
  --set image.tag=<tag> \
  --set ateApi.snapshotLocation=gs://<bucket>/ \
  --set objectStorePlugin.transferServiceAccount=<account>@<project>.iam.gserviceaccount.com \
  --set postgres.readWriteConnectionStringSecretRef.name=substrate-postgres-readwrite \
  --set postgres.ownerConnectionStringSecretRef.name=substrate-postgres-owner

# Install the controller, atelet, the router and the egress gateway
helm upgrade --install substrate-runtime ./charts/substrate-runtime \
  --namespace ate-system \
  -f object-store.yaml \
  --set image.tag=<tag> \
  --set atenetDataPlane=<envoy|agentgateway>
```

Install the releases in this order: substrate-base,
substrate-apiserver, substrate-runtime.

The release name of this chart sets the names of its objects. A release named
`substrate-runtime` keeps the names of `manifests/ate-install`. Any other name
prefixes each object with the release name, for example `team-atelet`. Set
`substrateReleaseName` in the substrate-apiserver release to the name of this
release.

By default, component images are pulled from `ghcr.io/agent-substrate/substrate`
using the chart `appVersion` as the tag. Each release publishes the three charts
to `oci://ghcr.io/agent-substrate/charts` with the chart version `X.Y.Z` and the
`appVersion` `vX.Y.Z`, so a published chart pulls the images of its release. To
install release `vX.Y.Z`, replace each `./charts/<chart>` above with
`oci://ghcr.io/agent-substrate/charts/<chart> --version X.Y.Z`, leave out
`--set image.tag`, and run the `ate-setup create` steps from a checkout of
`vX.Y.Z`.

The charts in the repository have `appVersion` 0.1.0, which names no image, so
the commands above set `image.tag`. Override `image.registry` to install from a
different image repository.

## Object store

The charts do not include an object store. The object-store plugin, a sidecar of
the API server and of atelet, connects to one. Configure the plugin through its
environment, with the same values in the substrate-apiserver and
substrate-runtime releases:

- `objectStorePlugin.extraEnv`: `ATE_STORAGE_BACKEND` selects `gcs`, the
  default, or `s3`. The S3 backend reads the AWS SDK settings, such as
  `AWS_REGION`, `AWS_ENDPOINT_URL` and `AWS_S3_USE_PATH_STYLE`.
- `objectStorePlugin.credentialsSecret`: a Secret whose keys the plugin gets as
  environment variables, such as `AWS_ACCESS_KEY_ID` and
  `AWS_SECRET_ACCESS_KEY`.
- `objectStorePlugin.transferServiceAccount`, in the substrate-apiserver
  release: on GCS, the Google service account that the plugin impersonates for
  actor-scoped snapshot transfers. The render fails on GCS when it is empty.
  The chart reads the backend from `objectStorePlugin.extraEnv` only, so set
  `ATE_STORAGE_BACKEND` there and not in the Secret. S3 does not use this
  value.

`ateApi.snapshotLocation` in the substrate-apiserver release names the bucket,
as `gs://<bucket>/<prefix>` for both backends.

For workload identity that reads ServiceAccount annotations, such as EKS IAM
roles for service accounts, set `atelet.serviceAccount.annotations` here and
`ateApi.serviceAccount.annotations` in the substrate-apiserver release. The
pods get the identity when they start, so restart atelet and ate-api-server
after you change the annotations. GKE Workload Identity Federation needs no
annotations: grant access to the ServiceAccounts as IAM principals. For
workload identity that also needs pod labels, such as Azure Workload Identity,
set `atelet.podLabels` and `ateApi.podLabels`.

To run another plugin, set `objectStorePlugin.image`, and set
`objectStorePlugin.node.args` and `objectStorePlugin.node.startupProbe` here
and `objectStorePlugin.control.args` and `objectStorePlugin.control.startupProbe`
in the substrate-apiserver release. Empty args and probes use the ones of the
in-tree plugin. The chart owns the socket: the plugin must serve the
`objectstore.v1` API on `/run/objectstore-plugin/node.sock` in the atelet pods
and on `/run/objectstore-plugin/control.sock` in the API server pods.
`objectStorePlugin.extraVolumes` and `objectStorePlugin.extraVolumeMounts` add
volumes for the plugin.

For development, `hack/install-rustfs.sh` deploys RustFS in `ate-system` from
`manifests/ate-install/kind/rustfs.yaml`, with an `ate-snapshots` bucket and the
`rustfs-credentials` Secret. RustFS keeps its data in the `rustfs-data`
PersistentVolumeClaim, so applying the manifest again keeps the snapshots in an
existing claim of that name.

## Data plane

`atenetDataPlane` selects the data plane of the router and the egress gateway:
`envoy` or `agentgateway`. It has no default, and the render fails without it
unless both gateways are disabled.
`ate-setup` installs envoy unless told otherwise. The envoy data plane uses the
`envoy-dataplane` and `atenet` component images.

The router and the egress gateway read the same values for both data planes.
A value for one data plane is ignored by the other:

- Both: `atenetRouter.ingressAllowedSPIFFEIDs`,
  `atenetRouter.requestParking.budget`, `atenetEgress.extraCredentialProviders`,
  and `atenetRouter.resources` and `atenetEgress.resources`, which size the
  proxy container.
- agentgateway only: `atenetRouter.requestTimeout`, `atenetEgress.logLevel` and
  the `cacheTtl` of `atenetEgress.extraCredentialProviders`. With envoy, a
  `cacheTtl` fails the render.
- envoy only: `atenetRouter.atenet`, `atenetEgress.atenet` and
  `atenetEgress.sdsmint`, which size the atenet and sdsmint sidecars.

## Optional gateways

atelet is always installed. Set `atenetRouter.enabled` or `atenetEgress.enabled`
to `false` to leave out the router or the egress gateway, for example to run
your own. ate-api-server and ate-controller still expect the gateway's name and
identity, and ate-api-server still sends the egress gateway's address to each
actor. With the egress gateway disabled, the TCP egress of actors fails until
something serves that address. Also set `credentialProvider.enabled=false`,
because only the egress gateway uses the credential provider.

With a gateway turned off, configure ate-api-server in the substrate-apiserver
release:

- `ateApi.defaultEgressGatewayAddress` sends actors to your own egress gateway.
  The NetworkPolicy of each WorkerPool lets the worker pods reach only the
  `app: atenet-egress` pods of the release namespace, on ports 443 and 8443,
  and DNS on port 53. Add a NetworkPolicy that lets the worker pods reach your
  gateway.
- `ateApi.extraArgs` sets everything else. The arguments come after the
  chart's arguments.
- `--default-egress-gateway-address=` (empty) in `ateApi.extraArgs` turns off
  the TCP egress of actors.
- `ateApi.ingressRouterSPIFFEIDs` and `ateApi.egressGatewaySPIFFEIDs` give the
  gateway role to the identity of your gateway. `[]` gives it to no client.
  Without them, the role stays with the identity of the disabled gateway.

## Router timeouts

`atenetRouter.requestParking.budget` bounds how long the router holds a
request while its actor resumes or waits for a worker with room. After the
budget, the request gets a retryable 503. Both data planes use it. It applies to
direct and CONNECT-tunneled HTTP/gRPC routes. It defaults to `5s`.

With envoy, the router's drain timeout is the budget plus 15s. The router's
shutdown, a 13s drain delay, the Envoy drain and the drain timeout, must fit in
the pod's 60s termination grace period, or the kubelet stops the pod mid-drain.
That is about 43s plus the budget, so keep the budget at 15s or less with
envoy.

With agentgateway, the router uses `ResumeActor` to resolve actor assignments,
including actors that already run. `atenetRouter.requestTimeout` sets the HTTP
backend request timeout for those API calls, `60s` by default. A resume must
finish within both the per-call timeout and the remaining parking budget. A
shorter client deadline can still cancel it. A parking budget of `0s` uses
agentgateway's default budget; it does not disable the limit.

Raise the budget when slow restores need more time, for example:

```yaml
atenetRouter:
  requestParking:
    budget: "15s"
```

Choose limits using measured restore latency. These settings govern API calls
during routing, not the actor's application request duration.

## microVM sandboxes

The chart installs the class-default SandboxConfigs: `gvisor-default` unless
`sandboxConfigs.gvisor.enabled` is false, and `microvm` when
`sandboxConfigs.microvm.enabled` is true. Nodes for microVM workers need
`/dev/kvm`.

atelet fetches the microVM assets (cloud-hypervisor, virtiofsd, the guest
kernel and the guest image) from `sandboxConfigs.microvm.assetBucket`, under
`microvm-assets/<arch>/<sha256>`. The chart does not upload them. After the
install, run:

```bash
go run ./cmd/ate-setup deploy sandboxconfig --sandbox-classes=microvm
```

It assembles and verifies the assets, uploads them, and applies the same
`microvm` SandboxConfig. On kind it uploads to the RustFS bucket, so set
`assetBucket: s3://ate-snapshots`. Elsewhere it uploads to
`<bucket>-assets` in GCS, where `<bucket>` is its `--storage-bucket-name`, so set
`assetBucket: gs://<bucket>-assets`.

A `microvm` SandboxConfig that `ate-setup` applied before the chart managed it
is not part of the release, and the install refuses to replace it. Let Helm
adopt it with `helm upgrade --take-ownership`, which needs Helm 3.17 or later.

`ate-setup deploy sandboxconfig` also applies the `microvm` SandboxConfig and
the `sandboxconfig-assets` ValidatingAdmissionPolicy and binding, with
server-side apply. After it runs, Helm and `ate-setup` both manage these
objects. A later `helm upgrade` that changes them can then fail with a field
conflict.

## Egress credential injection

The egress gateway does not start until the `actor-id-ca-certs` and
`egress-mitm-ca-pool` Secrets from `ate-setup create` exist. It intercepts
HTTPS egress with the `egress-mitm-ca-pool` Secret.

The chart installs the Kubernetes credential provider. Configure actor trust as
described in [egress credential injection](../../docs/guides/egress-credential-injection.md).
Namespace grants default to an empty list, denying credential access.

## Uninstall

A SandboxConfig has a finalizer that keeps it while a WorkerPool uses it.
ate-controller removes the finalizer from a SandboxConfig that is being deleted
once no WorkerPool uses it. `helm uninstall substrate-runtime` deletes
ate-controller and the SandboxConfigs together, so delete the SandboxConfigs
first, while ate-controller runs.

1. Delete the WorkerPools while the control plane runs. This stops every actor
   on them.
2. Delete every SandboxConfig while ate-controller runs.
3. Uninstall the releases in the reverse order of the install.

```bash
kubectl delete workerpools --all --all-namespaces --wait
kubectl delete sandboxconfigs --all --wait
helm uninstall substrate-runtime --namespace ate-system
helm uninstall substrate-apiserver --namespace ate-system
helm uninstall substrate-base --namespace podcertificate-controller-system
```

Step 2 also deletes the SandboxConfigs that are not in the chart. The CRDs, the
Secrets from `ate-setup create` and the namespaces stay.

## Render manifests without applying

```bash
helm template substrate-runtime ./charts/substrate-runtime \
  --set image.tag=<tag> --set atenetDataPlane=envoy
```

The CRDs are in the substrate-base chart, and the API server is in the
substrate-apiserver chart.

## Values

See `values.yaml` for the full set. These values have the same paths as in the
substrate-apiserver chart, so one values file can configure both releases:
`objectStorePlugin.image`, `objectStorePlugin.credentialsSecret`,
`objectStorePlugin.extraEnv`, `objectStorePlugin.extraVolumes`,
`objectStorePlugin.extraVolumeMounts`, `preview`, `otel`, `podLabels`,
`podAnnotations`, `image`, `imagePullSecrets` and `global`. Each release
applies them only to its own pods.

`atelet.serviceAccount.annotations` and `atelet.podLabels` set annotations on
the atelet ServiceAccount and labels on the atelet pods, for workload identity.
Each component with a ServiceAccount takes `serviceAccount.labels` and
`serviceAccount.annotations`.
`objectStorePlugin.node.args` and `objectStorePlugin.node.startupProbe` replace
the arguments and the startup probe of the in-tree plugin, for another plugin.

The important keys:

| Key | Default | Notes |
|-----|---------|-------|
| `atenetDataPlane` | none, required | Data plane of the router and the egress gateway: `envoy` or `agentgateway`. Not required when both gateways are disabled. See "Data plane" |
| `preview` | `[]` | Preview gates for every substrate component in the release; set the same gates in the substrate-apiserver release. `[ALL]` enables every gate. Set `[ExternalVolumes]` to enable external volume APIs and mounts |
| `<component>.resources` | see `values.yaml` | Requests and limits for each container, e.g. `ateController.resources` and `atelet.resources` |
| `sandboxConfigs.gvisor.enabled` | `true` | Install the class-default gVisor SandboxConfig, `gvisor-default` |
| `sandboxConfigs.microvm.enabled` | `false` | Install the class-default microVM SandboxConfig, `microvm`. See "microVM sandboxes" |
| `sandboxConfigs.microvm.assetBucket` | `""` | Bucket that holds the microVM assets, as `s3://<bucket>` or `gs://<bucket>`. Required with microVM |
| `credentialProvider.enabled` | `true` | Deploy the Kubernetes Secret provider, and route the `k8s.io` credential URIs of the egress gateway to it. With no provider, every credential injection fails closed |
| `credentialProvider.namespacePolicies` | `[]` | Default-deny atespace-to-namespace grants; the chart includes get-only Secret RBAC for the provider |
| `atenetRouter.enabled`, `atenetEgress.enabled` | `true` | Deploy the router and the egress gateway. See "Optional gateways" |
| `atenetRouter.ingressAllowedSPIFFEIDs` | `[]` | mTLS client identities allowed to reach actors through the router. Empty denies all ingress |
| `atenetRouter.resources`, `atenetEgress.resources` | see `values.yaml` | Resources of the proxy container of each gateway, agentgateway or Envoy |
| `atenetRouter.atenet.resources`, `atenetEgress.atenet.resources`, `atenetEgress.sdsmint.resources` | see `values.yaml` | envoy only. Resources of the atenet and sdsmint sidecars |
| `atenetRouter.requestParking.budget` | `5s` | Maximum time the router holds a request while its actor resumes. See "Router timeouts" |
| `atenetRouter.requestTimeout` | `60s` | agentgateway only. Timeout for each Substrate ingress API call, including actor resolution |
| `atenetEgress.extraCredentialProviders` | `[]` | Credential providers you deploy, added after the bundled `k8s.io` provider, each `{name, address, cacheTtl}`. `name` is the host of the `ate-secret://` URIs it serves; `address` is the `host:port` the egress gateway dials over mTLS. Its serving certificate must chain to the servicedns CA and, with agentgateway, name the host of `address`. Optional `cacheTtl`, for agentgateway only, sets how long the gateway reuses a fetched credential (default `5m`; `0s` disables caching). See [egress credential injection](../../docs/guides/egress-credential-injection.md#the-plugin-api) |
| `atenetEgress.upstreamCABundle.configMap`, `atenetEgress.upstreamCABundle.key` | `""`, `ca.crt` | A ConfigMap key in the release namespace with a PEM bundle that replaces the roots the egress gateway trusts for HTTPS origins. Add the public roots to the bundle if origins need them. A change to the ConfigMap reloads without a restart. Unlike `ate-setup`, the chart does not check the ConfigMap or its contents. A missing ConfigMap or key keeps the gateway pod from starting. See [origins signed by a private CA](../../docs/guides/egress-credential-injection.md#origins-signed-by-a-private-ca) |
| `atenetEgress.logLevel` | `info` | agentgateway only. Egress proxy `RUST_LOG` filter, e.g. `debug` or `info,agentgateway=debug` when troubleshooting |
| `objectStorePlugin.extraEnv` | `[]` | Environment of the object-store plugin, which selects and configures the object store. Set the same values in the substrate-apiserver release. See "Object store" |
| `objectStorePlugin.credentialsSecret` | `""` | Secret whose keys the object-store plugin gets as environment variables. Set the same value in the substrate-apiserver release |
| `objectStorePlugin.image` | `""` | Image of another object-store plugin, as a full reference. Empty uses the in-tree plugin. `global.imageRegistry` replaces its registry. See "Object store" |
| `objectStorePlugin.node.args` | `[]` | Arguments of atelet's object-store plugin. Empty uses the in-tree plugin's arguments |
| `objectStorePlugin.node.startupProbe` | `{}` | Startup probe of atelet's object-store plugin. Empty uses the in-tree plugin's probe |
| `objectStorePlugin.extraVolumes` | `[]` | Volumes added to the atelet pods for the object-store plugin |
| `objectStorePlugin.extraVolumeMounts` | `[]` | Volume mounts added to the object-store plugin container |
| `<component>.serviceAccount.labels`, `<component>.serviceAccount.annotations` | `{}` | Labels and annotations on the ServiceAccount of a component: `ateController`, `atelet`, `atenetRouter`, `atenetEgress` or `credentialProvider`. A label cannot replace a label of the chart. For workload identity, annotate `atelet` here and `ateApi` in the substrate-apiserver release. See "Object store" |
| `atelet.podLabels` | `{}` | Labels on the atelet pods, for workload identity. They win over `podLabels`. See "Object store" |
| `podLabels` | `{}` | Labels on every pod of the release, such as the tenant label of a telemetry collector. Cannot set `app`, which the workloads select their pods by. Set the same labels in the substrate-apiserver release |
| `podAnnotations` | `{}` | Annotations on every pod of the release. They replace a chart annotation with the same key, such as `prometheus.io/port` |
| `otel.endpoint` | `""` | Set to an OTLP endpoint to export traces, metrics and the actor lifecycle events. The substrate-apiserver release has its own `otel` values for the API server |
| `otel.traces.enabled` | `true` | Set to `false` to export no traces from the components of this release |
| `otel.traces.samplingRatio` | `0.01` | Fraction of parentless requests that start a trace, applied to the components of this release |
| `otel.metrics.enabled` | `true` | Set to `false` to disable OTLP metrics push; Prometheus scraping remains available |
| `otel.logs.enabled` | `true` | Enable OTLP actor events from the ateworkers. Actor events go to stdout when OTLP logs are disabled |
