# substrate-base

Install this chart once per cluster, before the `substrate-apiserver` and
`substrate` releases. It installs the Agent Substrate CRDs and the certificate
controller.

The CRDs are WorkerPool and SandboxConfig. They have the
`helm.sh/resource-policy: keep` annotation, so an uninstall leaves them and
their custom resources in the cluster. For the same reason, an upgrade from a
release with the CSIDriverConfig CRD leaves that CRD and its custom resources in
the cluster. Keep them until you no longer plan to roll back. The CRD YAMLs in `templates/` mirror
`manifests/ate-install/generated/`. `hack/update/chart-files.sh` writes them,
and `hack/verify/chart-files.sh` checks them.

The certificate controller issues service DNS and pod identity certificates
and publishes their cluster trust bundles. It does not require PostgreSQL or
a certificate issued by itself.

The cluster must enable `ClusterTrustBundle`, `ClusterTrustBundleProjection`,
and `PodCertificateRequest`, including the `certificates.k8s.io/v1beta1` API.
Create `service-dns-ca-pool`, `pod-identity-ca-pool`, and `postgres-ca-pool`
Secrets in the controller's namespace before installation. Each Secret must
contain a signing pool in its `pool` key. The existing setup command creates
these in the default namespace:

```sh
go run ./cmd/ate-setup create podcertificate-controller-cas
helm upgrade --install substrate-base ./charts/substrate-base \
  --namespace podcertificate-controller-system --create-namespace \
  --wait --timeout=5m
hack/install-postgres.sh --kind
```

The object names are those of `manifests/ate-install`, whatever the release
name. A cluster has one release of this chart: it owns the CRDs, and the
controller signs for cluster-wide signer names.

Then prepare the application authentication resources, and install the
`substrate-apiserver` and `substrate` charts. The controller's namespace is the Helm release namespace;
if selecting another namespace, provision all CA-pool Secrets there.

Set `postgresClientNamespace` to the namespace containing the Substrate API
server. It defaults to `ate-system`. Set `postgresClientServiceAccount` to the API
server ServiceAccount name; it defaults to `ate-api-server`. Other application
release names prefix this name (for example, `team-ate-api-server`).

Use `postgresClients` to authorize additional service accounts to request fixed
PostgreSQL login identities. Entries use
`namespace/service-account=username[,username]` form. The controller refuses
the administrator login `postgres` and the Substrate logins
`substrate_owner_user` and `substrate_readwrite_user`.

The chart passes `--postgres-client-service-account` only when
`postgresClientServiceAccount` is not `ate-api-server`, and `--postgres-client`
only for entries in `postgresClients`. These settings need a
`podcertcontroller` image that has the flags.

`podLabels` and `podAnnotations` add labels and annotations to the controller
pod. `podLabels` cannot set `app`, the label that the Deployment selects the pod
by.

Configure the controller image through `image.registry`, `image.repository`,
and `image.tag`. `global.imageRegistry` overrides the registry, and
`imagePullSecrets` and `global.imagePullSecrets` are merged for the controller pod.

Set `resources.requests` and `resources.limits` on this release to size the
controller container. Defaults are `10m` CPU and `64Mi` memory requests, with
`500m` CPU and `256Mi` memory limits. For example:

```yaml
resources:
  requests:
    cpu: 100m
    memory: 128Mi
  limits:
    cpu: "1"
    memory: 512Mi
```
