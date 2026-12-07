# substrate-dataplane

Install atelet, the atenet router and the atenet egress gateway as a release
separate from the [substrate](../substrate/README.md) chart. Install the
[substrate-base](../substrate-base/README.md) chart first.

## Install

Install this chart before the substrate chart, in the same namespace. Upgrade
them in the same order. This order upgrades the router and the egress gateway
before ate-api-server, which the
[version skew policy](../../docs/reference/version-skew-policy.md) does not
allow yet. The policy must change so that the gateways work with the previous
ate-api-server for one minor release. `values.yaml` holds the values of both releases,
including the object store settings: see "Object store" in the
[substrate chart README](../substrate/README.md#object-store).

The egress gateway mounts the `actor-id-ca-certs` and `egress-mitm-ca-pool`
Secrets, so run the `ate-setup create` steps of the substrate chart README
first.

```sh
helm upgrade --install substrate-dataplane ./charts/substrate-dataplane \
  --namespace ate-system \
  -f values.yaml \
  --set atenetDataPlane=<envoy|agentgateway> \
  --wait
helm upgrade --install substrate ./charts/substrate \
  --namespace ate-system \
  -f values.yaml
```

The gateways do not wait for the API server. They become ready without it, and
requests through them fail until the substrate release is ready.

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
  `atenetEgress.sdsmint`, which size the atenet and sdsmint sidecars, and
  `atenetEgress.upstreamCABundle`. With agentgateway, an
  `atenetEgress.upstreamCABundle.configMap` fails the render.

## Optional gateways

atelet is always installed. Set `atenetRouter.enabled` or `atenetEgress.enabled`
to `false` to leave out the router or the egress gateway, for example to run
your own. The substrate release does not change: ate-api-server and
ate-controller still expect the gateway's name and identity, and ate-api-server
still sends the egress gateway's address to each actor. With the egress gateway
disabled, the TCP egress of actors fails until something serves that address:
set `ateApi.defaultEgressGatewayAddress` in the substrate release to your own
gateway. Also set `credentialProvider.enabled=false` in both releases, because
only the egress gateway uses the credential provider.

## Values

This chart reads the same value paths as the substrate chart for
`objectStorePlugin.image`, `objectStorePlugin.credentialsSecret`,
`objectStorePlugin.extraEnv`, `objectStorePlugin.extraVolumes`,
`objectStorePlugin.extraVolumeMounts`, `credentialProvider.enabled`, `preview`,
`otel`, `podLabels`, `podAnnotations`, `image`, `imagePullSecrets` and
`global`, so one values file can configure both releases.

`credentialProvider.enabled` adds the bundled `k8s.io` provider of the
substrate release to the egress gateway. Set the same value in both releases.

The `atelet`, `objectStorePlugin.node`, `atenetDataPlane`, `atenetRouter`,
`atenetEgress` and `images` values are only in this chart.
`atelet.serviceAccount.annotations` and `atelet.podLabels` set annotations on
the atelet ServiceAccount and labels on the atelet pods, for workload identity.
`objectStorePlugin.node.args` and `objectStorePlugin.node.startupProbe` replace
the arguments and the startup probe of the in-tree plugin, for another plugin.

| Key | Default | Notes |
|-----|---------|-------|
| `atenetDataPlane` | none, required | Data plane of the router and the egress gateway: `envoy` or `agentgateway`. Not required when both gateways are disabled. See "Data plane" |
| `atenetRouter.enabled`, `atenetEgress.enabled` | `true` | Deploy the router and the egress gateway. See "Optional gateways" |
| `substrateReleaseName` | `substrate` | Name of the substrate release. The objects of this release take their names from it |
| `atenetRouter.ingressAllowedSPIFFEIDs` | `[]` | mTLS client identities allowed to reach actors through the router. Empty denies all ingress |
| `atenetRouter.resources`, `atenetEgress.resources` | see `values.yaml` | Resources of the proxy container of each gateway, agentgateway or Envoy |
| `atenetRouter.atenet.resources`, `atenetEgress.atenet.resources`, `atenetEgress.sdsmint.resources` | see `values.yaml` | envoy only. Resources of the atenet and sdsmint sidecars |
| `atenetRouter.requestParking.budget` | `5s` | Maximum time the router holds a request while its actor resumes. See "Router timeouts" |
| `atenetRouter.requestTimeout` | `60s` | agentgateway only. Timeout for each Substrate ingress API call, including actor resolution |
| `atenetEgress.extraCredentialProviders` | `[]` | Credential providers you deploy, added after the bundled `k8s.io` provider, each `{name, address, cacheTtl}`. `name` is the host of the `ate-secret://` URIs it serves; `address` is the `host:port` the egress gateway dials over mTLS. Its serving certificate must chain to the servicedns CA and, with agentgateway, name the host of `address`. Optional `cacheTtl`, for agentgateway only, sets how long the gateway reuses a fetched credential (default `5m`; `0s` disables caching). See [egress credential injection](../../docs/guides/egress-credential-injection.md#the-plugin-api) |
| `atenetEgress.upstreamCABundle.configMap`, `atenetEgress.upstreamCABundle.key` | `""`, `ca.crt` | envoy only. A ConfigMap key in the release namespace with a PEM bundle that replaces the roots the egress gateway trusts for HTTPS origins. Add the public roots to the bundle if origins need them. A change to the ConfigMap reloads without a restart. Unlike `ate-setup`, the chart does not check the ConfigMap or its contents. A missing ConfigMap or key keeps the gateway pod from starting. See [origins signed by a private CA](../../docs/guides/egress-credential-injection.md#origins-signed-by-a-private-ca) |
| `atenetEgress.logLevel` | `info` | agentgateway only. Egress proxy `RUST_LOG` filter, e.g. `debug` or `info,agentgateway=debug` when troubleshooting |

Set `substrateReleaseName` to the substrate release's name. It defaults to
`substrate`. The objects of this release take their names from it, because the
substrate release refers to atelet and the gateways by name. atelet and the
gateways also use it to reach that release's API server. Names other than
`substrate` prefix each object with the release name, for example
`team-atelet`.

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
