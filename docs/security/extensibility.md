---
title: "Extending Substrate"
linkTitle: "Extending Substrate"
weight: 3
description: >
  Augment or replace the built-in ingress and egress gateways with custom policy enforcement points.
---

# Extending Substrate

Substrate ships with built-in sandboxing, actor identity, and ingress and egress gateways. Security vendors and platform teams can plug their own capabilities into the gateways, either to **augment** the built-in controls or to **replace** them.

| Path | Ingress | Egress |
| --- | --- | --- |
| **Augment:** add your `ext_proc` callout to Substrate's gateway | Planned ([#3259](https://github.com/agent-substrate/substrate/issues/3259)) | Available (experimental) |
| **Replace:** bring your own gateway | Planned ([#3258](https://github.com/agent-substrate/substrate/issues/3258)) | Partial |

## Augment: add an ext_proc callout

You can add your own [`ext_proc`](https://www.envoyproxy.io/docs/envoy/latest/configuration/http/http_filters/ext_proc_filter) service. Substrate gateways call it on every request.

- **Egress:** set `--experimental-additional-egress-extproc-service` (see [Operator install](../guides/operator-install.md#settings)). This may be converted to an API in the future. Your service runs after Substrate has authenticated the actor and applied its `EgressPolicy`. It currently receives the request headers and the actor's identity, and it can deny the request or add headers; this can be changed if necessary. Today it sees headers only, not bodies.
- **Ingress:** planned.

## Replace: bring your own gateway

- **Egress:** you can point actors at your own policy enforcement point (PEP) instead of `atenet-egress`. Your PEP must meet the [egress PEP contract](../guides/egress-traffic.md#egress-pep-contract): it must verify the actor's certificate and reject any traffic it can't attribute to a running actor. Honoring Substrate's `EgressPolicy` is encouraged but not required. To install without `atenet-egress`, pass `--no-atenet-egress` and set `--default-egress-gateway-address` to your PEP (see [Operator install](../guides/operator-install.md#settings)).
- **Ingress:** planned. `atenet-router` does more than filter traffic: it wakes suspended actors and routes requests to their workers. A replacement router will need to call Substrate, either through the Substrate ext_proc or via the Substrate API, for those steps.
  A Helm chart install can already admit a router that calls the Substrate API: see [Admit your own ingress router](#admit-your-own-ingress-router).

> [!NOTE]
> Because per-`WorkerPool` `NetworkPolicy` objects restrict worker egress to `app: atenet-egress` in the system namespace (ports 443 and 8443) and DNS, a custom PEP outside that selector needs an additive `NetworkPolicy` allowing worker pods to reach it.

If you replace a gateway, the authentication and authorization it enforced become your responsibility.

### Admit your own ingress router

An install by the [Helm chart](../../charts/substrate/README.md) can admit an ingress router of your own in place of `atenet-router`. `ate-setup` has no setting for it yet.

Your router must do what `atenet-router` does for each request, with its pod identity certificate: call `ResumeActor` on `ate-api-server`, then connect to the worker pod of the actor. Run it in a namespace of its own, under its own ServiceAccount. For a router with the SPIFFE ID `spiffe://cluster.local/ns/my-ns/sa/my-router`:

1. Install the chart without `atenet-router`. Give the ID the `ingress_router` role, and name it as the one client that each worker admits:

   ```yaml
   atenetRouter: {enabled: false}
   ateApi: {ingressRouterSPIFFEIDs: ["spiffe://cluster.local/ns/my-ns/sa/my-router"]}
   ateController: {atunnelClientIdentity: spiffe://cluster.local/ns/my-ns/sa/my-router}
   ```

2. Label the namespace of the router `ate.dev/api-access=true`. The `NetworkPolicy` of `ate-api-server` admits pods of other namespaces only with that label.
3. In each namespace that holds a `WorkerPool`, add a `NetworkPolicy` that lets the router reach the worker pods. The per-`WorkerPool` `NetworkPolicy` admits only `atenet-router`:

   ```yaml
   apiVersion: networking.k8s.io/v1
   kind: NetworkPolicy
   metadata: {name: worker-ingress-from-my-router, namespace: my-pools}
   spec:
     podSelector: {matchExpressions: [{key: ate.dev/worker-pool, operator: Exists}]}
     policyTypes: [Ingress]
     ingress:
     - from:
       - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: my-ns}}
       ports: [{protocol: TCP, port: 443}, {protocol: TCP, port: 8443}]
   ```

A change of `ateController.atunnelClientIdentity` rolls every `WorkerPool`.

Set `ATE_ROUTER_NAMESPACE` and `ATE_ROUTER_SERVICE_NAME` to the namespace and the Service of your router, and `kubectl ate proxy actor` reaches actors through it. Your router must admit `spiffe://cluster.local/ns/ate-system/sa/atenet-client`, the ID that the command presents.

## Get help with integrations

We want to help you integrate, and we're discussing other ways to extend Substrate beyond gateways. Talk to us in [#substrate-dev](https://cloud-native.slack.com/archives/C0B6M3E2J3D) on CNCF Slack, [open a GitHub issue](https://github.com/agent-substrate/substrate/issues/new), or join the weekly [community meeting](../../README.md#community).
