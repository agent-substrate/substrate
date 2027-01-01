---
title: "Bring Your Own Ingress Router"
linkTitle: "BYO Ingress Router"
weight: 8
description: >
  What an ingress router must do in place of atenet-router, and how an install admits it.
---

# Bring Your Own Ingress Router

An install by the [Helm chart](../../charts/substrate/README.md) or by `ate-setup` can admit an ingress router of your own beside `atenet-router` or in place of it.

## Ingress router contract

`atenet-router` authorizes its clients, wakes suspended actors and routes each request to the worker of its actor. Your router takes over these steps.

- **Identity.** The router runs in the cluster, in a namespace of its own, under its own ServiceAccount. It presents its pod identity certificate to `ate-api-server` and to the workers. Both check the SPIFFE ID of that certificate, `spiffe://cluster.local/ns/<namespace>/sa/<service account>`.
- **Client authorization.** The router MUST authenticate and authorize its own clients. A worker admits every request of the router, so the authorization that `atenet-router` enforced becomes your responsibility.
- **Resume.** The router MUST call `ResumeActor` on `ate-api-server` to find the worker of the target actor. The call also wakes a suspended actor. The `worker_assignment` in the status of the returned actor holds `worker_pod_ips` and `worker_spiffe_id`.
- **Worker identity.** The router connects to `atunnel` in the worker pod with mutual TLS. It MUST check that the certificate of the worker chains to the pod identity trust bundle and carries `worker_spiffe_id`. Pod IPs get reused, so without this check a request can reach the pod of another actor.
- **Request.** `atunnel` serves HTTPS requests on port 443, and `CONNECT` tunnels on port 8443 with the actor port in the authority. Each request MUST carry exactly one `ate-target-actor` header, with the `<atespace>/<actor>` that the router resumed.
- **Stale assignment.** `atunnel` answers `421` with the header `X-Ate-Assignment-Stale: true` when the actor is not active on that worker. A router that keeps the answer of `ResumeActor` MUST then call `ResumeActor` again.

## Admit your router

For a router with the SPIFFE ID `spiffe://cluster.local/ns/my-ns/sa/my-router`:

1. Install the chart without `atenet-router`. Give the ID the `ingress_router` role, and list it as the router that each worker admits:

   ```yaml
   atenetRouter: {enabled: false}
   ateApi: {ingressRouterSPIFFEIDs: ["spiffe://cluster.local/ns/my-ns/sa/my-router"]}
   ateController: {workerIngressAllowedSPIFFEIDs: ["spiffe://cluster.local/ns/my-ns/sa/my-router"]}
   ```

   With `ate-setup`, pass the same settings as flags:

   ```sh
   go run ./cmd/ate-setup deploy ate-system --no-atenet-router \
     --ingress-router-extra-spiffe-ids=spiffe://cluster.local/ns/my-ns/sa/my-router \
     --worker-ingress-router-spiffe-ids=spiffe://cluster.local/ns/my-ns/sa/my-router
   ```

2. Label the namespace of the router `ate.dev/api-access=true`. The `NetworkPolicy` of `ate-api-server` admits pods of other namespaces only with that label.
3. In each namespace that holds a `WorkerPool`, add a `NetworkPolicy` that lets the router reach the worker pods. The per-`WorkerPool` `NetworkPolicy` admits only `atenet-router`. Name the pods of the router in the peer: without the `podSelector`, the policy admits every pod of that namespace.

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
         podSelector: {matchLabels: {app: my-router}}
       ports: [{protocol: TCP, port: 443}, {protocol: TCP, port: 8443}]
   ```

## Move a running install to your router

A change of `ateController.workerIngressAllowedSPIFFEIDs` or of `--worker-ingress-router-spiffe-ids` rolls every `WorkerPool`. A worker pod keeps its list of client IDs for its whole life. Move in two steps, so that each worker admits the router that your clients use.

Before you start, check that each `WorkerPool` runs the worker image of this release or a later one. An older worker admits no client on two IDs, and it exits at start on an empty list.

1. Keep `atenet-router` enabled, and list both routers in `ateApi.ingressRouterSPIFFEIDs` and in `ateController.workerIngressAllowedSPIFFEIDs`. The ID of `atenet-router` is `spiffe://cluster.local/ns/<release namespace>/sa/<its ServiceAccount>`. Wait until each `WorkerPool` has rolled: until then, some pods admit only `atenet-router`. Then send your clients to your router.
2. Set `atenetRouter.enabled` to `false`, and list only your router in both values. Each `WorkerPool` rolls again. Each pod admits your router before and after the roll.

With `ate-setup`, `--worker-ingress-router-spiffe-ids` holds both IDs in step 1 and only your ID in step 2, and `--no-atenet-router` removes `atenet-router`. `--ingress-router-extra-spiffe-ids` holds only your ID in both steps.

## Reach an actor with `kubectl ate`

Set `ATE_ROUTER_NAMESPACE` and `ATE_ROUTER_SERVICE_NAME` to the namespace and the Service of your router, and `kubectl ate proxy actor` reaches actors through it. Your router must admit `spiffe://cluster.local/ns/ate-system/sa/atenet-client`, the ID that the command presents. It must also serve the `CONNECT` listener of `atenet-router` on Service port 8444 (see [Workload Connectivity](../reference/api-guide.md#workload-connectivity)), with a serving certificate for `<service>.<namespace>.svc` from the `servicedns` signer.
