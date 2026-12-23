---
title: "Preview Gates"
linkTitle: "Preview Gates"
weight: 7
description: >
  Explore, understand, and enable preview features on Agent Substrate servers and clients.
---

# Preview Gates

Every feature in Agent Substrate is either in **preview** (gated and off by default) or **GA** (always on). Preview gates allow including new features in a release before they're considered stable, keeping them disabled by default. Preview APIs and behavior are outside the compatibility policy and may change or be removed between releases. Enabling preview gates forfeits the rollback guarantees in the [version skew policy](version-skew-policy.md). Preview gates do **not** enforce access control.

## Enabling and Using Preview Features

Using a gated feature in the Control API requires enabling the gate on the server and (sometimes) opting in on the client:

1. **Server** enablement:

   - Pass `--preview=<gates>` to each Substrate binary as a comma-separated list of gate names, or `ALL` to enable all preview features.
   - When deploying with `ate-setup`, set `preview` in the configuration file, `ATE_PREVIEW` in the environment, or `--preview=<gates>` on the command line (see the [Operator Install Guide](../guides/operator-install.md)).
   - Unknown gate names cause startup to fail.
   - Component-level gates that expose no Control API fields take effect as soon as `--preview` is enabled on the server.
   - When a feature reaches GA or is removed, `--preview` continues to accept its gate name for compatibility while keeping the feature fixed on (if GA) or off (if removed).

2. **Client** enablement:

   - The client header is only required for requests that invoke a gated RPC method or configure a gated feature, such as creating an `ActorTemplate` with a gated field or calling `CreateActor` from a template with external volumes. Subsequent RPCs on an existing `Actor` or `ActorTemplate`, including `ResumeActor`, `SuspendActor`, `RevertActor`, `DeleteActor`, and `DeleteActorTemplate`, do not require the header.
   - Send the `Ate-Preview-Allowed: true` gRPC metadata header on requests to `ate-api-server`.
   - Without this header, `ate-api-server` rejects requests that set gated fields, create gated resources, or call gated RPC methods (returning `FAILED_PRECONDITION` for gated methods).
   - Pass `--preview` to `kubectl ate` to send the header from the CLI (see the [CLI Reference](kubectl-ate.md#global-flags)).
   - If `--preview` is later turned off on the server, unchanged fields on existing objects are not re-validated on update, and `SuspendActor`, `DeleteActor`, `DeleteActorTemplate`, and `DeleteTag` continue to release workers, detach external volumes, and delete snapshots so existing objects are not stranded.


## Available Preview Gates

<!-- BEGIN GENERATED: preview-gates -->
<!-- Do not edit this section by hand. Edit internal/preview/preview.go and run hack/update/codegen.sh. -->

### `ActorActivationUIDMetadata`

Lets a systemInfo volume's `actorMetadata` data source project `ACTOR_METADATA_FIELD_ACTIVATION_UID`, which identifies the actor's current run or restore.

- Enable: `--preview=ActorActivationUIDMetadata` on the server and client opt-in (`kubectl ate --preview` or `Ate-Preview-Allowed: true`).
- Version: introduced in v1.2 (off by default).
- Docs: [SystemInfo Volumes](api-guide.md#systeminfo-volumes)

### `ActorIPv6`

Adds IPv6 to actor networks on workers whose Pods have an IPv6 address (required on IPv6-only clusters). Actor networks retain their private IPv4 link for ingress, DNS, and wakeup probes, so applications must listen on IPv4 or a dual-stack socket.

- Enable: `--preview=ActorIPv6` on the server (no client opt-in required).
- Version: introduced in v1.1 (off by default).
- Docs: [Egress Traffic](../guides/egress-traffic.md)

### `AsyncTrash`

Retires actor directories and superseded local snapshots into per-mount `.trash` directories for background removal instead of deleting them synchronously. Even when disabled, `atelet` sweeps leftover `.trash` entries in the background at startup for rollback safety.

- Enable: `--preview=AsyncTrash` on the server (no client opt-in required).
- Version: introduced in v1.2 (off by default).
- Docs: [Observability](../guides/observability.md)

### `DurableDirCapacityLimit`

Lets an ActorTemplate cap a durableDir volume with capacity_bytes. gVisor enforces the limit with the durable-dir tmpfs size option; the microVM sandbox class rejects a limit until its durable-dir storage is block-backed.

- Enable: `--preview=DurableDirCapacityLimit` on the server and client opt-in (`kubectl ate --preview` or `Ate-Preview-Allowed: true`).
- Version: introduced in v1.2 (off by default).
- Docs: [ActorTemplate](api-guide.md#2-actortemplate-the-workload-blueprint)

### `EgressClientCertificates`

Enables HTTPS upstream client certificates and certificate-bound actor JWTs (`tls_effects`, `MintActorCertificate`, and `client_certificate_sha256` on `MintActorJwt`).

- Enable: `--preview=EgressClientCertificates` on the server and client opt-in (`kubectl ate --preview` or `Ate-Preview-Allowed: true`).
- Version: introduced in v1.1 (off by default).
- Docs: [MintActorCertificate](api-guide.md#mintactorcertificate), [Actor JWTs](../guides/actor-jwts.md)

### `EgressTCPHostnameRules`

Enables `tcp` egress rules matched by hostname. This is implemented by correlating DNS names with fake addresses in the worker so connections are tunneled to the egress gateway by name.

- Enable: `--preview=EgressTCPHostnameRules` on the server and client opt-in (`kubectl ate --preview` or `Ate-Preview-Allowed: true`).
- Version: introduced in v1.1 (off by default).
- Docs: [DNS Correlation](../guides/dns-correlation.md)

### `ExternalVolumes`

Integrates Agent Substrate with Container Storage Interface (CSI) drivers to dynamically provision per-actor external volumes whose state persists across suspends and resumes.

- Enable: `--preview=ExternalVolumes` on the server and client opt-in (`kubectl ate --preview` or `Ate-Preview-Allowed: true`).
- Version: introduced in v1.0 (off by default).
- Docs: [CSI Volumes](../guides/csi-volumes.md), [Deploying CSI Drivers](../guides/csi-deployment.md)

### `GoldenEgressPolicy`

Lets an `ActorTemplate` define outbound network rules (`golden_egress_policy`) for the temporary golden actor while building its golden snapshot, without granting that network access to actors at runtime.

- Enable: `--preview=GoldenEgressPolicy` on the server and client opt-in (`kubectl ate --preview` or `Ate-Preview-Allowed: true`).
- Version: introduced in v1.0 (off by default).
- Docs: [Golden Egress Policy](api-guide.md#golden-egress-policy-goldenegresspolicy)

### `IngressCache`

Caches `<atespace>/<actor>` to worker IP bindings in `atenet-router` (`--atenet-dataplane=envoy`) so bodiless HTTP requests—and requests with a body that opt in via `x-ate-no-router-replay: true`—bypass `ext_proc`, lowering ingress latency and reducing `ResumeActor` load on `ate-api-server`.

- Enable: `--preview=IngressCache` on the server (no client opt-in required).
- Version: introduced in v1.1 (off by default).
- Docs: [Envoy Substrate Ingress Cache](../../cmd/dataplane/envoy/dynamic-modules/ingress-cache/README.md)

### `PerTemplateSnapshotLocation`

Lets each `ActorTemplate` store actor snapshots under its own object-storage URI prefix (`snapshot_config.storage_location`) instead of `ate-api-server`'s cluster-wide `--snapshot-location`.

- Enable: `--preview=PerTemplateSnapshotLocation` on the server and client opt-in (`kubectl ate --preview` or `Ate-Preview-Allowed: true`).
- Version: introduced in v1.0 (off by default).
- Docs: [Snapshot Storage Layout](api-guide.md#snapshot-storage-layout), [Snapshot storage](../guides/operator-install.md#snapshot-storage)

<!-- END GENERATED: preview-gates -->
