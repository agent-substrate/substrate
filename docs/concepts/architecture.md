---
title: "Architecture"
linkTitle: "Architecture"
weight: 1
description: >
  The components of Agent Substrate and how actors, workers, and the control plane interact.
---
# Agent Substrate Architecture

## Overview

Agent Substrate is a security-hardened, zero-trust runtime for sandboxed agents, engineered to safely run millions of agents and tools with 10x higher density than standard containers. Purpose-built for the era of autonomous agents, Substrate delivers fast resume operations in less than 500ms, with more than 500 activations per second. Agents get isolated compute, identity, networking, and storage. Sensitive credentials are kept out of reach from untrusted code. It supports multiple sandbox technologies, including microVMs and gVisor, while enabling a consistent lifecycle and management of all sandboxes.

At its core, Agent Substrate maps a larger set of “actors” (applications such
as agents) onto a smaller set of ready “workers”, relying on
the fact that agent-like applications tend to be idle most of the time to
achieve heavy multiplexing.  It provides functionality to manage an actor’s
lifecycle (e.g. create/destroy, suspend/resume), to assign actors to workers in real
time, and to route incoming traffic to them.


## Problem Statement
Agents and "agent-like" workloads are generally very bursty, spending most of
their time waiting for input or events, then handling those events, then going
back to waiting.  The time they spend actually doing work is often very short,
and the time they spend waiting can be unbounded.  Because they often run
untrusted logic, they are often run in sandboxes, which means they are usually
single-tenant instances, and there are a great many of them.

## Core Concepts and Approaches

### Terminology: "Actor"

Agent Substrate seeks to solve these problems for "agent-like" workloads.
Often we simply say "agents", but it's important to clarify that "agent-like"
workloads are not necessarily literally AI agents.  In most of the docs we
instead use the term "actor" to refer to an instance of an agent-like workload.

### Decoupling the Actor Lifecycle from Workers (Kubernetes Pods)

Since many agents run untrusted code, we need to run them in sandboxes of some
sort. Agent Substrate is designed to support multiple sandbox technologies with
[gVisor](http://gvisor.dev) and microVMs such as
[Kata Containers](https://katacontainers.io/) being popular options. Both
of those happen to support a notion of suspend and resume which is core for the Agent Substrate functionality.

Agent Substrate starts with suspend and resume.  When an actor is idle, we
suspend it, which frees up the resources it was consuming.  When an event comes
in that needs to be handled, we resume the actor.  To avoid the latency of
going through the Kubernetes scheduler, we pre-start long-running "worker"
Pods, which are just sandboxes waiting for work.  When an event comes in, we
assign it to a worker, which resumes the actor in that worker.  We can now
multiplex a larger number of actors onto a smaller number of workers, which
allows us to achieve higher density and efficiency, while also reducing
latency.

### A Focused Control Plane

Agent Substrate includes a small, focused control-plane component which
focuses on high scale, QPS and low-latency suspend/resume operations for actors (Agent Sandboxes). It relies on the Kubernetes control plane for infrastructure and worker (Pods) provisioning which are low-frequency operations that align well with Kubernetes' strength in the infrastructure lifecycle management and workload resource isolation.

### Agent-Aware Routing

In order to achieve on-demand resuming of actors, we need to be able to trap and
inspect network traffic.  Agent Substrate includes a lightweight,
substrate-aware network proxy which can inspect incoming traffic and trigger
the resumption of actors as needed.

### Trade-offs and Design Considerations

Of course, there's no such thing as a free lunch, and these approaches have
trade-offs.

First, we trade one problem (many idle Pods consuming resources) for another.
Doing suspend and resume at this scale introduces a large data management
problem.  We need to store the state of millions of actors, which can update
frequently.  Agent Substrate balances fast local reactivation against durable
remote storage: `atelet` keeps a node-local copy of an actor's latest snapshot
after suspend so subsequent resumes on that node avoid an object-store
round-trip, but local copies are ephemeral (held only until
`--snapshot-detach-delay`) and asynchronous suspends risk state loss if the node
fails before background upload completes (see [Actor Lifecycle](#actor-lifecycle)).

Second, a specialized control plane must integrate cleanly with Kubernetes
while enforcing its own security boundaries.  `ate-api-server` authenticates
callers via mTLS and OIDC and authorizes every RPC per atespace with an embedded
OpenFGA model, while `atecontroller` reconciles declarative `WorkerPool` CRDs
into Kubernetes Deployments.

Third, with actors multiplexed onto and off of workers, operators need
actor-level and pool-level visibility.  Agent Substrate emits OpenTelemetry
metrics, structured logs, and lifecycle events across its components so
operators can monitor worker capacity, track suspend/resume latency, and
correlate activity across an actor's lifetime through container logs (see the
[Observability](../guides/observability.md) guide).

## North Star Metrics

Agent Substrate is an ambitious effort.  To keep us focused on the right
problems, we have identified a few north star metrics and targets.

  * Activation Latency: The time from when a wakeup event is received to when
    the agent can receive traffic.
    - Target: 100ms at 95th percentile
  * Scale: The total number of agents, active and idle, that can be supported
    in a single cluster.
    - Target: 1 billion
  * Throughput: The number of wakeup events that can be handled per second in
    a single cluster.
    - Target: 1000/second

## Personas

There are a few different personas that interact with the system:

  1) **Cluster admins**: These are the people who own the Kubernetes cluster and
     are responsible for its overall health and performance.  If the Agent
     Substrate needs more capacity, these are the folks who manage things like
     cluster autoscaling, node provisioning, and so on.  They probably don't
     need to interact directly with the Agent Substrate much, if ever.

  2) **Substrate admins**: These are the people who set up and own the Agent
     Substrate instance(s) in a Kubernetes cluster.  They are obviously aware
     that it is running in a Kubernetes cluster, and are responsible for
     configuring the Kubernetes resources for it (such as WorkerPools).

  3) **Agent developers**: These are the people who deploy agents into a substrate
     for users or higher-level systems to consume. They might have to be aware
     that they are using Kubernetes (some concepts are represented as CRDs,
     such as WorkerPools), or they might be using a higher level API which
     itself uses Agent Substrate under the hood. ActorTemplates are managed
     through the substrate API (`kubectl-ate`), not through Kubernetes.

  4) **Agent users**: These are the people who interact with agents running in the
     substrate.  They might be end-users of an application that is built on top
     of Agent Substrate, or they might be higher-level systems that are using
     Agent Substrate as a building block. They should not need to be aware that
     they are using Kubernetes at all.

## Relationship to Kubernetes

Kubernetes is the industry standard platform for running modern workloads.  It
is built to support a wide array of workloads, and it can scale to very large
clusters. Agent Substrate leverages Kubernetes for infrastructure provisioning and worker lifecycle management (Kubernetes Pods). It builds on top of Kubernetes features like Pods and Pod autoscaling, while Agent Substrate provides agent-specific scheduling and control to achieve lower latency. Using Kubernetes as the underlying system enables consistent infrastructure management across all workloads types that are required for end to end agentic deployments and allows holistic infrastructure optimizations for RL scenarios that span agentic, inference and training cycles.

### Namespace-scoped Kubernetes watches

By default, `atecontroller` and `atelet` watch WorkerPools in all Kubernetes
namespaces. To manage workloads in a single namespace, set the same flag on
both binaries, for example:

```text
--watch-namespace=agent-workloads
```

This scopes the controller's WorkerPool, Deployment, NetworkPolicy, and worker
Pod caches, including its separate worker syncer. It also scopes atelet's
WorkerPool and worker Pod informers.
The atelet stats poller limits its Pod LISTs to the same namespace. Both atelet
Pod queries retain their node and worker-label selectors.
An empty value watches all namespaces.
Both binaries reject invalid namespace names at startup and log the effective
scope. The API server reads worker counts from the Worker registry and has no
WorkerPool informer. It waits up to one minute for its required Kubernetes
caches and reports any that fail to sync.
The controller's worker syncer also waits up to one minute. If its caches have
not synced, it logs the pending ones and exits.
The worker syncer's startup scan leaves registry entries from other namespaces
alone, because a Pod absent from a scoped cache is not necessarily deleted.
It logs a single warning with the skipped count and watched namespace when
such entries exist.

The system namespace remains the Pod's `POD_NAMESPACE`, supplied by the
Kubernetes downward API. The API server still watches atelet Pods there, and
the controller still watches the `egress-mitm-ca-pool` Secret there. The flag
does not move system components or scope cluster resources.

The flag changes requests, not RBAC grants. For a restricted installation,
replace the default broad ClusterRoleBindings with namespace RoleBindings for
namespaced resources and separate ClusterRoleBindings for cluster resources.
Preserve the verbs from the existing role definitions:

| Component | Namespace grants | Cluster grants still required |
| --- | --- | --- |
| `atecontroller` | WorkerPools and their status/finalizers, Deployments, NetworkPolicies, and Pods in the watched namespace; the CA pool Secret and API EndpointSlices in the system namespace | ClusterTrustBundles and the egress MITM signer attestation permission |
| `ateapi` | atelet Pods in the system namespace | Nodes (`get`) |
| `atelet` | WorkerPools, worker Pods, and Warning Event writes (`create` and `patch` on `events.k8s.io` Events) in the watched namespace; API EndpointSlices in the system namespace | SandboxConfigs and ClusterTrustBundles |

A Role alone cannot grant the remaining cluster permissions. Keeping the
default ClusterRoleBindings also keeps their broader access, regardless of the
flag. The installer does not rewrite those bindings when this flag is added.
Keep the API server's WorkerPool grant while upgrading from a version that
still watches WorkerPools, and keep the `csidriverconfigs` grant on `ateapi`
and `atelet` while upgrading from v1.0.

This setting does not partition the PostgreSQL Worker registry, constrain API
principals, or provide tenant isolation. Before narrowing an existing
installation's scope, drain and retire workloads outside the new namespace;
otherwise their registered Workers remain available to the API scheduler while
this controller no longer manages their Pods. The atelet also treats workers
absent from its scoped Pod cache as deleted and removes their local runtime files.
Configure RBAC before starting the scoped components, and use the same watch
namespace on each replica.

### Why do we need a specialized control plane for Agent Substrate?
 * Idle Pods still consume resources.  While Kubernetes is very scalable,
   compute capacity is finite and has real costs.  Whether we're talking about
   CPU time, memory space, or just the number of Pods per node, agent-like
   workloads are terrible for efficiency.
 * The Kubernetes API server is not designed to handle millions of resources.
   It excels at reconciling resources asynchronously across many controllers,
   but it is not so good at storing very large numbers of discrete resources,
   or for handling a huge volume of write traffic.
 * Scheduling a workload on Kubernetes requires several asynchronous processes
   to converge, plus several network hops, plus image pulling and other steps,
   which can add up.  Getting a Pod running in a couple of seconds is great
   when that Pod will run for hours or days, but for a workload that will run
   for milliseconds to low-digit seconds, that latency is unacceptable.
 * State management is difficult.  Kubernetes provides an API for managing
   state (PersistentVolumes), but it is not designed for millions of volumes,
   with widely varying amounts of data, being attached and detached at high
   Speed.
Using a specialized Agent Substrate control plane for Actor allows us to achieve high scale and low latency control. We still rely on Kubernetes for infrastructure provisioning, such as worker pods, and workload isolation, which is what Kubernetes excels at.

## High-Level Design

A substrate admin deploys the Agent Substrate into a Kubernetes cluster.  They
configure the WorkerPool(s) that will be used to execute actors and prepare the
substrate's control-plane for use.  Worker Pods are started, waiting for
assignments.

An agent developer defines an ActorTemplate (an ate API resource) which describes what it
means to instantiate that actor - what OCI image to run, how much memory it
needs, behavioral parameters, etc.  The Agent Substrate uses that ActorTemplate
to create a "golden snapshot" of the actor, which will be used to fast-start
instances of that actor in the future.

An agent user (or a higher-level system) makes a request to instantiate an
actor.  They specify which ActorTemplate to use and other parameters.  The
Agent Substrate creates an Actor record in its control-plane storage, which
tracks the state of that actor (suspended or running).

When a request comes in for that actor instance, the Agent Substrate's proxy
intercepts the request.  It looks in the control-plane to determine if that
actor is currently running or not.  If not, it assigns the actor to a worker,
which involves telling a node-level component (the "atelet") to restore the
actor's most-recent snapshot into the worker on that node.  The request is then
forwarded to the actor.

Eventually, the user (or the higher-level system) is done with the actor, or it
has been idle for a while.  It can request the Agent Substrate to suspend the
actor, taking a snapshot and freeing up the worker.  The next time a request
comes in for that actor, it will be resumed again, possibly on a different
worker.

## API Resource Models

Agent Substrate categorizes resources into two groups based on their
persistence requirements and the frequency of state transitions.

### System Configuration (Declarative)

These resources define the intended state of the system. They are used for
administrative operations and actor environment definitions.

  * **WorkerPool** (Kubernetes CRD): Defines a pool of "warm" compute
    capacity. It manages a fleet of standby worker pods initialized and ready
    to receive resumed actor states. Optional `spec.template` fields configure
    worker pod node selection, tolerations, priority class, and node affinity.

  * **SandboxConfig** (Kubernetes CRD): A cluster-scoped resource that lists the
    sandbox runtime versions and assets for a sandbox class (`gvisor` or
    `microvm`). Each `WorkerPool` resolves a `SandboxConfig` for its class.

  * **ActorTemplate** (ate API resource): An immutable definition of an
    actor-version. It encapsulates the container image, configuration, and
    environment required to generate a "golden" snapshot. ActorTemplates are
    created and managed through the substrate gRPC API (e.g. `kubectl ate
    create actor-template`) and stored in the control-plane state store; they
    are not Kubernetes objects.

### Dynamic Instance State (Database-based)

These resources represent the high-frequency, ephemeral state of individual
actors and workers. They are stored in a high-performance, low-latency state
store (PostgreSQL) to support real-time operations.

  * **Actor**: A specific instance of an ActorTemplate. An Actor record tracks
    its globally unique identifier, physical location (Worker IP), lifecycle
    state (such as `RUNNING` or `SUSPENDED`), and version-specific state metadata.

  * **Worker**: A representation of a worker pod in a WorkerPool. It tracks
    the worker's unique identifier, status (`ACTIVE`, `UNAVAILABLE`, or
    `DRAINING`), capacity and allocated resources, and the Actors it currently
    hosts (each represented by an `ActorAssignment` subresource).

### Architectural Rationale

Agent Substrate utilizes this dual-layer model to optimize for both Reliability
and Performance:

  1.  **Scalability**: Offloading the high-frequency, high-scale management of
      millions of actors to a specialized state store prevents overwhelming the
      primary cluster control plane with thousands of updates per second.

  2.  **Latency**: Achieving 100ms resumption requires low-latency state
      lookups and atomic worker assignments that bypass the eventual
      consistency and variable latency of standard Kubernetes API servers.

  3.  **Governance**: Keeping infrastructure resources (WorkerPools,
      SandboxConfigs) as Kubernetes objects allows platform teams to apply
      familiar RBAC, auditing, and policy enforcement to the underlying
      infrastructure, while workload definitions (ActorTemplates) are managed
      through the substrate API instead, which authenticates and authorizes
      callers itself (see [authentication.md](../guides/authentication.md) and
      [authorization.md](../guides/authorization.md)).

### Resource Model

The Kubernetes resources and control-plane records described above, with their
relationships and multiplicities (UML class diagram):

```mermaid
classDiagram
    namespace kube-apiserver {
        class WorkerPool {
            <<CRD>>
        }
        class SandboxConfig {
            <<CRD>>
        }
        class Deployment
        class WorkerPod {
            ateworker
        }
    }

    namespace ate-api-server {
        class ActorTemplate {
            <<record>>
        }
        class Actor {
            <<record>>
            status.state
            status.snapshots
        }
        class Worker {
            <<record>>
            status.state
            status.ips
        }
        class ActorAssignment {
            <<subresource>>
        }
    }

    ActorTemplate ..> WorkerPool : worker_selector (labels)
    WorkerPool ..> SandboxConfig : sandboxClasses
    WorkerPool ..> Deployment : reconciled by atecontroller
    Deployment "1" *-- "*" WorkerPod : manages
    Actor "*" --> "1" ActorTemplate : actor_template
    Worker "1" *-- "*" ActorAssignment
    ActorAssignment "0..1" --> "1" Actor : actor
    Worker "1" --> "1" WorkerPod : maps to
```

## System Components

### Control Plane (`ate-api-server`)

The brain of the system. It exposes a gRPC API for the data plane and CLI to
manage actor lifecycles.

  * **State Store**: Tracks the mapping of Actors to Workers in a
    PostgreSQL store.

  * **Scheduler**: Selects a ready worker for a resumption request.

  * **Workflow Engine**: Orchestrates the multi-step Resume/Suspend sequences
    (lock acquisition, storage download, sandbox restore).

  * **Authentication & Authorization**: [Authenticates](../guides/authentication.md)
    every RPC and [authorizes](../guides/authorization.md) it per atespace with an
    embedded OpenFGA model.

### Node Supervisor (`atelet` + `ateworker`)

The node-level subsystem manages the physical execution of sandboxes and the movement of snapshots.

  * **atelet**: A lightweight supervisor running on each node as a DaemonSet. It manages local worker pods and communicates with the Control Plane.

  * **ateworker**: The worker container image (`ateworker-gvisor` or `ateworker-microvm`, one per sandbox class) that runs inside each physical worker pod. It provides a gRPC interface for `atelet` to trigger `RunWorkload`, `CheckpointWorkload`, and `RestoreWorkload` operations. This separation ensures that the physical pod lifecycle remains decoupled from the sandboxed agent process.

  * **Lifecycle Management**: The `ateworker` process invokes the sandbox runtime to checkpoint or restore processes within the physical pod boundaries — `runsc` for gVisor, or the Kata + Cloud Hypervisor stack for microVMs. (Note: the gVisor backend currently requires a `runsc` version with the `--allow-connected-on-save` flag to work around a bug in networking resumption during checkpointing.)

  * **Storage Mover**: External snapshots move through an *object-store plugin*, a sidecar that serves the `objectstore.v1` gRPC API over a Unix socket in its pod. `atelet`'s sidecar (`NodeProvider`) uploads and fetches a snapshot's files; `ate-api-server`'s sidecar (`ControlProvider`) copies and deletes whole snapshots. Neither main process talks to object storage for snapshots. The in-tree plugin, `cmd/objectstore-plugin`, backs the API with GCS or S3; `ATE_STORAGE_BACKEND` (unset or `gcs`, or `s3` with the `AWS_*` variables) selects which. Both sidecars read these settings from the `ate-storage-config` ConfigMap, and static S3 keys from the optional `ate-storage-credentials` Secret; see `manifests/ate-install/ate-storage-config.yaml`, and `manifests/ate-install/kind/ate-storage-config.yaml` for an S3 example. The same `atelet` sidecar serves `AssetProvider`, which fetches every sandbox asset; `atelet` reads a `gs://` asset anonymously only when the plugin cannot serve it, which covers public buckets such as `gs://gvisor`. The plugin stages each download where `atelet` cannot read it, and copies it into `atelet`'s cache only if its sha256 matches; it refuses any URL under a snapshot location. `atelet` verifies the sha256 again and has no object storage credentials or settings of its own.

  * **Sandbox Asset Cache**: `atelet` keeps one node-local, content-addressed cache of the sandbox binaries every actor runs on and gives each actor hard links into it, links each local worker's default runtime under the worker's directory as it writes the worker's sandbox runtimes file, and evicts to a byte budget without taking anything an actor or a worker still uses. See the [Sandbox Asset Cache](sandbox-asset-cache.md) page.

### Sandbox Classes

A `WorkerPool` selects a **sandbox class** (`spec.sandboxClasses[].name`), and each class has a matching `ateworker` image. The sandbox binaries themselves are not baked into the worker image. They come at runtime from the cluster-scoped [`SandboxConfig`](../reference/api-guide.md#3-sandboxconfig-the-sandbox-itself) the `WorkerPool` resolves for its class (an explicit `configRef`, else the class default). Each snapshot records the sandbox runtime it was taken on, and a memory restore runs on a worker that still offers that runtime, so restores stay reproducible across runtime upgrades. For workload-visible differences between the classes, see [Sandbox Classes](../reference/sandbox-classes.md).

  * **gVisor** (`ateworker-gvisor`, the default): Runs the workload under `runsc` for kernel-level sandboxing. Suspend and resume use gVisor's native checkpoint/restore of the sandboxed process tree. `DurableDir` volumes and each container's rootfs overlay are saved as separate filesystem checkpoint bundles (`fs/` and `rootfs/`). A `MEMORY` snapshot splits them out of the process checkpoint. `VOLUMES` and `ROOTFS` snapshots save only the bundles they need with `runsc fscheckpoint`, without memory, and restore them on a cold boot.

  * **microVM** (`ateworker-microvm`): Runs the workload inside a [Kata Containers](https://katacontainers.io/) guest on the [Cloud Hypervisor](https://www.cloudhypervisor.org/) VMM. Suspend and resume capture a memory-only VM snapshot and restore it on-demand using `userfaultfd` memory demand-paging. Container rootfs writes are host-backed: the overlay is assembled on the host (read-only OCI image lower plus a per-actor writable upper) and served to the guest over the single virtio-fs share, so they cost reclaimable host page cache rather than guest RAM, and `ROOTFS` and `MEMORY` snapshots ship the upper as its own tar (a `ROOTFS` restore puts it back and cold-boots on it). `DurableDir` volumes travel over that same share and are likewise shipped as a tar, so a `VOLUMES` snapshot can capture them without any guest memory. Each volume is a subdirectory of the share, so an actor can have several at no extra cost in devices.

### Networking Stack (`atenet` + `atunnel`)

Handles actor-aware ingress routing, on-demand resumption, and policy-enforced egress.

  * **Ingress Routing**: `atenet-router` runs Envoy with an `ext_proc` external
    processor. A higher-order system connects to the router and supplies the
    Actor target in `ate-target-actor` as `<atespace>/<actor>`.
    The ext_proc calls the Control Plane to resume the Actor and resolve its
    current worker assignment. `Host` remains application authority and does
    not select the Actor.

  * **Worker Tunnel**: After resolving the assignment, `atenet-router` opens an
    mTLS `CONNECT` tunnel to the worker's `atunnel` listener on port 8443.
    `atunnel`, hosted by `ateworker`, forwards the request to the active Actor over
    its private veth interface. Worker pod port 80 is not a direct Actor ingress
    path. With `--upstream-connect=false`, the Envoy router instead reaches
    `atunnel` over HTTPS on port 443.

  * **Arbitrary-Port Ingress**: A client reaches a port on the Actor other than
    its default (80) with an HTTP `CONNECT` request naming the port in the
    authority (e.g. `CONNECT <actor-dns>:9090`), rather than a separate header
    or field. `atenet-router` terminates the `CONNECT` on a dedicated listener
    and re-enters the tunneled traffic through the same ingress path as
    ordinary requests, so each request inside a long-lived tunnel still
    resumes the Actor and re-routes it independently if it moves workers. Only
    HTTP(S) traffic over the tunnel is supported today; raw TCP or other
    non-HTTP protocols on a non-default port are not yet reachable this way.

  * **Egress Filtering and Credential Injection**: Outbound traffic from an
    Actor is tunneled through `atunnel` to `atenet-egress`, which enforces
    destination policy and resolves credential replacement effects without
    placing ambient secrets in the sandbox (see the
    [Egress PEP contract](../guides/egress-traffic.md#egress-pep-contract) and
    [Egress Credential Injection](../guides/egress-credential-injection.md)).

  * **Latency**: The data plane is optimized for low-latency activation by bypassing Kubernetes' eventual consistency and performing atomic physical assignments.

### System Infra Isolation

System infra components, such as ate-api-server, atenet-router, atenet-egress
and postgres, can be kept on nodes of their own, away from the workers, so a
burst of worker or actor load cannot starve them. Under
`--cordon-system-infra-components`, these workloads select a node label and
tolerate the matching `NoSchedule` taint:

* `ate.dev/workloadType=ate-system-infra`: a small pool shared by every
  system infra workload except postgres. Each workload's replicas are spread
  across its nodes on a best-effort basis.
* `ate.dev/workloadType=ate-postgres`: a one-node pool for postgres alone,
  in the zone of the postgres volume.

## Actor Lifecycle

The lifecycle of an actor follows a state-driven sequence. A request reaches an
actor through the networking stack, which resumes it onto a worker if it is
suspended (UML sequence diagram):

```mermaid
sequenceDiagram
    actor Client
    participant Gateway as atenet-router
    participant API as ate-api-server
    participant Atelet as atelet
    participant Tunnel as ateworker / atunnel
    participant A as Actor
    participant Store as snapshot storage

    Client->>Gateway: HTTP request (ate-target-actor)
    Gateway->>API: ResumeActor(atespace, actor name)
    API->>Atelet: Restore
    Store-->>Atelet: download snapshot
    Atelet->>Tunnel: RestoreWorkload
    Note over Tunnel: restore sandbox and activate Actor network
    Tunnel-->>Atelet: ready
    Atelet-->>API: worker pod IP
    API-->>Gateway: worker assignment
    Gateway->>Tunnel: mTLS CONNECT tunnel to worker port 8443
    Tunnel->>A: forward request to Actor port
    A-->>Tunnel: response
    Tunnel-->>Gateway: response
    Gateway-->>Client: response
    Note over API,Store: later: an explicit SuspendActor checkpoints the actor and frees the worker
```

An Actor's `state` moves through these states (UML state machine diagram):

```mermaid
stateDiagram-v2
    [*] --> SUSPENDED : CreateActor
    SUSPENDED --> RESUMING : ResumeActor
    RESUMING --> RUNNING : restore / boot complete
    RUNNING --> SUSPENDING : SuspendActor
    SUSPENDING --> SUSPENDED : checkpoint complete
    SUSPENDED --> [*] : DeleteActor
```

Both synchronous and asynchronous `SuspendActor` pass through `SUSPENDING`,
leave the actor in `SUSPENDED`, and keep a local copy of the snapshot on the
node (`locality`). They differ in when the snapshot is uploaded to object
storage:

  * After an asynchronous suspend (the default), `SuspendActor` returns as soon
    as the local checkpoint is written, with a `PENDING` `durableSnapshot`.
    `atelet` uploads the snapshot in the background (`--snapshot-upload-delay`)
    and reports it, which marks the `durableSnapshot` `COMPLETED`.
  * After a synchronous suspend, `atelet` uploads the snapshot before
    `SuspendActor` returns, so the `durableSnapshot` is immediately
    `COMPLETED`.
  * While the latest snapshot has `locality`, `ResumeActor` restores from the
    local files on that node. `--snapshot-detach-delay` after the suspend (or
    during `ResumeActor` when that node has no room), `atelet` deletes the
    local files (uploading the snapshot first if needed), clearing `locality`
    and `status.assignedNode`.

`SuspendActor` on a `SUSPENDED` actor returns it as it is, in either mode.

### Phase 1: Creation (`CreateActor`)

A user or framework calls `CreateActor` with a unique ID and a reference to an
`ActorTemplate`.

  * **State**: The actor is registered in the database with state
    `ACTOR_STATE_SUSPENDED`.

  * **State**: The record is initialized in the database with the metadata and
    **Golden Snapshot** (Version 0) reference derived from the associated
    ActorTemplate. This ensures the actor can be instantly hydrated into a warm
    worker upon its first request.

### Phase 2: Activation (`ResumeActor`)

Triggered by an inbound request at the Gateway or an explicit API call.

  1. **Trigger**: The Gateway pauses the request and asks the Control Plane for
     the actor's location.

  2. **Assignment**: The Control Plane claims a warm worker from the
     `WorkerPool`.

  3. **Hydration**: The `atelet` supervisor coordinates with the `ateworker` process inside the worker pod to restore the ActorTemplate's golden external snapshot (for first-run) or the Actor's own external snapshot (for recurring runs) into the sandbox.

  4. **State**: State transitions to `ACTOR_STATE_RUNNING`. The actor now has an
     active Worker IP.

  5. **Response**: The Control Plane returns the worker assignment to the
     Gateway. The Gateway opens an authenticated tunnel to `atunnel` on that
     worker, which forwards the original request to the active Actor.

### Phase 3: Hibernation (`SuspendActor`)

Triggered by an explicit `SuspendActor` call.

  1. **Checkpoint**: The `atelet` instructs `ateworker` to freeze the process and capture a memory+disk snapshot.

  2. **Persistence**: The `atelet` keeps a local copy of the snapshot on the
     node and uploads it to durable storage (e.g., GCS). With
     `DURABILITY_MODE_SYNCHRONOUS` the upload finishes before `SuspendActor`
     returns. With the asynchronous default `SuspendActor` returns once the
     local checkpoint is written, and `atelet` uploads it in the background.

  3. **Reclaim**: The physical worker is wiped and returned to the `WorkerPool`.

  4. **Release**: A synchronous suspend deletes the external snapshot the
     Actor held before it from object storage. An asynchronous suspend keeps
     that snapshot, since its own is not yet durable. It is deleted by the
     first suspend after a newer snapshot is durable, or by `DeleteActor`. A
     snapshot borrowed from a tag is left alone, since the tag owns it.

  5. **State**: State transitions back to `ACTOR_STATE_SUSPENDED`, and the Actor's
     `status.snapshots` records the external snapshot it resumes from.

Snapshots may be given tags owned and addressed by an Atespace. The same tag 
name may exist in different Atespaces. A tag is an immutable alias and retention pin:
it holds its own copy of the external snapshot, made at creation, so it outlives the 
Actor that took it, and publishing it permits reuse from other Atespaces without changing its
`atespace/name` address. Deleting a tag deletes that copy; an Atespace with
tags cannot be deleted until they are.

### Phase 4: Recovery (`RevertActor`) and Deletion (`DeleteActor`)

An actor in `ACTOR_STATE_RUNNING` or `ACTOR_STATE_CRASHED`, or an `ACTOR_STATE_SUSPENDED` actor with a node-local latest snapshot, can be reverted back to `ACTOR_STATE_SUSPENDED` at its durable snapshot via `RevertActor`. Reverting terminates any active sandbox, discards any node-local checkpoint or partial in-progress snapshot, and preserves the actor's last completed external snapshot so a subsequent `ResumeActor` restores from that checkpoint.

An actor in any state (such as `ACTOR_STATE_RUNNING`) can be deleted from the Control Plane. The workflow terminates the running containers on the worker, detaches mounted volumes, and frees the worker assignment before deleting the record.

After deletion, the state of the actor (i.e., memory+disk snapshots) is garbage collected.

## State Management & Persistence

A snapshot captures up to three cumulative layers of actor state, controlled by `snapshotConfig.preferredFidelity` on the `ActorTemplate`:

  1.  **`VOLUMES`**: The contents of `DurableDir` volumes mounted into the actor's containers.
  2.  **`ROOTFS`**: `VOLUMES` plus files written to each container's writable rootfs overlay since boot.
  3.  **`MEMORY`**: `ROOTFS` plus the running process tree and RAM state (`MEMORY` is the default).

`MEMORY` and `ROOTFS` state is tied to the `ActorTemplate` (`actorTemplateUid`). `MEMORY` state is also tied to the `sandboxRuntime` version it was captured under. Changing an actor's template while suspended keeps its `VOLUMES` data, and its next resume cold-boots the containers. Resume falls back to `ROOTFS` and cold-boots under the default runtime if no worker that offers the snapshot's runtime version has room.

Unix sockets come with a caveat of their own. A socket file cannot travel inside a snapshot tar, so the checkpoint records the sockets it finds in a container's rootfs overlay upper or in a `DurableDir` volume in a small sidecar manifest that travels with the snapshot. A `MEMORY` restore recreates them as unbound socket files: a daemon that comes back with the memory image still finds its bind path, clients get the ordinary `connection refused` of a stale socket instead of `no such file or directory`, and daemons that re-bind when signaled (tmux, on `SIGUSR1`) recover on their own. A `ROOTFS` or `VOLUMES` restore cold-boots the containers, so their workload simply re-creates its sockets on start, as it would after any fresh boot.

Snapshots are stored durably in object storage (GCS or S3) through `objectstore-plugin`. This allows worker capacity in the `WorkerPool` to be reclaimed while an actor is suspended.

## Security & Isolation

See the [Security Overview](../security/security.md) and
[Threat Model](../security/threat-model.md) for how Agent Substrate isolates
workloads, authenticates and authorizes callers, and enforces network and
credential boundaries.
