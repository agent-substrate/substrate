---
title: "CSI Volumes"
linkTitle: "CSI Volumes"
weight: 5
status: preview
status_note: >
  External CSI volumes are disabled by default behind the `ExternalVolumes`
  preview gate, and APIs or behavior may change.
description: >
  Attach CSI volumes to actors.
---

# CSI Volumes for Actors in Agent Substrate

Substrate integrates with the **Container Storage Interface (CSI)** to provide dynamically provisioned, per-actor external volumes that seamlessly attach and detach as actors transition through their lifecycle.

> [!IMPORTANT]
> External volumes are a preview feature. The ate API server accepts them only
> when it runs with `--preview=ExternalVolumes` (ate-setup's `preview` setting)
> and the client opts in to preview features: `kubectl ate --preview`, or the
> `Ate-Preview-Allowed: true` gRPC metadata header. The opt-in is needed to
> create an actor template with external volumes, or an actor from such a
> template. Later operations on that actor, such as resume, suspend and delete,
> do not need it.

---

## 1. CSI in Substrate vs. Standard Kubernetes

In Kubernetes, volumes are reconciled asynchronously via standard Kubernetes objects (e.g. `PersistentVolumeClaim`, `PersistentVolume`). Agent Substrate takes a different approach tailored for actor lifecycle operations:

* **No PV or PVC Objects:** External volumes are declaratively defined in the [`ActorTemplate`](../reference/api-guide.md#2-actortemplate-the-workload-blueprint) via `external.template` and provisioned dynamically for each actor instance. Volume operations are coupled directly with the actor lifecycle.
* **Direct Network-Based CSI Controller:** The Substrate control plane (`ateapi`) communicates directly with the CSI Controller gRPC service over the network (via TCP or DNS endpoints, optionally secured with TLS/mTLS).

---

## 2. Dynamic CSI Driver Discovery (`CsiDriver`)

To discover and communicate with CSI drivers, Substrate uses the global-scoped **`CsiDriver`** control-plane resource managed with `kubectl ate` (and stored in PostgreSQL).

### The `CsiDriver` Resource

`CsiDriver` defines the gRPC connection parameters for a CSI driver's controller service. `ExternalVolumeClass` references a `CsiDriver` via `csi.csiDriver`, mapping the volume class to the network endpoint and optional mTLS configuration of the CSI Controller service. On worker nodes, `atelet` dials the standard kubelet CSI node socket at `/var/lib/kubelet/plugins/<driverName>/csi.sock` directly.

Create a `CsiDriver` with `kubectl ate --preview create csi-driver -f -`. To update an existing driver, start from `kubectl ate --preview get csi-driver <name> -o yaml` (because `kubectl ate --preview update csi-driver` requires `metadata.uid` and `metadata.version` as preconditions; see [CSI Drivers](../reference/kubectl-ate.md#csi-drivers)):

```yaml
metadata:
  name: csi-nfs
driverName: nfs.csi.k8s.io
controllerEndpoint:
  host: csi-nfs-controller.kube-system.svc.cluster.local
  port: 50052
tls:
  serverName: csi-nfs-controller.kube-system.svc
```

### Fields (`ateapi.CsiDriver`)

| Field | Type | Description |
| :--- | :--- | :--- |
| `metadata.name` | `string` | **Required.** DNS-1123 label (`k8s-short-name`, no dots) identifying the `CsiDriver` resource (e.g. `csi-nfs`). Referenced by `ExternalVolumeClass.csi.csiDriver`. |
| `driverName` | `string` | **Required, immutable.** Standard CSI driver name (DNS-1123 subdomain of at most 63 characters, e.g. `nfs.csi.k8s.io`, `hostpath.csi.k8s.io`, `pd.csi.storage.gke.io`). Unique across all `CsiDriver`s. |
| `controllerEndpoint.host` | `string` | **Required.** DNS name or IP address (IPv4 or IPv6 without a zone ID) of the CSI Controller service. |
| `controllerEndpoint.port` | `int32` | **Required.** TCP port (`1`-`65535`) of the CSI Controller service. |
| `tls` | `CsiDriverTlsConfig` | **Optional.** Enables pod-identity mTLS for connections to `controllerEndpoint`. Omit to connect in plaintext. |

#### TLS / mTLS Configuration (`tls`)

| Field | Type | Description |
| :--- | :--- | :--- |
| `serverName` | `string` | **Required when `tls` is set.** Expected server name (SAN) for TLS certificate verification. `ateapi` authenticates with its SPIFFE Pod Identity certificate and verifies the controller against Substrate's Service DNS CA trust bundle. |

> [!NOTE]
> For details on exposing CSI controller endpoints over the network and configuring CSI node DaemonSets with required mount propagations, see the [CSI Driver Deployment Guide](csi-deployment.md).

---

## 3. ActorTemplate: Configuring CSI Volumes

External volumes are declared on the `ActorTemplate` resource. For complete details on actor templates, see the [ActorTemplate: The Workload Blueprint](../reference/api-guide.md#2-actortemplate-the-workload-blueprint) section in the Substrate API Guide.

### Volume Configuration Fields

To attach a CSI volume to an actor:

1. Define the volume under `volumes` with an `external.template`.
2. Mount the volume inside one or more containers under `containers[].volumeMounts`.

#### `volumes[]`

```yaml
volumes:
- name: my-data-volume
  external:
    template:
      capacityBytes: 10737418240 # 10Gi
      externalVolumeClass:
        name: csi-nfs
```

* `name`: Unique DNS-label-compliant volume name.
* `external.template.capacityBytes`: The requested volume size in bytes (e.g. `1073741824` for 1Gi).
* `external.template.externalVolumeClass`: Reference (`{name: <class>}`) to an `ExternalVolumeClass` registered in the Substrate control plane.

To supply mount credentials, set both `csi.storage.k8s.io/node-publish-secret-name`
and `csi.storage.k8s.io/node-publish-secret-namespace` in
`ExternalVolumeClass.csi.parameters`. Use a literal namespace. A fixed Secret
name shares credentials across volumes of the class. To use a Secret per volume,
include `${pv.name}` in the name. It expands to `substrate-<actor UID>-<volume name>`.

Create the referenced Kubernetes Secrets and grant the atelet ServiceAccount
`get` on them with a namespaced Role using `resourceNames` and a RoleBinding.
On each Run or Restore, atelet reads the Secrets before mounting any volumes.
If a Secret read returns a transient error, the actor stays in RESUMING and
the caller can retry. A Secret's `ate.dev/csi-driver` annotation, when set,
must match the CSI driver name.
Upgrade atelet and ate-api-server before using these parameters.

#### `containers[].volumeMounts[]`

```yaml
volumeMounts:
- name: my-data-volume
  mountPath: /var/data
```

* `name`: Must match the declared `volumes[].name`.
* `mountPath`: Unix path inside the container sandbox where the volume will be mounted.

#### Non-root containers

Containers run as their image's `USER`. When non-root containers mount an external volume, atelet gives the volume their primary group on every `Run` and `Restore`:

* A driver that reports the CSI `VOLUME_MOUNT_GROUP` node capability gets the group as `volume_mount_group` and applies it itself.
* For other drivers, atelet sets the volume's top directory to that group and, as Kubernetes `fsGroup` does, adds owner and group read, write and execute plus setgid. The others bits stay as the driver created them, so a `755` directory becomes `2775` and a `750` one becomes `2770`. Setgid makes new files and directories inherit the group. Only the top directory changes, and the owner stays as the driver created it. atelet does this as root on the node, so NFS exports must allow it (`no_root_squash`), which gVisor already needs to create files. This is best effort. If it fails, for example on a FUSE driver or a `root_squash` export, atelet logs a warning in its own log and mounts the volume as it is, and the storage admin must grant the containers access.

Non-root containers of one actor that mount the same volume must share a primary group, for example with `USER 1000:500` in each image. Otherwise the resume fails with an error naming the volume, the containers and their groups, and the actor moves to `ACTOR_STATE_CRASHED`. Volumes that only root containers mount are left alone.

New files get the process's umask, `022` by default, so other users in the group can't modify them. Images whose users must modify each other's files set `umask 002` in their entrypoint.

#### Provisioned volumes and `ExternalVolume` records

The volume is provisioned on the actor's first resume. From then on each entry
of the actor's `status.externalVolumes[]` references an
`ExternalVolume` in the actor's atespace through `externalVolume`, and that
`ExternalVolume` carries the CSI handle under `status.csi`. Its
`status.managementMode` says Substrate manages the volume, and
`status.ownerActor` and `status.ownerActorUid` name the actor it was
provisioned for:

```bash
kubectl ate get actor producer-42 -a ate-demo -o json \
  | jq -r '.status.externalVolumes[] | [.name, .externalVolume.name] | @tsv'
kubectl ate get external-volumes -a ate-demo
```

Deleting the actor deletes the volume and its record, once every
`ate-api-server` replica runs a release that keeps these records.

#### Migrating existing volumes that need mount credentials

For an existing `ExternalVolume`, use the record name from the actor's
`status.externalVolumes[]` and inspect the recorded driver, handle and Secret
references:

```bash
kubectl ate get external-volume "$record" -a "$atespace" -o json |
  jq '.status.csi | {driverName, volumeId, nodePublishSecretRef,
    legacyName: .volumeContext["csi.storage.k8s.io/node-publish-secret-name"],
    legacyNamespace: .volumeContext["csi.storage.k8s.io/node-publish-secret-namespace"]}'
```

A stored `nodePublishSecretRef` identifies the Secret atelet reads. If only
the two legacy parameters are present, ate-api-server checks the recorded
driver and resolved Secret against the template's class. If the driver needs
credentials and all three reference fields above are absent, changing the
template cannot supply credentials for that handle. Migrate its data:

1. Have the storage administrator match the recorded `driverName` and
   `volumeId` to the source volume and confirm which Secret the destination
   should use. Stop application writes, back up the external data with the
   storage provider's or application's tools, and verify the backup.
2. Create a replacement actor from a template that uses the approved
   `ExternalVolumeClass`. If the Secret name contains `${pv.name}`, use the
   replacement actor's UID and template volume name to resolve it. Create the
   Secret and grant atelet access before the replacement actor's first resume.
3. Keep application writes paused and resume the replacement actor to provision
   its volume. Inspect its record with the command above. Confirm the driver,
   the new volume ID and the resolved Secret namespace and name. Restore the
   backup to that volume, verify the data through the mount and switch traffic.

#### Upgrading from 1.0

Release 1.0 kept a volume's CSI handle on the actor. Later releases keep it on
the `ExternalVolume`, and the two store an actor's external volumes in
different fields. Each reads the other's actors as having no external volumes:

* On a later release, a 1.0 actor that mounts an external volume cannot be
  resumed, and deleting it leaves its volumes in the storage system.
* On release 1.0, deleting an actor that a later release gave external volumes
  leaves its volumes in the storage system. It also leaves their
  `ExternalVolume` records, which keep the atespace from being deleted.

So when you upgrade from 1.0 with the `ExternalVolumes` preview gate on:

1. Before the upgrade, delete every actor whose template has an
   `external.template` volume. Deleting the actor deletes its volumes, so copy
   off any data you need first.
2. Do not create actors from such templates until `ate-api-server` has
   finished rolling (step 4a of the [upgrade runbook](upgrade.md)). Until
   then a request can reach a replica of either release.
3. Before a rollback to 1.0, delete the actors with external volumes again.

---

## 4. End-to-End Example

The following example demonstrates setting up an NFS CSI driver with Substrate and deploying an `ActorTemplate` that mounts an external NFS volume.

### Step 1: Register the `CsiDriver`

Create the `CsiDriver` with `kubectl ate --preview create csi-driver -f -` (`ate-setup setup csi nfs` registers both `CsiDriver` and `ExternalVolumeClass` `csi-nfs` automatically when the `ExternalVolumes` preview gate is enabled):

```yaml
metadata:
  name: csi-nfs
driverName: nfs.csi.k8s.io
controllerEndpoint:
  host: csi-nfs-controller.kube-system.svc.cluster.local
  port: 50052
tls:
  serverName: csi-nfs-controller.kube-system.svc
```

### Step 2: Create the ExternalVolumeClass

Create the `ExternalVolumeClass` referencing the `CsiDriver`:

```bash
kubectl ate --preview create external-volume-class -f - <<'EOF'
metadata:
  name: csi-nfs
csi:
  csiDriver:
    name: csi-nfs
  parameters:
    server: nfs-server.default.svc.cluster.local
    share: /
  mountOptions:
    - nfsvers=4.1
EOF
```

### Step 3: Define WorkerPool and ActorTemplate

Refer to [ActorTemplate: The Workload Blueprint](../reference/api-guide.md#2-actortemplate-the-workload-blueprint) for general template options.

The `WorkerPool` is a Kubernetes resource, applied with `kubectl apply`:

```yaml
apiVersion: ate.dev/v1
kind: WorkerPool
metadata:
  name: agent-pool
  namespace: ate-demo
  labels:
    workload: stateful-agent
spec:
  replicas: 5
  workerImage: ko://go.ate.dev/substrate/cmd/ateworker-gvisor
  sandboxClasses:
  - name: gvisor
```

The `ActorTemplate` is a protojson-shaped `ateapi.ActorTemplate`, created
through the ate API with `kubectl ate --preview create actor-template -f -` (the
`ate-demo` atespace must exist):

```yaml
metadata:
  atespace: ate-demo
  name: stateful-agent-template
workerSelector:
  matchLabels:
    workload: stateful-agent
containers:
- name: agent
  image: gcr.io/my-project/agent-app@sha256:7f28ab0...
  volumeMounts:
  - name: shared-storage
    mountPath: /mnt/shared
  wakeupProbe:
    httpGet:
      path: /readyz
      port: 8080
resources:
  limits:
    cpuMillicores: 1000
    memoryBytes: 1073741824 # 1Gi
volumes:
- name: shared-storage
  external:
    template:
      capacityBytes: 5368709120 # 5Gi
      externalVolumeClass:
        name: csi-nfs
```

## 5. External Volume Records

An `ExternalVolume` is an atespace-scoped record of a storage volume. Its
`status.csi` names the volume the way the node plugin needs it: the CSI driver
(`driverName`), the volume ID in the format the driver expects (`volumeId`),
and the mount metadata passed to the node plugin (`volumeContext`). Substrate
records one for every volume it provisions for an actor, as described in
[section 3](#provisioned-volumes-and-externalvolume-records). An atespace
cannot be deleted while it holds one.

The record is read-only: the server creates and deletes it. Reading one works
with the `ExternalVolumes` preview gate off and needs no `--preview`:

```bash
kubectl ate get external-volumes -a ate-demo
```

Actor templates cannot reference an `ExternalVolume` yet. Every external volume
an actor mounts is still provisioned for that actor from
`volumes[].external.template`, as described above, and recorded as an
`ExternalVolume` of its own, which is deleted with the actor.
