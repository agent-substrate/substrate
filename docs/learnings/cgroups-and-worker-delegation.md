# cgroups and Worker Delegation

Personal learning notes, written while figuring out `internal/ateworker/cgroup`
(`cgroup.Delegate`) for the Firecracker worker. Captures the Linux cgroup
model from first principles, how Kubernetes/containerd/runc actually build
it on a real node, and what `Delegate` does with it. Traced live against the
`ateom-fc` Kind cluster running in the `fcvm` Lima VM.

## 1. Namespaces and cgroups solve different problems

Container runtimes set both up together, which makes it easy to think of
them as one thing. They are not:

- **Namespaces** control what a process can *see*. Each type virtualizes one
  piece of global kernel state: PID namespace (own process tree), mount
  namespace (own filesystem view), network namespace (own interfaces/routes),
  UTS namespace (own hostname), **cgroup namespace** (own view of the cgroup
  tree).
- **cgroups** control what a process can *use* — CPU time, memory, PIDs, I/O —
  and account for it.

An actor gets isolated along both axes independently, by different code:
cgroups are `cgroup.Delegate`'s job; per-actor network namespaces are a
separate mechanism entirely (`nodepath.ActorNetNSPath`); Firecracker/jailer
will want its own mount/PID namespace handling per VM, a third concern.

## 2. The cgroup v2 model

`/sys/fs/cgroup` is a pseudo-filesystem: a kernel-maintained tree you read
and write to control resource groups. Each directory is one cgroup. Key
files in a cgroup directory:

| File | Meaning |
|---|---|
| `cgroup.procs` | PIDs currently members of this cgroup. Writing a PID here moves that whole thread group in. |
| `cgroup.controllers` | Which controllers (`cpu`, `memory`, `pids`, `io`, `cpuset`, ...) are available *to this cgroup* — i.e. what its parent delegated to it. Read-only. |
| `cgroup.subtree_control` | Which of those controllers *this* cgroup is willing to pass further down to its own children. Writable (`+memory`, `-memory`, ...). |
| `memory.max`, `cpu.max`, `pids.max`, ... | The actual limits. Only exist in a cgroup once the corresponding controller has been enabled for it by its parent's `subtree_control`. |

This is "cgroup v2," the unified hierarchy (one tree, every controller in
it — the older v1 scheme had a separate tree per controller).

### The controllers themselves

What actually shows up in `cgroup.controllers` depends on the kernel build
and what's been delegated down to this point, but these are the ones that
matter in practice:

| Controller | What it limits/accounts |
|---|---|
| `cpu` | CPU time: proportional share via `cpu.weight` when the system is contended, and a hard cap via `cpu.max` (quota/period, e.g. "50000 100000" = 50% of one CPU). |
| `cpuset` | *Which* CPUs (and NUMA memory nodes) processes in the cgroup are allowed to run on at all — pinning, not just a time share. This is the controller the code's comment gives as the example of one that can fail to delegate (e.g. no CPU set assigned at this level yet). |
| `memory` | Memory usage accounting and limits: `memory.max` (hard limit — OOM-kill within the cgroup rather than elsewhere), `memory.high` (soft throttle), `memory.low` (protection from reclaim under pressure). |
| `pids` | Caps the number of processes/threads (PIDs) that can exist in the cgroup — fork-bomb protection, relevant for any actor that could spawn runaway children. |
| `io` | Block I/O bandwidth/IOPS throttling and accounting, per backing device. |
| `hugetlb` | Accounting/limits for huge-page memory — relevant to VMs that back guest memory with huge pages for performance (Cloud Hypervisor and Firecracker can both do this). |
| `rdma` | Limits on RDMA/InfiniBand verbs resources. Rare; unlikely to matter here. |
| `misc` | A catch-all for scalar kernel resources that don't fit the others (the kernel defines the list; one real-world example is SEV ASIDs for AMD encrypted VMs). |

**Two things that look like controllers but aren't gated by `subtree_control`
at all:**

- **The freezer.** Every cgroup v2 cgroup has a `cgroup.freeze` file
  (suspend/resume all processes in it) regardless of which controllers are
  delegated — it's a core cgroup v2 feature, not something a parent opts
  children into.
- **Devices.** cgroup v1 had a `devices` controller to allow/deny device
  nodes per cgroup. cgroup v2 dropped it — device access control moved to an
  eBPF program attached per cgroup (`BPF_CGROUP_DEVICE`), configured by the
  container runtime from the OCI spec's `linux.resources.devices` list, not
  through `cgroup.controllers`/`subtree_control` at all. This matters
  directly for Firecracker: `/dev/kvm` access is a device-allowlist question
  handled by this separate eBPF mechanism, not something `Delegate()` or any
  `subtree_control` write touches — it's the same gap already flagged under
  `maybeApplyMicroVMPodShape` being a no-op for Firecracker today.

For an actor's own leaf cgroup, `cpu`, `memory`, and `pids` are the ones that
actually matter for "real resource accounting per actor" in the sense this
whole mechanism exists for; `cpuset`/`io`/`hugetlb` are available if a
specific use case needs them later.

**The "no internal processes" rule**: a cgroup cannot both hold member
processes directly *and* delegate controllers to children at the same time.
A cgroup that wants to parent real children with real limits must first
empty itself of direct members, by moving them into a leaf of their own.

**Delegation cascades top-down, one layer at a time**: a controller must be
enabled in `subtree_control` at every ancestor level before a descendant can
use it. Each controller is enabled independently — one failing to delegate
(e.g. `cpuset` with no assigned CPU set) doesn't block the others.

## 3. systemd's unit vocabulary: `.service`, `.slice`, `.scope`

systemd implements these three unit types by giving each one its own cgroup
directory, which is why they show up in `/sys/fs/cgroup` paths:

- **`.service`** — a process systemd itself started from a unit file and
  supervises end to end (`kubelet.service`, `containerd.service`).
- **`.slice`** — pure grouping, never holds a process directly. Exists only
  to be a parent — a natural fit for a cgroup that only delegates
  (`kubelet.slice`, `kubelet-kubepods-burstable.slice`, each pod's own
  `...-pod<uid>.slice`).
- **`.scope`** — a process systemd did *not* start itself, but was asked to
  adopt into the tree afterward (over dbus). Every container falls in this
  category: containerd forks/execs it, then registers it with systemd as a
  transient scope (`cri-containerd-<id>.scope`). `init.scope` is the one
  exception — systemd's own PID 1, moved into a scope (not a slice) because
  it's a real process.

`init.scope` is worth noting specifically: systemd moves *itself* out of the
bare root into this leaf on boot, for exactly the "no internal processes"
reason above — the same move `Delegate` makes for the worker process, one
layer further up the stack.

## 4. How Kubernetes actually builds the tree

Walked this live inside the `ateom-fc` Kind cluster. Kind runs each cluster
node as a **Docker container** that itself runs a full systemd + containerd +
kubelet stack — an extra layer of nesting easy to miss when looking for pod
cgroups directly on the real host.

```
Lima VM (real host)
  → Docker container "kind node" (privileged, cgroupnsMode=private)
    /sys/fs/cgroup/system.slice/docker-<node-container-id>.scope   [on the Lima VM]
    → systemd inside the node container builds its own tree:
      /sys/fs/cgroup/init.scope                        (systemd itself)
      /sys/fs/cgroup/system.slice/containerd.service
      /sys/fs/cgroup/kubelet.slice/kubelet.service
      /sys/fs/cgroup/kubelet.slice/kubelet-kubepods.slice
        .../kubelet-kubepods-besteffort.slice
        .../kubelet-kubepods-burstable.slice
          .../kubelet-kubepods-burstable-pod<uid-with-underscores>.slice
            .../cri-containerd-<container-id>.scope      (one per container, plus
                                                           one for the pod's own
                                                           sandbox/infra container)
```

kubelet here is configured `cgroupDriver: systemd`, `cgroupRoot: /kubelet`,
and splits pods by QoS class under `kubelet-kubepods.slice`. A pod UID's
dashes become underscores in the slice name.

Live example found on `ateom-fc-control-plane`, namespace `ate-system`, pod
`atelet-f6vqn` (UID `6759a765-285f-4041-b52b-7b70425e8b6c`):

```
.../kubelet-kubepods-burstable.slice/kubelet-kubepods-burstable-pod6759a765_285f_4041_b52b_7b70425e8b6c.slice/
  ├── cri-containerd-1d18...caf.scope   # pod's own sandbox/infra container (id == pod id)
  ├── cri-containerd-e8a3...5ff.scope   # "atelet" container
  └── cri-containerd-92cf...0a.scope    # "objectstore-plugin" sidecar container
```

A worker's own delegated `worker/` leaf (see §6) only exists once
`Delegate()` has actually run inside a live worker pod of that kind — it is
not part of the tree Kubernetes/containerd build on their own.

## 5. cgroup namespaces: what `/sys/fs/cgroup` resolves to inside a container

This is the part that isn't obvious from reading the tree on the node: the
*same path*, `/sys/fs/cgroup`, means something different depending on who's
asking.

**Set up at container-creation time** by `runc` (invoked by containerd's
shim), from two instructions baked into the OCI runtime spec:

1. **`cgroupsPath`** — the real, host-relative location computed by
   kubelet/containerd (the `.../pod<uid>.slice/cri-containerd-<id>.scope`
   path above).
2. **A `cgroup` namespace entry** with no existing path given, meaning
   "unshare a fresh one for this process."

`runc` creates the cgroup directory at `cgroupsPath`, puts the new process
into it, and `unshare`s a new cgroup namespace *at that same cgroup*. The
kernel then treats that cgroup as the namespace's root: any process inside
it (and descendants) walking `/sys/fs/cgroup` gets a view virtualized
relative to that root — it cannot address anything above it, even via `..`.
`/sys/fs/cgroup` is then mounted into the container's own mount namespace as
part of normal container setup, and because the process is in that scoped
cgroup namespace, what it sees there is confined to its own subtree.

**`/proc/self/cgroup` is reader-relative, not target-relative.** Its content
(`0::<path>`) is always relative to *the reading process's own* cgroup
namespace, regardless of which process's cgroup is being inspected. Verified
live: reading `/proc/<atelet-pid>/cgroup` *from the kind-node container's own
namespace* (as an outsider to atelet's namespace) returned the full nested
host-relative path, not `/`. Reading the same file *from inside* the target
process's own namespace would read `/` — same mechanic `cgroupPath()` in
`cgroup.go` relies on, just demonstrated from the other side.

**This is a runtime default, not a Kubernetes API guarantee.** There is no
`hostCgroup: true` field the way there's `hostPID`/`hostNetwork`/`hostIPC` —
every container gets a private cgroup namespace because that's `runc`'s
default behavior on a cgroup v2 host, not something each pod spec opts into.
`Delegate()` does not assume this holds; it checks it live every time via
`cgroupPath() == "/"`, and refuses to proceed otherwise — correctly, since
it's a default that could in principle not hold (older kernel, different
runtime config, a genuinely privileged/host-namespace pod).

## 6. `Delegate()`, step by step

File: `internal/ateworker/cgroup/cgroup.go`.

When the worker pod starts, its container arrives as a `.scope` — structured
like the ones above, holding exactly one process (the worker itself)
directly. `Delegate()` converts it from "holds a process" (`.scope`-shaped)
into "holds children and delegates to them" (`.slice`-shaped):

`Delegate()` is called unconditionally, early in worker boot, before the
worker's gRPC server starts listening — whether or not an actor has been
scheduled yet. Its leaf sits unused until one is; enabling it ahead of time
costs nothing and means nothing has to be bolted on later once an actor
actually needs it.

1. **Verify a private cgroup namespace.** `cgroupPath("/proc/self/cgroup")`
   must read exactly `/`. Anything else means `/sys/fs/cgroup` here is not
   safely scoped to this pod alone — refuse rather than risk mutating cgroups
   outside this pod (which could include unmovable host kernel threads).
2. **Create a `worker` leaf**, handling the common case that the runtime
   bind-mounted `/sys/fs/cgroup` read-only: `Mkdir` fails, so fall back to a
   bind-remount (`mount --bind -o remount,rw`) — this needs `CAP_SYS_ADMIN`,
   held by the worker's security context — then retry.
3. **Move the worker's own PID(s) into `worker/`** (`moveProcs`, draining
   `cgroup.procs` in a retry loop since a process can fork mid-move). This
   empties the top level of direct members, satisfying the "no internal
   processes" rule.
4. **Enable every available controller in `cgroup.subtree_control`**, one at
   a time so one non-delegatable controller doesn't block the rest.

End state:

```
/sys/fs/cgroup/              (slice-like now: delegates, holds no processes)
  worker/                    (scope-like: holds the worker's own process)
  <actor-id>/                (created later, by whatever actually launches
                               that actor: runsc for gVisor, the Cloud
                               Hypervisor path for microVM, the jailer-wrapped
                               Firecracker process for Firecracker)
```

## 7. Is the worker pod privileged?

No — checked directly in `workerSecurityContext`
(`cmd/atecontroller/internal/controllers/workerpool_apply.go:424-436`):

```go
sc := corev1ac.SecurityContext().
    WithRunAsUser(0).
    WithRunAsGroup(0).
    WithPrivileged(false).
    WithAllowPrivilegeEscalation(false).
    WithCapabilities(corev1ac.Capabilities().WithAdd(workerGvisorCapabilities...)) // or workerMicroVMCapabilities
```

`Privileged: false` is explicit. Instead of blanket privileged mode (every
capability, confinement relaxed generally), the worker gets a deliberately
narrow, fixed capability list layered onto an otherwise unprivileged
container — least-privilege: only the specific capabilities its own code
exercises (`SYS_ADMIN` for the cgroup remount, etc.), nothing else. It does
run as UID/GID 0 inside the container, but that's a separate axis from
"privileged" — root-in-container plus a capability allowlist plus
`privileged: false` is a normal pattern, not equivalent to full privileged
mode.

Both `workerGvisorCapabilities` and `workerMicroVMCapabilities` include
`SYS_ADMIN`, so `Delegate()`'s remount succeeds under either.

`workerSecurityContext`'s switch has exactly two branches:
`SandboxClassMicroVM` gets `workerMicroVMCapabilities`; every other class,
`workerGvisorCapabilities` — there is no `SandboxClassFirecracker` branch,
so a Firecracker worker gets gVisor's capability list purely as the
fallthrough case of a two-way switch, not because anyone decided gVisor's
set fits Firecracker's actual needs. The derived, purpose-built list for
Firecracker's own jailer-based launch is in
[firecracker-worker-capabilities.md](firecracker-worker-capabilities.md).
The same two-branch pattern shows up in
`maybeApplyMicroVMPodShape`, which only does anything for
`SandboxClassMicroVM` — pod shape (KVM/vhost device mounts, node placement)
for every other class, Firecracker included, is currently a no-op.
