# Firecracker Worker: Security Context and Capabilities

Derivation of the Linux capability set `ateworker-firecracker`'s pod needs,
reasoned from jailer's documented setup sequence and from how the existing
gVisor/microVM worker capability lists in `workerSecurityContext`
(`cmd/atecontroller/internal/controllers/workerpool_apply.go`) break down.
This is reasoned from jailer's documented behavior, not from inspecting a
live process — treat it as the starting point for
`workerFirecrackerCapabilities`, to be confirmed the first time jailer
actually runs in a cluster (see "How to verify" below).

## Starting point: what the existing lists are actually for

`workerGvisorCapabilities` and `workerMicroVMCapabilities` both exist for
reasons mostly unrelated to Firecracker:

- `NET_ADMIN`, `SYS_ADMIN` — generic worker networking/mounts. Applies to any
  VMM, Firecracker included.
- `SETUID`, `SETGID`, `DAC_OVERRIDE`, `FOWNER`, `CHOWN`, `MKNOD`, `FSETID`,
  `SETPCAP` (microVM list) — all driven by **virtiofsd's own behavior**
  (its sandboxed child process acting as arbitrary guest uid/gid, creating
  device nodes/setgid files over the shared mount, dropping its own bounding
  set). None of this is Kata-specific; it's virtiofsd-specific.
- `NET_RAW`, `IPC_LOCK`, `SETFCAP` (gVisor list) — specific to `runsc`'s own
  gofer/pin-ring mechanics. Not relevant here either.

**Firecracker does not support virtio-fs.** That removes the entire
virtiofsd-driven block in one step — none of `SETUID`/`SETGID`/
`DAC_OVERRIDE`/`FOWNER`/`CHOWN`/`MKNOD`/`FSETID`/`SETPCAP` carry over for
that reason. What's left from the existing lists, on their own merits, is
just `NET_ADMIN` and `SYS_ADMIN`.

## Jailer changes the question

We're using jailer (Firecracker's recommended production wrapper), not
exec'ing `firecracker` directly. That means the relevant question isn't
"what does Firecracker need" but "what does jailer's own privileged setup
sequence need, before it drops privilege and execs Firecracker."

Jailer's setup sequence, and the capability each step implies:

| Step | Capability | Confidence |
|---|---|---|
| `chroot()` into the jail directory | `SYS_CHROOT` | High — `chroot(2)` specifically requires this, distinct from `SYS_ADMIN` |
| Bind-mount resources into the jail / mount namespace setup | `SYS_ADMIN` | High |
| `mknod` device nodes inside the jail (`/dev/kvm`, `/dev/net/tun`, possibly `/dev/vhost-vsock`, `/dev/userfaultfd` for snapshot/restore) | `MKNOD` | High |
| `chown` jailed resources to the target uid/gid | `CHOWN` | High |
| Possibly manipulating files it doesn't yet own during setup | `DAC_OVERRIDE`, `FOWNER` | Medium — plausible, not confirmed; everything likely starts root-owned so may not actually be exercised |
| `setns()` into an existing network namespace, if `--netns` is used | `SYS_ADMIN` | High — already covered |
| Drop privileges via `setuid`/`setgid` before the final exec into `firecracker` | `SETUID`, `SETGID` | High |
| Resource-limit/cgroup assignment, if using jailer's `--cgroup` flags | `SYS_RESOURCE` (maybe) | Low — flagged, not asserted |

`SYS_CHROOT` is the one capability that is genuinely new — neither existing
list has it, because neither `runsc` (uses `pivot_root`, a different
mechanism, different capability: `SYS_ADMIN`) nor the Kata/Cloud-Hypervisor
path (never chroots the VMM at all) does what jailer does. Copying either
existing list verbatim would have silently missed this one.

## Policy: least privilege, grant only on demonstrated need

Start with only the **High**-confidence entries from the table above, and
treat `DAC_OVERRIDE`/`FOWNER`/`SYS_RESOURCE` as *not granted* until a real
failure demonstrates one is actually needed — rather than pre-granting
anything on "plausible, not confirmed" reasoning. This mirrors how the
existing gVisor/microVM capability lists are documented: every entry in
those lists is tied to a specific, named failure mode in its comment, not a
general worry.

**Starting `workerFirecrackerCapabilities`:**

```
NET_ADMIN, SYS_ADMIN, SYS_CHROOT, MKNOD, CHOWN, SETUID, SETGID
```

Each of these has a specific, named jailer step it's for (see the table
above) — no entry here is speculative.

**Explicitly withheld for now:** `DAC_OVERRIDE`, `FOWNER`, `SYS_RESOURCE`,
and everything in the virtiofsd-driven block (`SETFCAP`, `FSETID`,
`SETPCAP`) and the gVisor-driven block (`NET_RAW`, `IPC_LOCK`). None of
these has a concrete, named step in jailer's sequence that requires them —
they were only ever "maybe," which is exactly the bar that shouldn't clear
a least-privilege grant.

**If jailer fails with `EPERM` during setup**, the right next step is to
identify *which specific syscall* failed (jailer's own error output
typically names the operation; `strace -f` on the jailer process pins it
exactly if not) and add only the single capability that call requires —
never add a batch "to be safe," since that defeats the point of starting
minimal. This is the mechanism by which `DAC_OVERRIDE`/`FOWNER`/
`SYS_RESOURCE` would get promoted from "withheld" to "granted," with a
concrete failure as the justification recorded in the comment, the same way
the existing gVisor/microVM capability comments each cite a specific
failure mode rather than a general worry.

### Why `chroot`, not `pivot_root`, and why that's an acceptable trade here

`chroot(path)` only changes where *this process's* path resolution starts;
it doesn't touch mounts, needs no dedicated mount namespace, and is
escapable by a privileged process that retained an fd from outside the jail
(the classic chroot-breakout). `pivot_root` is the structurally stronger
primitive `runsc`/`runc` use — it swaps the mount namespace's actual root
mount, and the old root is genuinely unmounted afterward, not just
unreachable by path lookup.

Jailer uses the "weaker" one deliberately: Firecracker's real isolation
boundary against guest code is **hardware virtualization via KVM**, not the
host-side chroot. The chroot only limits what the host-side Firecracker
*process* can see on the host filesystem, as a secondary layer — the load-
bearing protection is dropping to a non-root uid/gid (next section) plus
KVM's own guest/host separation.

## Why the actor doesn't inherit the worker's capabilities

This was the open question that prompted writing this down: the worker
pod holds a broad capability set; does anything running "under" it get the
same set?

1. **Worker → jailer (`exec`)**: when a root process execs a new program
   with no setuid-bit binary or file capabilities involved, the child
   inherits the same effective capability set. Jailer starts with
   everything the worker container was granted.
2. **Jailer uses those capabilities** for the setup steps in the table
   above — `chroot`, `mknod`, `chown`, mount/`setns` work.
3. **Jailer drops privilege**: calls `setgid()`/`setuid()` to the configured
   non-root uid/gid for Firecracker. Linux's rule: a process transitioning
   from uid 0 to non-zero via `setuid()` has its capability sets (permitted,
   effective, ambient) **automatically cleared** by the kernel, unless it
   explicitly opted out via `prctl(PR_SET_KEEPCAPS)` — which jailer does not
   do, since shedding privilege is the point.
4. **Jailer execs `firecracker`.** Because capabilities were already
   cleared in step 3, before this exec, the running Firecracker process has
   none of them — not filtered by Firecracker, destroyed one process
   boundary earlier.
5. **"The actor" is a further, categorically different step removed.**
   Whatever runs inside the guest VM is not a host Linux process at all —
   it's virtualized hardware via KVM, with its own kernel and process model,
   no direct path to host syscalls. A host capability like `SYS_CHROOT` has
   no meaning to ask about from inside the guest; the question doesn't apply
   at that layer. The only realistic path from guest code to host
   capabilities is a bug in Firecracker's own device emulation that
   corrupts the host-side Firecracker process into executing attacker code
   in *that process's* context — and even then, that process has already
   permanently lost every elevated capability, so there's nothing left to
   escalate with.

## How to verify, once a real pod exists

Same technique used earlier to trace `atelet`'s real cgroup path live: once
`ateworker-firecracker` actually runs jailer and Firecracker in a cluster,
read `/proc/<pid>/status` for both the jailer process and the final
Firecracker process, and check the `CapInh`/`CapPrm`/`CapEff`/`CapBnd`/
`CapAmb` lines (hex bitmasks):

- Jailer, mid-setup: should show the full granted set.
- Firecracker, post-exec: should show effectively empty `Cap*` lines if the
  privilege-drop worked as described above.

If Firecracker's capability lines come back non-empty, that's a concrete
signal something in the setup (an unexpected `KEEPCAPS`, a file capability
on the binary, or jailer's actual implementation differing from the
documented sequence) isn't behaving as assumed here, and is worth chasing
down rather than trusting this document's reasoning over the live evidence.

## Relationship to `cgroup.Delegate()`

Jailer supports its own `--cgroup` flags, which can place the Firecracker
process directly into a cgroup path jailer manages itself — the same
territory `cgroup.Delegate()` operates in (see
[cgroups-and-worker-delegation.md](cgroups-and-worker-delegation.md), which
prepares a per-actor leaf under `/sys/fs/cgroup/<actor-id>/` for exactly
this purpose). These are two
different ways to get a Firecracker process into a resource-limited cgroup,
and only one of them should actually be used: either jailer is told the
actor's cgroup path explicitly (via `--cgroup`), landing it in the leaf
`Delegate()` already prepared, or jailer is left to pick its own path
independently of that mechanism. Worth deciding deliberately rather than
defaulting to whichever one happens to run first.
