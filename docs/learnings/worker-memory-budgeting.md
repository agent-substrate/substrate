# Worker Memory Budgeting and Snapshot-Write Headroom

How a worker divides its pod's memory limit between its own operation,
booked actor memory, and the temporary extra headroom a snapshot write
needs — and why crossing the limit is a correctness problem, not just a
performance one.

## The constraint: the pod memory limit is a hard kernel ceiling

A worker pod's memory limit is enforced by the kernel via its cgroup
(`memory.max`). Crossing it doesn't degrade gracefully — the kernel
OOM-kills something inside the pod, which can take down every actor
hosted on that worker, not just whichever one tipped it over. Every
memory-budgeting decision in the worker exists to make sure the *sum* of
everything it allows — its own process, every actor's booked memory, and
any extra it hands out temporarily — never exceeds that real limit, even
momentarily.

## Three consumers share the limit

`unbookedMemory` (`cmd/ateworker-microvm/snapshotborrow.go:33`) computes
what's left to give out:

```go
unbooked := podLimit - memoryReservedBytes
for _, h := range s.actors {
    unbooked -= actorBooking(h.memoryBytes)
}
```

1. **`memoryReservedBytes`** — a fixed amount taken off the top before any
   actor is considered at all (below).
2. **Each actor's booking** (`actorBooking`) — not just the actor's raw
   memory limit, but that limit plus a configured per-actor overhead
   (`actorOverhead`, a flat amount plus a per-GiB rate) — covers whatever
   fixed cost hosting one actor adds beyond its own requested memory.
3. **Whatever remains** is `unbooked` — available to lend out temporarily,
   as below.

## `memoryReservedBytes`: worker baseline + snapshot-write headroom

```go
const memoryReservedBytes = 32<<20 + snapshotWriteSlots*snapshotWriteHeadroom
```

Two terms, two different reasons:

**32 MiB — the worker's own baseline.** The worker process itself (Go
runtime, gRPC server, `atunnel`, etc.) needs memory to run, independent of
any actor. Reserving this up front means the worker's own operation never
competes with actor bookings for the last few MB under the pod limit.

**`snapshotWriteSlots × snapshotWriteHeadroom` (2 × 16 MiB = 32 MiB) —
headroom for snapshot writes in flight.** This one has real reasoning
behind both factors, not just the total. From `writeSnapshot`'s own
comment (`cmd/ateworker-microvm/checkpoint.go:352-358`):

> CH writes through the page cache from the actor's cgroup while the guest
> still holds its memory. At the worker pod's memory limit that can
> OOM-kill the whole pod... so the leaf may only grow into what the actor
> booked and the guest left untouched, plus what it can borrow.

When Cloud Hypervisor checkpoints a paused guest, the snapshot write goes
through the page cache, charged to the **actor's own cgroup leaf** (CH runs
inside it). The guest is paused and still holding its full booked memory,
so the write needs *extra* room on top of the leaf's normal cap. The
worker handles this by letting the leaf temporarily **borrow** headroom
from the pod's unbooked pool for the duration of the write, given back once
the snapshot is on disk.

That lending has to be backed by memory actually set aside, or lending to
one actor could push the pod's real total over its limit. So:

- **`snapshotWriteHeadroom = 16 MiB`** is a *bounded* ceiling on how much
  extra dirty-page growth one in-flight write might need — bounded, not
  open-ended, because `memory.high` doesn't just cap memory, it also
  shrinks the cgroup's dirty-page limit, which throttles the write down to
  disk speed well before it could balloon. 16 MiB covers that throttling
  window, not "however large a full snapshot could be."
- **`snapshotWriteSlots = 2`** is the concurrency limit on snapshot writes,
  enforced by a semaphore (`s.snapshotWrites`, a buffered channel). Since
  up to two writes can run at once, the worst case is two actors each
  needing their 16 MiB simultaneously — hence reserving `2 × 16 MiB` up
  front, so the worker can always honor the concurrency it advertises
  without the pod's real total ever exceeding its actual limit.

The formula is "worker baseline, plus (max concurrent snapshot writes) ×
(bounded per-write headroom)" — both factors are separately tunable
constants encoding a concurrency budget and a per-write ceiling, not
incidental numbers.

## The borrow/return mechanics

`writeSnapshot` (`checkpoint.go:365`):

1. Acquires a slot from the `snapshotWrites` semaphore (blocks if both
   slots are busy).
2. Pauses the actor's own memory watch (`ra.memory.Pause()`) so the page
   cache growth from the write itself isn't mistaken for the actor running
   away.
3. Reads the leaf's current usage and lends it room to grow — if the pod
   can lend all of what's needed, the leaf's `memory.high` is raised
   (potentially removed entirely) for the duration of the write.
4. Returns what it borrowed once the snapshot is on disk, and restores the
   leaf's `memory.high` and memory watch — which, since the paused guest
   still holds its memory, makes the kernel reclaim the snapshot pages CH
   just wrote (they're clean/no-longer-needed copies at that point).

## Where the code lives

| Concern | File |
|---|---|
| `memoryReservedBytes`, the two terms | `cmd/ateworker-microvm/run.go:155`, `checkpoint.go:347-350` |
| Per-actor booking + overhead | `cmd/ateworker-microvm/snapshotborrow.go` |
| Snapshot-write borrow/return, the semaphore | `cmd/ateworker-microvm/checkpoint.go` (`writeSnapshot`) |
