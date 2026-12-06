# Firecracker: Deferred Work

A running list of things explicitly deferred to a later milestone while
building Firecracker support, so they don't get lost. This file changes
constantly and is expected to shrink as items get picked up — unlike
`docs/learnings/`, which stays settled reference material and never carries
TODOs or milestone status.

When an item is picked up: move its context into the relevant
`docs/learnings/` doc (or create one) as durable material, then delete the
row here.

| Item | Target milestone | Context |
|---|---|---|
| Per-actor stats (`GetWorkloadStats`/`GetActiveWorkloadStats`, `stats.go`) | M2 | Two existing patterns to choose from, not a blank slate: gVisor reads the sandbox's own host-side cgroup directly (`sampleSandbox`/`measure`, `cgroupstats.Sample`); microVM instead queries the guest over a kata-agent connection for a per-container breakdown (`sampleGuest`/`sumContainerStats`, `agentstats.Sample`). Firecracker has no kata-agent, so the microVM path isn't reusable — the host-cgroup approach (gVisor's) is the closer starting template unless/until a guest-side stats path gets built. Decide scope when picked up: whole-VM host-cgroup numbers only, vs. a real in-guest breakdown later. |
| Checkpoint/snapshot support for Firecracker (`memoryReservedBytes`, snapshot-write borrow/return) | Checkpoint milestone | Checked against Firecracker's own snapshotting docs (2026-12-03): the core mechanism matches — Firecracker's own process writes guest memory to the snapshot file through the host page cache (confirmed: `sync_snapshot_files: false` leaves it "in the host page cache"), so the borrow-headroom-while-paused idea (see [worker-memory-budgeting.md](../learnings/worker-memory-budgeting.md)) should carry over in *formula*. Two things not yet resolved, don't assume either way: (1) whether jailer's `--cgroup` placement actually lands Firecracker in the per-actor leaf `cgroup.ActorLeafMemory` reads from — if not, the borrow logic reads the wrong cgroup entirely; (2) Full snapshots write the *entire* guest memory every time (no chunking) vs. CH's apparent incremental/delta scheme — Diff snapshots (dirty-pages-only) exist but are Firecracker-labeled developer preview, not yet a safe production assumption. The specific constants (`16 MiB`, `2 slots`) need re-measuring against Firecracker's real write behavior, not copied from CH. |
