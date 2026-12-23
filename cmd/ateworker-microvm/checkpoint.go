//go:build linux

// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"time"

	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"

	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/ch"
	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/kata"
	"go.ate.dev/substrate/internal/ateworker"
	"go.ate.dev/substrate/internal/ateworker/cgroup"
	"go.ate.dev/substrate/internal/ateworker/phaselog"
	"go.ate.dev/substrate/internal/ateworkervalidation"
	"go.ate.dev/substrate/internal/imagecache"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/snapshotcache"
	"go.ate.dev/substrate/internal/workerstats"
	"golang.org/x/sync/errgroup"
)

// CheckpointWorkload suspends the actor and writes a portable snapshot.
//
// Contract with atelet: after we return, atelet uploads the checkpoint dir to object
// storage, then tears down bundles and resets the actor dir.
//
// What the snapshot holds depends on the requested fidelity; each level
// includes the ones below it:
//
//   - MEMORY: the whole guest. ateworker drives the CH REST api-socket: pause ->
//     snapshot file://<checkpoint_dir> (config.json + state.json + sparse
//     memory-ranges) -> tear the VMM down. Process memory persists via the
//     memory snapshot; the volume and upper tars ship alongside as for ROOTFS.
//   - ROOTFS: the volumes plus each container's rootfs upper. Each container's
//     rootfs is overlay(virtio-fs RO lower + disk-backed upper): the upper is
//     host-backed like the durable-dir volumes and ships as its own tar (see
//     rootfsupper.go). The RO lower is reconstructed from the OCI image at
//     restore, so it never ships. The guest is discarded; the actor cold-starts
//     on restore with its rootfs writes back in place.
//   - VOLUMES: the durable-dir volumes, as per-volume tars. The guest is
//     discarded, so the actor cold-starts on restore with its volumes
//     re-materialized.
//
// Whatever the fidelity the guest is paused first, which is what makes the tar coherent: the
// durable share is served write-through, so every completed guest write is already on
// the host and no further ones can arrive. On MSHV a MEMORY snapshot first freezes the
// actor's containers (guestQuiesce), before the actor's tunnel is deactivated.
//
// Allow checkpointing even if the pod is shutting down. This will allow actors
// (or the harness) to suspend on shutdown.
func (s *AteWorkerService) CheckpointWorkload(ctx context.Context, req *ateworkerpb.CheckpointWorkloadRequest) (_ *ateworkerpb.CheckpointWorkloadResponse, err error) {
	if err := ateworkervalidation.ValidateCheckpointWorkloadRequest(ctx, req); err != nil {
		return nil, err
	}
	if err := validateFidelity(req.GetFidelity()); err != nil {
		return nil, err
	}
	if !s.locks.Lock(ctx, req.GetActorUid()) {
		return nil, fmt.Errorf("gave up waiting for the actor's lock: %w", ctx.Err())
	}
	defer s.locks.Unlock(req.GetActorUid())

	if s.lookupActor(req.GetActorUid()) == nil {
		if resp := ateworker.ReuseCheckpoint(req.GetActorDirs().GetCheckpointDir(), s.bootID, req.GetFidelity()); resp != nil {
			slog.InfoContext(ctx, "Reusing completed checkpoint from previous attempt", slog.String("actorUID", req.GetActorUid()))
			return resp, nil
		}
	}

	ctx, cancel := ateworker.CheckpointContext(ctx)
	defer cancel()
	defer s.inFlight.Add(req.GetActorUid(), rpcCheckpointWorkload)()

	// Per-phase timing, recorded on the way out so a failed checkpoint still
	// reports the phases it completed, and the failing step its elapsed time.
	// Phases left at zero never ran. The snapshot, durable_dir and rootfs_upper
	// captures run concurrently on the paused guest, so those three are
	// independent observations rather than a partition of the total.
	tStart := time.Now()
	var dPrep, dPause, dSnapshot, dDurable, dUpper, dTeardown time.Duration
	attribution := workerstats.ActorAttributionFromRequest(req)
	scope := req.GetFidelity()
	defer func() {
		phaselog.LogSnapshotPhases(ctx, "Checkpoint timing breakdown", attribution, scope,
			phaselog.CheckpointDurationKey, err, []phaselog.Phase{
				{Name: phasePrep, D: dPrep},
				{Name: phasePause, D: dPause},
				{Name: phaseSnapshot, D: dSnapshot},
				{Name: phaseDurableDir, D: dDurable},
				{Name: phaseRootfsUpper, D: dUpper},
				{Name: phaseTeardown, D: dTeardown},
				{Name: phaseTotal, D: time.Since(tStart)},
			})
	}()

	actorUID := req.GetActorUid()
	actorDirs := req.GetActorDirs()

	s.actorLogger.EmitLifecycleLog(ctx, "Actor checkpointing", attribution)

	// Check what the request asks for BEFORE touching the guest: these are
	// properties of the request, and pausing first would leave the actor
	// suspended mid-flight for a call that could never have succeeded.
	//
	// Durable-dir volumes are host-backed, so they are captured the same way
	// under every fidelity — and are the ONLY thing a VOLUMES snapshot
	// captures. ROOTFS and MEMORY always have something to capture: every
	// container has a rootfs upper.
	durable := hasDurableVolumes(req.GetSpec().GetContainers())
	csi := hasCsiVolumes(req.GetSpec().GetContainers())
	switch scope {
	case ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS:
	case ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES:
		// TODO: Revisit handling for CSI volumes since snapshots are currently quietly ignored.
		if !durable && !csi {
			return nil, apierror.FailedPrecondition(
				"no durable-dir or CSI volumes found for a VOLUMES snapshot")
		}
	default:
		return nil, apierror.InvalidArgument("unsupported snapshot fidelity: %v", scope)
	}

	// Captured now: the checkpoint unhosts the actor, and the final record
	// waits for the teardown.
	hosted := s.lookupActor(actorUID)

	// The actor's CH was booted by RunWorkload or relaunched by RestoreWorkload;
	// either way ateworker owns it and tracks its api-socket.
	ra := s.runningVM(actorUID)
	chSocket := kata.CLHSocketPath(actorUID)
	if ra != nil && ra.apiSocket != "" {
		chSocket = ra.apiSocket
	}
	client := ch.NewClient(chSocket)
	// Reach the VMM and freeze the guest's containers before deactivating the
	// actor's networking, so a failure that leaves the actor serving can be
	// retried.
	if _, err := client.WaitReady(ctx, 10*time.Second); err != nil {
		return nil, checkpointWaitReadyError(ctx, ra, err)
	}
	if ra != nil {
		ra.checkpointWaitReadyFailures = 0
	}
	// The containers RunWorkload or RestoreWorkload started, the same list the
	// restore thaws.
	quiesce := &guestQuiesce{h: s.hypervisor, scope: scope, ac: s.guestAgentOf(ra), containersFrozen: new(bool)}
	if ra != nil {
		quiesce.ids = ra.workloadIDs
		quiesce.containersFrozen = &ra.checkpointFrozeContainers
	}
	if err := quiesce.freeze(ctx, func(ctx context.Context) (bool, error) {
		state, err := client.State(ctx)
		return state == "Paused", err
	}); err != nil {
		return nil, checkpointFreezeError(ctx, ra, err)
	}
	if ra != nil {
		ra.checkpointFreezeFailures = 0
	}
	if err := s.tunnel.Deactivate(ctx, attribution); err != nil {
		return nil, err
	}
	// Read before the pause: a paused guest cannot answer.
	if hosted != nil {
		s.readFinal(ctx, hosted)
	}

	tPause := time.Now()
	dPrep = tPause.Sub(tStart)
	pauseErr := client.Pause(ctx)
	dPause = time.Since(tPause)
	if pauseErr != nil {
		return nil, fmt.Errorf("while pausing guest: %w", pauseErr)
	}

	checkpointDir := actorDirs.GetCheckpointDir()
	// Start from a clean dir so CH's snapshot files are the only contents.
	if err := os.RemoveAll(checkpointDir); err != nil {
		return nil, fmt.Errorf("while clearing checkpoint dir %q: %w", checkpointDir, err)
	}
	if err := os.MkdirAll(checkpointDir, 0o700); err != nil {
		return nil, fmt.Errorf("while creating checkpoint dir %q: %w", checkpointDir, err)
	}

	// Capture the snapshot's pieces CONCURRENTLY: the CH snapshot, the
	// durable-dir tars, and the rootfs upper tars read independent data from a
	// quiesced guest and write distinct files into checkpointDir, so the paused
	// window costs the slowest of them rather than their sum (the tars scale
	// with the actor's data; suspend latency is the metric that matters).
	//
	//   - CH snapshot (MEMORY only): the guest memory + VM state. The lower
	//     fidelities deliberately capture no VM state — no memory image, and no
	//     base-id, since nothing will reattach to the frozen virtio-fs lower: at
	//     restore the actor cold-boots from the OCI image.
	//   - Durable-dir tars (any fidelity, when declared): host-backed, so
	//     pausing the write-through share makes the tars coherent.
	//   - Rootfs upper tars (ROOTFS and MEMORY): host-backed like the durable
	//     volumes — the memory snapshot does not carry rootfs writes. Under
	//     VOLUMES the workload cold-starts on restore, discarding rootfs state.
	shipsRootfs := includesRootfs(scope)
	var durableFiles []string
	var snapshotRelease func()
	defer func() {
		if snapshotRelease != nil {
			snapshotRelease()
		}
	}()
	g, gctx := errgroup.WithContext(ctx)
	if scope == ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY {
		g.Go(func() error {
			t := time.Now()
			d, release, err := s.snapshotVMState(gctx, client, ra, actorUID, checkpointDir)
			if err != nil {
				d = time.Since(t)
			}
			dSnapshot = d
			snapshotRelease = release
			return err
		})
	}
	if durable {
		g.Go(func() error {
			t := time.Now()
			var err error
			durableFiles, err = s.tarDurableVolumes(gctx, actorDirs.GetDurableDirVolumeMountsDir(), checkpointDir, durableVolumeNames(req.GetSpec().GetContainers()))
			dDurable = time.Since(t)
			return err
		})
	}
	if shipsRootfs {
		g.Go(func() error {
			t := time.Now()
			err := s.tarRootfsUpper(gctx, rootfsUpperDir(actorDirs), checkpointDir, containerNames(req.GetSpec().GetContainers()))
			dUpper = time.Since(t)
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	// The guest is paused, so atunnel state reflects every request it made.
	durableFiles = append(durableFiles, s.tunnel.Checkpoint(ctx, attribution, checkpointDir)...)

	// Report exactly the files we wrote so atelet ships precisely this snapshot:
	// for MEMORY, the CH snapshot (config.json + state.json + memory-ranges +
	// base-id) plus the upper and durable-dir tars; for ROOTFS, the upper and
	// durable-dir tars; for VOLUMES, the durable-dir tars alone. Every fidelity
	// also gets the fake address table, if the actor has one.
	snapshotFiles, err := listFiles(checkpointDir)
	if err != nil {
		return nil, fmt.Errorf("while listing snapshot files: %w", err)
	}

	// Tear down: the actor returns to "available". Best-effort; the snapshot is
	// already on disk for atelet to ship. Teardown removes the leaf, so there is
	// no memory.high or memory watch to put back.
	snapshotRelease = nil
	tTeardown := time.Now()
	if err := s.terminateWorkload(ctx, attribution, actorDirs); err != nil {
		slog.WarnContext(ctx, "failed to terminate workload after checkpoint",
			slog.String("actor", attribution.Ref.String()),
			slog.String("actorUID", actorUID),
			slog.Any("err", err))
	}
	dTeardown = time.Since(tTeardown)

	s.actorLogger.EmitLifecycleLog(ctx, "Actor checkpointed", attribution)
	slog.InfoContext(ctx, "Actor checkpointed", slog.String("id", actorUID), slog.Any("snapshot_files", snapshotFiles),
		slog.String("scope", scope.String()), slog.Duration("pause", dPause),
		slog.Duration("snapshot", dSnapshot),
		// The tars run while the guest is paused, CONCURRENTLY with the CH
		// snapshot: the paused window costs max(snapshot, durable_dir,
		// rootfs_upper), and the tar durations scale with the actor's data.
		slog.Duration("durable_dir", dDurable), slog.Duration("rootfs_upper", dUpper),
		slog.Duration("teardown", dTeardown))
	s.recordFinalIfEnded(ctx, hosted)
	resp := &ateworkerpb.CheckpointWorkloadResponse{SnapshotFiles: snapshotFiles, DataSnapshotFiles: durableFiles}
	if err := ateworker.RecordCheckpoint(checkpointDir, s.bootID, scope, resp); err != nil {
		slog.WarnContext(ctx, "Failed to record checkpoint completion marker", slog.String("actorUID", actorUID), slog.Any("err", err))
	}
	return resp, nil
}

// maxConsecutiveCheckpointWaitReadyFailures is the number of consecutive
// unanswered CH api-socket waits on a live VMM at which CheckpointWorkload
// gives up and returns Internal so the control plane crashes the actor.
const maxConsecutiveCheckpointWaitReadyFailures = 3

// checkpointWaitReadyError reports CheckpointWorkload's failure to reach the
// CH api-socket. A live VMM that does not answer returns Unavailable until it
// hits maxConsecutiveCheckpointWaitReadyFailures in a row, then resets the
// count and returns Internal. A VMM that exited stays Internal, since watchVM
// reports that crash. If the checkpoint deadline passes, the wrapped error
// keeps DeadlineExceeded.
func checkpointWaitReadyError(ctx context.Context, ra *runningActor, err error) error {
	if ctx.Err() == nil && errors.Is(err, ch.ErrNotReady) && vmmRunning(ra) {
		ra.checkpointWaitReadyFailures++
		if ra.checkpointWaitReadyFailures < maxConsecutiveCheckpointWaitReadyFailures {
			return apierror.Unavailable("while waiting for CH api-socket: %w", err)
		}
		n := ra.checkpointWaitReadyFailures
		ra.checkpointWaitReadyFailures = 0
		return apierror.Internal("CH api-socket did not answer %d times in a row, giving up: %w", n, err)
	}
	return fmt.Errorf("while waiting for CH api-socket: %w", err)
}

// maxConsecutiveCheckpointFreezeFailures is the number of consecutive failed
// freezes on a live VMM at which CheckpointWorkload gives up and returns
// Internal so the control plane crashes the actor.
const maxConsecutiveCheckpointFreezeFailures = 3

// checkpointFreezeError reports CheckpointWorkload's failure to freeze the
// guest's containers (guestQuiesce.freeze). A freeze that left the containers
// running (errFreezeUnchanged) on a live VMM returns Unavailable, like
// checkpointWaitReadyError, until maxConsecutiveCheckpointFreezeFailures in a
// row, then resets the count and returns Internal. Any other failure stays
// Internal.
func checkpointFreezeError(ctx context.Context, ra *runningActor, err error) error {
	if ctx.Err() == nil && errors.Is(err, errFreezeUnchanged) && vmmRunning(ra) {
		ra.checkpointFreezeFailures++
		if ra.checkpointFreezeFailures < maxConsecutiveCheckpointFreezeFailures {
			return apierror.Unavailable("%w", err)
		}
		n := ra.checkpointFreezeFailures
		ra.checkpointFreezeFailures = 0
		return apierror.Internal("guest containers failed to freeze %d times in a row, giving up: %w", n, err)
	}
	return err
}

// vmmRunning reports whether ra's cloud-hypervisor process is still running.
func vmmRunning(ra *runningActor) bool {
	if ra == nil || ra.chProc == nil {
		return false
	}
	select {
	case <-ra.chProc.Done():
		return false
	default:
		return true
	}
}

// snapshotVMState captures the paused guest into checkpointDir: the CH snapshot
// (config.json + state.json + memory-ranges) plus the base-id and hypervisor
// metadata the restore side needs, and returns how long the snapshot itself
// took and writeSnapshot's release func.
func (s *AteWorkerService) snapshotVMState(ctx context.Context, client *ch.Client, ra *runningActor, actorUID, checkpointDir string) (time.Duration, func(), error) {
	if err := writeSnapshotHypervisor(checkpointDir, s.hypervisor); err != nil {
		return 0, nil, err
	}

	// Record the FROZEN base id (the id the guest's virtio-fs find-paths are pinned
	// to, <baseID>/rootfs). For a cold-run actor this is its own id; for a restored
	// actor it is the golden id propagated via ra.baseID (set from the snapshot we
	// restored from). RestoreWorkload reads this to lay the
	// reconstructed-from-image base at the path the guest expects. We can NOT derive
	// it from config.json (its socket paths get rewritten to the current id on every
	// restore, losing the invariant golden id).
	baseID := actorUID
	if ra != nil && ra.baseID != "" {
		baseID = ra.baseID
	}
	if err := os.WriteFile(filepath.Join(checkpointDir, baseIDFile), []byte(baseID), 0o600); err != nil {
		return 0, nil, fmt.Errorf("while writing %s: %w", baseIDFile, err)
	}

	slog.InfoContext(ctx, "Snapshotting guest", slog.String("id", actorUID), slog.String("dir", checkpointDir))
	tSnapshot := time.Now()
	borrowed, release, err := s.writeSnapshot(ctx, client, ra, actorUID, checkpointDir)
	if err != nil {
		return 0, nil, err
	}
	dSnapshot := time.Since(tSnapshot)

	// Diff-snapshot completion for an OnDemand-restored actor: CH's snapshot here is
	// sparse — only the pages faulted in since the OnDemand restore — so on its own
	// it's INCOMPLETE (the un-faulted pages were being demand-paged from the restore
	// source). Overlay it onto that source to rebuild a COMPLETE memory-ranges, so the
	// snapshot is self-contained and re-restorable. (A cold-run actor has no restore
	// source and its snapshot is already complete — no merge.)
	if ra != nil && ra.snapshotIsSelfContained {
		// Eager restore already pulled every populated extent into guest memory, so
		// what cloud-hypervisor just wrote is the whole guest, not a delta. Merging
		// would copy the entire resident set onto the restore source for nothing.
		slog.InfoContext(ctx, "Snapshot is self-contained (eager restore); skipping merge",
			slog.String("id", actorUID))
	} else if ra != nil && ra.restoreSourceDir != "" {
		tMerge := time.Now()
		if err := mergeOnDemandDelta(ctx, ra.restoreSourceDir, checkpointDir, ra.preserveRestoreSource); err != nil {
			s.writeBackSnapshot(ctx, actorUID, checkpointDir, borrowed)
			release()
			return 0, nil, fmt.Errorf("while merging OnDemand delta into restore source: %w", err)
		}
		slog.InfoContext(ctx, "Merged OnDemand delta into base (complete snapshot)",
			slog.String("id", actorUID), slog.Duration("merge", time.Since(tMerge)))
	}

	// Clean pages can be reclaimed, and dropped once a restore has read them.
	// Start writeback after mergeOnDemandDelta so it tracks the final merged
	// memory-ranges inode rather than the unlinked delta file.
	s.writeBackSnapshot(ctx, actorUID, checkpointDir, borrowed)

	// The RO lower never ships (reconstructed from the OCI image at restore).
	// The disk-backed upper ships as its own tar from CheckpointWorkload; a
	return dSnapshot, release, nil
}

// snapshotWriteHeadroom is how far the actor's cgroup may grow past the paused
// guest while CH writes the snapshot, when its booking leaves less than that,
// and snapshotWriteSlots how many of those writes may run at once.
// memoryReservedBytes covers both.
const (
	snapshotWriteHeadroom = 16 << 20
	snapshotWriteSlots    = 2
)

// writeSnapshot has CH write the paused guest into checkpointDir.
//
// CH writes through the page cache from the actor's cgroup while the guest
// still holds its memory. At the worker pod's memory limit that can OOM-kill
// the whole pod, and every actor on it, so the leaf may only grow into what the
// actor booked and the guest left untouched, plus what it can borrow, and the
// kernel throttles CH to the disk past that.
//
// It returns what it borrowed, for the caller to Return once the snapshot is on
// disk, and a func that puts the leaf's memory.high and memory watch back, for
// when the guest keeps running. Putting memory.high back while the paused guest
// still holds its memory makes the kernel reclaim the snapshot CH just wrote.
// On error the loan comes back once whatever CH wrote is on disk or removed.
func (s *AteWorkerService) writeSnapshot(ctx context.Context, client *ch.Client, ra *runningActor, actorUID, checkpointDir string) (int64, func(), error) {
	if s.snapshotWrites != nil {
		select {
		case s.snapshotWrites <- struct{}{}:
			defer func() { <-s.snapshotWrites }()
		case <-ctx.Done():
			return 0, nil, fmt.Errorf("while waiting to snapshot: %w", ctx.Err())
		}
	}
	var releases []func()
	releaseAll := func() {
		for _, release := range slices.Backward(releases) {
			release()
		}
	}
	// the page cache the write adds isn't the actor running away
	if ra != nil {
		limit := ra.memory.Pause()
		releases = append(releases, func() { ra.memory.Resume(limit) })
	}
	var borrowed int64
	// the write caches about as much as the guest has populated, which is
	// at most the leaf's usage. When the pod can lend all of that, the leaf
	// goes unlimited: memory.high also shrinks the cgroup's dirty page
	// limit, which throttles the write to the disk long before the cap
	current, err := cgroup.ActorLeafMemory(actorUID)
	if err == nil {
		borrowed = s.borrow.Take(current)
	}
	if err == nil && borrowed >= current && s.throttleMemory {
		release, err := cgroup.LiftActorLeafMemory(actorUID)
		if err != nil {
			slog.WarnContext(ctx, "Snapshotting under the actor's memory limit", slog.String("id", actorUID), slog.Any("err", err))
		} else {
			releases = append(releases, release)
		}
	}
	if err != nil || borrowed < current {
		var ceiling int64
		if ra != nil {
			ceiling = ra.memoryBytes
		}
		release, err := cgroup.LimitActorLeafGrowth(actorUID, snapshotWriteHeadroom, ceiling, borrowed)
		if err != nil {
			slog.WarnContext(ctx, "Snapshotting without a page cache limit", slog.String("id", actorUID), slog.Any("err", err))
		} else {
			releases = append(releases, release)
		}
	}
	if err := client.Snapshot(ctx, checkpointDir); err != nil {
		s.writeBackSnapshot(ctx, actorUID, checkpointDir, borrowed)
		releaseAll()
		return 0, nil, fmt.Errorf("while snapshotting guest: %w", err)
	}
	return borrowed, releaseAll, nil
}

// writeBackSnapshot returns borrowed once the snapshot files in checkpointDir
// are on disk or removed, or right away if there are none.
func (s *AteWorkerService) writeBackSnapshot(ctx context.Context, actorUID, checkpointDir string, borrowed int64) {
	var written []string
	for _, name := range []string{"config.json", "state.json", memoryRangesFile} {
		p := filepath.Join(checkpointDir, name)
		if _, err := os.Stat(p); err == nil {
			written = append(written, p)
		}
	}
	// Pass nil for flush so write-out starts right away. Left dirty, the
	// snapshot slows the next one's write.
	if err := snapshotcache.StartWriteback(written, nil, func() { s.borrow.Return(borrowed) }); err != nil {
		s.borrow.Return(borrowed)
		slog.WarnContext(ctx, "Failed to start snapshot writeback", slog.String("id", actorUID), slog.Any("err", err))
	}
}

// mergeOnDemandDelta merges the OnDemand delta in checkpointDir with the base in
// restoreSourceDir. A preserved base is copied, never modified in place.
func mergeOnDemandDelta(ctx context.Context, restoreSourceDir, checkpointDir string, preserveRestoreSource bool) error {
	base := filepath.Join(restoreSourceDir, "memory-ranges")
	delta := filepath.Join(checkpointDir, "memory-ranges")
	if preserveRestoreSource {
		return ch.MergeSparseOverlay(ctx, base, delta, delta)
	}
	return ch.MergeDeltaIntoBase(ctx, base, delta)
}

// listFiles returns the (relative) names of regular files directly under dir.
func listFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, e := range entries {
		if e.Type().IsRegular() {
			files = append(files, e.Name())
		}
	}
	return files, nil
}

// teardownActor stops the ateworker-owned CH VMM for an actor. ra may be
// nil (e.g. ateworker restarted and lost in-memory state).
func (s *AteWorkerService) teardownActor(ctx context.Context, id string, actorDirs *ateworkerpb.ActorDirs, ra *runningActor) error {
	// Stop offering the guest to GetWorkloadStats first, before anything below
	// makes it stop answering. Clearing it here rather than alongside the
	// attribution is what keeps a poll that lands mid-teardown on the
	// FAILED_PRECONDITION path ("no numbers right now") instead of surfacing a
	// closed connection as a failed read.
	s.setGuestStats(id, nil)
	if ra != nil {
		ra.stopping.Store(true)
	}

	var errs []error
	if ra != nil {
		// Close the kata-agent connection kept open for stdout/stderr forwarding
		// and the container exit watch. This fails their in-flight calls and
		// waits for the goroutines to exit. Guarded so a second teardown
		// or a never-forwarded actor is a no-op.
		s.actorsMu.Lock()
		agent := ra.guestAgent
		ra.guestAgent = nil
		s.actorsMu.Unlock()
		if agent != nil {
			_ = agent.Close()
		}

		// Kill the CH process ateworker launched.
		if ra.chProc != nil {
			ra.chProc.Stop()
		}
		// Kill the virtiofsd (after CH, its only client).
		if ra.vfsdProc != nil {
			ra.vfsdProc.Stop()
		}
	}

	// Sweep any leftover per-sandbox host-side state + orphaned per-sandbox
	// processes. This is ateworker's own cleanup (process kill + unmount + rm) —
	// it also drops the merged rootfs overlay mounts, which MUST come before
	// the upper-dir removal below (removing a live overlay's upperdir would
	// corrupt the mount rather than delete the files).
	s.cleanupSandboxState(ctx, id)

	// Remove the rootfs upper dir: ateworker owns it — atelet's actor-dir reset
	// doesn't know it — and its absence is what marks a worker as holding no
	// disk-backed upper. Runs after the checkpoint tar, which is already on disk.
	if err := os.RemoveAll(rootfsUpperDir(actorDirs)); err != nil {
		slog.WarnContext(ctx, "Failed to remove rootfs upper dir", slog.String("actorUID", id), slog.Any("err", err))
	}

	// Detach the bundle rootfs overlays composed in buildActorContainers, so
	// atelet's bundle wipe doesn't strand live mounts in this namespace.
	if err := imagecache.UnmountBundlesUnder(actorDirs.GetOciBundleDir()); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("while unmounting bundle rootfs overlays: %w", err))
		}
	}
	return errors.Join(errs...)
}

// TerminateWorkload stops the running actor, tears down its VMM, and cleans up
// networking and overlays.
func (s *AteWorkerService) TerminateWorkload(ctx context.Context, req *ateworkerpb.TerminateWorkloadRequest) (*ateworkerpb.TerminateWorkloadResponse, error) {
	if err := ateworkervalidation.ValidateTerminateWorkloadRequest(ctx, req); err != nil {
		return nil, err
	}
	if !s.locks.Lock(ctx, req.GetActorUid()) {
		return nil, fmt.Errorf("gave up waiting for the actor's lock: %w", ctx.Err())
	}
	defer s.locks.Unlock(req.GetActorUid())

	attribution := workerstats.ActorAttributionFromRequest(req)

	hosted := s.lookupActor(attribution.UID)
	if hosted != nil {
		s.readFinal(ctx, hosted)
	}
	err := s.terminateWorkload(ctx, attribution, req.GetActorDirs())
	s.recordFinalIfEnded(ctx, hosted)
	if err != nil {
		return nil, fmt.Errorf("failed to terminate workload: %w", err)
	}

	s.actorLogger.EmitLifecycleLog(ctx, "Actor terminated", attribution)

	return &ateworkerpb.TerminateWorkloadResponse{}, nil
}

// endPreviousActivation ends the activation a re-host is about to replace. A VM
// still running for the actor would be dropped from tracking by the re-host and
// left running, so it is stopped, read first for the final record. This happens
// after a checkpoint that failed before its teardown, or on a retried Run or
// Restore. Ending the activation also stops a late recordInitial from writing.
func (s *AteWorkerService) endPreviousActivation(ctx context.Context, actorUID string, actorDirs *ateworkerpb.ActorDirs) error {
	old := s.lookupActor(actorUID)
	if ra := s.runningVM(actorUID); ra != nil {
		if old != nil {
			s.readFinal(ctx, old)
		}
		if err := s.teardownActor(ctx, actorUID, actorDirs, ra); err != nil {
			return fmt.Errorf("while stopping the actor's previous micro-VM: %w", err)
		}
	}
	if old != nil {
		s.recordFinal(ctx, old)
	}
	return nil
}

func (s *AteWorkerService) terminateWorkload(ctx context.Context, actor resources.ActorAttribution, actorDirs *ateworkerpb.ActorDirs) error {
	var errs []error
	if err := s.tunnel.Deactivate(ctx, actor); err != nil {
		errs = append(errs, fmt.Errorf("while deactivating actor networking: %w", err))
	}

	actorUID := actor.UID
	if err := s.teardownActor(ctx, actorUID, actorDirs, s.runningVM(actorUID)); err != nil {
		errs = append(errs, fmt.Errorf("while tearing down actor: %w", err))
	}
	// Remove attribution after teardown; a failed checkpoint may leave the VM running.
	if err := s.unhostActor(ctx, actorUID); err != nil {
		errs = append(errs, fmt.Errorf("while cleaning up actor network: %w", err))
	}
	return errors.Join(errs...)
}
